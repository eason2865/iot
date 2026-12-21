package platform

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"

	"iot/internal/kafkaclient"
	"iot/internal/telemetry"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/segmentio/kafka-go"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"iot/internal/contracts"
)

type WorkerConfig struct {
	ShadowStore      MQTTShadowStore
	KafkaBrokers     []string
	KafkaGroupID     string
	KafkaStartOffset int64
	TelemetryTopic   string
	CommandTopic     string
	DLQTopic         string
	AckTopicFilter   string
	AckTopicFilters  []string
	TenantIDs        []string
	MQTTBrokerURL    string
	MQTTClientID     string
	MQTTUsername     string
	MQTTPassword     string
	// AckTimeout is how long a delivered command waits for the device ACK
	// before it is marked timeout. It starts only after the MQTT downlink
	// succeeds (MarkCommandSent).
	AckTimeout time.Duration
	// TopicConfig controls how the topics this worker consumes are created when
	// they are missing. The DLQ writer already used RequireAll, so the topic's
	// min.insync.replicas must match or a degraded ISR blocks dead-lettering.
	TopicConfig KafkaTopicConfig
	// DLQTopicConfig is applied to the dead-letter topic only, so a retention
	// policy can bound it without also truncating the telemetry topics.
	DLQTopicConfig KafkaTopicConfig
}

// WorkerStore persists received telemetry, command results and MQTT admission.
type WorkerStore interface {
	RestoreTelemetryContext(context.Context, telemetry.Record) (telemetry.Record, error)
	MarkTelemetryDeadLetterSent(context.Context, telemetry.Record) error
	CommandResultStore
	AdmitCommandDelivery(context.Context, Command, time.Duration) (Command, error)
	MarkCommandSentContext(context.Context, Command, time.Duration) error
}

type Worker struct {
	shadow           MQTTShadowStore
	shadowSlots      chan struct{}
	startupErr       error
	prepareConsumers func(context.Context) error
	dlqReady         chan struct{}
	store            WorkerStore
	compensation     telemetryCompensationStore
	tdengine         *TDengineWriter
	mqtt             mqtt.Client
	telemetryReader  *kafka.Reader
	commandReader    *kafka.Reader
	dlqWriter        *kafka.Writer
	metrics          *Metrics
	tenantAllowlist  map[string]struct{}
	ackTimeout       time.Duration
	acks             *workerAckState
	readiness        mqttReadiness
}

func NewWorker(cfg WorkerConfig, store WorkerStore, tdengine *TDengineWriter, metrics *Metrics) *Worker {
	ackTimeout := cfg.AckTimeout
	if ackTimeout <= 0 {
		ackTimeout = 5 * time.Minute
	}
	w := &Worker{
		store:           store,
		shadow:          cfg.ShadowStore,
		shadowSlots:     make(chan struct{}, 32),
		tdengine:        tdengine,
		metrics:         metrics,
		tenantAllowlist: tenantAllowlist(cfg.TenantIDs),
		ackTimeout:      ackTimeout,
		acks:            newWorkerAckState(),
	}
	if tdengine != nil {
		var ok bool
		w.compensation, ok = store.(telemetryCompensationStore)
		if !ok {
			w.startupErr = errors.New("TDengine worker requires a store that can claim telemetry and mark writes complete")
			return w
		}
	}
	if len(cfg.KafkaBrokers) > 0 {
		telemetryTopic := cfg.TelemetryTopic
		if telemetryTopic == "" {
			telemetryTopic = "iot.telemetry"
		}
		commandTopic := cfg.CommandTopic
		if commandTopic == "" {
			commandTopic = "iot.command"
		}
		dlqTopic := cfg.DLQTopic
		if dlqTopic == "" {
			dlqTopic = "iot.dlq"
		}
		w.dlqWriter = newDeadLetterWriter(cfg.KafkaBrokers, dlqTopic)
		w.dlqReady = make(chan struct{})
		w.prepareConsumers = func(ctx context.Context) error {
			if err := ensureKafkaTopicsUntil(ctx, cfg.KafkaBrokers, deadLetterTopicConfig(cfg.DLQTopicConfig), dlqTopic); err != nil {
				return err
			}
			close(w.dlqReady)
			if err := ensureKafkaTopicsUntil(ctx, cfg.KafkaBrokers, businessTopicConfig(cfg.TopicConfig), telemetryTopic, commandTopic); err != nil {
				return err
			}
			groupID := cfg.KafkaGroupID
			if groupID == "" {
				groupID = "iot-device-worker"
			}
			// Tenant-scoped workers share the topic subscription but skip (and
			// commit past) other tenants' messages. If two workers with different
			// allowlists shared one consumer group, whichever worker got assigned a
			// partition would commit offsets for messages the other tenant's worker
			// was supposed to deliver — silent data loss. Deriving the group from
			// the allowlist gives each tenant subset its own offsets.
			if len(w.tenantAllowlist) > 0 {
				groupID = groupID + "-" + tenantSetHash(cfg.TenantIDs)
			}
			startOffset := cfg.KafkaStartOffset
			if startOffset == 0 {
				startOffset = kafka.FirstOffset
			}
			w.telemetryReader = kafka.NewReader(kafka.ReaderConfig{
				Dialer:  kafkaclient.Dialer(),
				Brokers: cfg.KafkaBrokers,
				Topic:   telemetryTopic,
				GroupID: groupID + "-telemetry",
				// Batch only completed offsets. The reader retries failed commits
				// and flushes on shutdown. A crash can replay the unflushed tail,
				// which is deduplicated against the durable telemetry receipts.
				CommitInterval: 50 * time.Millisecond,
				ErrorLogger: kafka.LoggerFunc(func(format string, args ...any) {
					log.Printf("telemetry Kafka reader: "+format, args...)
				}),
				StartOffset:   startOffset,
				MinBytes:      1,
				MaxBytes:      10e6,
				QueueCapacity: 8,
			})
			w.commandReader = kafka.NewReader(kafka.ReaderConfig{
				Dialer:        kafkaclient.Dialer(),
				Brokers:       cfg.KafkaBrokers,
				Topic:         commandTopic,
				GroupID:       groupID + "-command",
				StartOffset:   startOffset,
				MinBytes:      1,
				MaxBytes:      10e6,
				QueueCapacity: 8,
			})
			return nil
		}
	}
	if cfg.MQTTBrokerURL != "" {
		opts := mqtt.NewClientOptions().AddBroker(cfg.MQTTBrokerURL).SetWriteTimeout(mqttPublishTimeout)
		if cfg.MQTTClientID != "" {
			opts.SetClientID(cfg.MQTTClientID)
		} else {
			opts.SetClientID("iot-device-worker")
		}
		if cfg.MQTTUsername != "" {
			opts.SetUsername(cfg.MQTTUsername)
		}
		if cfg.MQTTPassword != "" {
			opts.SetPassword(cfg.MQTTPassword)
		}
		opts.SetAutoReconnect(true)
		// ACK persistence can take several seconds during database retries.
		// Run callbacks independently so queued ACKs cannot block the MQTT
		// router from processing PUBACKs for unrelated command downlinks.
		// PostgreSQL row locks serialize duplicate ACK transitions.
		opts.SetOrderMatters(false)
		opts.SetAutoAckDisabled(true)
		// Keep the worker alive while EMQX is starting or briefly unavailable.
		opts.SetConnectRetry(true)
		opts.SetConnectRetryInterval(2 * time.Second)
		// Physical connection state covers loss; this synchronous callback
		// invalidates grants before a reconnect can open the next connection.
		opts.OnReconnecting = func(mqtt.Client, *mqtt.ClientOptions) { w.readiness.reset() }
		ackTopics := normalizeAckTopicFilters(cfg)
		if len(w.tenantAllowlist) > 0 {
			ackTopics = scopedAckTopics(ackTopics, w.tenantAllowlist)
			if len(ackTopics) == 0 {
				w.startupErr = fmt.Errorf("no ACK subscription matches configured tenants")
				w.acks.cancel()
				return w
			}
		}
		opts.OnConnect = func(client mqtt.Client) {
			w.subscribeDeviceTopics(client, ackTopics)
		}
		w.mqtt = mqtt.NewClient(opts)
	}
	return w
}

// Preserve the configured share group and device filter, narrowing only the tenant segment.
func scopedAckTopics(filters []string, tenants map[string]struct{}) []string {
	out := make(map[string]struct{})
	for _, filter := range filters {
		parts := strings.Split(filter, "/")
		i := 0
		if len(parts) == 7 && parts[0] == "$share" {
			i = 2
		}
		if len(parts) != i+5 || parts[i] != "tenant" || parts[i+2] != "device" || parts[i+4] != "ack" {
			continue
		}
		requested := parts[i+1]
		for t := range tenants {
			if requested == "+" || requested == t {
				parts[i+1] = t
				out[strings.Join(parts, "/")] = struct{}{}
			}
		}
	}
	topics := make([]string, 0, len(out))
	for topic := range out {
		topics = append(topics, topic)
	}
	sort.Strings(topics)
	return topics
}

func normalizeAckTopicFilters(cfg WorkerConfig) []string {
	if len(cfg.AckTopicFilters) > 0 {
		topics := make([]string, 0, len(cfg.AckTopicFilters))
		for _, topic := range cfg.AckTopicFilters {
			if topic != "" {
				topics = append(topics, topic)
			}
		}
		if len(topics) > 0 {
			return topics
		}
	}
	if cfg.AckTopicFilter != "" {
		return []string{cfg.AckTopicFilter}
	}
	return []string{contracts.AckTopicFilter}
}

func (w *Worker) Run(ctx context.Context) error {
	if w != nil && w.startupErr != nil {
		return w.startupErr
	}
	if w == nil {
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer func() {
		w.readiness.stop()
		cancel()
		w.stopAckHandling()
		if w.dlqWriter != nil {
			_ = w.dlqWriter.Close()
		}
	}()
	log.Printf("device-worker starting: kafka=%t mqtt=%t tenantAllowlist=%d", w.prepareConsumers != nil, w.mqtt != nil, len(w.tenantAllowlist))
	group, groupCtx := errgroup.WithContext(runCtx)
	if w.tdengine != nil {
		group.Go(func() error { w.compensateUnwrittenTelemetry(groupCtx); return nil })
	}
	// Only command admission depends on the MQTT subscription. Telemetry and
	// consumer lag monitoring can make progress while EMQX is unavailable.
	group.Go(func() error { return w.connectMQTT(groupCtx) })
	if w.prepareConsumers != nil {
		group.Go(func() error { return w.runConsumers(groupCtx) })
	}
	group.Go(func() error {
		select {
		case <-groupCtx.Done():
			return nil
		case err := <-w.acks.fatal:
			return err
		}
	})
	err := group.Wait()
	if ctx.Err() != nil {
		return nil
	}
	return err
}

func (w *Worker) runConsumers(ctx context.Context) error {
	if err := w.metrics.PrepareKafka(ctx, w.prepareConsumers); err != nil {
		return err
	}
	defer w.telemetryReader.Close()
	defer w.commandReader.Close()
	consumers, consumerCtx := errgroup.WithContext(ctx)
	if w.metrics != nil {
		consumers.Go(func() error { w.monitorConsumerLag(consumerCtx); return nil })
	}
	consumers.Go(func() error { return w.consumeTelemetry(consumerCtx) })
	if w.mqtt != nil {
		consumers.Go(func() error { return w.consumeCommands(consumerCtx) })
	}
	return consumers.Wait()
}

func (w *Worker) connectMQTT(ctx context.Context) error {
	if w.mqtt == nil {
		return nil
	}
	token := w.mqtt.Connect()
	for !token.WaitTimeout(100 * time.Millisecond) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	if err := token.Error(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-w.acks.ready:
		return nil
	}
}

func (w *Worker) downlinkReady() bool {
	return w != nil && w.mqtt != nil && w.mqtt.IsConnectionOpen() && w.readiness.ready()
}

func (w *Worker) CheckReady(context.Context) error {
	if !w.downlinkReady() {
		return errors.New("MQTT device subscriptions are not ready")
	}
	return nil
}

// A partition always maps to one serial lane. Handlers submit offsets only
// after processing, so a failed record blocks later offsets in its partition
// even when the reader batches commits. Keep retained payloads bounded.
func (w *Worker) consume(ctx context.Context, reader *kafka.Reader, kind string, batchSize int, handle func(context.Context, []kafka.Message) error) error {
	return consumePartitions(ctx, func(ctx context.Context) (kafka.Message, error) {
		for {
			msg, err := reader.FetchMessage(ctx)
			if err == nil || ctx.Err() != nil || !isRetriableKafkaError(err) {
				return msg, err
			}
			log.Printf("%s fetch error: %v", kind, err)
			w.metrics.IncDeviceWorker(kind, "error")
			sleepBeforeKafkaRetry(ctx)
		}
	}, batchSize, handle)
}

func consumePartitions(ctx context.Context, fetch func(context.Context) (kafka.Message, error), batchSize int, handle func(context.Context, []kafka.Message) error) error {
	group, run := errgroup.WithContext(ctx)
	// A fetched burst from one partition must not stall other partitions.
	// Keep the queued payload budget shared, independent of lane depth.
	const capacity = 8 << 20
	queued := semaphore.NewWeighted(capacity)
	weight := func(msg kafka.Message) int64 {
		n := len(msg.Key) + len(msg.Value)
		for _, h := range msg.Headers {
			n += len(h.Key) + len(h.Value)
		}
		return min(int64(n)+256, capacity)
	}
	var lanes [6]chan kafka.Message
	for i := range lanes {
		lane := make(chan kafka.Message, 64)
		lanes[i] = lane
		group.Go(func() error {
			batch := make([]kafka.Message, 0, batchSize)
			for {
				select {
				case <-run.Done():
					return nil
				case msg, ok := <-lane:
					if !ok || run.Err() != nil {
						return nil
					}
					// Drain only what is already waiting. Keep its bytes charged
					// until the handler returns, including for a full-size record.
					batch = append(batch[:0], msg)
					cost := weight(msg)
					for range min(len(lane), batchSize-1) {
						next := <-lane
						cost += weight(next)
						batch = append(batch, next)
					}
					err := handle(run, batch)
					clear(batch)
					queued.Release(cost)
					if err != nil {
						return err
					}
				}
			}
		})
	}
	group.Go(func() error {
		defer func() {
			for _, lane := range lanes {
				close(lane)
			}
		}()
		for run.Err() == nil {
			msg, err := fetch(run)
			if err != nil {
				if run.Err() != nil {
					return nil
				}
				return err
			}
			if err := queued.Acquire(run, weight(msg)); err != nil {
				return nil
			}
			select {
			case <-run.Done():
				return nil
			case lanes[msg.Partition%len(lanes)] <- msg:
			}
		}
		return nil
	})
	err := group.Wait()
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// tenantSetHash returns a stable short fingerprint of the tenant allowlist,
// used to derive a per-subset consumer group suffix. Order and duplicates do
// not change the hash: the same logical allowlist must map to the same group
// across restarts and replicas.
func tenantSetHash(tenantIDs []string) string {
	seen := make(map[string]struct{}, len(tenantIDs))
	normalized := make([]string, 0, len(tenantIDs))
	for _, id := range tenantIDs {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		normalized = append(normalized, id)
	}
	sort.Strings(normalized)
	h := sha256.New()
	for _, id := range normalized {
		_, _ = h.Write([]byte(id))
		_, _ = h.Write([]byte{0})
	}
	return fmt.Sprintf("%x", h.Sum(nil))[:32]
}

func tenantAllowlist(tenantIDs []string) map[string]struct{} {
	if len(tenantIDs) == 0 {
		return nil
	}
	allowlist := make(map[string]struct{}, len(tenantIDs))
	for _, tenantID := range tenantIDs {
		if tenantID != "" {
			allowlist[tenantID] = struct{}{}
		}
	}
	if len(allowlist) == 0 {
		return nil
	}
	return allowlist
}

func (w *Worker) tenantAllowed(tenantID string) bool {
	if w == nil || len(w.tenantAllowlist) == 0 {
		return true
	}
	_, ok := w.tenantAllowlist[tenantID]
	return ok
}

func sleepBeforeKafkaRetry(ctx context.Context) {
	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
