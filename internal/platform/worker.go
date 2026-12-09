package platform

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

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

// Allow both the bounded client enqueue/write and broker acknowledgement to
// finish before a different worker can recover an abandoned admission.
const mqttPublishTimeout = 5 * time.Second
const commandDeliveryLease = 15 * time.Second

// ACK store retry policy: short and bounded, because the ACK handler runs on
// the MQTT client's callback goroutine and must not block it for long.
const (
	ackStoreAttempts = 3
	ackStoreBackoff  = 200 * time.Millisecond
)

// TDengine compensation scan: rows whose PostgreSQL record never got its
// TDengine write confirmed (tdengine_written = FALSE) are retried in the
// background, so a transient TDengine outage heals without a DLQ replay or
// manual SQL. minAge keeps the scan away from rows the consumer is still
// processing.
const (
	tdengineCompensateInterval = 30 * time.Second
	tdengineCompensateMinAge   = 2 * time.Minute
	tdengineCompensateBatch    = 500
)

// WorkerStore persists received telemetry, command results and MQTT admission.
type WorkerStore interface {
	RestoreTelemetryContext(context.Context, TelemetryRecord) (TelemetryRecord, error)
	CommandResultStore
	AdmitCommandDelivery(context.Context, Command, time.Duration) (Command, error)
	MarkCommandSentContext(context.Context, Command, time.Time) error
}

type Worker struct {
	shadow          MQTTShadowStore
	shadowSlots     chan struct{}
	startupErr      error
	store           WorkerStore
	tdengine        *TDengineWriter
	mqtt            mqtt.Client
	telemetryReader *kafka.Reader
	commandReader   *kafka.Reader
	dlqWriter       *kafka.Writer
	metrics         *Metrics
	tenantAllowlist map[string]struct{}
	ackTimeout      time.Duration
	acks            *workerAckState
	readiness       mqttReadiness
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
		// The DLQ is created separately: it carries the same durability settings
		// but its own retention policy.
		if err := initializeKafkaTopics(cfg.KafkaBrokers, businessTopicConfig(cfg.TopicConfig), telemetryTopic, commandTopic); err != nil {
			w.startupErr = err
			w.acks.cancel()
			return w
		}
		if err := initializeKafkaTopics(cfg.KafkaBrokers, deadLetterTopicConfig(cfg.DLQTopicConfig), dlqTopic); err != nil {
			w.startupErr = err
			w.acks.cancel()
			return w
		}
		w.dlqWriter = newDeadLetterWriter(cfg.KafkaBrokers, dlqTopic)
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
			Brokers:     cfg.KafkaBrokers,
			Topic:       telemetryTopic,
			GroupID:     groupID + "-telemetry",
			StartOffset: startOffset,
			MinBytes:    1,
			MaxBytes:    10e6,
		})
		w.commandReader = kafka.NewReader(kafka.ReaderConfig{
			Brokers:     cfg.KafkaBrokers,
			Topic:       commandTopic,
			GroupID:     groupID + "-command",
			StartOffset: startOffset,
			MinBytes:    1,
			MaxBytes:    10e6,
		})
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
		if w.telemetryReader != nil {
			_ = w.telemetryReader.Close()
		}
		if w.commandReader != nil {
			_ = w.commandReader.Close()
		}
		w.stopAckHandling()
		if w.dlqWriter != nil {
			_ = w.dlqWriter.Close()
		}
	}()
	log.Printf("device-worker starting: telemetryReader=%t commandReader=%t mqtt=%t tenantAllowlist=%d", w.telemetryReader != nil, w.commandReader != nil, w.mqtt != nil, len(w.tenantAllowlist))
	if w.mqtt != nil {
		token := w.mqtt.Connect()
		for !token.WaitTimeout(100 * time.Millisecond) {
			select {
			case <-ctx.Done():
				return nil
			case err := <-w.acks.fatal:
				return err
			default:
			}
		}
		if err := token.Error(); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case err := <-w.acks.fatal:
			return err
		case <-w.acks.ready:
		}
	}
	errCh := make(chan error, 2)
	if w.telemetryReader != nil {
		go func() { errCh <- w.consumeTelemetry(runCtx) }()
	}
	if w.commandReader != nil {
		go func() { errCh <- w.consumeCommands(runCtx) }()
	}
	if w.tdengine != nil {
		go w.compensateUnwrittenTelemetry(runCtx)
	}
	select {
	case <-ctx.Done():
		return nil
	case err := <-w.acks.fatal:
		return err
	case err := <-errCh:
		return err
	}
}

func (w *Worker) CheckReady(context.Context) error {
	if w == nil || w.mqtt == nil || !w.mqtt.IsConnectionOpen() || !w.readiness.ready() {
		return errors.New("MQTT device subscriptions are not ready")
	}
	return nil
}

func (w *Worker) consumeTelemetry(ctx context.Context) error {
	for {
		msg, err := w.telemetryReader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			log.Printf("telemetry fetch error: %v", err)
			if w.metrics != nil {
				w.metrics.IncDeviceWorker("telemetry", "error")
			}
			if isRetriableKafkaError(err) {
				sleepBeforeKafkaRetry(ctx)
				continue
			}
			return err
		}
		rec, err := DecodeTelemetryRecord(msg.Value)
		if err != nil {
			log.Printf("telemetry decode error: %v", err)
			if w.metrics != nil {
				w.metrics.IncDeviceWorker("telemetry", "error")
			}
			if err := commitAfterDeadLetter(ctx, w.dlqWriter, w.telemetryReader, msg, StageTelemetryDecode, err, w.metrics); err != nil {
				return err
			}
			continue
		}
		if !w.tenantAllowed(rec.TenantID) {
			// The subscription is a wildcard, so an allowlisted worker still
			// receives other tenants' traffic. Drop it explicitly and make the
			// drop visible: a silently skipped tenant looks like data loss.
			log.Printf("telemetry skipped: tenant not in allowlist: tenant=%s device=%s msg=%s", rec.TenantID, rec.DeviceID, rec.MsgID)
			if w.metrics != nil {
				w.metrics.IncDeviceWorker("telemetry", "filtered")
			}
			if err := w.telemetryReader.CommitMessages(ctx, msg); err != nil {
				return err
			}
			continue
		}
		log.Printf("telemetry consumed: tenant=%s device=%s msg=%s", rec.TenantID, rec.DeviceID, rec.MsgID)
		storedRec := rec
		if w.store != nil {
			stored, err := w.store.RestoreTelemetryContext(ctx, rec)
			if err != nil {
				if IsTelemetryDuplicate(err) {
					// DLQ replay or redelivery: PostgreSQL already has the row.
					// Only skip TDengine if it was already written; otherwise
					// compensate the missing TDengine write below.
					if stored.TDengineWritten {
						log.Printf("telemetry replay already complete: tenant=%s device=%s msg=%s", rec.TenantID, rec.DeviceID, rec.MsgID)
						if err := w.telemetryReader.CommitMessages(ctx, msg); err != nil {
							return err
						}
						continue
					}
					log.Printf("telemetry replay compensating tdengine: tenant=%s device=%s msg=%s", rec.TenantID, rec.DeviceID, rec.MsgID)
					storedRec = stored
				} else {
					log.Printf("telemetry store error: %v", err)
					if w.metrics != nil {
						w.metrics.IncDeviceWorker("telemetry", "error")
					}
					if dlqErr := commitAfterDeadLetter(ctx, w.dlqWriter, w.telemetryReader, msg, StageTelemetryPostgres, err, w.metrics); dlqErr != nil {
						return dlqErr
					}
					continue
				}
			} else {
				storedRec = stored
			}
		}
		if w.tdengine != nil {
			if err := w.tdengine.WriteTelemetryContext(ctx, storedRec); err != nil {
				log.Printf("tdengine write error: %v", err)
				if w.metrics != nil {
					w.metrics.IncDeviceWorker("telemetry", "error")
				}
				if dlqErr := commitAfterDeadLetter(ctx, w.dlqWriter, w.telemetryReader, msg, StageTelemetryTDengine, err, w.metrics); dlqErr != nil {
					return dlqErr
				}
				continue
			}
			// Persist TDengine completion so a later replay does not rewrite it.
			if marker, ok := w.store.(telemetryCompletionMarker); ok {
				if err := marker.MarkTelemetryTDengineWrittenContext(ctx, storedRec.MsgID, storedRec.TenantID, storedRec.DeviceID); err != nil {
					log.Printf("tdengine completion mark error: %v", err)
				}
			}
		}
		if w.metrics != nil {
			w.metrics.IncDeviceWorker("telemetry", "ok")
		}
		if err := w.telemetryReader.CommitMessages(ctx, msg); err != nil {
			return err
		}
	}
}

func (w *Worker) consumeCommands(ctx context.Context) error {
	for {
		msg, err := w.commandReader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			log.Printf("command fetch error: %v", err)
			if w.metrics != nil {
				w.metrics.IncDeviceWorker("command", "error")
			}
			if isRetriableKafkaError(err) {
				sleepBeforeKafkaRetry(ctx)
				continue
			}
			return err
		}
		var cmd Command
		if err := json.Unmarshal(msg.Value, &cmd); err != nil {
			log.Printf("command unmarshal error: %v", err)
			if w.metrics != nil {
				w.metrics.IncDeviceWorker("command", "error")
			}
			if err := commitAfterDeadLetter(ctx, w.dlqWriter, w.commandReader, msg, StageCommandDecode, err, w.metrics); err != nil {
				return err
			}
			continue
		}
		if cmd.DispatchAttempts < 0 {
			if w.metrics != nil {
				w.metrics.IncDeviceWorker("command", "error")
			}
			if err := commitAfterDeadLetter(ctx, w.dlqWriter, w.commandReader, msg, StageCommandDecode, errors.New("negative command dispatchAttempts"), w.metrics); err != nil {
				return err
			}
			continue
		}
		if !w.tenantAllowed(cmd.TenantID) {
			// See the telemetry path: an allowlisted worker still receives other
			// tenants' commands on a wildcard subscription.
			log.Printf("command skipped: tenant not in allowlist: tenant=%s device=%s id=%s", cmd.TenantID, cmd.DeviceID, cmd.ID)
			if w.metrics != nil {
				w.metrics.IncDeviceWorker("command", "filtered")
			}
			if err := w.commandReader.CommitMessages(ctx, msg); err != nil {
				return err
			}
			continue
		}
		// Publish-side idempotency: Kafka redelivery, DLQ replay, or a
		// dispatcher requeue can present the same command event again after
		// the device already received it. The store status is the source of
		// truth — a command past 'published' must not be re-published, or the
		// device would execute it twice. 'created'/'published' still publish:
		// a requeue resets to 'created' on purpose, and a 'published' row
		// means the first downlink never completed.
		consumedAt := time.Now()
		storedCommand, deliver, lookupErr := w.commandForDelivery(ctx, cmd)
		if lookupErr != nil {
			return fmt.Errorf("command delivery lookup: %w", lookupErr)
		}
		if !deliver {
			if w.metrics != nil {
				w.metrics.IncDeviceWorker("command", "duplicate")
			}
			if err := w.commandReader.CommitMessages(ctx, msg); err != nil {
				return err
			}
			continue
		}
		// Kafka is a delivery notification, not the authoritative command body or
		// retry counter. Use the persisted fields after identity/state checks.
		if err := w.deliverCommand(ctx, msg, storedCommand, consumedAt); err != nil {
			return err
		}
	}
}

func (w *Worker) deliverCommand(ctx context.Context, msg kafka.Message, cmd Command, consumedAt time.Time) (retErr error) {
	ctx = commandDeliveryContext(ctx, msg.Headers, cmd.traceParent)
	ctx, span := startCommandSpan(ctx, "command.kafka.consume", cmd.ID, trace.SpanKindConsumer, trace.WithTimestamp(consumedAt))
	defer func() { endCommandSpan(span, retErr) }()
	commandElapsed(span, "iot.command.kafka_age_ms", msg.Time, consumedAt)
	log.Printf("command consumed: tenant=%s device=%s id=%s", cmd.TenantID, cmd.DeviceID, cmd.ID)
	if w.mqtt == nil {
		// No MQTT downlink configured: the command can never be delivered,
		// so treat it like a delivery failure instead of falling through
		// to the success path (which used to count "ok" and commit the
		// offset while the command never left the broker). The store has
		// no single-command mark-failed transition — only the batch
		// RecoverStaleCommands repair — so the tradeoff is: log the cause,
		// count an error, and commit. Committing avoids a poison-message
		// redelivery loop; the command keeps its current status and the
		// dispatcher's recovery scan remains responsible for requeue/fail.
		span.SetStatus(codes.Error, "mqtt unavailable")
		log.Printf("command undeliverable: mqtt downlink not configured: tenant=%s device=%s id=%s", cmd.TenantID, cmd.DeviceID, cmd.ID)
		if w.metrics != nil {
			w.metrics.IncDeviceWorker("command", "error")
		}
		return w.commandReader.CommitMessages(ctx, msg)
	}

	topic, err := contracts.BuildCommandTopic(cmd.TenantID, cmd.DeviceID)
	if err != nil {
		span.SetStatus(codes.Error, "invalid command topic")
		log.Printf("command topic error: tenant=%s device=%s id=%s err=%v", cmd.TenantID, cmd.DeviceID, cmd.ID, err)
		if w.metrics != nil {
			w.metrics.IncDeviceWorker("command", "error")
		}
		return commitAfterDeadLetter(ctx, w.dlqWriter, w.commandReader, msg, StageCommandTopic, err, w.metrics)
	}
	payload, err := json.Marshal(CommandDownlink{
		ID:        cmd.ID,
		TenantID:  cmd.TenantID,
		DeviceID:  cmd.DeviceID,
		Status:    cmd.Status,
		Payload:   cmd.Payload,
		CreatedAt: cmd.CreatedAt,
		UpdatedAt: cmd.UpdatedAt,
	})
	if err != nil {
		span.SetStatus(codes.Error, "encoding failed")
		log.Printf("command marshal error: %v", err)
		if w.metrics != nil {
			w.metrics.IncDeviceWorker("command", "error")
		}
		return commitAfterDeadLetter(ctx, w.dlqWriter, w.commandReader, msg, StageCommandEncode, err, w.metrics)
	}
	if time.Until(cmd.deliveryUntil) <= 2*mqttPublishTimeout {
		return errors.New("insufficient MQTT command delivery lease remaining")
	}
	err = w.publishMQTTCommand(ctx, cmd.ID, topic, payload)
	if err != nil {
		span.SetStatus(codes.Error, "mqtt publish failed")
		log.Printf("mqtt publish error: %v", err)
		if w.metrics != nil {
			w.metrics.IncDeviceWorker("command", "error")
		}
		if errors.Is(err, errCommandPublishUnconfirmed) {
			// Stop retries in the local client before another worker is eligible
			// to acquire the lease, even if dead-letter persistence is slow.
			w.mqtt.Disconnect(250)
		}
		// The broker may have accepted the packet even when its PUBACK never
		// arrived. Recovery waits for this admission lease to expire.
		if dlqErr := commitAfterDeadLetter(ctx, w.dlqWriter, w.commandReader, msg, StageCommandMQTT, err, w.metrics); dlqErr != nil {
			return dlqErr
		}
		if errors.Is(err, errCommandPublishUnconfirmed) {
			// Restart the client so a queued publish cannot resume on reconnect
			// after another worker recovers the lease.
			return err
		}
		return nil
	}
	if err := w.store.MarkCommandSentContext(ctx, cmd, time.Now().UTC().Add(w.ackTimeout)); err != nil {
		return fmt.Errorf("command mark sent: id=%s: %w", cmd.ID, err)
	}
	if w.metrics != nil {
		w.metrics.IncDeviceWorker("command", "ok")
	}
	return w.commandReader.CommitMessages(ctx, msg)
}

var errCommandPublishUnconfirmed = errors.New("mqtt command publish unconfirmed")

func (w *Worker) publishMQTTCommand(ctx context.Context, id, topic string, payload []byte) (err error) {
	_, span := startCommandSpan(ctx, "command.mqtt.publish", id, trace.SpanKindProducer)
	defer func() { endCommandSpan(span, err) }()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !w.mqtt.IsConnectionOpen() {
		return errors.New("mqtt command connection is not open")
	}
	token := w.mqtt.Publish(topic, 1, false, payload)
	if !token.WaitTimeout(mqttPublishTimeout) {
		return errCommandPublishUnconfirmed
	}
	if err := token.Error(); err != nil && !errors.Is(err, mqtt.ErrNotConnected) {
		return errors.Join(errCommandPublishUnconfirmed, err)
	}
	return token.Error()
}

// compensateUnwrittenTelemetry periodically rewrites PostgreSQL telemetry rows
// whose TDengine write never landed. It is best-effort by design: failures are
// logged and retried on the next tick, so a TDengine outage never blocks or
// kills the main consumers. The tenant allowlist applies here too — a scoped
// worker must not write another tenant's rows.
func (w *Worker) compensateUnwrittenTelemetry(ctx context.Context) {
	scanner, ok := w.store.(interface {
		ListUnwrittenTelemetry(context.Context, time.Time, int64, []string, int) ([]TelemetryRecord, int64, error)
	})
	if !ok || scanner == nil {
		return
	}
	marker, ok := w.store.(telemetryCompletionMarker)
	if !ok || marker == nil {
		return
	}
	var afterID int64
	tenants := make([]string, 0, len(w.tenantAllowlist))
	for tenant := range w.tenantAllowlist {
		tenants = append(tenants, tenant)
	}
	ticker := time.NewTicker(tdengineCompensateInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		scanCtx, cancelScan := context.WithTimeout(ctx, 5*time.Second)
		rows, nextID, err := scanner.ListUnwrittenTelemetry(scanCtx, time.Now().UTC().Add(-tdengineCompensateMinAge), afterID, tenants, tdengineCompensateBatch)
		cancelScan()
		if err != nil {
			log.Printf("tdengine compensation scan error: %v", err)
			w.recordCompensation("scan_error")
			continue
		}
		if len(rows) == 0 {
			afterID = 0
			continue
		}
		if w.compensateTelemetryRows(ctx, rows, marker) {
			afterID = nextID
		}
	}
}

type telemetryCompletionMarker interface {
	MarkTelemetryTDengineWrittenContext(ctx context.Context, msgID, tenantID, deviceID string) error
}

// False preserves the scan cursor for transient sink failures. Permanent input
// violations remain pending in PostgreSQL but cannot block healthy later rows.
func (w *Worker) compensateTelemetryRows(ctx context.Context, rows []TelemetryRecord, marker telemetryCompletionMarker) bool {
	for _, rec := range rows {
		if ctx.Err() != nil {
			return false
		}
		if !w.tenantAllowed(rec.TenantID) {
			continue
		}
		if err := w.tdengine.WriteTelemetryContext(ctx, rec); err != nil {
			log.Printf("tdengine compensation write error: msg=%s err=%v", rec.MsgID, err)
			if isPermanentTDengineWriteError(err) {
				w.recordCompensation("permanent_error")
				continue
			}
			w.recordCompensation("transient_error")
			return false
		}
		if err := marker.MarkTelemetryTDengineWrittenContext(ctx, rec.MsgID, rec.TenantID, rec.DeviceID); err != nil {
			log.Printf("tdengine compensation mark error: msg=%s err=%v", rec.MsgID, err)
			w.recordCompensation("mark_error")
			continue
		}
		log.Printf("tdengine compensation wrote: tenant=%s device=%s msg=%s", rec.TenantID, rec.DeviceID, rec.MsgID)
		w.recordCompensation("ok")
	}
	return true
}

func (w *Worker) recordCompensation(result string) {
	if w.metrics != nil {
		w.metrics.IncDeviceWorker("telemetry_compensate", result)
	}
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

func (w *Worker) commandForDelivery(ctx context.Context, event Command) (Command, bool, error) {
	if w.store == nil {
		return Command{}, false, errors.New("command store is not configured")
	}
	lookupCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cmd, err := w.store.AdmitCommandDelivery(lookupCtx, event, commandDeliveryLease)
	if IsNotFound(err) {
		return Command{}, false, nil
	}
	if err != nil {
		return Command{}, false, err
	}
	return cmd, true, nil
}
