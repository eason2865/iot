package bootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
	"iot/internal/httpkit"
	"iot/internal/instrument"
	"iot/internal/kafkaclient"
	"iot/internal/notification"
	"iot/internal/observability"
	"iot/internal/pgstore"
	"iot/internal/pipeline"
	"iot/internal/runtimeconfig"
	"iot/internal/telemetry/tdengine"
)

type runtimeResources struct {
	store         *pgstore.PostgresStore
	worker        *pipeline.Worker
	bridge        *pipeline.MQTTBridge
	metrics       *instrument.Metrics
	fleetWebhook  *notification.Webhook
	workerTenants []string
	closers       []func() error
}

func Run(serviceName string) error {
	if err := kafkaclient.Validate(); err != nil {
		return err
	}
	observability.ConfigureStdLogger(serviceName)
	observability.StartTracing(serviceName)
	defer observability.StopTracing()

	resources, err := buildRuntime(serviceName)
	if err != nil {
		return err
	}
	for _, closer := range resources.closers {
		if closer != nil {
			defer closer()
		}
	}

	app := newRuntimeApp(serviceName, resources)
	srv := &http.Server{
		Addr:    listenAddr(),
		Handler: app.Router(),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var background sync.WaitGroup
	errCh := make(chan error, 4)
	if resources.bridge != nil {
		background.Add(1)
		go func() {
			defer background.Done()
			errCh <- resources.bridge.Run(ctx)
		}()
	}
	if resources.worker != nil {
		background.Go(func() { resources.store.RunFleetMaintenance(ctx, resources.workerTenants) })
		if resources.fleetWebhook != nil {
			background.Go(func() { resources.store.RunFleetWebhook(ctx, resources.fleetWebhook) })
		}
		background.Add(1)
		go func() {
			defer background.Done()
			errCh <- resources.worker.Run(ctx)
		}()
	}
	go func() {
		errCh <- srv.ListenAndServe()
	}()

	shutdownCh := make(chan os.Signal, 1)
	signal.Notify(shutdownCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(shutdownCh)
	select {
	case <-shutdownCh:
	case err = <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	}
	// Stop accepting requests on either signal or background failure. A
	// single budget covers HTTP drain and completion of background work.
	cancel()
	drain, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	done := make(chan struct{})
	go func() { background.Wait(); close(done) }()
	if shutdownErr := srv.Shutdown(drain); shutdownErr != nil {
		err = errors.Join(err, fmt.Errorf("HTTP shutdown: %w", shutdownErr), srv.Close())
	}
	select {
	case <-done:
		return err
	case <-drain.Done():
		return errors.Join(err, fmt.Errorf("background shutdown: %w", drain.Err()))
	}
}

func newRuntimeApp(serviceName string, resources *runtimeResources) *httpkit.App {
	var pingStore func(context.Context) error
	if resources.store != nil {
		pingStore = resources.store.PingContext
	}
	return httpkit.New(httpkit.Config{
		ServiceName: serviceName,
		PingStore:   pingStore,
		Metrics:     resources.metrics,
		ReadinessCheck: func(ctx context.Context) error {
			if serviceName == "telemetry-ingestor" && resources.bridge == nil {
				return fmt.Errorf("MQTT bridge is not configured")
			}
			if serviceName == "device-worker" && resources.worker == nil {
				return fmt.Errorf("MQTT worker is not configured")
			}
			if resources.bridge != nil {
				if err := resources.bridge.CheckReady(ctx); err != nil {
					return err
				}
			}
			if resources.worker != nil {
				return resources.worker.CheckReady(ctx)
			}
			return nil
		},
	})
}

// Only an absent setting selects all tenants. Never turn a malformed or
// empty allowlist into an unrestricted subscription.
func workerTenantsFromEnv() ([]string, error) {
	raw, configured := os.LookupEnv("DEVICE_WORKER_TENANT_IDS")
	if !configured {
		return nil, nil
	}
	var ids []string
	data := []byte(raw)
	if contracts.ValidateJSONB(data) != nil || json.Unmarshal(data, &ids) != nil || len(ids) == 0 {
		return nil, errors.New("DEVICE_WORKER_TENANT_IDS must be a non-empty JSON array of tenant IDs")
	}
	for i, id := range ids {
		if !contracts.IsValidTenantID(id) {
			return nil, fmt.Errorf("invalid DEVICE_WORKER_TENANT_IDS[%d]", i)
		}
	}
	return ids, nil
}

func buildRuntime(serviceName string) (*runtimeResources, error) {
	ttl := 5 * time.Minute
	res := &runtimeResources{
		metrics: instrument.NewMetrics(),
	}

	if serviceName == "device-worker" {
		ids, err := workerTenantsFromEnv()
		if err != nil {
			return nil, err
		}
		res.workerTenants = ids
	}

	complete := false
	defer func() {
		if !complete {
			for i := len(res.closers) - 1; i >= 0; i-- {
				_ = res.closers[i]()
			}
		}
	}()
	store, err := OpenStore(ttl)
	if err != nil {
		return nil, err
	}
	res.store = store
	store.AttachMetrics(res.metrics)
	res.closers = append(res.closers, store.Close)

	switch serviceName {
	case "telemetry-ingestor":
		publisher, err := pipeline.NewPendingKafkaPublisher(KafkaPublisherConfig(), res.metrics)
		if err != nil {
			return nil, err
		}
		if publisher == nil {
			return nil, errors.New("Kafka broker configuration is required")
		}
		res.closers = append(res.closers, publisher.Close)

		bridge := pipeline.NewMQTTBridge(pipeline.MQTTBridgeConfig{
			DeadLetters:      store,
			AdmitTelemetry:   store.MQTTAdmission(),
			PreparePublisher: publisher.Prepare,
			BrokerURL:        runtimeconfig.EnvOrDefault("EMQX_URL", "tcp://127.0.0.1:1883"),
			ClientID:         mqttClientID("EMQX_TELEMETRY_INGESTOR_CLIENT_ID", "iot-telemetry-ingestor"),
			Username:         os.Getenv("EMQX_USERNAME"),
			Password:         os.Getenv("EMQX_PASSWORD"),
			TopicFilter:      runtimeconfig.EnvOrDefault("EMQX_TOPIC_FILTER", contracts.SharedTelemetryTopicFilter),
			KafkaBrokers:     runtimeconfig.SplitCSV(runtimeconfig.EnvOrDefault("KAFKA_BROKERS", "localhost:9092")),
			DLQTopic:         runtimeconfig.EnvOrDefault("KAFKA_DLQ_TOPIC", "iot.dlq"),
			// The bridge only ever writes the DLQ, so its retention policy is the
			// one that applies here.
			DLQTopicConfig: dlqTopicConfigFromEnv(),
		}, publisher, res.metrics)
		res.bridge = bridge
	case "device-worker":
		limit, err := strconv.Atoi(runtimeconfig.EnvOrDefault("DEVICE_WORKER_TELEMETRY_CONCURRENCY", strconv.Itoa(pipeline.DefaultConsumerParallelism)))
		if err != nil || limit < 1 || limit > 64 {
			return nil, errors.New("DEVICE_WORKER_TELEMETRY_CONCURRENCY must be 1..64")
		}
		parallelism := pipeline.TelemetryConcurrency(limit, store.ConnectionLimit())
		webhook, err := notification.NewWebhook(os.Getenv("FLEET_WEBHOOK_TENANT"), os.Getenv("FLEET_WEBHOOK_URL"), os.Getenv("FLEET_WEBHOOK_SECRET"), nil)
		if err != nil {
			return nil, err
		}
		if webhook != nil {
			if len(res.workerTenants) > 0 && !slices.Contains(res.workerTenants, os.Getenv("FLEET_WEBHOOK_TENANT")) {
				return nil, fmt.Errorf("FLEET_WEBHOOK_TENANT is outside DEVICE_WORKER_TENANT_IDS")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err = store.RegisterFleetWebhook(ctx, webhook.Tenant())
			cancel()
			if err != nil {
				return nil, fmt.Errorf("register fleet webhook: %w", err)
			}
		}
		res.fleetWebhook = webhook
		tdWriter, closer, err := buildTDengineWriter(res.metrics)
		if err != nil {
			return nil, err
		}
		if closer != nil {
			res.closers = append(res.closers, closer)
		}
		res.worker = pipeline.NewWorker(pipeline.WorkerConfig{
			ShadowStore:          store,
			TelemetryConcurrency: parallelism,
			KafkaBrokers:         runtimeconfig.SplitCSV(runtimeconfig.EnvOrDefault("KAFKA_BROKERS", "localhost:9092")),
			KafkaGroupID:         "iot-device-worker",
			// FirstOffset: on a fresh consumer group (first deploy, recreated
			// group) the worker must process the backlog published while it was
			// down. LastOffset would silently drop those telemetry/command
			// events. Replay is safe because consumers are idempotent.
			KafkaStartOffset: kafka.FirstOffset,
			TelemetryTopic:   runtimeconfig.EnvOrDefault("KAFKA_TELEMETRY_TOPIC", "iot.telemetry"),
			CommandTopic:     runtimeconfig.EnvOrDefault("KAFKA_COMMAND_TOPIC", "iot.command"),
			DLQTopic:         runtimeconfig.EnvOrDefault("KAFKA_DLQ_TOPIC", "iot.dlq"),
			MQTTBrokerURL:    runtimeconfig.EnvOrDefault("EMQX_URL", "tcp://127.0.0.1:1883"),
			AckTopicFilter:   runtimeconfig.EnvOrDefault("EMQX_ACK_TOPIC_FILTER", contracts.SharedAckTopicFilter),
			MQTTClientID:     mqttClientID("EMQX_DEVICE_WORKER_CLIENT_ID", "iot-device-worker"),
			MQTTUsername:     os.Getenv("EMQX_USERNAME"),
			MQTTPassword:     os.Getenv("EMQX_PASSWORD"),
			TenantIDs:        res.workerTenants,
			AckTimeout:       store.CommandAckTimeout(),
			// The DLQ writer already uses RequireAll, so the topics must tolerate
			// it: min.insync.replicas has to match what the producers require.
			TopicConfig:    topicConfigFromEnv(),
			DLQTopicConfig: dlqTopicConfigFromEnv(),
		}, store, tdWriter, res.metrics)
	}

	complete = true
	return res, nil
}

func mqttClientID(key, fallback string) string {
	clientID := runtimeconfig.EnvOrDefault(key, fallback)
	if suffix := strings.TrimSpace(os.Getenv("EMQX_CLIENT_ID_SUFFIX")); suffix != "" {
		return clientID + "-" + suffix
	}
	return clientID
}

func buildTDengineWriter(metrics *instrument.Metrics) (*tdengine.Writer, func() error, error) {
	dsn := runtimeconfig.EnvOrDefault("TDENGINE_DSN", "root:taosdata@http(127.0.0.1:6041)/iot")
	timeout, err := runtimeconfig.Duration("TDENGINE_WRITE_TIMEOUT", 5*time.Second)
	if err != nil {
		return nil, nil, err
	}
	writer, err := tdengine.Open(tdengine.Config{
		DSN:          dsn,
		Database:     os.Getenv("TDENGINE_DATABASE"),
		Table:        os.Getenv("TDENGINE_TABLE"),
		WriteTimeout: timeout,
	}, metrics)
	if err != nil {
		return nil, nil, err
	}
	return writer, writer.Close, nil
}

func listenAddr() string {
	return runtimeconfig.ListenAddr("LISTEN_ADDR", "PORT", ":8080")
}
