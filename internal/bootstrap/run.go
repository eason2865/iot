package bootstrap

import (
	"context"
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
	"iot/internal/platform"
	"iot/internal/runtimeconfig"
)

type runtimeResources struct {
	store         *platform.PostgresStore
	worker        *platform.Worker
	bridge        *platform.MQTTBridge
	metrics       *platform.Metrics
	fleetWebhook  *platform.FleetWebhook
	workerTenants []string
	closers       []func() error
}

func Run(serviceName string) error {
	platform.ConfigureStdLogger(serviceName)
	platform.StartTracing(serviceName)
	defer platform.StopTracing()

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

	defer func() {
		cancel()
		done := make(chan struct{})
		go func() { background.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
		}
	}()
	shutdownCh := make(chan os.Signal, 1)
	signal.Notify(shutdownCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(shutdownCh)

	select {
	case sig := <-shutdownCh:
		cancel()
		ctxShutdown, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelShutdown()
		if err := srv.Shutdown(ctxShutdown); err != nil {
			return fmt.Errorf("shutdown after %s: %w", sig, err)
		}
		return nil
	case err := <-errCh:
		cancel()
		if err == nil || errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func newRuntimeApp(serviceName string, resources *runtimeResources) *platform.App {
	var pingStore func(context.Context) error
	if resources.store != nil {
		pingStore = resources.store.PingContext
	}
	return platform.New(platform.Config{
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

func buildRuntime(serviceName string) (*runtimeResources, error) {
	ttl := 5 * time.Minute
	res := &runtimeResources{
		metrics: platform.NewMetrics(),
	}

	complete := false
	defer func() {
		if !complete {
			for i := len(res.closers) - 1; i >= 0; i-- {
				_ = res.closers[i]()
			}
		}
	}()
	store, closer, err := buildStore(ttl)
	if err != nil {
		return nil, err
	}
	res.store = store
	if closer != nil {
		res.closers = append(res.closers, closer)
	}

	switch serviceName {
	case "telemetry-ingestor":
		publisher, closer, err := buildPublisher(res.metrics)
		if err != nil {
			return nil, err
		}
		if closer != nil {
			res.closers = append(res.closers, closer)
		}

		bridge := platform.NewMQTTBridge(platform.MQTTBridgeConfig{
			Inbox:        store,
			BrokerURL:    runtimeconfig.EnvOrDefault("EMQX_URL", "tcp://127.0.0.1:1883"),
			ClientID:     mqttClientID("EMQX_TELEMETRY_INGESTOR_CLIENT_ID", "iot-telemetry-ingestor"),
			Username:     os.Getenv("EMQX_USERNAME"),
			Password:     os.Getenv("EMQX_PASSWORD"),
			TopicFilter:  runtimeconfig.EnvOrDefault("EMQX_TOPIC_FILTER", contracts.SharedTelemetryTopicFilter),
			KafkaBrokers: runtimeconfig.SplitCSV(runtimeconfig.EnvOrDefault("KAFKA_BROKERS", "localhost:9092")),
			DLQTopic:     runtimeconfig.EnvOrDefault("KAFKA_DLQ_TOPIC", "iot.dlq"),
			// The bridge only ever writes the DLQ, so its retention policy is the
			// one that applies here.
			DLQTopicConfig: dlqTopicConfigFromEnv(),
		}, publisher, res.metrics)
		res.bridge = bridge
	case "device-worker":
		webhook, err := platform.NewFleetWebhook(os.Getenv("FLEET_WEBHOOK_TENANT"), os.Getenv("FLEET_WEBHOOK_URL"), os.Getenv("FLEET_WEBHOOK_SECRET"))
		if err != nil {
			return nil, err
		}
		res.workerTenants = runtimeconfig.SplitCSV(os.Getenv("DEVICE_WORKER_TENANT_IDS"))
		for _, tenant := range res.workerTenants {
			if !contracts.IsValidTenantID(tenant) {
				return nil, fmt.Errorf("invalid DEVICE_WORKER_TENANT_IDS")
			}
		}
		if webhook != nil {
			if len(res.workerTenants) > 0 && !slices.Contains(res.workerTenants, os.Getenv("FLEET_WEBHOOK_TENANT")) {
				return nil, fmt.Errorf("FLEET_WEBHOOK_TENANT is outside DEVICE_WORKER_TENANT_IDS")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err = store.RegisterFleetWebhook(ctx, webhook)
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
		res.worker = platform.NewWorker(platform.WorkerConfig{
			ShadowStore:  store,
			KafkaBrokers: runtimeconfig.SplitCSV(runtimeconfig.EnvOrDefault("KAFKA_BROKERS", "localhost:9092")),
			KafkaGroupID: "iot-device-worker",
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
			AckTimeout:       runtimeconfig.Duration("COMMAND_ACK_TIMEOUT", 5*time.Minute),
			// The DLQ writer already uses RequireAll, so the topics must tolerate
			// it: min.insync.replicas has to match what the producers require.
			TopicConfig:    topicConfigFromEnv(),
			DLQTopicConfig: dlqTopicConfigFromEnv(),
		}, store, tdWriter, res.metrics)
	}

	complete = true
	return res, nil
}

// topicConfigFromEnv carries the topic durability settings every service shares.
// They only apply when this service creates a missing topic; an existing topic
// keeps its configuration, so raising these on a live cluster is an operational
// change.
func topicConfigFromEnv() platform.KafkaTopicConfig {
	return platform.KafkaTopicConfig{
		ReplicationFactor: runtimeconfig.KafkaTopicReplicationFactor(),
		MinInsyncReplicas: runtimeconfig.KafkaTopicMinInsyncReplicas(),
		NumPartitions:     runtimeconfig.KafkaTopicPartitions(),
	}
}

// dlqTopicConfigFromEnv is topicConfigFromEnv plus the dead-letter retention
// policy, so bounding the DLQ does not truncate the telemetry topics.
func dlqTopicConfigFromEnv() platform.KafkaTopicConfig {
	cfg := topicConfigFromEnv()
	cfg.RetentionMs = runtimeconfig.KafkaDLQRetentionMs()
	return cfg
}

func mqttClientID(key, fallback string) string {
	clientID := runtimeconfig.EnvOrDefault(key, fallback)
	if suffix := strings.TrimSpace(os.Getenv("EMQX_CLIENT_ID_SUFFIX")); suffix != "" {
		return clientID + "-" + suffix
	}
	return clientID
}

func buildStore(ttl time.Duration) (*platform.PostgresStore, func() error, error) {
	dsn := runtimeconfig.EnvOrDefault("POSTGRES_DSN", "postgres://iot:iot123@localhost:5432/iot?sslmode=disable")
	autoMigrate, err := strconv.ParseBool(runtimeconfig.EnvOrDefault("POSTGRES_AUTO_MIGRATE", "true"))
	if err != nil {
		return nil, nil, fmt.Errorf("POSTGRES_AUTO_MIGRATE must be true or false")
	}
	store, err := platform.OpenPostgresStore(dsn, ttl, autoMigrate)
	if err != nil {
		return nil, nil, err
	}
	return store, store.Close, nil
}

func buildPublisher(metrics *platform.Metrics) (platform.MessagePublisher, func() error, error) {
	brokers := runtimeconfig.SplitCSV(runtimeconfig.EnvOrDefault("KAFKA_BROKERS", "localhost:9092"))
	publisher, err := platform.NewKafkaPublisher(platform.KafkaPublisherConfig{
		Brokers:        brokers,
		TelemetryTopic: runtimeconfig.EnvOrDefault("KAFKA_TELEMETRY_TOPIC", "iot.telemetry"),
		CommandTopic:   runtimeconfig.EnvOrDefault("KAFKA_COMMAND_TOPIC", "iot.command"),
		TopicConfig:    topicConfigFromEnv(),
	}, metrics)
	if err != nil {
		return nil, nil, err
	}
	if publisher == nil {
		return nil, nil, nil
	}
	return publisher, publisher.Close, nil
}

func buildTDengineWriter(metrics *platform.Metrics) (*platform.TDengineWriter, func() error, error) {
	dsn := runtimeconfig.EnvOrDefault("TDENGINE_DSN", "root:taosdata@http(127.0.0.1:6041)/iot")
	writer, err := platform.NewTDengineWriter(platform.TDengineConfig{
		DSN:          dsn,
		Database:     runtimeconfig.EnvOrDefault("TDENGINE_DATABASE", "iot"),
		Table:        runtimeconfig.EnvOrDefault("TDENGINE_TABLE", "telemetry_v2"),
		WriteTimeout: runtimeconfig.Duration("TDENGINE_WRITE_TIMEOUT", 5*time.Second),
	}, metrics)
	if err != nil {
		return nil, nil, err
	}
	return writer, writer.Close, nil
}

func listenAddr() string {
	return runtimeconfig.ListenAddr("LISTEN_ADDR", "PORT", ":8080")
}
