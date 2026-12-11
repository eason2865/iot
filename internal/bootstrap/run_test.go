package bootstrap

import (
	"testing"

	"iot/internal/platform"
)

func TestMQTTClientIDUsesPodSuffixWhenPresent(t *testing.T) {
	t.Setenv("EMQX_TELEMETRY_INGESTOR_CLIENT_ID", "ingestor")
	t.Setenv("EMQX_CLIENT_ID_SUFFIX", "telemetry-ingestor-abc123")

	if got, want := mqttClientID("EMQX_TELEMETRY_INGESTOR_CLIENT_ID", "fallback"), "ingestor-telemetry-ingestor-abc123"; got != want {
		t.Fatalf("mqttClientID() = %q, want %q", got, want)
	}
}

func TestMQTTClientIDKeepsBaseIDWithoutSuffix(t *testing.T) {
	t.Setenv("EMQX_CLIENT_ID_SUFFIX", "")

	if got, want := mqttClientID("EMQX_DEVICE_WORKER_CLIENT_ID", "iot-device-worker"), "iot-device-worker"; got != want {
		t.Fatalf("mqttClientID() = %q, want %q", got, want)
	}
}

func TestPublisherInitializationFailurePropagates(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:1")
	t.Setenv("KAFKA_TOPIC_REPLICATION_FACTOR", "1")
	t.Setenv("KAFKA_TOPIC_MIN_INSYNC_REPLICAS", "2")
	p, err := platform.NewPendingKafkaPublisher(KafkaPublisherConfig(), nil)
	if err == nil || p != nil {
		t.Fatalf("startup ignored invalid durability config: %v", err)
	}
}

func TestTopicConfigHonorsPartitionCount(t *testing.T) {
	t.Setenv("KAFKA_TOPIC_PARTITIONS", "6")
	if got := topicConfigFromEnv().NumPartitions; got != 6 {
		t.Fatalf("topic partitions = %d, want 6", got)
	}
}
