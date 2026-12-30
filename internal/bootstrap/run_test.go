package bootstrap

import (
	"os"
	"slices"
	"strings"
	"testing"

	"iot/internal/pipeline"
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
	p, err := pipeline.NewPendingKafkaPublisher(KafkaPublisherConfig(), nil)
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

func TestWorkerTenantScopeConfiguration(t *testing.T) {
	const key = "DEVICE_WORKER_TENANT_IDS"
	t.Setenv(key, "")
	if err := os.Unsetenv(key); err != nil {
		t.Fatal(err)
	}
	if ids, err := workerTenantsFromEnv(); err != nil || ids != nil {
		t.Fatalf("unset: %v, %v", ids, err)
	}
	for _, raw := range []string{"", " ", ",", "west,plant", "null", "[]", `"t"`, `[null]`, `["t",1]`, `[""]`, `[" t"]`, `["a/b"]`, `["\ud800"]`, `["a"] []`} {
		t.Setenv(key, raw)
		if _, err := buildRuntime("device-worker"); err == nil || !strings.Contains(err.Error(), key) {
			t.Fatalf("invalid %q did not fail before opening storage: %v", raw, err)
		}
	}
	t.Setenv(key, `["west,plant",",","north"]`)
	if ids, err := workerTenantsFromEnv(); err != nil || !slices.Equal(ids, []string{"west,plant", ",", "north"}) {
		t.Fatalf("tenant IDs=%v err=%v", ids, err)
	}
}
