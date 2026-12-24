package bootstrap

import (
	"iot/internal/pipeline"
	"iot/internal/runtimeconfig"
)

func KafkaPublisherConfig() pipeline.KafkaPublisherConfig {
	brokers := runtimeconfig.SplitCSV(runtimeconfig.EnvOrDefault("KAFKA_BROKERS", "localhost:9092"))
	return pipeline.KafkaPublisherConfig{
		Brokers:        brokers,
		TelemetryTopic: runtimeconfig.EnvOrDefault("KAFKA_TELEMETRY_TOPIC", "iot.telemetry"),
		CommandTopic:   runtimeconfig.EnvOrDefault("KAFKA_COMMAND_TOPIC", "iot.command"),
		TopicConfig:    topicConfigFromEnv(),
	}
}

func topicConfigFromEnv() pipeline.KafkaTopicConfig {
	return pipeline.KafkaTopicConfig{
		ReplicationFactor: runtimeconfig.KafkaTopicReplicationFactor(),
		MinInsyncReplicas: runtimeconfig.KafkaTopicMinInsyncReplicas(),
		NumPartitions:     runtimeconfig.KafkaTopicPartitions(),
	}
}

// dlqTopicConfigFromEnv is topicConfigFromEnv plus the dead-letter retention
// policy, so bounding the DLQ does not truncate the telemetry topics.
func dlqTopicConfigFromEnv() pipeline.KafkaTopicConfig {
	cfg := topicConfigFromEnv()
	cfg.RetentionMs = runtimeconfig.KafkaDLQRetentionMs()
	return cfg
}
