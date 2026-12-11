package bootstrap

import (
	"iot/internal/platform"
	"iot/internal/runtimeconfig"
)

// OpenPublisher returns a nil publisher and closer when broker discovery is disabled.
func OpenPublisher(metrics *platform.Metrics) (platform.MessagePublisher, func() error, error) {
	publisher, err := platform.NewKafkaPublisher(KafkaPublisherConfig(), metrics)
	if err != nil {
		return nil, nil, err
	}
	if publisher == nil {
		return nil, nil, nil
	}
	return publisher, publisher.Close, nil
}

func KafkaPublisherConfig() platform.KafkaPublisherConfig {
	brokers := runtimeconfig.SplitCSV(runtimeconfig.EnvOrDefault("KAFKA_BROKERS", "localhost:9092"))
	return platform.KafkaPublisherConfig{
		Brokers:        brokers,
		TelemetryTopic: runtimeconfig.EnvOrDefault("KAFKA_TELEMETRY_TOPIC", "iot.telemetry"),
		CommandTopic:   runtimeconfig.EnvOrDefault("KAFKA_COMMAND_TOPIC", "iot.command"),
		TopicConfig:    topicConfigFromEnv(),
	}
}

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
