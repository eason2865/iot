// Command kafkaprobe checks the single combined broker/controller used by
// the capacity test without starting another JVM inside the broker cgroup.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := kafka.Client{Addr: kafka.TCP("kafka:9092")}
	metadata, err := client.Metadata(ctx, &kafka.MetadataRequest{})
	if err != nil {
		log.Fatal(err)
	}
	if err := checkMetadata(metadata); err != nil {
		log.Fatal(err)
	}
}

func checkMetadata(m *kafka.MetadataResponse) error {
	if len(m.Brokers) == 0 || m.Controller.Host == "" {
		return fmt.Errorf("missing Kafka broker or controller")
	}
	for _, topic := range m.Topics {
		if topic.Error != nil {
			return fmt.Errorf("topic %s: %w", topic.Name, topic.Error)
		}
		for _, p := range topic.Partitions {
			if p.Error != nil || p.Leader.Host == "" {
				return fmt.Errorf("partition %s/%d unavailable: %v", topic.Name, p.ID, p.Error)
			}
		}
	}
	return nil
}
