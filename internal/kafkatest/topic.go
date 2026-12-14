// Package kafkatest provides shared integration test fixtures.
package kafkatest

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

// WaitForTopic waits for leaders and in-sync replicas after CreateTopics.
// A successful create can precede metadata propagation to the broker.
func WaitForTopic(ctx context.Context, client *kafka.Client, topic string) error {
	var last error
	for {
		metadata, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{topic}})
		if err == nil {
			err = fmt.Errorf("topic %s metadata is not ready", topic)
			for _, item := range metadata.Topics {
				if item.Name != topic {
					continue
				}
				if item.Error != nil {
					err = item.Error
					break
				}
				ready := len(item.Partitions) > 0
				for _, partition := range item.Partitions {
					ready = ready && partition.Error == nil && partition.Leader.Host != "" && len(partition.Replicas) > 0 && len(partition.Isr) > 0
				}
				if ready {
					return nil
				}
			}
		}
		last = err
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for %s metadata (%v): %w", topic, last, ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
}
