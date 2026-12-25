package pipeline

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestConsumerLagTracksGroupCommit(t *testing.T) {
	brokers, topic := regressionPartitionedKafkaTopic(t, 2)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client := &kafka.Client{Addr: kafka.TCP(brokers...)}
	writer := &kafka.Writer{Addr: client.Addr, Topic: topic, RequiredAcks: kafka.RequireAll, BatchSize: 2, Balancer: &kafka.RoundRobin{}}
	defer writer.Close()
	if err := writer.WriteMessages(ctx,
		kafka.Message{Value: []byte("one")}, kafka.Message{Value: []byte("two")},
		kafka.Message{Value: []byte("three")}, kafka.Message{Value: []byte("four")},
	); err != nil {
		t.Fatal(err)
	}
	cfg := kafka.ReaderConfig{Brokers: brokers, GroupID: topic, Topic: topic, StartOffset: kafka.FirstOffset}
	reader := kafka.NewReader(cfg)
	defer reader.Close()
	msg, err := reader.FetchMessage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	check := func(n, offset int64) {
		t.Helper()
		lag, reachable, err := probeConsumerLag(ctx, client, cfg)
		// A commit on one partition cannot advance the other partition.
		want := map[int]int64{msg.Partition: offset, 1 - msg.Partition: -1}
		if !reachable || err != nil || lag.total != n || !maps.Equal(lag.pending, want) {
			t.Fatalf("lag=%+v want=%d pending=%v err=%v", lag, n, want, err)
		}
	}
	check(4, -1)
	if err := reader.CommitMessages(ctx, msg); err != nil {
		t.Fatal(err)
	}
	check(3, msg.Offset+1)
}

func consumerLag(ctx context.Context, client *kafka.Client, cfg kafka.ReaderConfig) (int64, error) {
	n, _, err := probeConsumerLag(ctx, client, cfg)
	return n.total, err
}
