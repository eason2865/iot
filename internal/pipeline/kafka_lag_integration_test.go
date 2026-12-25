package pipeline

import (
	"context"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestConsumerLagTracksGroupCommit(t *testing.T) {
	brokers, topic := regressionKafkaTopic(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client := &kafka.Client{Addr: kafka.TCP(brokers...)}
	writer := &kafka.Writer{Addr: client.Addr, Topic: topic, RequiredAcks: kafka.RequireAll, BatchSize: 2}
	defer writer.Close()
	if err := writer.WriteMessages(ctx, kafka.Message{Value: []byte("one")}, kafka.Message{Value: []byte("two")}); err != nil {
		t.Fatal(err)
	}
	cfg := kafka.ReaderConfig{Brokers: brokers, GroupID: topic, Topic: topic, StartOffset: kafka.FirstOffset}
	reader := kafka.NewReader(cfg)
	defer reader.Close()
	msg, err := reader.FetchMessage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	check := func(n int64) {
		t.Helper()
		lag, reachable, err := probeConsumerLag(ctx, client, cfg)
		if !reachable || err != nil || lag != n {
			t.Fatalf("lag=%d want=%d err=%v", lag, n, err)
		}
	}
	check(2)
	if err := reader.CommitMessages(ctx, msg); err != nil {
		t.Fatal(err)
	}
	check(1)
}

func consumerLag(ctx context.Context, client *kafka.Client, cfg kafka.ReaderConfig) (int64, error) {
	n, _, err := probeConsumerLag(ctx, client, cfg)
	return n, err
}
