package main

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestUnavailableBrokerIsNotEmpty(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	// An endpoint that accepts TCP but never returns Kafka metadata.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	opts := options{
		brokers: []string{listener.Addr().String()}, topic: "iot.dlq",
		stage: "command.ack", dryRun: true, idle: 100 * time.Millisecond, limit: 1,
	}
	if err := replay(ctx, opts); err == nil {
		t.Fatal("unresponsive broker reported as empty")
	}
}

func TestSkippedOffsetsAreBatchedPerPartition(t *testing.T) {
	var commits []map[int]int64
	s := replaySource{topic: "dlq", write: func(offsets map[string]map[int]int64) error {
		commits = append(commits, offsets["dlq"])
		return nil
	}}
	for i := range 259 {
		if err := s.skip(kafka.Message{Partition: i % 2, Offset: int64(i / 2)}); err != nil {
			t.Fatal(err)
		}
	}
	if len(commits) != 1 || commits[0][0] != 128 || commits[0][1] != 128 {
		t.Fatal(commits)
	}
	// The next record on partition 1 failed: it is never acknowledged.
	if err := s.flush(); err != nil || len(commits) != 2 || commits[1][0] != 130 || commits[1][1] != 129 {
		t.Fatal(commits, err)
	}
}
