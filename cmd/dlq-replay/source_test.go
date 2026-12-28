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

func TestExpiredReplayOffsetsRequireExplicitAcceptance(t *testing.T) {
	parts := []kafka.PartitionAssignment{{ID: 0, Offset: 1}}
	first := map[int]int64{0: 3}
	o := options{topic: "dlq", limit: 1}
	if _, err := planPartitions(o, parts, first); err == nil {
		t.Fatal("retention loss ignored")
	}
	o.resumeEarliest = true
	for _, dry := range []bool{true, false} {
		o.dryRun = dry
		s, err := planPartitions(o, parts, first)
		if err != nil || s.partitions[0].Offset != 3 || dry && len(s.pending) > 0 || !dry && s.pending[0] != 3 {
			t.Fatalf("source=%+v err=%v", s, err)
		}
	}
}

func TestReplayBoundedRotationAndCommitFailure(t *testing.T) {
	var parts []kafka.PartitionAssignment
	for i := range 3 {
		parts = append(parts, kafka.PartitionAssignment{ID: i, Offset: 0})
	}
	s, err := planPartitions(options{topic: "dlq", limit: 100}, parts, map[int]int64{0: 0, 1: 0, 2: 0})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	for range 48 {
		seen[s.partitions[0].ID] = true
		s.advance()
	}
	if len(seen) != 3 {
		t.Fatal(seen)
	}
	s.write = func(map[string]map[int]int64) error { return kafka.RebalanceInProgress }
	if s.commit(kafka.Message{Partition: 2, Offset: 4}) == nil || s.pending[2] != 5 {
		t.Fatal("failed offset commit lost")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.next(ctx); err != context.Canceled {
		t.Fatalf("consumption continued after revocation: %v", err)
	}
}
