package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
	"iot/internal/pipeline"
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

func TestReviewedOffsetsAndBufferedTurns(t *testing.T) {
	parts := []kafka.PartitionAssignment{{ID: 1, Offset: 2}, {ID: 0, Offset: 2}}
	o := options{topic: "dlq", stage: contracts.StageCommandDecode, limit: 1, scanLimit: 10000, dryRun: true, resumeEarliest: true}
	committed := false
	makeSource := func(first map[int]int64, id string) (*replaySource, *int) {
		s, err := planPartitions(o, parts, first)
		if err != nil {
			t.Fatal(err)
		}
		s.write = func(map[string]map[int]int64) error { committed = true; return nil }
		count := 0
		s.fetch = func(ctx context.Context, r *kafka.FetchRequest) (*kafka.FetchResponse, error) {
			count++
			var records []kafka.Record
			for i := r.Offset; i < 80; i++ {
				value := []byte(`{"stage":"other"}`)
				if i == 79 {
					raw := []byte(`{"id":"` + id + `","tenantId":"tenant","deviceId":"meter","dispatchAttempts":1}`)
					value, _ = json.Marshal(pipeline.DeadLetter{Stage: o.stage, SourceTopic: "iot.command", ValueBase64: base64.StdEncoding.EncodeToString(raw)})
				}
				records = append(records, kafka.Record{Offset: i, Value: kafka.NewBytes(value)})
			}
			return &kafka.FetchResponse{HighWatermark: 80, Records: kafka.NewRecordReader(records...)}, nil
		}
		return s, &count
	}
	first := map[int]int64{0: 3, 1: 2}
	s, reads := makeSource(first, "cmd-1")
	b, err := preview(t.Context(), o, s)
	if err != nil || len(b.actions) != 1 || *reads != 2 || b.scanned < 150 {
		t.Fatalf("batch=%+v reads=%d err=%v", b, *reads, err)
	}
	o.dryRun = false
	o.confirm = b.token
	parts[0], parts[1] = parts[1], parts[0]
	s, _ = makeSource(first, "cmd-1")
	if other, err := preview(t.Context(), o, s); err != nil || other.token != b.token {
		t.Fatalf("changed plan: %v", err)
	}
	for _, tc := range []struct {
		first map[int]int64
		id    string
	}{
		{map[int]int64{0: 4, 1: 2}, "cmd-1"}, {map[int]int64{0: 3, 1: 3}, "cmd-1"}, {first, "cmd-2"},
	} {
		s, _ = makeSource(tc.first, tc.id)
		if err := consume(t.Context(), o, s); err == nil || err.Error() != "DLQ plan changed or confirmation invalid; preview again" || committed {
			t.Fatalf("unsafe execution: %v", err)
		}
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

func TestReplayFreezesTailAndBoundsSkippedRows(t *testing.T) {
	o := options{topic: "dlq", stage: contracts.StageCommandDecode, limit: 20, scanLimit: 3, dryRun: true}
	value, _ := json.Marshal(pipeline.DeadLetter{Stage: o.stage, SourceTopic: "iot.command", ValueBase64: base64.StdEncoding.EncodeToString([]byte(`{"id":"cmd-1","dispatchAttempts":1,"tenantId":"t","deviceId":"meter"}`))})
	other := []byte(`{"stage":"command.ack"}`)
	rows := [][]byte{value}
	source := func() *replaySource {
		s, err := planPartitions(o, []kafka.PartitionAssignment{{ID: 0, Offset: 0}}, map[int]int64{0: 0})
		if err != nil {
			t.Fatal(err)
		}
		s.fetch = func(_ context.Context, r *kafka.FetchRequest) (*kafka.FetchResponse, error) {
			var records []kafka.Record
			for i := r.Offset; i < int64(len(rows)); i++ {
				records = append(records, kafka.Record{Offset: i, Value: kafka.NewBytes(rows[i])})
			}
			return &kafka.FetchResponse{HighWatermark: int64(len(rows)), Records: kafka.NewRecordReader(records...)}, nil
		}
		return s
	}
	b, err := preview(t.Context(), o, source())
	if err != nil || len(b.actions) != 1 || b.actions[0].plan.identity() != `tenantId="t" deviceId="meter" commandId="cmd-1"` {
		t.Fatal(b, err)
	}
	rows = append(rows, other, value)
	o.dryRun, o.confirm = false, b.token
	got, err := preview(t.Context(), o, source())
	if err != nil || got.token != b.token || got.scanned != 1 {
		t.Fatal(got, err)
	}
	o.dryRun, o.confirm = true, ""
	rows = [][]byte{other, other, other, value}
	b, err = preview(t.Context(), o, source())
	if err != nil || b.skipped != 3 || len(b.actions) != 0 {
		t.Fatal(b, err)
	}
	o.dryRun, o.confirm = false, b.token
	var committed int64
	s := source()
	s.write = func(m map[string]map[int]int64) error { committed = m[o.topic][0]; return nil }
	if err := consume(t.Context(), o, s); err != nil || committed != 3 {
		t.Fatal(committed, err)
	}
}
