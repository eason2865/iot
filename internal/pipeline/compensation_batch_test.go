package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/instrument"
	"iot/internal/telemetry"
)

type batchSink struct {
	telemetry.Sink
	writes, marks int
	recordingTelemetryMarker
	failAfter int
}

func (s *batchSink) WriteBatch(_ context.Context, rows []telemetry.Record) error {
	s.writes++
	if s.failAfter > 0 && s.writes >= s.failAfter {
		return errors.New("offline")
	}
	return nil
}
func (*batchSink) RejectionReason(error) string { return "" }
func (s *batchSink) MarkTelemetryTDengineWrittenContext(ctx context.Context, rs ...telemetry.Record) error {
	s.marks++
	return s.recordingTelemetryMarker.MarkTelemetryTDengineWrittenContext(ctx, rs...)
}

type rejectedBatch struct{ *batchSink }

func (*rejectedBatch) RejectionReason(error) string { return "invalid_field" }

func TestCompensationCountsSplitsSeparatelyFromRejectedRows(t *testing.T) {
	s := &rejectedBatch{&batchSink{recordingTelemetryMarker: recordingTelemetryMarker{}, failAfter: 1}}
	w := Worker{tdengine: s, metrics: instrument.NewMetrics()}
	rows := []telemetry.Record{{MsgID: "a"}, {MsgID: "b"}, {MsgID: "c"}}
	result := w.compensateBatch(t.Context(), rows, s)
	if result.rejected != 3 || s.writes != 5 ||
		!strings.Contains(scrapeMetrics(t, w.metrics), `iot_device_worker_total{kind="telemetry_compensate_batch",result="split"} 2`) {
		t.Fatalf("rejected=%d writes=%d", result.rejected, s.writes)
	}
}

func TestCompensationBatchesSmallRows(t *testing.T) {
	s := &batchSink{recordingTelemetryMarker: recordingTelemetryMarker{}}
	w := &Worker{tdengine: s}
	rows := make([]telemetry.Record, telemetry.MaxClaimSize)
	for i := range rows {
		rows[i].MsgID = strconv.Itoa(i)
	}
	if !w.compensateTelemetryRows(t.Context(), rows, s) || len(s.recordingTelemetryMarker) != len(rows) || s.writes != 1 || s.marks != 1 {
		t.Fatalf("rows=%d writes=%d confirmations=%d", len(s.recordingTelemetryMarker), s.writes, s.marks)
	}
}

type releaseLog struct {
	telemetryCompensationStore
	released []telemetry.Record
}

func (l *releaseLog) ReleaseUnattemptedTelemetry(_ context.Context, rows []telemetry.Record) error {
	l.released = rows
	return nil
}
func TestCompensationReleasesOnlyUntouchedTail(t *testing.T) {
	s := &batchSink{recordingTelemetryMarker: recordingTelemetryMarker{}, failAfter: 2}
	leases := &releaseLog{}
	w := &Worker{tdengine: s, compensation: leases}
	rows := make([]telemetry.Record, 3)
	for i := range rows {
		rows[i].MsgID = strconv.Itoa(i)
		rows[i].Payload = make([]byte, 600<<10)
	}
	if w.compensateTelemetryRows(t.Context(), rows, s) || len(leases.released) != 1 || leases.released[0].MsgID != "2" || s.marks != 1 || s.writes != 2 {
		t.Fatalf("writes=%d confirmed=%d released=%d", s.writes, s.marks, len(leases.released))
	}
}
func TestTelemetryCapacityLeavesControlHeadroom(t *testing.T) {
	for _, tc := range [][3]int{{6, 10, 6}, {16, 10, 7}, {6, 4, 1}, {6, 1, 1}, {2, 10, 2}} {
		if got := TelemetryConcurrency(tc[0], tc[1]); got != tc[2] {
			t.Fatal(tc, got)
		}
	}
}

type pendingReceipts struct {
	telemetryCompensationStore
	missing bool
}

func (p pendingReceipts) ReadPendingTelemetry(_ context.Context, rows []telemetry.Record) ([]telemetry.Record, error) {
	if p.missing {
		return nil, nil
	}
	return rows, nil
}

type commitCount struct {
	consumerReader
	n int
}

func (c *commitCount) CommitMessages(_ context.Context, m ...kafka.Message) error {
	c.n += len(m)
	return nil
}
func (*batchSink) SchemaPending() bool { return false }

func TestOutageDefersEntireDurableBatch(t *testing.T) {
	s := &batchSink{failAfter: 1}
	reader := new(commitCount)
	w := Worker{tdengine: s, compensation: pendingReceipts{}, telemetryReader: reader, metrics: instrument.NewMetrics()}
	batch := make([]kafka.Message, telemetryBatchSize)
	for i := range batch {
		r := telemetry.Record{TenantID: "t", DeviceID: "d", Type: "temp", Version: "v1", MsgID: strconv.Itoa(i), Ts: time.Now().UnixMilli(), ReceivedAt: time.Now(), Payload: []byte("{}")}
		batch[i].Value, _ = json.Marshal(r)
	}
	if err := w.handleTelemetry(t.Context(), batch); err != nil {
		t.Fatal(err)
	}
	if reader.n != len(batch) || s.writes != 1 || s.marks != 0 || !strings.Contains(scrapeMetrics(t, w.metrics), `iot_device_worker_total{kind="telemetry",result="deferred"} 16`) {
		t.Fatalf("committed=%d writes=%d marked=%d", reader.n, s.writes, s.marks)
	}
}

type startingSink struct {
	*batchSink
	pending bool
}

func (s *startingSink) SchemaPending() bool { return s.pending }

func TestColdSinkDefersOnlyVerifiedBatchesThenRecovers(t *testing.T) {
	s := &startingSink{batchSink: &batchSink{recordingTelemetryMarker: recordingTelemetryMarker{}}, pending: true}
	reader := new(commitCount)
	w := Worker{tdengine: s, compensation: pendingReceipts{}, telemetryReader: reader, metrics: instrument.NewMetrics()}
	var rows []telemetry.Record
	// Accumulate more than two full compensation pages while the sink is cold.
	const batches = 2*telemetry.MaxClaimSize/telemetryBatchSize + 1
	for i := range batches {
		var batch []kafka.Message
		for j := range telemetryBatchSize {
			r := telemetry.Record{TenantID: "t", DeviceID: "d", Type: "temp", Version: "v1", MsgID: strconv.Itoa(i*telemetryBatchSize + j), Ts: time.Now().UnixMilli(), ReceivedAt: time.Now(), Payload: []byte("{}")}
			value, _ := json.Marshal(r)
			batch = append(batch, kafka.Message{Value: value})
			rows = append(rows, r)
		}
		if i == 0 {
			w.compensation = pendingReceipts{missing: true}
			if got := w.writePendingBatch(t.Context(), batch); got != batchMiss {
				t.Fatalf("missing receipt classified as %s", got)
			}
			w.compensation = pendingReceipts{}
		}
		if err := w.handleTelemetry(t.Context(), batch); err != nil {
			t.Fatal(err)
		}
	}
	if reader.n != len(rows) || s.writes != 0 || s.marks != 0 {
		t.Fatalf("commits=%d writes=%d marks=%d", reader.n, s.writes, s.marks)
	}
	s.pending = false
	// A ready schema does not guarantee that the sink accepts writes.
	s.failAfter = 1
	for range 3 {
		if w.compensateTelemetryRows(t.Context(), rows[:telemetry.MaxClaimSize], s) || s.marks != 0 {
			t.Fatal("failed compensation advanced completion markers")
		}
	}
	s.failAfter = 0
	for start := 0; start < len(rows); start += telemetry.MaxClaimSize {
		page := rows[start:min(start+telemetry.MaxClaimSize, len(rows))]
		if !w.compensateTelemetryRows(t.Context(), page, s) {
			t.Fatalf("recovery failed at row %d", start)
		}
	}
	if len(s.recordingTelemetryMarker) != len(rows) || s.writes != 6 || s.marks != 3 {
		t.Fatalf("recovered=%d writes=%d marks=%d", len(s.recordingTelemetryMarker), s.writes, s.marks)
	}
}
