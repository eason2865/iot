package telemetry

import (
	"context"
	"sync"
	"time"
)

type AdmitOne func(context.Context, Record) Admission

const ingressBatchSize = 16

type ingressBatch struct {
	records []Record
	results []Admission
	full    chan struct{}
	done    chan struct{}
}

// BatchSnapshotFailure protects records whose first activation read failed.
// A partial read can also contain confirmed denials or stamped records that
// can safely fall back to individual admission with their original activation.
func BatchSnapshotFailure(results []Admission, cause error) []Admission {
	for i, result := range results {
		if result.Outcome == 0 && result.Record.ReceivedAt.IsZero() {
			results[i] = HistoryOnly(result.Record, cause)
		}
	}
	return results
}

// GroupIngress shares one commit across small, fresh MQTT samples. Only one
// batch collects at a time, even if a burst arrives before its first caller
// starts waiting. Sealed batches can commit in parallel within the bridge limit.
func GroupIngress(single AdmitOne, batch func(context.Context, []Record) []Admission) AdmitOne {
	var mu sync.Mutex
	var collecting *ingressBatch
	return func(ctx context.Context, rec Record) Admission {
		if !rec.ReceivedAt.IsZero() || rec.Backfill || len(rec.Payload) > 64<<10 || ctx.Err() != nil {
			return single(ctx, rec)
		}
		mu.Lock()
		if collecting == nil {
			collecting = &ingressBatch{full: make(chan struct{}), done: make(chan struct{})}
		}
		group := collecting
		index := len(group.records)
		group.records = append(group.records, rec)
		if len(group.records) == ingressBatchSize {
			collecting = nil
			close(group.full)
		}
		mu.Unlock()

		if index == 0 {
			timer := time.NewTimer(15 * time.Millisecond)
			select {
			case <-group.full:
			case <-ctx.Done():
			case <-timer.C:
			}
			timer.Stop()
			mu.Lock()
			if collecting == group {
				collecting = nil
			}
			mu.Unlock()
			if len(group.records) == 1 {
				return single(ctx, rec)
			}
			group.results = batch(ctx, group.records)
			close(group.done)
		} else {
			// A caller cannot retry while its group's commit is still in flight.
			<-group.done
		}
		result := group.results[index]
		if result.Outcome == 0 {
			return single(ctx, result.Record)
		}
		return result
	}
}
