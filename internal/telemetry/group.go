package telemetry

import (
	"context"
	"time"
)

type AdmitOne func(context.Context, Record) Admission

// GroupIngress shares one commit across small, fresh MQTT samples. The bridge
// bounds the number of callers. No detached queue can outlive their shutdown.
// A declined batch returns the original snapshot to each caller for individual
// admission, so one busy device cannot serialize retries for the others.
func GroupIngress(single AdmitOne, batch func(context.Context, []Record) []Admission) AdmitOne {
	type request struct {
		record Record
		done   chan Admission
	}
	join := make(chan request)
	return func(ctx context.Context, rec Record) Admission {
		if !rec.ReceivedAt.IsZero() || rec.Backfill || len(rec.Payload) > 64<<10 {
			return single(ctx, rec)
		}
		req := request{rec, make(chan Admission, 1)}
		var result Admission
		select {
		case join <- req:
			result = <-req.done
		default:
			requests := []request{req}
			records := []Record{rec}
			timer := time.NewTimer(15 * time.Millisecond)
		collect:
			for len(records) < 16 {
				select {
				case next := <-join:
					requests = append(requests, next)
					records = append(records, next.record)
				case <-ctx.Done():
					break collect
				case <-timer.C:
					break collect
				}
			}
			timer.Stop()
			if len(records) == 1 {
				return single(ctx, rec)
			}
			results := batch(ctx, records)
			for i, r := range requests {
				r.done <- results[i]
			}
			result = <-req.done
		}
		if result.Outcome == 0 {
			return single(ctx, result.Record)
		}
		return result
	}
}
