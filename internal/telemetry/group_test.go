package telemetry

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestGroupIngress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		stamp := time.Now()
		single := func(_ context.Context, r Record) Admission { return Admission{Outcome: Duplicate, Record: r} }
		group := GroupIngress(single, func(_ context.Context, records []Record) []Admission {
			if len(records) != 2 {
				t.Errorf("batch size %d", len(records))
			}
			records[0].ReceivedAt = stamp
			return []Admission{{Record: records[0]}, {Record: records[1], Outcome: Stored}}
		})
		first := make(chan Admission, 1)
		go func() { first <- group(ctx, Record{DeviceID: "a"}) }()
		synctest.Wait()
		if r := group(ctx, Record{DeviceID: "b"}); r.Record.DeviceID != "b" || r.Outcome != Stored {
			t.Fatal(r)
		}
		if r := <-first; r.Outcome != Duplicate || r.Record.DeviceID != "a" || r.Record.ReceivedAt != stamp {
			t.Fatal(r)
		}
		start := time.Now()
		for _, rec := range []Record{{Backfill: true}, {ReceivedAt: stamp}, {Payload: make([]byte, 65537)}} {
			if r := group(ctx, rec); r.Outcome != Duplicate || time.Now() != start {
				t.Fatalf("not bypassed: %v", r.Outcome)
			}
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		group(cancelled, Record{})
		if time.Now() != start {
			t.Fatal("waited for batch after cancellation")
		}
	})
}
