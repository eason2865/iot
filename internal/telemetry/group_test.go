package telemetry

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestBatchSnapshotFailurePreservesPartialRead(t *testing.T) {
	now := time.Now().UTC()
	results := BatchSnapshotFailure([]Admission{
		{Record: Record{ReceivedAt: now, ActivationVersion: 3}},
		{Outcome: Denied, Err: ErrDeviceUnavailable},
		{Record: Record{Ts: now.UnixMilli(), DeviceID: "missing"}},
		{Record: Record{Ts: now.Add(time.Hour).UnixMilli()}},
	}, context.DeadlineExceeded)
	if got := results[0]; got.Outcome != 0 || got.Record.ReceivedAt != now || !got.Record.AppliesToLiveState(3) {
		t.Fatalf("lost original activation: %+v", got)
	}
	if got := results[1]; got.Outcome != Denied || got.Err != ErrDeviceUnavailable {
		t.Fatalf("lost denial: %+v", got)
	}
	if got := results[2]; got.Outcome != Retry || got.Err != context.DeadlineExceeded || got.Record.DeviceID != "missing" ||
		!got.Record.Backfill || got.Record.ReceivedAt.IsZero() || got.Record.ActivationVersion != 0 {
		t.Fatalf("missing snapshot permitted live retry: %+v", got)
	}
	if got := results[3]; got.Outcome != Invalid {
		t.Fatalf("invalid timestamp reached recovery: %+v", got)
	}
}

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

func TestGroupIngressBurstSealsIndependentBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Hold the first commit open. Later batches must form and map
		// their own results without splitting the burst or waiting for it.
		release := make(chan struct{})
		started := make(chan struct{}, 4*ingressBatchSize)
		group := GroupIngress(func(context.Context, Record) Admission {
			t.Error("unexpected individual admission")
			return Admission{}
		}, func(_ context.Context, records []Record) []Admission {
			if len(records) != ingressBatchSize {
				t.Errorf("batch size %d", len(records))
			}
			started <- struct{}{}
			<-release
			out := make([]Admission, len(records))
			for i, r := range records {
				out[i] = Admission{Record: r, Outcome: Stored}
			}
			return out
		})
		var wg sync.WaitGroup
		for i := range 4 * ingressBatchSize {
			wg.Go(func() {
				got := group(t.Context(), Record{Ts: int64(i)})
				if got.Outcome != Stored || got.Record.Ts != int64(i) {
					t.Errorf("request %d got %+v", i, got)
				}
			})
		}
		synctest.Wait()
		close(release)
		if len(started) != 4 {
			t.Errorf("started %d full batches before timeout", len(started))
		}
		wg.Wait()
	})
}
