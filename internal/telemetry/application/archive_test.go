package application

import (
	"context"
	"errors"
	"io"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"iot/internal/telemetry/archive"
)

type testLease struct {
	tenant               string
	readErr, commitErr   error
	commits, deferrals   int
	readTime, commitTime time.Duration
}

func (l *testLease) Read(context.Context, int) (Page, error) {
	time.Sleep(l.readTime)
	return Page{Tenant: l.tenant, First: time.Unix(1, 0), Lines: [][]byte{[]byte("{}")}, Commit: func(context.Context, archive.Object) error {
		l.commits++
		time.Sleep(l.commitTime)
		return l.commitErr
	}}, l.readErr
}
func (l *testLease) DeferTenant(ctx context.Context, tenant string, cause error) error {
	if ctx.Err() != nil || tenant != l.tenant {
		return errors.New("wrong cleanup scope")
	}
	l.deferrals++
	return &archive.Deferred{Tenant: tenant, Cause: cause}
}

type testUpload struct {
	delay  time.Duration
	cancel context.CancelFunc
	err    error
}

func (s testUpload) Archive(ctx context.Context, _ string, _ io.ReadSeeker, _ string, _ int64) error {
	time.Sleep(s.delay)
	if s.cancel != nil {
		s.cancel()
	}
	return s.err
}

func TestArchiveFailureDisposition(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		readErr, uploadErr, commitErr error
		cancel, deferred              bool
	}{
		{name: "tenant data", readErr: archive.ErrTenantData, deferred: true},
		{name: "database", readErr: errors.New("lost connection")},
		{name: "out of disk", uploadErr: syscall.ENOSPC},
		{name: "object store", uploadErr: errors.New("service unavailable")},
		{name: "deadline", uploadErr: context.DeadlineExceeded},
		{name: "stopped", cancel: true, uploadErr: archive.ErrTenantData},
		{name: "stopped after upload", cancel: true},
		{name: "transaction", commitErr: errors.New("lost commit")},
		{name: "tenant rejection", uploadErr: archive.ErrTenantData, deferred: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			sink := testUpload{err: tc.uploadErr}
			if tc.cancel {
				sink.cancel = cancel
			}
			lease := &testLease{tenant: "a", readErr: tc.readErr, commitErr: tc.commitErr}
			n, err := ArchiveBatch(ctx, sink, 30, lease)
			if tc.cancel && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			var delayed *archive.Deferred
			if n.Samples != 0 || err == nil || errors.As(err, &delayed) != tc.deferred || (lease.commits == 1) != (tc.commitErr != nil) || (lease.deferrals == 1) != tc.deferred {
				t.Fatalf("n=%v err=%v lease=%+v", n, err, lease)
			}
		})
	}
}

func TestArchiveMaintenanceStopsAtFirstSystemError(t *testing.T) {
	for _, tc := range []struct {
		fail, want string
		pending    int
	}{
		{"pending", "p", 0}, {"refresh", "pr", 0}, {"expire", "pre", 0}, {"", "pre", 1}, {"", "pre", 0},
	} {
		var steps string
		step := func(name string) error {
			steps += name[:1]
			if tc.fail == name {
				return errors.New(name)
			}
			return nil
		}
		err := Ship(t.Context(), Limits{Batches: 1}, func(context.Context) (Batch, error) { return Batch{}, nil }, Maintenance{
			Pending: func(context.Context) (int, error) { return tc.pending, step("pending") },
			Refresh: func(context.Context) error { return step("refresh") },
			Expire:  func(context.Context) error { return step("expire") },
		}, t.Logf)
		if steps != tc.want || (err != nil) != (tc.fail != "" || tc.pending > 0) {
			t.Fatalf("%+v: %s %v", tc, steps, err)
		}
	}
}

func TestArchivePacing(t *testing.T) {
	for _, tc := range []struct {
		name          string
		limit         int
		elapsed, want time.Duration
	}{
		{"disabled", 0, time.Second, 2 * time.Second},
		{"credit work time", 8, time.Second, 5 * time.Second},
		{"slow batch", 8, 5 * time.Second, 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				err := Ship(t.Context(), Limits{Batches: 2, MiBPerSecond: tc.limit}, func(ctx context.Context) (Batch, error) {
					deadline, _ := ctx.Deadline()
					if time.Until(deadline) != 3*time.Minute {
						t.Fatal("pacing consumed batch deadline")
					}
					time.Sleep(tc.elapsed)
					return Batch{Samples: 10, RawBytes: 32 << 20}, nil
				}, noMaintenance(), t.Logf)
				if err != nil || time.Since(start) != tc.want {
					t.Fatalf("elapsed=%v err=%v", time.Since(start), err)
				}
			})
		})
	}
}

func noMaintenance() Maintenance {
	return Maintenance{
		Pending: func(context.Context) (int, error) { return 0, nil },
		Refresh: func(context.Context) error { return nil },
		Expire:  func(context.Context) error { return nil },
	}
}

func TestArchivePacingCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		time.AfterFunc(time.Second, cancel)
		calls := 0
		err := Ship(ctx, Limits{Batches: 2, MiBPerSecond: 1}, func(context.Context) (Batch, error) {
			calls++
			return Batch{Samples: 1, RawBytes: 32 << 20}, nil
		}, Maintenance{}, t.Logf)
		if !errors.Is(err, context.Canceled) || calls != 1 {
			t.Fatalf("calls=%d err=%v", calls, err)
		}
	})
}

func TestArchiveBatchSeparatesStageTimes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lease := &testLease{tenant: "t", readTime: time.Second, commitTime: 3 * time.Second}
		sink := testUpload{delay: 2 * time.Second}
		batch, err := ArchiveBatch(t.Context(), sink, 30, lease)
		if err != nil || batch.Samples != 1 || batch.ReadTime != lease.readTime ||
			batch.ObjectTime != sink.delay || batch.EncodeTime != 0 || batch.CommitTime != lease.commitTime {
			t.Fatalf("batch=%+v err=%v", batch, err)
		}
	})
}
