package application

import (
	"context"
	"errors"
	"os"
	"syscall"
	"testing"
	"time"

	"iot/internal/telemetry/archive"
)

type testLease struct {
	tenant             string
	readErr, commitErr error
	commits, deferrals int
}

func (l *testLease) Read(context.Context, int) (Page, error) {
	return Page{Tenant: l.tenant, First: time.Unix(1, 0), Lines: [][]byte{[]byte("{}")}, Commit: func(context.Context, archive.Object) error { l.commits++; return l.commitErr }}, l.readErr
}
func (l *testLease) DeferTenant(ctx context.Context, tenant string, cause error) error {
	if ctx.Err() != nil || tenant != l.tenant {
		return errors.New("wrong cleanup scope")
	}
	l.deferrals++
	return &archive.Deferred{Tenant: tenant, Cause: cause}
}

type testUpload struct {
	cancel context.CancelFunc
	err    error
}

func (s testUpload) Archive(ctx context.Context, _ string, _ *os.File, _ string, _ int64) error {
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
			if n != 0 || err == nil || errors.As(err, &delayed) != tc.deferred || (lease.commits == 1) != (tc.commitErr != nil) || (lease.deferrals == 1) != tc.deferred {
				t.Fatalf("n=%d err=%v lease=%+v", n, err, lease)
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
		err := Ship(t.Context(), 1, func(context.Context) (int, error) { return 0, nil }, Maintenance{
			Pending: func(context.Context) (int, error) { return tc.pending, step("pending") },
			Refresh: func(context.Context) error { return step("refresh") },
			Expire:  func(context.Context) error { return step("expire") },
		}, t.Logf)
		if steps != tc.want || (err != nil) != (tc.fail != "" || tc.pending > 0) {
			t.Fatalf("%+v: %s %v", tc, steps, err)
		}
	}
}
