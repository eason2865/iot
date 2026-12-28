package application

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"iot/internal/telemetry/archive"
)

type testLease struct {
	tenant                       string
	readErr                      error
	commits, releases, deferrals int
}

func (l *testLease) Read(context.Context, int) (Page, error) {
	return Page{Tenant: l.tenant, First: time.Unix(1, 0), Lines: [][]byte{[]byte("{}")}, Commit: func(context.Context, archive.Object) error { l.commits++; return nil }}, l.readErr
}
func (l *testLease) DeferTenant(ctx context.Context, tenant string, cause error) error {
	if ctx.Err() != nil || tenant != l.tenant {
		return errors.New("wrong cleanup scope")
	}
	l.deferrals++
	return &archive.Deferred{Tenant: tenant, Cause: cause}
}
func (l *testLease) Release(ctx context.Context) {
	if ctx.Err() == nil {
		l.releases++
	}
}

type canceledUpload struct{ cancel context.CancelFunc }

func (s canceledUpload) Archive(ctx context.Context, _ string, _ *os.File, _ string, _ int64) error {
	s.cancel()
	<-ctx.Done()
	return ctx.Err()
}

func TestArchiveFailureDisposition(t *testing.T) {
	for _, tc := range []struct {
		name, tenant string
		readErr      error
		deferred     bool
	}{
		{"tenant data", "a", errors.New("invalid row"), true},
		{"database", "", errors.New("lost connection"), false},
		{"timeout during upload", "a", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			lease := &testLease{tenant: tc.tenant, readErr: tc.readErr}
			n, err := ArchiveBatch(ctx, canceledUpload{cancel}, 30, func(context.Context) (ArchiveLease, error) { return lease, nil })
			var delayed *archive.Deferred
			if n != 0 || err == nil || errors.As(err, &delayed) != tc.deferred || lease.commits != 0 || lease.releases != 1 || (lease.deferrals == 1) != tc.deferred {
				t.Fatalf("n=%d err=%v lease=%+v", n, err, lease)
			}
		})
	}
}
