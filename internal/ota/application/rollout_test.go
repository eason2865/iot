package application

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"iot/internal/ota/domain"
)

type campaign struct {
	Transaction
	calls       []string
	fingerprint string
	queued      int64
}

func (c *campaign) WithRollout(_ context.Context, tenant, id string, fn func(Transaction) error) error {
	if tenant == "" || id == "" {
		return errors.New("missing scope")
	}
	return fn(c)
}
func (c *campaign) Lock() (string, int32, error) {
	c.calls = append(c.calls, "lock")
	return "paused", 2, nil
}
func (c *campaign) ChangeStatus(s string) error { c.calls = append(c.calls, s); return nil }
func (c *campaign) CancelPending() error        { c.calls = append(c.calls, "revoke"); return nil }
func (c *campaign) Resume() error               { c.calls = append(c.calls, "resume"); return nil }
func (c *campaign) Reserve(_ domain.Plan, hash string) (string, error) {
	c.calls = append(c.calls, "reserve")
	if c.fingerprint != "" {
		return c.fingerprint, nil
	}
	c.fingerprint = hash
	return "", nil
}
func (c *campaign) Firmware(id string) (domain.Firmware, error) {
	c.calls = append(c.calls, "firmware")
	return domain.Firmware{SHA256: id}, nil
}
func (c *campaign) Queue(domain.Plan) (int64, error) {
	c.calls = append(c.calls, "queue")
	return c.queued, nil
}
func (c *campaign) Activate(batch int) error {
	if batch != 1 {
		return errors.New("first batch expected")
	}
	c.calls = append(c.calls, "activate")
	return nil
}

func TestControlLockedRevision(t *testing.T) {
	for _, tc := range []struct {
		action   string
		revision int32
		want     []string
		conflict bool
	}{
		{"resume", 1, []string{"lock"}, true},
		{"pause", 2, []string{"lock"}, true},
		{"resume", 2, []string{"lock", "running", "resume"}, false},
		{"cancel", 2, []string{"lock", "revoke", "cancelled"}, false},
	} {
		c := new(campaign)
		err := Control(t.Context(), c, "t", "job", tc.action, tc.revision)
		var conflict domain.Conflict
		if errors.As(err, &conflict) != tc.conflict || (err != nil) != tc.conflict || !slices.Equal(c.calls, tc.want) {
			t.Fatalf("%+v: %v %v", tc, c.calls, err)
		}
	}
}
func TestCreateVerifiesAndQueuesBeforeActivation(t *testing.T) {
	plan := domain.Plan{Tenant: "t", ID: "00000000-0000-4000-8000-000000000001", FirmwareID: strings.Repeat("b", 64), BatchTimeoutMinutes: 10, BatchSize: 1, FailureLimit: 1, Devices: []string{"a", "b"}}
	c := &campaign{queued: 2}
	verify := func(f domain.Firmware) error {
		if f.SHA256 != plan.FirmwareID {
			t.Fatal("unexpected firmware")
		}
		c.calls = append(c.calls, "verify")
		return nil
	}
	if err := Create(t.Context(), c, plan, verify); err != nil || !slices.Equal(c.calls, []string{"reserve", "firmware", "verify", "queue", "activate"}) {
		t.Fatal(c.calls, err)
	}
	c.calls = nil
	if err := Create(t.Context(), c, plan, verify); err != nil || !slices.Equal(c.calls, []string{"reserve"}) {
		t.Fatal(c.calls, err)
	}
	slices.Reverse(plan.Devices)
	if err := Create(t.Context(), c, plan, verify); err == nil {
		t.Fatal("same job accepted different canary order")
	}
	c = &campaign{queued: 1}
	if err := Create(t.Context(), c, plan, verify); err == nil || slices.Contains(c.calls, "activate") {
		t.Fatal("activated incomplete rollout")
	}
	c = &campaign{queued: 2}
	rejected := errors.New("untrusted")
	if err := Create(t.Context(), c, plan, func(domain.Firmware) error { return rejected }); !errors.Is(err, rejected) || slices.Contains(c.calls, "queue") {
		t.Fatal("queued untrusted release")
	}
}
