package application

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"iot/internal/ota/domain"
)

type deviceSession struct {
	DeviceTx
	offer    domain.Offer
	state    domain.TargetState
	deadline time.Time
	calls    []string
}

func (s *deviceSession) WithDevice(_ context.Context, _, _ string, run func(DeviceTx) error) error {
	return run(s)
}
func (s *deviceSession) PollTarget(domain.Device) (*domain.Offer, error) { return &s.offer, nil }
func (s *deviceSession) RevokeNotice(id string) error {
	s.calls = append(s.calls, "revoke "+id)
	return nil
}
func (s *deviceSession) FailTarget(job string) error {
	s.calls = append(s.calls, "fail "+job)
	return nil
}
func (s *deviceSession) Advance(job string) error {
	s.calls = append(s.calls, "advance "+job)
	return nil
}
func (s *deviceSession) Download(job string) (time.Time, error) {
	s.calls = append(s.calls, "download "+job)
	return s.deadline, nil
}
func (s *deviceSession) ReportTarget(string) (domain.TargetState, error) { return s.state, nil }
func (s *deviceSession) RecordReport(in domain.Report) error {
	s.calls = append(s.calls, in.Status)
	return nil
}
func (s *deviceSession) UpdateVersion(version string) error {
	s.calls = append(s.calls, version)
	return nil
}

func TestPollRechecksOfferUnderLock(t *testing.T) {
	in := domain.Device{Device: "unit", Hardware: "board", Version: "v1"}
	firmware := domain.Firmware{Product: "meter", Hardware: "board", FromVersion: "v1", Version: "v2"}
	for _, tc := range []struct {
		state    string
		trusted  bool
		deadline time.Time
		want     []string
	}{
		{"paused", true, time.Time{}, nil},
		{"running", false, time.Time{}, []string{"revoke n", "fail j", "advance j"}},
		{"running", true, time.Time{}, []string{"revoke n", "download j"}},
		{"running", true, time.Now().Add(time.Minute), []string{"revoke n", "download j"}},
	} {
		s := &deviceSession{deadline: tc.deadline, offer: domain.Offer{Rollout: tc.state, Notification: "n", Product: "meter", Assignment: domain.Assignment{Job: "j", Firmware: firmware, Status: "ready"}}}
		a, err := Poll(t.Context(), s, "t", in, func(domain.Firmware) bool { return tc.trusted })
		if err != nil || !slices.Equal(s.calls, tc.want) || (a == nil) != tc.deadline.IsZero() || a != nil && (a.Status != "downloading" || !a.Deadline.Equal(tc.deadline)) {
			t.Fatal(tc, a, s.calls, err)
		}
	}
}

func TestReportOnlyAdvancesOnFirstVerifiedResult(t *testing.T) {
	s := &deviceSession{state: domain.TargetState{Phase: "installing", Version: "v2", Hardware: "h", RequiredHardware: "h"}}
	in := domain.Report{Tenant: "t", Device: "d", Job: "j", Status: "succeeded", RunningVersion: "v2"}
	if err := Report(t.Context(), s, in); !errors.As(err, new(domain.Conflict)) || len(s.calls) != 0 {
		t.Fatal(s.calls, err)
	}
	in.SelfTestPassed = true
	if err := Report(t.Context(), s, in); err != nil || !slices.Equal(s.calls, []string{"succeeded", "v2", "advance j"}) {
		t.Fatal(s.calls, err)
	}
	s.state.Phase = "succeeded"
	s.calls = nil
	if err := Report(t.Context(), s, in); err != nil || len(s.calls) != 0 {
		t.Fatal(s.calls, err)
	}
}
