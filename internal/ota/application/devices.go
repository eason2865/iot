package application

import (
	"context"
	"time"

	"iot/internal/ota/domain"
)

// Devices guarantees that inventory, rollout and target stay locked until the
// callback returns. The adapter also checks deadlines at the actual update.
type Devices interface {
	WithDevice(context.Context, string, string, func(DeviceTx) error) error
}

type DeviceTx interface {
	PollTarget(domain.Device) (*domain.Offer, error)
	RevokeNotice(string) error
	FailTarget(string) error
	Download(string) (time.Time, error)
	ReportTarget(job string) (domain.TargetState, error)
	RecordReport(domain.Report) error
	UpdateVersion(string) error
	Advance(string) error
}

func Poll(ctx context.Context, store Devices, tenant string, in domain.Device, trusted func(domain.Firmware) bool) (*domain.Assignment, error) {
	if !domain.Identifier(in.Hardware) || !domain.Identifier(in.Version) {
		return nil, domain.Invalid("需要实际硬件型号和运行版本")
	}
	var assignment *domain.Assignment
	err := store.WithDevice(ctx, tenant, in.Device, func(tx DeviceTx) error {
		offer, err := tx.PollTarget(in)
		if err != nil || offer == nil || !offer.Available() {
			return err
		}
		if offer.Status == "ready" && offer.Notification != "" {
			if err := tx.RevokeNotice(offer.Notification); err != nil {
				return err
			}
		}
		if !offer.Compatible(in) || !trusted(offer.Firmware) {
			if err := tx.FailTarget(offer.Job); err != nil {
				return err
			}
			return tx.Advance(offer.Job)
		}
		if offer.Status == "ready" {
			deadline, err := tx.Download(offer.Job)
			if err != nil || deadline.IsZero() {
				return err
			}
			offer.Status, offer.Deadline = "downloading", deadline
		}
		assignment = &offer.Assignment
		return nil
	})
	if err != nil {
		return nil, err
	}
	return assignment, nil
}

func Report(ctx context.Context, store Devices, in domain.Report) error {
	if err := in.Validate(); err != nil {
		return err
	}
	return store.WithDevice(ctx, in.Tenant, in.Device, func(tx DeviceTx) error {
		state, err := tx.ReportTarget(in.Job)
		if err != nil {
			return err
		}
		if change, err := state.Accept(in); err != nil || !change {
			return err
		}
		if err := tx.RecordReport(in); err != nil {
			return err
		}
		if in.Status == "succeeded" {
			if err := tx.UpdateVersion(in.RunningVersion); err != nil {
				return err
			}
		}
		return tx.Advance(in.Job)
	})
}
