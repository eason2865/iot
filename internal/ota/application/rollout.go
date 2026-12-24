// Package application coordinates rollout writes through transaction-scoped ports.
package application

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"iot/internal/ota/domain"
)

type Rollouts interface {
	WithRollout(context.Context, string, string, func(Transaction) error) error
}

type Transaction interface {
	Reserve(domain.Plan, string) (existingHash string, err error)
	Firmware(string) (domain.Firmware, error)
	Queue(domain.Plan) (int64, error)
	Activate(int) error
	Lock() (state string, revision int32, err error)
	CancelPending() error
	ChangeStatus(string) error
	Resume() error
}

func Create(ctx context.Context, store Rollouts, plan domain.Plan, verify func(domain.Firmware) error) error {
	if err := plan.Validate(); err != nil {
		return err
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	hash := sha256.Sum256(raw)
	fingerprint := hex.EncodeToString(hash[:])
	return store.WithRollout(ctx, plan.Tenant, plan.ID, func(tx Transaction) error {
		existing, err := tx.Reserve(plan, fingerprint)
		if err != nil {
			return err
		}
		if existing != "" {
			if existing != fingerprint {
				return domain.Conflict("任务 ID 已用于其他发布")
			}
			return nil
		}
		f, err := tx.Firmware(plan.FirmwareID)
		if err != nil {
			return err
		}
		if err = verify(f); err != nil {
			return err
		}
		n, err := tx.Queue(plan)
		if err != nil {
			return err
		}
		if n != int64(len(plan.Devices)) {
			return domain.Conflict("有设备不满足产品、硬件、源版本或接入条件")
		}
		return tx.Activate(1)
	})
}

func Control(ctx context.Context, store Rollouts, tenant, job, action string, reviewed int32) error {
	return store.WithRollout(ctx, tenant, job, func(tx Transaction) error {
		state, revision, err := tx.Lock()
		if err != nil {
			return err
		}
		if revision != reviewed {
			return domain.Conflict("任务已变化，请刷新")
		}
		next, ok := domain.Control(state, action)
		if !ok {
			return domain.Conflict("当前状态不支持此操作")
		}
		if next == "cancelled" {
			if err := tx.CancelPending(); err != nil {
				return err
			}
		}
		if err := tx.ChangeStatus(next); err != nil {
			return err
		}
		if next == "running" {
			return tx.Resume()
		}
		return nil
	})
}
