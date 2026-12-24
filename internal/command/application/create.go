package application

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"iot/internal/command"
	"iot/internal/contracts"
)

type CreationTx interface {
	Normalize([]byte) ([]byte, error)
	Find(command.Creation) (existing command.Record, matched bool, err error)
	LockDownlink(tenant, device string) error
	Insert(command.Creation) (command.Record, error)
}

type CreateAttempt func(CreationTx) (command.Record, error)
type WithinCreation func(CreateAttempt) (command.Record, error)

var (
	ErrDeviceBusy       = errors.New("device locked during command creation")
	ErrConcurrentInsert = errors.New("another transaction inserted the request")
)

// Only a failed pre-insert device lock may restart the transaction.
func Create(ctx context.Context, request command.Creation, within WithinCreation) (command.Record, error) {
	for backoff := 50 * time.Millisecond; ; backoff = min(400*time.Millisecond, 2*backoff) {
		record, err := within(func(tx CreationTx) (command.Record, error) { return create(tx, request) })
		if !errors.Is(err, ErrDeviceBusy) {
			return record, err
		}
		select {
		case <-ctx.Done():
			return command.Record{}, ctx.Err()
		case <-time.After(backoff/2 + rand.N(backoff/2)):
		}
	}
}

func create(tx CreationTx, request command.Creation) (command.Record, error) {
	// JSONB can expand numeric exponents beyond the downlink budget.
	payload, err := tx.Normalize(request.Payload)
	if err != nil {
		return command.Record{}, err
	}
	if err = command.CheckCapacity(request.TenantID, request.DeviceID, payload); err != nil {
		return command.Record{}, err
	}
	request.Payload = payload
	lookup := func() (command.Record, error) {
		existing, matched, err := tx.Find(request)
		if err == nil && !matched {
			return command.Record{}, command.ErrIdempotencyConflict
		}
		return existing, err
	}
	if request.Key != "" {
		if record, err := lookup(); !errors.Is(err, contracts.ErrNotFound) {
			return record, err
		}
	}
	if err = tx.LockDownlink(request.TenantID, request.DeviceID); err != nil {
		// A retry can race a successful insert followed by device withdrawal.
		if request.Key != "" && (contracts.IsNotFound(err) || errors.Is(err, contracts.ErrReadOnlyProtocol)) {
			if record, lookupErr := lookup(); !errors.Is(lookupErr, contracts.ErrNotFound) {
				return record, lookupErr
			}
		}
		return command.Record{}, err
	}
	record, err := tx.Insert(request)
	if errors.Is(err, ErrConcurrentInsert) {
		return lookup()
	}
	return record, err
}
