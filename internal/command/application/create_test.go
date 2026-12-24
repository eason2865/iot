package application

import (
	"errors"
	"testing"

	"iot/internal/command"
	"iot/internal/contracts"
)

type racingCreation struct {
	lookups, inserts int
	lockErr          error
	matched          bool
}

func (t *racingCreation) Normalize(b []byte) ([]byte, error) { return b, nil }
func (t *racingCreation) LockDownlink(string, string) error  { return t.lockErr }
func (t *racingCreation) Find(r command.Creation) (command.Record, bool, error) {
	t.lookups++
	if t.lookups == 1 {
		return command.Record{}, false, contracts.ErrNotFound
	}
	return r.Initial("winner"), t.matched, nil
}
func (t *racingCreation) Insert(command.Creation) (command.Record, error) {
	t.inserts++
	return command.Record{}, ErrConcurrentInsert
}

func TestRereadWinnerAfterDeviceChangeOrInsertRace(t *testing.T) {
	r, err := command.NewCreation("t", "d", "request", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, lockErr := range []error{contracts.ErrReadOnlyProtocol, contracts.ErrNotFound, nil} {
		for _, match := range []bool{true, false} {
			tx := &racingCreation{lockErr: lockErr, matched: match}
			record, err := Create(t.Context(), r, func(run CreateAttempt) (command.Record, error) { return run(tx) })
			if tx.lookups != 2 || tx.inserts != 0 && lockErr != nil || lockErr == nil && tx.inserts != 1 {
				t.Fatalf("unexpected calls %+v", tx)
			}
			if match && (err != nil || record.ID != "winner") || !match && !errors.Is(err, command.ErrIdempotencyConflict) {
				t.Fatal(match, lockErr, record, err)
			}
		}
	}
}
