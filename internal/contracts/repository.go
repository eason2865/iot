package contracts

import "errors"

// Domain and storage adapters return these errors across transport boundaries.
var (
	ErrNotFound         = errors.New("not found")
	ErrAlreadyExists    = errors.New("already exists")
	ErrConfigConflict   = errors.New("configuration version conflict")
	ErrReadOnlyProtocol = errors.New("device protocol supports telemetry only")
	ErrStoreUnavailable = errors.New("temporary store failure")
)

func IsAlreadyExists(err error) bool { return errors.Is(err, ErrAlreadyExists) }
func IsNotFound(err error) bool      { return errors.Is(err, ErrNotFound) }
