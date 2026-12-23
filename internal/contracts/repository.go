package contracts

import "errors"

// Shared repository errors let services map missing records and stale edits
// without importing a storage implementation.
var (
	ErrNotFound       = errors.New("not found")
	ErrConfigConflict = errors.New("configuration version conflict")
)
