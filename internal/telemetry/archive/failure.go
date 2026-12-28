package archive

import (
	"errors"
	"fmt"
)

// ErrTenantData is an explicit adapter classification. A known tenant by
// itself says nothing about whether retrying another tenant would work.
var ErrTenantData = errors.New("tenant archive data rejected")

// Deferred means the source was retained and the tenant's next retry
// was durably scheduled. Other tenants can continue in this run.
type Deferred struct {
	Tenant   string
	Attempts int
	Cause    error
}

func (e *Deferred) Error() string {
	return fmt.Sprintf("archive tenant=%s consecutive_failures=%d: %v", e.Tenant, e.Attempts, e.Cause)
}
func (e *Deferred) Unwrap() error { return e.Cause }
