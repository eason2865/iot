package postgres

import (
	"context"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestArchiveTenantDataClassification(t *testing.T) {
	for code, want := range map[string]bool{"22003": true, "22P02": true, "08006": false, "42P01": false, "57014": false, "": false} {
		if tenantDataError(fmt.Errorf("page: %w", &pgconn.PgError{Code: code})) != want {
			t.Errorf("code=%s", code)
		}
	}
	if tenantDataError(context.DeadlineExceeded) {
		t.Error("global deadline marked tenant-specific")
	}
}
