package pgstore

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"iot/internal/contracts"
)

func TestUniqueViolationUsesSQLState(t *testing.T) {
	duplicate := fmt.Errorf("insert: %w", &pgconn.PgError{Code: "23505", Message: "违反唯一约束"})
	if !errors.Is(translateSQLError(duplicate, "device"), contracts.ErrAlreadyExists) {
		t.Fatal("wrapped SQLSTATE 23505 was not recognized")
	}
	other := errors.New("duplicate key value")
	if translateSQLError(other, "device") != other {
		t.Fatal("non-PostgreSQL error was reclassified by text")
	}
}
