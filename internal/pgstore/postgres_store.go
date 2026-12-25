package pgstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"

	commandapp "iot/internal/command/application"
	"iot/internal/contracts"
	insightpg "iot/internal/insights/postgres"
	"iot/internal/instrument"
	"iot/internal/runtimeconfig"
	"iot/migrations"
)

const defaultPostgresOperationTimeout = 5 * time.Second

func postgresOperationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, defaultPostgresOperationTimeout)
}

type rowQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type PostgresStore struct {
	insightpg.Snapshots
	history     HistoryReader
	db          *sql.DB
	ttl         time.Duration
	ackTimeout  time.Duration
	metrics     *instrument.Metrics
	commandWake chan struct{}
}

// PingContext exposes the underlying connection health check so the /readyz
// probe can fail closed when PostgreSQL is unreachable.
func (s *PostgresStore) PingContext(ctx context.Context) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return s.db.PingContext(ctx)
}

// OpenPostgresStore can skip DDL when deployments migrate with a separate role.
func OpenPostgresStore(dsn string, ttl time.Duration, autoMigrate bool) (*PostgresStore, error) {
	ackTimeout, err := runtimeconfig.Duration("COMMAND_ACK_TIMEOUT", 5*time.Minute)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	if err := runtimeconfig.ConfigurePostgresPool(db, 10); err != nil {
		db.Close()
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	store := New(db, ttl, ackTimeout)
	if autoMigrate {
		if err := store.MigrateSchema(ctx); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	return store, nil
}

// Wakeups are hints local to this process. Other replicas and retries
// still make progress through the dispatcher's periodic claim.
func (s *PostgresStore) CommandWakeups() <-chan struct{} { return s.commandWake }

// Acquisition includes pool waiting, opening and validating the connection,
// but excludes the transaction itself and any server-side row lock waits.
func (s *PostgresStore) acquire(ctx context.Context, stage string) (*sql.Conn, error) {
	start := time.Now()
	conn, err := s.db.Conn(ctx)
	s.metrics.ObserveStage(stage, start)
	return conn, err
}

func (s *PostgresStore) ConnectionLimit() int { return s.db.Stats().MaxOpenConnections }

func (s *PostgresStore) CommandAckTimeout() time.Duration { return s.ackTimeout }

func (s *PostgresStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// MigrateSchema applies the repository SQL under a database/schema-scoped lock.
// Multiple replicas cannot race DDL; a failed initialization rolls back as one unit.
func (s *PostgresStore) MigrateSchema(ctx context.Context) error {
	return s.applyDDL(ctx, migrations.InitialSQL)
}

// PrepareTelemetryPartitions never exports data or runs schema initialization.
func (s *PostgresStore) PrepareTelemetryPartitions(ctx context.Context) error {
	return s.applyDDL(ctx, "SET LOCAL lock_timeout = '5s'; SELECT prepare_telemetry_months()")
}

func (s *PostgresStore) applyDDL(ctx context.Context, query string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext(current_database()),hashtext(current_schema() || ':iot-schema'))`); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, query); err != nil {
		return err
	}
	return tx.Commit()
}

func translateSQLError(err error, kind string) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return fmt.Errorf("%s %w", kind, contracts.ErrAlreadyExists)
	}
	return err
}

// isTransientStoreError classifies infrastructure failures only. A caller
// still needs an idempotency key to retry a possibly committed operation.
func isTransientStoreError(err error) bool {
	if errors.Is(err, driver.ErrBadConn) {
		return true
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "40001", "40P01", "55P03": // Serialization, deadlock, lock timeout.
			return true
		case "08006", "53300", "57P01", "57P02", "57P03": // Connection or server unavailable.
			return true
		}
	}
	return false
}

// New uses the supplied connection pool and command timing policy.
func New(db *sql.DB, ttl, ackTimeout time.Duration) *PostgresStore {
	return &PostgresStore{commandWake: make(chan struct{}, commandapp.DefaultConcurrency), Snapshots: insightpg.NewSnapshots(db), db: db, ttl: ttl, ackTimeout: ackTimeout}
}
