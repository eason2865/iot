package platform

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"iot/internal/telemetry"

	"iot/internal/contracts"

	taoserrors "github.com/taosdata/driver-go/v3/errors"
	_ "github.com/taosdata/driver-go/v3/taosRestful"
)

// TDengineWriter writes one telemetry record per statement. It deliberately does
// not buffer records in memory: device-worker commits a Kafka offset only after
// the write returns, so a background batch would turn "write succeeded" into
// "enqueued" and open a new data-loss window. Throughput is scaled on the
// TDengine side (connection pool / server capacity), not by batching here.
type TDengineWriter struct {
	db            *sql.DB
	database      string
	table         string
	mu            sync.Mutex
	closed        bool
	schemaPending atomic.Bool
	closeOnce     sync.Once
	metrics       *Metrics
	writeTimeout  time.Duration
}

type TDengineConfig struct {
	DSN          string
	Database     string
	Table        string
	WriteTimeout time.Duration
}

var errTDengineWriterClosed = errors.New("tdengine writer closed")

const defaultTDengineWriteTimeout = 5 * time.Second

func NewTDengineWriter(cfg TDengineConfig, metrics *Metrics) (*TDengineWriter, error) {
	w, err := OpenTDengineWriter(cfg, metrics)
	if err != nil || w == nil {
		return w, err
	}
	if err = w.prepare(context.Background()); err != nil {
		_ = w.Close()
		return nil, err
	}
	return w, nil
}

// OpenTDengineWriter builds the connection pool without requiring a live sink.
func OpenTDengineWriter(cfg TDengineConfig, metrics *Metrics) (*TDengineWriter, error) {
	if cfg.DSN == "" {
		return nil, nil
	}
	table := cfg.Table
	if table == "" {
		table = "telemetry_v2"
	}
	database := cfg.Database
	if database == "" {
		database = "iot"
	}
	db, err := sql.Open("taosRestful", cfg.DSN)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(2)
	timeout := cfg.WriteTimeout
	if timeout <= 0 {
		timeout = defaultTDengineWriteTimeout
	}
	w := &TDengineWriter{
		db:           db,
		database:     database,
		table:        table,
		metrics:      metrics,
		writeTimeout: timeout,
	}
	w.schemaPending.Store(true)
	return w, nil
}

var errTDengineNotReady = errors.New("TDengine schema is not ready")

func (w *TDengineWriter) prepare(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, w.writeTimeout)
	defer cancel()
	if err := w.ensureSchema(ctx); err != nil {
		return err
	}
	w.schemaPending.Store(false)
	return nil
}

func (w *TDengineWriter) Close() error {
	if w == nil || w.db == nil {
		return nil
	}
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closed = true
		w.mu.Unlock()
	})
	return w.db.Close()
}

func (w *TDengineWriter) ensureSchema(ctx context.Context) error {
	if _, err := w.db.ExecContext(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s PRECISION 'ms'", w.database)); err != nil {
		return err
	}
	// IF NOT EXISTS preserves an existing database's precision. Integer device
	// timestamps are milliseconds; fail before creating tables or consuming data
	// when an externally provisioned database uses another unit.
	var precision string
	if err := w.db.QueryRowContext(ctx, "SELECT `precision` FROM information_schema.ins_databases WHERE name = '"+escapeTD(w.database)+"'").Scan(&precision); err != nil {
		return fmt.Errorf("tdengine database precision check: %w", err)
	}
	if precision != "ms" {
		return fmt.Errorf("tdengine database %s has unsupported precision %q: require ms", w.database, precision)
	}
	_, err := w.db.ExecContext(ctx, fmt.Sprintf(`CREATE STABLE IF NOT EXISTS %s.%s (
  ts TIMESTAMP,
  msg_id VARCHAR(64) COMPOSITE KEY,
  type VARCHAR(64),
  version VARCHAR(32),
  payload_hash BINARY(64),
  payload_bytes INT
) TAGS (
  tenant_id VARCHAR(64),
  device_id VARCHAR(64)
)`, w.database, w.table))
	if err != nil {
		return err
	}
	// IF NOT EXISTS can reuse a provisioned table. Refuse to mark writes complete
	// unless message IDs actually participate in the row key.
	rows, err := w.db.QueryContext(ctx, "DESCRIBE "+w.database+"."+w.table)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var field, kind, note string
		var length int
		var encode, compression, level sql.NullString
		if err := rows.Scan(&field, &kind, &length, &note, &encode, &compression, &level); err != nil {
			return err
		}
		if field == "msg_id" && note == "COMPOSITE KEY" {
			return nil
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return fmt.Errorf("TDengine stable %s.%s requires msg_id COMPOSITE KEY", w.database, w.table)
}

func (w *TDengineWriter) WriteTelemetry(rec telemetry.Record) error {
	return w.WriteTelemetryContext(context.Background(), rec)
}

func (w *TDengineWriter) WriteTelemetryContext(ctx context.Context, rec telemetry.Record) error {
	if w == nil || w.db == nil {
		return nil
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return errTDengineWriterClosed
	}
	w.mu.Unlock()
	if w.schemaPending.Load() {
		return errTDengineNotReady
	}
	// Return the write outcome synchronously so the caller can mark the receipt
	// complete only after TDengine has accepted it.
	timeout := w.writeTimeout
	if timeout <= 0 {
		timeout = defaultTDengineWriteTimeout
	}
	writeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return w.writeRecord(writeCtx, rec)
}

// escapeTD escapes a value for a TDengine string literal. Backslashes must be
// escaped first: TDengine treats '\' as an escape character, so a raw
// backslash would corrupt the statement (or break out of it).
func escapeTD(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	return strings.ReplaceAll(s, `'`, `''`)
}

// errTDFieldRejected marks a permanent input violation; retrying the same row
// cannot help, so compensation must continue with other records.
var errTDFieldRejected = errors.New("tdengine field rejected")

// Range rejection is permanent for this write under the current retention
// configuration. Keep the PostgreSQL row pending for operator repair and later
// sweeps, but do not let it pin the cursor ahead of healthy records. Match the
// driver's structured code, never error text that can also describe an outage.
func isPermanentTDengineWriteError(err error) bool {
	if errors.Is(err, errTDFieldRejected) {
		return true
	}
	var rejected *taoserrors.TaosError
	return errors.As(err, &rejected) && rejected.Code&0xffff == 0x060b
}

func (w *TDengineWriter) writeRecord(ctx context.Context, rec telemetry.Record) error {
	if err := contracts.ValidateTelemetryFields(contracts.Envelope{TenantID: rec.TenantID, DeviceID: rec.DeviceID, MsgID: rec.MsgID, Type: rec.Type, Version: rec.Version}); err != nil {
		return fmt.Errorf("%w: %v", errTDFieldRejected, err)
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(rec.Payload))
	// One subtable per device makes tenant/device dimensions TDengine tags.
	// Raw JSON remains in PostgreSQL JSONB, eliminating a second bounded copy.
	tableHash := fmt.Sprintf("%x", sha256.Sum256([]byte(rec.TenantID+"\x00"+rec.DeviceID)))[:24]
	stable := w.database + "." + w.table
	childTable := stable + "_" + tableHash
	statement := fmt.Sprintf(
		"INSERT INTO %s USING %s TAGS ('%s', '%s') VALUES (%d, '%s', '%s', '%s', '%s', %d)",
		childTable, stable, escapeTD(rec.TenantID), escapeTD(rec.DeviceID),
		rec.Ts, escapeTD(rec.MsgID),
		escapeTD(rec.Type), escapeTD(rec.Version), hash, len(rec.Payload),
	)
	if _, err := w.db.ExecContext(ctx, statement); err != nil {
		if w.metrics != nil {
			w.metrics.IncTDengineWrite("error")
		}
		return err
	}
	if w.metrics != nil {
		w.metrics.IncTDengineWrite("ok")
	}
	return nil
}
