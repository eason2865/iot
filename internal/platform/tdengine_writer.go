package platform

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	_ "time/tzdata" // TDengine DSNs can name IANA zones even in scratch images.

	taoserrors "github.com/taosdata/driver-go/v3/errors"
	_ "github.com/taosdata/driver-go/v3/taosRestful"

	"iot/internal/contracts"
	"iot/internal/telemetry"
)

// TDengineWriter synchronously writes envelopes and their model measurements
// in a multi-table batch before the Worker marks the receipt complete.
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
	ident := regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]{0,63}$`)
	if !ident.MatchString(table) || !ident.MatchString(database) {
		return nil, fmt.Errorf("invalid TDengine database or table name")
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
	if err = w.requireMessageKey(ctx, w.table); err != nil {
		return err
	}
	_, err = w.db.ExecContext(ctx, fmt.Sprintf(`CREATE STABLE IF NOT EXISTS %s.%s_points (
  ts TIMESTAMP,
  msg_id VARCHAR(64) COMPOSITE KEY,
  reading DOUBLE,
  received_us BIGINT,
  backfill BOOL,
  model_version INT,
  receipt_id BIGINT
) TAGS (tenant_id VARCHAR(64), device_id VARCHAR(64), metric VARCHAR(64))`, w.database, w.table))
	if err != nil {
		return err
	}
	return w.requireMessageKey(ctx, w.table+"_points")
}

func (w *TDengineWriter) requireMessageKey(ctx context.Context, table string) error {
	// IF NOT EXISTS can reuse a provisioned table. Refuse to mark writes complete
	// unless message IDs actually participate in the row key.
	rows, err := w.db.QueryContext(ctx, "DESCRIBE "+w.database+"."+table)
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
	return fmt.Errorf("TDengine stable %s.%s requires msg_id COMPOSITE KEY", w.database, table)
}

func (w *TDengineWriter) WriteTelemetry(rec telemetry.Record) error {
	return w.WriteTelemetryContext(context.Background(), rec)
}

func (w *TDengineWriter) WriteTelemetryContext(ctx context.Context, rec telemetry.Record) error {
	return w.writeTelemetryBatch(ctx, []telemetry.Record{rec})
}

func (w *TDengineWriter) writeTelemetryBatch(ctx context.Context, records []telemetry.Record) error {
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
	defer w.metrics.observeStage("tdengine_write", time.Now())
	return w.writeRecords(writeCtx, records...)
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
// configuration. Quarantine it until an operator fixes the cause. Match the
// driver's structured code, never error text that can also describe an outage.
func tdengineRejection(err error) string {
	if errors.Is(err, errTDFieldRejected) {
		return "invalid_field"
	}
	var rejected *taoserrors.TaosError
	if errors.As(err, &rejected) && rejected.Code&0xffff == 0x060b {
		return "timestamp_range"
	}
	return ""
}

func (w *TDengineWriter) writeRecords(ctx context.Context, records ...telemetry.Record) error {
	var batch strings.Builder
	batch.WriteString("INSERT INTO")
	var expected int64
	for _, rec := range records {
		if err := w.appendRecord(&batch, rec); err != nil {
			return err
		}
		expected += 1 + int64(len(rec.Measurements))
	}
	res, err := w.db.ExecContext(ctx, batch.String())
	if err == nil {
		var n int64
		n, err = res.RowsAffected()
		if err == nil && n != expected {
			err = fmt.Errorf("TDengine wrote %d of %d rows", n, expected)
		}
	}
	w.metrics.observeTDengineWrite(len(records), err)
	return err
}

func (w *TDengineWriter) appendRecord(batch *strings.Builder, rec telemetry.Record) error {
	if err := contracts.ValidateTelemetryFields(contracts.Envelope{TenantID: rec.TenantID, DeviceID: rec.DeviceID, MsgID: rec.MsgID, Type: rec.Type, Version: rec.Version}); err != nil {
		return fmt.Errorf("%w: %v", errTDFieldRejected, err)
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(rec.Payload))
	// One subtable per device makes tenant/device dimensions TDengine tags.
	// Raw JSON remains in PostgreSQL JSONB, eliminating a second bounded copy.
	tableHash := fmt.Sprintf("%x", sha256.Sum256([]byte(rec.TenantID+"\x00"+rec.DeviceID)))[:24]
	stable := w.database + "." + w.table
	childTable := stable + "_" + tableHash
	fmt.Fprintf(batch,
		" %s USING %s TAGS ('%s', '%s') VALUES (%d, '%s', '%s', '%s', '%s', %d)",
		childTable, stable, escapeTD(rec.TenantID), escapeTD(rec.DeviceID),
		rec.Ts, escapeTD(rec.MsgID),
		escapeTD(rec.Type), escapeTD(rec.Version), hash, len(rec.Payload),
	)
	// A single multi-table request includes all validated measurements. Retrying
	// a partially applied write overwrites the same timestamp + message ID.
	keys := make([]string, 0, len(rec.Measurements))
	for k := range rec.Measurements {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, key := range keys {
		suffix := fmt.Sprintf("%x", sha256.Sum256([]byte(key)))[:24]
		fmt.Fprintf(batch, " %s_%s USING %s_points TAGS ('%s','%s','%s') VALUES (%d,'%s',%.17g,%d,%t,%d,%d)",
			childTable, suffix, stable, escapeTD(rec.TenantID), escapeTD(rec.DeviceID), escapeTD(key), rec.Ts, escapeTD(rec.MsgID), rec.Measurements[key], rec.ReceivedAt.UnixMicro(), rec.Backfill, rec.ModelVersion, rec.ReceiptID)
	}
	return nil
}
