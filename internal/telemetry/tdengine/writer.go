package tdengine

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
	_ "time/tzdata"

	"iot/internal/instrument"

	// TDengine DSNs can name IANA zones even in scratch images.
	taoserrors "github.com/taosdata/driver-go/v3/errors"
	_ "github.com/taosdata/driver-go/v3/taosRestful"

	"iot/internal/contracts"
	"iot/internal/telemetry"
)

// Writer synchronously writes envelopes and their model measurements
// in a multi-table batch before the Worker marks the receipt complete.
type Writer struct {
	db            *sql.DB
	database      string
	table         string
	mu            sync.Mutex
	closed        bool
	schemaPending atomic.Bool
	closeOnce     sync.Once
	metrics       *instrument.Metrics
	writeTimeout  time.Duration
}

type Config struct {
	DSN          string
	Database     string
	Table        string
	WriteTimeout time.Duration
}

var errWriterClosed = errors.New("tdengine writer closed")

const defaultTDengineWriteTimeout = 5 * time.Second

func New(cfg Config, metrics *instrument.Metrics) (*Writer, error) {
	w, err := Open(cfg, metrics)
	if err != nil || w == nil {
		return w, err
	}
	if err = w.Prepare(context.Background()); err != nil {
		_ = w.Close()
		return nil, err
	}
	return w, nil
}

// Open builds the connection pool without requiring a live sink.
func Open(cfg Config, metrics *instrument.Metrics) (*Writer, error) {
	if cfg.DSN == "" {
		return nil, nil
	}
	table := cfg.Table
	if table == "" {
		table = DefaultTable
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
	w := &Writer{
		db:           db,
		database:     database,
		table:        table,
		metrics:      metrics,
		writeTimeout: timeout,
	}
	w.schemaPending.Store(true)
	return w, nil
}

func (w *Writer) Prepare(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, w.writeTimeout)
	defer cancel()
	if err := w.ensureSchema(ctx); err != nil {
		return err
	}
	w.schemaPending.Store(false)
	return nil
}

func (w *Writer) Close() error {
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

func (w *Writer) WriteTelemetry(rec telemetry.Record) error {
	return w.WriteTelemetryContext(context.Background(), rec)
}

func (w *Writer) WriteTelemetryContext(ctx context.Context, rec telemetry.Record) error {
	return w.WriteBatch(ctx, []telemetry.Record{rec})
}

func (w *Writer) WriteBatch(ctx context.Context, records []telemetry.Record) error {
	if w == nil || w.db == nil {
		return nil
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return errWriterClosed
	}
	w.mu.Unlock()
	if w.schemaPending.Load() {
		return telemetry.ErrSinkNotReady
	}
	// Return the write outcome synchronously so the caller can mark the receipt
	// complete only after TDengine has accepted it.
	timeout := w.writeTimeout
	if timeout <= 0 {
		timeout = defaultTDengineWriteTimeout
	}
	writeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	defer w.metrics.ObserveStage("tdengine_write", time.Now())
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
func (*Writer) RejectionReason(err error) string {
	if errors.Is(err, errTDFieldRejected) {
		return "invalid_field"
	}
	var rejected *taoserrors.TaosError
	if errors.As(err, &rejected) && rejected.Code&0xffff == 0x060b {
		return "timestamp_range"
	}
	return ""
}

func (w *Writer) writeRecords(ctx context.Context, records ...telemetry.Record) error {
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
	w.metrics.ObserveTDengineWrite(len(records), err)
	return err
}

func (w *Writer) appendRecord(batch *strings.Builder, rec telemetry.Record) error {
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

func (w *Writer) SchemaPending() bool { return w.schemaPending.Load() }
