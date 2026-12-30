package tdengine

import (
	"context"
	"database/sql"
	"fmt"
)

// DefaultTable is shared by the reader, writer and load verification.
const DefaultTable = "telemetry"

// TDengine uses its own SQL dialect. Prepare the configured database and both
// supertables together, including when the worker reconnects to a cold sink.
func (w *Writer) ensureSchema(ctx context.Context) error {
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

func (w *Writer) requireMessageKey(ctx context.Context, table string) error {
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
