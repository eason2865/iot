package main

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
)

// Keep the exact run-wide set on the disposable database, not in every
// client's heap. The temporary table is private to one pinned connection.
type deliveryLedger struct {
	conn     *sql.Conn
	mu       sync.Mutex
	pending  []string
	overflow bool
}

func (l *deliveryLedger) open(ctx context.Context, db *sql.DB) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	if _, err = conn.ExecContext(ctx, "CREATE TEMP TABLE load_deliveries(id uuid PRIMARY KEY)"); err != nil {
		conn.Close()
		return err
	}
	l.conn = conn
	return nil
}

func (l *deliveryLedger) record(id string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	// Two overlapping windows, plus room for duplicates. Never silently evict.
	if len(l.pending) >= 150000 {
		l.overflow = true
		return
	}
	l.pending = append(l.pending, id)
}

func (l *deliveryLedger) flush(ctx context.Context) (int64, error) {
	l.mu.Lock()
	ids, overflow := l.pending, l.overflow
	l.pending = nil
	l.mu.Unlock()
	if overflow {
		return 0, fmt.Errorf("delivery tracking capacity exceeded")
	}
	if len(ids) == 0 {
		return 0, nil
	}
	result, err := l.conn.ExecContext(ctx, `INSERT INTO pg_temp.load_deliveries SELECT unnest($1::text[])::uuid ON CONFLICT DO NOTHING`, ids)
	if err != nil {
		return 0, fmt.Errorf("record command deliveries: %w", err)
	}
	n, err := result.RowsAffected()
	return int64(len(ids)) - n, err
}

func (f *fleet) checkDeliveries(ctx context.Context) error {
	duplicates, err := f.deliveries.flush(ctx)
	if err != nil {
		return err
	}
	if n := f.duplicates.Add(duplicates); n > 0 {
		return fmt.Errorf("duplicate_deliveries=%d", n)
	}
	return nil
}
