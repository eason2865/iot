package main

import (
	"database/sql"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
)

// A proxy can return a timeout even after the command committed. The
// reconciliation read must not match a key for another tenant or device.
func TestReconcileGatewayTimeout(t *testing.T) {
	dsn := os.Getenv("IOT_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("requires test PostgreSQL")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err = db.ExecContext(t.Context(), "CREATE TEMP TABLE commands(tenant_id text,device_id text,idempotency_key text UNIQUE,id text)"); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := db.ExecContext(t.Context(), "INSERT INTO pg_temp.commands VALUES ('a','d',$1,'cmd') ON CONFLICT DO NOTHING", r.Header.Get("Idempotency-Key")); err != nil {
			t.Error(err)
		}
		w.WriteHeader(http.StatusGatewayTimeout)
	}))
	defer srv.Close()
	f := fleet{soak: true, http: srv.Client(), pg: db}
	m := &meter{tenant: "a", id: "d", path: srv.URL}
	_, err = f.request(t.Context(), m, true)
	var failure *unavailable
	if !errors.As(err, &failure) || failure.key == "" || f.httpRetries.Load() != 2 {
		t.Fatalf("request error: %v", err)
	}
	var count int
	if err := db.QueryRowContext(t.Context(), "SELECT count(*) FROM pg_temp.commands").Scan(&count); err != nil || count != 1 {
		t.Fatalf("count=%d err=%v", count, err)
	}
	for _, tc := range []struct{ tenant, device, want string }{{"a", "d", "cmd"}, {"b", "d", ""}, {"a", "x", ""}} {
		got, err := f.findCommand(t.Context(), &meter{tenant: tc.tenant, id: tc.device}, failure.key)
		if err != nil || got != tc.want {
			t.Errorf("%+v got=%s err=%v", tc, got, err)
		}
	}
}

func TestDeliveryLedgerAcrossWindows(t *testing.T) {
	dsn := os.Getenv("IOT_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("requires test PostgreSQL")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	f := fleet{}
	if err := f.deliveries.open(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	defer f.deliveries.conn.Close()
	const id = "019b0000-0000-7000-8000-000000000001"
	for i := range 3 {
		f.deliveries.record(id)
		if i == 1 {
			f.deliveries.record(id)
		}
		err := f.checkDeliveries(t.Context())
		if (i == 0) != (err == nil) {
			t.Fatalf("window=%d error=%v", i, err)
		}
	}
	if n := f.duplicates.Load(); n != 3 {
		t.Fatalf("duplicates=%d", n)
	}
}

// A gateway can finish the transaction and lose the response after the status
// line. Even a complete JSON value does not prove a complete HTTP body.
func TestReconcileTruncatedCreated(t *testing.T) {
	dsn := os.Getenv("IOT_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("requires test PostgreSQL")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err = db.ExecContext(t.Context(), "CREATE TEMP TABLE commands(tenant_id text,device_id text,idempotency_key text PRIMARY KEY,id text)"); err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{`{"id":"cmd`, `{"id":"cmd"}`} {
		t.Run(body, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if _, err := db.ExecContext(t.Context(), "INSERT INTO pg_temp.commands VALUES ('a','d',$1,'cmd')", r.Header.Get("Idempotency-Key")); err != nil {
					t.Error(err)
				}
				w.Header().Set("Content-Length", "50")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(body))
			}))
			defer srv.Close()
			f := fleet{soak: true, http: srv.Client(), pg: db}
			m := &meter{tenant: "a", id: "d", path: srv.URL}
			id, err := f.request(t.Context(), m, true)
			var failed *unavailable
			if id != "" || !errors.As(err, &failed) || failed.key == "" || !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("id=%q err=%v", id, err)
			}
			if got, err := f.findCommand(t.Context(), m, failed.key); err != nil || got != "cmd" || calls.Load() != 1 {
				t.Fatalf("id=%q requests=%d error=%v", got, calls.Load(), err)
			}
		})
	}
}
