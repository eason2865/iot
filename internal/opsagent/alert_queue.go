package opsagent

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"iot/internal/runtimeconfig"

	"github.com/jackc/pgx/v5/pgtype"
	_ "github.com/jackc/pgx/v5/stdlib"
)

type alertQueue struct {
	db                  *sql.DB
	token, consoleToken string
	outputs             reportOutputs
	wake                chan struct{}
}

func newAlertQueue(s *Server) (*alertQueue, error) {
	dsn, token := os.Getenv("OPS_ALERT_DSN"), os.Getenv("OPS_GRAFANA_TOKEN")
	consoleToken := os.Getenv("OPS_ALERT_CONSOLE_TOKEN")
	outputs, err := reportOutputsFromEnv()
	if err != nil {
		return nil, err
	}
	if dsn == "" && token == "" && consoleToken == "" && len(outputs.channels()) == 0 {
		return nil, nil
	}
	if dsn == "" || token == "" || strings.ContainsAny(token, " \t\r\n") || s.prometheus == "" {
		return nil, errors.New("alert analysis requires a queue DSN, Grafana bearer token and Prometheus URL")
	}
	if consoleToken == "" && len(outputs.channels()) == 0 {
		return nil, errors.New("configure a report destination or platform alert access")
	}
	if consoleToken != "" && (len(consoleToken) < 32 || strings.ContainsAny(consoleToken, " \t\r\n") || consoleToken == token) {
		return nil, errors.New("invalid platform alert credential")
	}
	for _, cred := range s.tenants {
		if token == cred.OperatorToken || token == cred.ManagementToken || (consoleToken != "" && (consoleToken == cred.OperatorToken || consoleToken == cred.ManagementToken)) {
			return nil, errors.New("platform credentials must be distinct from tenant credentials")
		}
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, errors.New("invalid alert queue connection settings")
	}
	if err := runtimeconfig.ConfigurePostgresPool(db, 5); err != nil {
		db.Close()
		return nil, err
	}
	return &alertQueue{db: db, token: token, consoleToken: consoleToken, outputs: outputs, wake: make(chan struct{}, alertWorkers)}, nil
}

type grafanaAlert struct {
	Status, Fingerprint string
	StartsAt, EndsAt    time.Time
	Labels              map[string]string
}
type alertEvent struct {
	Rule    string    `json:"rule"`
	Service string    `json:"service"`
	Stage   string    `json:"stage,omitempty"`
	Status  string    `json:"status"`
	At      time.Time `json:"at"`
}
type queuedEvent struct {
	id    string
	event alertEvent
}

func (q *alertQueue) receive(w http.ResponseWriter, r *http.Request) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || len(r.Header.Values("Authorization")) != 1 || subtle.ConstantTimeCompare([]byte(token), []byte(q.token)) != 1 {
		http.Error(w, "invalid Grafana credential", 401)
		return
	}
	var payload struct {
		Alerts          []grafanaAlert
		TruncatedAlerts int
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(&payload); err != nil || dec.Decode(new(any)) != io.EOF || len(payload.Alerts) == 0 || len(payload.Alerts) > 128 || payload.TruncatedAlerts != 0 {
		http.Error(w, "invalid or truncated Grafana alert group", 400)
		return
	}
	var events []queuedEvent
	for _, a := range payload.Alerts {
		// Grafana can copy rule labels onto its own datasource-health alerts.
		name := a.Labels["alertname"]
		if name == "DatasourceNoData" || name == "DatasourceError" {
			continue
		}
		rule := a.Labels["rule_uid"]
		if rule == "" {
			rule = ruleByTitle[name]
		}
		if _, supported := alertRules[rule]; !supported {
			continue
		}
		if a.Fingerprint == "" || len(a.Fingerprint) > 128 || a.StartsAt.IsZero() || (a.Status != "firing" && a.Status != "resolved") {
			http.Error(w, "invalid alert identity", 400)
			return
		}
		e := makeEvent(rule, a)
		if e.At.IsZero() || e.At.Before(a.StartsAt) {
			http.Error(w, "invalid alert time", 400)
			return
		}
		sum := sha256.Sum256([]byte(rule + "\x00" + a.Fingerprint + "\x00" + a.StartsAt.UTC().Format(time.RFC3339Nano) + "\x00" + a.Status))
		events = append(events, queuedEvent{hex.EncodeToString(sum[:]), e})
	}
	if len(events) == 0 {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if err := q.enqueue(ctx, events); err != nil {
		http.Error(w, "queue unavailable", 503)
		return
	}
	select {
	case q.wake <- struct{}{}:
	default:
	}
	w.WriteHeader(http.StatusAccepted)
}

func (q *alertQueue) enqueue(ctx context.Context, events []queuedEvent) error {
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	channels := q.outputs.channels()
	for _, j := range events {
		data, err := json.Marshal(j.event)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO ops_alert_jobs(event_id,event,channel_count,pending_channels,event_at) VALUES ($1,$2,cardinality($3::text[]),$3,$4) ON CONFLICT DO NOTHING", j.id, data, channels, j.event.At); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// RunAlerts processes only committed webhook deliveries. Leases and event IDs
// are shared across replicas. Cancellation leaves interrupted work retryable.
func (s *Server) RunAlerts(ctx context.Context) {
	q := s.alerts
	if q == nil {
		return
	}
	defer q.db.Close()
	var workers sync.WaitGroup
	for range alertWorkers {
		workers.Go(func() { s.consumeAlerts(ctx) })
	}
	defer workers.Wait()
	sweep := time.NewTicker(time.Hour)
	defer sweep.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-sweep.C:
			clean, cancel := context.WithTimeout(ctx, 4*time.Second)
			_, err := q.db.ExecContext(clean, "DELETE FROM ops_alert_jobs WHERE finished_at < now() - interval '7 days'")
			cancel()
			if err != nil && ctx.Err() == nil {
				log.Print("alert queue retention cleanup failed")
			}
		}
	}
}

// Claim just one job per lane so the 90s lease never includes local queue time.
const alertWorkers = 2

func (q *alertQueue) metrics(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	var age float64
	err := q.db.QueryRowContext(ctx, `SELECT greatest(0, extract(epoch FROM now()-min(available_at))) FROM ops_alert_jobs WHERE finished_at IS NULL AND available_at<=now()`).Scan(&age)
	if err != nil {
		http.Error(w, "alert queue unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "# HELP iot_ops_alert_ready_age_seconds Seconds since the oldest due alert became claimable.\n# TYPE iot_ops_alert_ready_age_seconds gauge\niot_ops_alert_ready_age_seconds %g\n", age)
}

func (s *Server) consumeAlerts(ctx context.Context) {
	q := s.alerts
	poll := time.NewTicker(time.Second)
	defer poll.Stop()
	for ctx.Err() == nil {
		worked, err := s.processAlert(ctx)
		if err != nil && ctx.Err() == nil {
			log.Print("alert queue processing unavailable")
		}
		if worked && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-q.wake:
		case <-poll.C:
		}
	}
}

// Budget is counted at claim time, including a lease lost to a crash.
const maxAlertClaims = 6

func (s *Server) processAlert(parent context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(parent, 65*time.Second)
	defer cancel()
	q := s.alerts
	var id string
	var stored []byte
	var raw []byte
	var pending []string
	var attempt int
	var finalized bool
	err := q.db.QueryRowContext(ctx, `WITH picked AS (
 SELECT event_id FROM ops_alert_jobs WHERE finished_at IS NULL AND available_at<=now()
 ORDER BY available_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED)
 UPDATE ops_alert_jobs j SET
 attempts=LEAST(j.attempts+1,$1),
 finished_at=CASE WHEN j.attempts >= $1 THEN now() END,
 delivery_unknown=j.attempts >= $1 AND (j.report IS NULL OR cardinality(j.pending_channels)>0),
 available_at=now()+interval '90 seconds'
 FROM picked WHERE j.event_id=picked.event_id RETURNING j.event_id,j.event,j.report,j.attempts,j.pending_channels,j.finished_at IS NOT NULL`, maxAlertClaims).Scan(&id, &raw, &stored, &attempt, pgtype.NewMap().SQLScanner(&pending), &finalized)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if finalized {
		return true, nil
	}
	var event alertEvent
	if err = json.Unmarshal(raw, &event); err != nil {
		return true, err
	}
	var analysis alertAnalysis
	if len(stored) > 0 {
		if err := json.Unmarshal(stored, &analysis); err != nil {
			return true, err
		}
	} else {
		// Keep time for durable report storage and independent channel acknowledgements.
		analyze, cancelAnalysis := context.WithTimeout(ctx, 45*time.Second)
		analysis = s.analyzeAlert(analyze, event)
		cancelAnalysis()
		stored, err = json.Marshal(analysis)
		if err != nil {
			return true, err
		}
		result, err := q.db.ExecContext(ctx, "UPDATE ops_alert_jobs SET report=$3 WHERE event_id=$1 AND attempts=$2 AND finished_at IS NULL", id, attempt, stored)
		if err != nil {
			return true, err
		}
		if n, _ := result.RowsAffected(); n != 1 {
			return true, nil
		}
	}
	report := alertReport{EventID: id, Alert: event, Summary: alertTitle(event.Rule, english(ctx)), Analysis: analysis.notification(event)}
	for _, channel := range pending {
		if err := q.outputs.send(ctx, s, channel, report); err != nil {
			if ctx.Err() != nil {
				return true, ctx.Err()
			}
			log.Printf("alert supplement delivery failed: event=%s channel=%s attempt=%d", id, channel, attempt)
			continue
		}
		// Persist each acknowledgement before starting the next channel.
		result, err := q.db.ExecContext(ctx, `UPDATE ops_alert_jobs SET pending_channels=array_remove(pending_channels,$3)
 WHERE event_id=$1 AND attempts=$2 AND finished_at IS NULL`, id, attempt, channel)
		if err != nil {
			return true, err
		}
		if n, _ := result.RowsAffected(); n != 1 {
			return true, nil
		}
	}
	_, err = q.db.ExecContext(ctx, `UPDATE ops_alert_jobs SET
 finished_at=CASE WHEN cardinality(pending_channels)=0 OR attempts>=$4 THEN now() END,
 available_at=now()+$3 * interval '1 second' WHERE event_id=$1 AND attempts=$2 AND finished_at IS NULL`, id, attempt, 10<<min(attempt-1, 5), maxAlertClaims)
	return true, err
}
