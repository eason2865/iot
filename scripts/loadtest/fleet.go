package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
	"iot/internal/contracts"
	"iot/internal/device"
)

const secret = "capacity-device-only"

type meter struct {
	tenant, id, path, telemetry string
	client                      mqtt.Client
}

type fleet struct {
	readInterval               time.Duration
	broker                     string
	pg, td                     *sql.DB
	meters                     []*meter
	http                       *http.Client
	deliveries                 deliveryLedger
	duplicates, failures, lost atomic.Int64
	commandRetries             atomic.Int64
	soak                       bool
	httpRetries                atomic.Int64
}

// Seed identities only. Connections still go through EMQX and Core authentication.
func (f *fleet) seed(ctx context.Context, n int) error {
	hash, err := device.HashSecret(secret)
	if err != nil {
		return err
	}
	tx, err := f.pg.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `INSERT INTO tenants(id,name)
 SELECT 'bench-'||i,'bench' FROM generate_series(0,4) i`); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `WITH registered AS (
 INSERT INTO devices(tenant_id,device_id,product_id,secret_hash,model_version)
 SELECT 'bench-'||(i%5),'meter-'||i,'energy-storage',$2,1 FROM generate_series(0,$1::int-1) i
 RETURNING tenant_id,device_id)
 INSERT INTO device_state(tenant_id,device_id) SELECT * FROM registered`, n, hash); err != nil {
		return err
	}
	return tx.Commit()
}

func wait(token mqtt.Token) error {
	if !token.WaitTimeout(10 * time.Second) {
		return fmt.Errorf("MQTT operation timed out")
	}
	return token.Error()
}

func (f *fleet) connect(i int) error {
	m := &meter{tenant: fmt.Sprintf("bench-%d", i%5), id: fmt.Sprintf("meter-%d", i)}
	m.path = "http://management-api:8080/api/v1/tenants/" + m.tenant + "/devices/" + m.id
	m.telemetry, _ = contracts.BuildTelemetryTopic(m.tenant, m.id)
	command, _ := contracts.BuildCommandTopic(m.tenant, m.id)
	ack, _ := contracts.BuildAckTopic(m.tenant, m.id)
	username, _ := contracts.BuildDeviceUsername(m.tenant, m.id)
	// Paho checks idle connections every 5s. Send a heartbeat before the
	// local EMQX 30s check even if a poll just missed the idle threshold.
	opts := mqtt.NewClientOptions().SetKeepAlive(23 * time.Second).AddBroker(f.broker).SetClientID("load-" + m.id).
		SetUsername(username).SetPassword(secret).SetAutoReconnect(false).SetOrderMatters(false).
		SetConnectTimeout(8 * time.Second).SetWriteTimeout(5 * time.Second)
	// Do not reconnect or retry here. Keep unexpected disconnects visible
	// even when a later connection ramp has already replaced this client.
	opts.SetConnectionLostHandler(func(_ mqtt.Client, err error) {
		if f.lost.Add(1) <= 10 {
			log.Printf("connection_lost tenant=%s device=%s error=%v", m.tenant, m.id, err)
		}
	})
	m.client = mqtt.NewClient(opts)
	f.meters[i] = m
	if err := wait(m.client.Connect()); err != nil {
		return fmt.Errorf("%s connect: %w", m.id, err)
	}
	token := m.client.Subscribe(command, 1, func(c mqtt.Client, msg mqtt.Message) {
		var cmd struct{ ID, TenantID, DeviceID string }
		if json.Unmarshal(msg.Payload(), &cmd) != nil || cmd.ID == "" || cmd.TenantID != m.tenant || cmd.DeviceID != m.id {
			f.failures.Add(1)
			return
		}
		f.deliveries.record(cmd.ID)
		b, _ := json.Marshal(map[string]string{"commandId": cmd.ID, "tenantId": m.tenant, "deviceId": m.id, "status": "acked"})
		if wait(c.Publish(ack, 1, false, b)) != nil {
			f.failures.Add(1)
		}
	})
	if err := wait(token); err != nil {
		return fmt.Errorf("%s subscribe: %w", m.id, err)
	}
	sub, ok := token.(*mqtt.SubscribeToken)
	if !ok || sub.Result()[command] != 1 {
		return fmt.Errorf("%s: MQTT broker did not grant QoS 1 for commands", m.id)
	}
	return nil
}

func (f *fleet) disconnect() {
	var group errgroup.Group
	group.SetLimit(64)
	for _, m := range f.meters {
		if m != nil && m.client.IsConnectionOpen() {
			group.Go(func() error { m.client.Disconnect(100); return nil })
		}
	}
	_ = group.Wait()
}

func (f *fleet) reconnect(ctx context.Context, parallel int) error {
	f.disconnect()
	fmt.Println("reconnect")
	start := time.Now()
	clear(f.meters)
	if err := f.connectMissing(ctx, 0, parallel); err != nil {
		return err
	}
	// During a long ramp, early sessions can drop after SUBACK. Repair only
	// these once. Never retry a refused dial, subscription or business write.
	first := f.live()
	if first < len(f.meters) {
		fmt.Printf("reconnect first_pass=%d missing=%d\n", first, len(f.meters)-first)
		if err := f.connectMissing(ctx, 0, parallel); err != nil {
			return err
		}
	}
	return f.checkConnections(start, len(f.meters), parallel)
}

func (f *fleet) attach(ctx context.Context, target, parallel int) error {
	start := time.Now()
	prev := len(f.meters)
	f.meters = append(f.meters, make([]*meter, target-prev)...)
	if err := f.connectMissing(ctx, prev, parallel); err != nil {
		return err
	}
	return f.checkConnections(start, target-prev, parallel)
}

func (f *fleet) connectMissing(ctx context.Context, from, parallel int) error {
	group, run := errgroup.WithContext(ctx)
	group.SetLimit(parallel)
	for i := from; i < len(f.meters) && run.Err() == nil; i++ {
		if m := f.meters[i]; m != nil && m.client.IsConnectionOpen() {
			continue
		}
		group.Go(func() error {
			if run.Err() != nil {
				return run.Err()
			}
			return f.connect(i)
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

func (f *fleet) checkConnections(start time.Time, added, parallel int) error {
	live, target := f.live(), len(f.meters)
	fmt.Printf("connections target=%d online=%d added=%d parallel=%d seconds=%.2f\n", target, live, added, parallel, time.Since(start).Seconds())
	if live != target {
		for _, m := range f.meters {
			if m != nil && !m.client.IsConnectionOpen() {
				return fmt.Errorf("incomplete connection ramp: first offline device=%s lost=%d", m.id, f.lost.Load())
			}
		}
		return fmt.Errorf("incomplete connection ramp: online=%d target=%d", live, target)
	}
	return nil
}

func (f *fleet) live() int {
	n := 0
	for _, m := range f.meters {
		if m != nil && m.client.IsConnectionOpen() {
			n++
		}
	}
	return n
}

func (m *meter) sample(id string) error {
	b, err := json.Marshal(contracts.Envelope{TenantID: m.tenant, DeviceID: m.id, MsgID: id, Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "v1", Payload: json.RawMessage(`{"soc":50}`)})
	if err != nil {
		return err
	}
	return wait(m.client.Publish(m.telemetry, 1, false, b))
}

// An exhausted gateway request may already have committed. Keep its key
// for read-only reconciliation, never resubmit it as a new command.
type unavailable struct {
	key string
	err error
}

func (e *unavailable) Error() string { return e.err.Error() }
func (e *unavailable) Unwrap() error { return e.err }

func (f *fleet) request(ctx context.Context, m *meter, command bool) (string, error) {
	method, path := http.MethodGet, m.path+"/status"
	var body io.Reader
	if command {
		method, path = http.MethodPost, m.path+"/commands"
		body = bytes.NewBufferString(`{"payload":{"switch":"toggle"}}`)
	}
	req, err := http.NewRequestWithContext(ctx, method, path, body)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+os.Getenv("MANAGEMENT_API_TOKEN"))
	if command {
		req.Header.Set("Content-Type", "application/json")
		// net/http can repeat a replayable request on a broken reused connection.
		// Give each logical command a unique, stable key and count those retries.
		req.Header.Set("Idempotency-Key", uuid.NewString())
	}
	res, err := f.doRequest(req)
	if ctx.Err() == nil && retryableResponse(res, err) {
		if res != nil {
			res.Body.Close()
			err = fmt.Errorf("HTTP %d", res.StatusCode)
		}
		return "", &unavailable{req.Header.Get("Idempotency-Key"), err}
	}
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return "", fmt.Errorf("HTTP %d", res.StatusCode)
	}
	if !command {
		var status struct{ TenantID, DeviceID string }
		if err = json.NewDecoder(res.Body).Decode(&status); err != nil {
			return "", err
		}
		if status.TenantID != m.tenant || status.DeviceID != m.id {
			return "", fmt.Errorf("mismatched status for %s", m.id)
		}
		return "", nil
	}
	// A 201 can precede a broken connection. Read through the HTTP frame
	// boundary even if the decoder could already produce a complete ID.
	// A partial response calls for read-only reconciliation, not another POST.
	const maxReply = 1 << 20
	reply, err := io.ReadAll(io.LimitReader(res.Body, maxReply+1))
	if err != nil {
		return "", &unavailable{req.Header.Get("Idempotency-Key"), err}
	}
	if len(reply) > maxReply {
		return "", &unavailable{req.Header.Get("Idempotency-Key"), errors.New("oversized command response")}
	}
	var out struct{ ID string }
	if err = json.Unmarshal(reply, &out); err != nil {
		return "", &unavailable{req.Header.Get("Idempotency-Key"), err}
	}
	if out.ID == "" {
		return "", &unavailable{req.Header.Get("Idempotency-Key"), errors.New("missing command ID")}
	}
	return out.ID, nil
}

// Retry only safe reads and keyed commands during a soak. Keep the original
// request clock and key even if the first response was lost after commit.
func (f *fleet) doRequest(req *http.Request) (*http.Response, error) {
	for attempt := 0; ; attempt++ {
		current := req
		if req.Method == http.MethodPost {
			var attempts atomic.Int64
			trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) {
				if attempts.Add(1) > 1 {
					f.commandRetries.Add(1)
				}
			}}
			current = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
		}
		res, err := f.http.Do(current)
		if !f.soak || attempt >= 2 || req.Context().Err() != nil || !retryableResponse(res, err) ||
			req.Method != http.MethodGet && (req.Method != http.MethodPost || req.Header.Get("Idempotency-Key") == "" || req.GetBody == nil) {
			return res, err
		}
		status := 0
		if res != nil {
			status = res.StatusCode
			res.Body.Close()
		}
		f.httpRetries.Add(1)
		log.Printf("http_retry method=%s status=%d err=%v", req.Method, status, err)
		select {
		case <-req.Context().Done():
			return nil, req.Context().Err()
		case <-time.After(time.Duration(attempt+1) * 250 * time.Millisecond):
		}
		req = req.Clone(req.Context())
		if req.GetBody != nil {
			req.Body, err = req.GetBody()
			if err != nil {
				return nil, err
			}
		}
	}
}

func retryableResponse(res *http.Response, err error) bool {
	if err != nil {
		var network net.Error
		return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &network) && network.Timeout()
	}
	switch res.StatusCode {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}
