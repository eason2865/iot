package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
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
	pg, td                     *sql.DB
	meters                     []*meter
	http                       *http.Client
	deliveries                 sync.Map
	duplicates, failures, lost atomic.Int64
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
	opts := mqtt.NewClientOptions().AddBroker("tcp://emqx:1883").SetClientID("load-" + m.id).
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
	return wait(m.client.Subscribe(command, 1, func(c mqtt.Client, msg mqtt.Message) {
		var cmd struct{ ID, TenantID, DeviceID string }
		if json.Unmarshal(msg.Payload(), &cmd) != nil || cmd.ID == "" || cmd.TenantID != m.tenant || cmd.DeviceID != m.id {
			f.failures.Add(1)
			return
		}
		if _, loaded := f.deliveries.LoadOrStore(cmd.ID, true); loaded {
			f.duplicates.Add(1)
		}
		b, _ := json.Marshal(map[string]string{"commandId": cmd.ID, "tenantId": m.tenant, "deviceId": m.id, "status": "acked"})
		if wait(c.Publish(ack, 1, false, b)) != nil {
			f.failures.Add(1)
		}
	}))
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

func (f *fleet) attach(ctx context.Context, target, parallel int) error {
	start := time.Now()
	prev := len(f.meters)
	f.meters = append(f.meters, make([]*meter, target-prev)...)
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(parallel)
	for i := prev; i < target && ctx.Err() == nil; i++ {
		group.Go(func() error { return f.connect(i) })
	}
	err := group.Wait()
	live := f.live()
	fmt.Printf("connections target=%d online=%d added=%d parallel=%d seconds=%.2f\n", target, live, target-prev, parallel, time.Since(start).Seconds())
	if err != nil {
		return err
	}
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
	}
	res, err := f.http.Do(req)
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
	var out struct{ ID string }
	if err = json.NewDecoder(res.Body).Decode(&out); err != nil {
		return "", err
	}
	if out.ID == "" {
		return "", fmt.Errorf("missing command ID")
	}
	return out.ID, nil
}
