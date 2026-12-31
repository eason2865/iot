package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"

	"iot/internal/contracts"
	"iot/internal/device"
)

const secret = "capacity-device-only"

type meter struct {
	tenant, id, path, telemetry string
	session                     atomic.Value // mqtt.Client, published only after both subscriptions succeed
	recovery                    singleflight.Group
	stopping                    bool // guarded by fleet.results.mu
}

func (m *meter) client() mqtt.Client { return m.session.Load().(mqtt.Client) }

type fleet struct {
	dial                       mqtt.OpenConnectionFunc
	readCursor                 atomic.Uint64
	readCoverage               sync.Map
	uniqueReads                atomic.Int64
	readInterval               time.Duration
	broker                     string
	pg, td                     *sql.DB
	meters                     []*meter
	http                       *http.Client
	deliveries                 deliveryLedger
	results                    pendingResults
	duplicates, failures, lost atomic.Int64
	commandRetries             atomic.Int64
	soak                       bool
	httpRetries                atomic.Int64
}

// Coverage spans sessions. Holding a *meter here would also keep every
// disconnected Paho client and its handlers alive during the reconnect ramp.
func (f *fleet) recordRead(m *meter) {
	if _, seen := f.readCoverage.LoadOrStore(m.path, struct{}{}); !seen {
		f.uniqueReads.Add(1)
	}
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

// Disable formatting of discarded Paho debug logs on every heartbeat.
var meterLogger = slog.New(slog.DiscardHandler)

func (f *fleet) connect(i int) error {
	m := &meter{tenant: fmt.Sprintf("bench-%d", i%5), id: fmt.Sprintf("meter-%d", i)}
	m.path = "http://management-api:8080/api/v1/tenants/" + m.tenant + "/devices/" + m.id
	m.telemetry, _ = contracts.BuildTelemetryTopic(m.tenant, m.id)
	if err := f.openSession(m); err != nil {
		return err
	}
	f.meters[i] = m
	return nil
}

func (f *fleet) openSession(m *meter) error {
	username, _ := contracts.BuildDeviceUsername(m.tenant, m.id)
	// Paho checks idle connections every 5s. Send a heartbeat before the
	// local EMQX 30s check even if a poll just missed the idle threshold.
	opts := mqtt.NewClientOptions().SetLogger(meterLogger).SetKeepAlive(23 * time.Second).AddBroker(f.broker).SetClientID("load-" + m.id).
		SetUsername(username).SetPassword(secret).SetAutoReconnect(false).SetProtocolVersion(4).SetCustomOpenConnectionFn(f.dial).
		SetConnectTimeout(8 * time.Second).SetWriteTimeout(5 * time.Second)
	// Only a pending result may re-open a failed session. The original
	// disconnect must still fail the run.
	opts.SetConnectionLostHandler(func(_ mqtt.Client, err error) {
		if f.lost.Add(1) <= 10 {
			log.Printf("connection_lost tenant=%s device=%s error=%v", m.tenant, m.id, err)
		}
	})
	client := mqtt.NewClient(opts)
	if err := wait(client.Connect()); err != nil {
		return fmt.Errorf("%s connect: %w", m.id, err)
	}
	command, _ := contracts.BuildCommandTopic(m.tenant, m.id)
	receipt, _ := contracts.BuildDeviceTopic(m.tenant, m.id, contracts.TopicSuffixAckReceipt)
	token := client.SubscribeMultiple(map[string]byte{command: 1, receipt: 1}, func(_ mqtt.Client, msg mqtt.Message) {
		switch msg.Topic() {
		case receipt:
			f.handleReceipt(m, msg.Payload())
		case command:
			f.handleCommand(m, client, msg.Payload())
		}
	})
	if err := wait(token); err != nil {
		client.Disconnect(100)
		return fmt.Errorf("%s subscribe: %w", m.id, err)
	}
	sub, ok := token.(*mqtt.SubscribeToken)
	if !ok || sub.Result()[command] != 1 || sub.Result()[receipt] != 1 {
		client.Disconnect(100)
		return fmt.Errorf("%s: MQTT broker did not grant QoS 1 for commands and receipts", m.id)
	}
	m.session.Store(client)
	return nil
}

func (f *fleet) disconnect() {
	// Stop admitting results before waiting. Receipts are still accepted until
	// all in-flight publications have completed.
	f.results.mu.Lock()
	for _, m := range f.meters {
		if m != nil {
			m.stopping = true
		}
	}
	f.results.mu.Unlock()
	f.results.active.Wait()
	var group errgroup.Group
	group.SetLimit(64)
	for _, m := range f.meters {
		if m != nil && m.client().IsConnectionOpen() {
			group.Go(func() error { m.client().Disconnect(100); return nil })
		}
	}
	_ = group.Wait()
}

func (f *fleet) reconnect(ctx context.Context, parallel int) error {
	f.disconnect()
	if err := f.deliveryError(); err != nil {
		return err
	}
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

func (f *fleet) deliveryError() error {
	lost, failed := f.lost.Load(), f.failures.Load()
	if lost != 0 || failed != 0 {
		return fmt.Errorf("device disconnected or ack failed: connection_losses=%d ack_errors=%d ack_retries=%d", lost, failed, f.results.retries.Load())
	}
	return nil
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
		if m := f.meters[i]; m != nil && m.client().IsConnectionOpen() {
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
			if m != nil && !m.client().IsConnectionOpen() {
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
		if m != nil && m.client().IsConnectionOpen() {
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
	return wait(m.client().Publish(m.telemetry, 1, false, b))
}
