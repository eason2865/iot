package main

import (
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"iot/internal/contracts"
)

// A broker PUBACK is not evidence that the Worker stored the result. Keep
// only outstanding replies in memory, scoped to this run and device session.
type resultKey struct {
	meter *meter
	id    string
}

type pendingResults struct {
	mu      sync.Mutex
	waiting map[resultKey]chan struct{}
	dials   chan struct{}
	active  sync.WaitGroup
	retries atomic.Int64
}

func (f *fleet) handleReceipt(m *meter, body []byte) {
	var receipt contracts.CommandReceipt
	if json.Unmarshal(body, &receipt) != nil || receipt.CommandID == "" {
		f.ackError(m, "", "invalid_receipt", nil)
		return
	}
	key := resultKey{m, receipt.CommandID}
	p := &f.results
	p.mu.Lock()
	if done := p.waiting[key]; done != nil {
		delete(p.waiting, key)
		close(done)
	}
	p.mu.Unlock()
}

func (f *fleet) ackError(m *meter, id, stage string, err error) {
	if f.failures.Add(1) <= 10 {
		log.Printf("ack_error stage=%s tenant=%s device=%s command=%s err=%v", stage, m.tenant, m.id, id, err)
	}
}

func (f *fleet) handleCommand(m *meter, client mqtt.Client, body []byte) {
	var cmd struct{ ID, TenantID, DeviceID string }
	if json.Unmarshal(body, &cmd) != nil || cmd.ID == "" || cmd.TenantID != m.tenant || cmd.DeviceID != m.id {
		f.ackError(m, "", "invalid_command", nil)
		return
	}
	f.deliveries.record(cmd.ID)
	key := resultKey{m, cmd.ID}
	p := &f.results
	p.mu.Lock()
	defer p.mu.Unlock()
	if m.stopping || len(p.waiting) >= 10000 {
		f.ackError(m, cmd.ID, "unavailable", nil)
		return
	}
	// A repeated downlink was already counted by the delivery ledger.
	if p.waiting[key] != nil {
		return
	}
	if p.waiting == nil {
		p.waiting = make(map[resultKey]chan struct{})
		p.dials = make(chan struct{}, 8)
	}
	done := make(chan struct{})
	p.waiting[key] = done
	p.active.Go(func() { f.sendResult(key, client, done) })
}

// Share a connection across pending results for one meter. Limit concurrent
// authentication after an outage to the same rate of admission as the ramp.
func (f *fleet) restoreSession(m *meter) error {
	_, err, _ := m.recovery.Do("session", func() (any, error) {
		if m.client().IsConnectionOpen() {
			return nil, nil
		}
		select {
		case f.results.dials <- struct{}{}:
			defer func() { <-f.results.dials }()
			return nil, f.openSession(m)
		case <-time.After(5 * time.Second):
			return nil, fmt.Errorf("waiting for a recovery dial slot")
		}
	})
	return err
}

// Keep the MQTT callback short. Receipt delivery and the Paho token can
// complete in either order. A retry never repeats command execution.
func (f *fleet) sendResult(key resultKey, client mqtt.Client, done <-chan struct{}) {
	m := key.meter
	topic, _ := contracts.BuildAckTopic(m.tenant, m.id)
	body, _ := json.Marshal(map[string]string{"commandId": key.id, "tenantId": m.tenant, "deviceId": m.id, "status": "acked"})
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			select {
			case <-done:
				return
			case <-time.After(5 * time.Second):
			}
			if err := f.restoreSession(m); err != nil {
				f.ackError(m, key.id, "reconnect", err)
				continue
			}
			select {
			case <-done:
				return
			default:
				client = m.client()
				f.results.retries.Add(1)
			}
		}
		start := time.Now()
		token := client.Publish(topic, 1, false, body)
		queued := time.Now()
		if err := wait(token); err != nil {
			f.ackError(m, key.id, "publish", fmt.Errorf("enqueue=%s puback=%s: %w", queued.Sub(start), time.Since(queued), err))
		}
	}
	select {
	case <-done:
		return
	case <-time.After(5 * time.Second):
	}
	p := &f.results
	p.mu.Lock()
	if p.waiting[key] == done {
		delete(p.waiting, key)
		f.ackError(m, key.id, "receipt_timeout", nil)
	}
	p.mu.Unlock()
}
