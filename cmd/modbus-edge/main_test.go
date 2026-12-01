package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"iot/internal/contracts"
)

type captureBroker struct {
	mqtt.Client
	messages []contracts.Envelope
	t        *testing.T
}

func (*captureBroker) IsConnected() bool { return true }
func (b *captureBroker) Publish(topic string, qos byte, retained bool, data any) mqtt.Token {
	b.t.Helper()
	if topic != "tenant/station/device/bms/telemetry" || qos != 1 || retained {
		b.t.Fatalf("unexpected delivery %s %d %v", topic, qos, retained)
	}
	env, err := contracts.ParseEnvelope(data.([]byte))
	if err != nil {
		b.t.Fatal(err)
	}
	b.messages = append(b.messages, env)
	done := make(chan struct{})
	close(done)
	return immediateAck{done: done}
}

type immediateAck struct {
	mqtt.Token
	done chan struct{}
}

func (ack immediateAck) Done() <-chan struct{} { return ack.done }
func (immediateAck) Error() error              { return nil }

func TestRevokedProfileStopsFieldReadsAndTelemetry(t *testing.T) {
	var requests atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenant, secret, ok := r.BasicAuth()
		if r.URL.Path != "/device-api/v1/tenants/station/devices/bms/access" || !ok || tenant != "station" || secret != "device-only" {
			http.Error(w, "wrong identity", 400)
			return
		}
		if requests.Add(1) > 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = io.WriteString(w, `{"productId":"energy-storage","protocol":"modbus-tcp","unitId":17,"registers":[{"metric":"soc","address":0,"table":"input","encoding":"uint16","scale":0.1}]}`)
	}))
	defer api.Close()
	field, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var reads atomic.Int32
	done := make(chan struct{})
	defer func() { field.Close(); <-done }()
	go func() {
		defer close(done)
		for {
			conn, err := field.Accept()
			if err != nil {
				return
			}
			reads.Add(1)
			var req [12]byte
			if _, err := io.ReadFull(conn, req[:]); err == nil {
				_, _ = conn.Write([]byte{0, 1, 0, 0, 0, 5, 17, 4, 2, 3, 57})
			}
			conn.Close()
		}
	}()
	t.Setenv("EDGE_API_URL", api.URL)
	t.Setenv("EDGE_MQTT_URL", "tcp://127.0.0.1:1883")
	t.Setenv("EDGE_TENANT_ID", "station")
	t.Setenv("EDGE_DEVICE_ID", "bms")
	t.Setenv("EDGE_DEVICE_SECRET", "device-only")
	t.Setenv("EDGE_POLL_INTERVAL", "1s")
	t.Setenv("MODBUS_ENDPOINT", field.Addr().String())
	c, err := configure()
	if err != nil {
		t.Fatal(err)
	}
	defer c.http.CloseIdleConnections()
	broker := &captureBroker{t: t}
	c.mqtt = broker
	if err := c.collect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.collect(context.Background()); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("revoked profile: %v", err)
	}
	if requests.Load() != 2 || reads.Load() != 1 || len(broker.messages) != 1 {
		t.Fatalf("profile reads=%d field reads=%d messages=%d", requests.Load(), reads.Load(), len(broker.messages))
	}
	env := broker.messages[0]
	var fields map[string]float64
	if err := json.Unmarshal(env.Payload, &fields); err != nil || fields["soc"] != 82.5 || env.ProductID != "energy-storage" || env.TenantID != "station" || env.DeviceID != "bms" {
		t.Fatalf("invalid sample %+v", env)
	}
}
