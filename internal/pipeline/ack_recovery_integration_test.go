package pipeline

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"iot/internal/command"
	"iot/internal/contracts"
)

// Use a disposable EMQX with loopback-only access and anonymous MQTT enabled.
func TestMQTTResultRecoveryAfterWorkerReplacement(t *testing.T) {
	broker := os.Getenv("IOT_ACK_TEST_BROKER")
	if broker == "" {
		t.Skip("set IOT_ACK_TEST_BROKER and IOT_POSTGRES_TEST_DSN")
	}
	store := isolatedPostgresStore(t)
	cmd, err := store.CreateCommandWithKey(t.Context(), "t", "d", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	cmd = claimNotice(t, store, cmd.ID)
	cmd, err = store.AdmitCommandDelivery(t.Context(), cmd, command.DeliveryLease)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.MarkCommandSentContext(t.Context(), cmd, time.Minute); err != nil {
		t.Fatal(err)
	}
	ack, _ := json.Marshal(command.AckMessage{CommandID: cmd.ID, TenantID: "t", DeviceID: "d", Status: "acked"})
	receipts := make(chan string, 8)
	device := mqtt.NewClient(mqtt.NewClientOptions().AddBroker(broker).SetClientID(cmd.ID))
	wait := func(token mqtt.Token) {
		t.Helper()
		if !token.WaitTimeout(5*time.Second) || token.Error() != nil {
			t.Fatalf("MQTT: %v", token.Error())
		}
	}
	wait(device.Connect())
	defer device.Disconnect(100)
	wait(device.Subscribe("tenant/t/device/d/ack-receipt", 1, func(_ mqtt.Client, m mqtt.Message) {
		var r contracts.CommandReceipt
		if json.Unmarshal(m.Payload(), &r) == nil {
			receipts <- r.CommandID
		}
	}))
	publish := func() { wait(device.Publish("tenant/t/device/d/ack", 1, false, ack)) }
	publish() // PUBACK while no worker is subscribed.
	start := func(id string, s WorkerStore) (context.CancelFunc, chan error) {
		ctx, cancel := context.WithCancel(t.Context())
		w := NewWorker(WorkerConfig{MQTTBrokerURL: broker, MQTTClientID: cmd.ID + id, AckTopicFilter: contracts.SharedAckTopicFilter}, s, nil, nil)
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx) }()
		select {
		case <-w.acks.ready:
		case <-time.After(6 * time.Second):
			cancel()
			t.Fatal("worker not ready")
		}
		return cancel, done
	}
	stop, failed := start("-old", nil)
	publish() // No durable sink. This worker must exit without a business receipt.
	select {
	case err := <-failed:
		if err == nil {
			t.Fatal("expected persistence failure")
		}
	case <-time.After(8 * time.Second):
		stop()
		t.Fatal("old worker did not exit")
	}
	stop()
	select {
	case <-receipts:
		t.Fatal("premature receipt")
	default:
	}
	if _, err := store.db.Exec(`UPDATE commands SET status='timeout' WHERE id=$1`, cmd.ID); err != nil {
		t.Fatal(err)
	}
	cancel, done := start("-new", store)
	defer func() { cancel(); <-done }()
	for range 2 {
		publish()
		select {
		case id := <-receipts:
			if id != cmd.ID {
				t.Fatal(id)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("missing durable receipt")
		}
	}
	var n int
	var state, result string
	if err := store.db.QueryRow(`SELECT status,result->>'status',(SELECT count(*) FROM command_ack WHERE command_id=$1) FROM commands WHERE id=$1`, cmd.ID).Scan(&state, &result, &n); err != nil || n != 1 || result != "acked" || state != "timeout" {
		t.Fatalf("stored=%s/%s count=%d err=%v", state, result, n, err)
	}
}
