package main

import (
	"database/sql"
	"os"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"iot/internal/contracts"
)

func TestRepeatedDeliveryAcrossMQTTWindows(t *testing.T) {
	broker, dsn := os.Getenv("IOT_ACK_TEST_BROKER"), os.Getenv("IOT_POSTGRES_TEST_DSN")
	if broker == "" || dsn == "" {
		t.Skip("requires disposable MQTT broker and PostgreSQL")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	f := fleet{broker: broker, meters: make([]*meter, 1)}
	if err := f.deliveries.open(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	defer f.deliveries.conn.Close()
	defer f.disconnect()
	if err := f.connect(0); err != nil {
		t.Fatal(err)
	}

	c := mqtt.NewClient(mqtt.NewClientOptions().AddBroker(broker).SetClientID("load-delivery-test").SetAutoReconnect(false))
	if err := wait(c.Connect()); err != nil {
		t.Fatal(err)
	}
	defer c.Disconnect(100)
	down, _ := contracts.BuildCommandTopic("bench-0", "meter-0")
	ack, _ := contracts.BuildAckTopic("bench-0", "meter-0")
	receipt, _ := contracts.BuildDeviceTopic("bench-0", "meter-0", contracts.TopicSuffixAckReceipt)
	received := make(chan struct{}, 3)
	if err := wait(c.Subscribe(ack, 1, func(mqtt.Client, mqtt.Message) { received <- struct{}{} })); err != nil {
		t.Fatal(err)
	}
	send := func() {
		t.Helper()
		if err := wait(c.Publish(down, 1, false, `{"id":"16d34513-c988-4ab1-b750-09440b9ac001","tenantId":"bench-0","deviceId":"meter-0"}`)); err != nil {
			t.Fatal(err)
		}
		select {
		case <-received:
			if err := wait(c.Publish(receipt, 1, false, `{"commandId":"16d34513-c988-4ab1-b750-09440b9ac001"}`)); err != nil {
				t.Fatal(err)
			}
			f.results.active.Wait()
			if err := f.deliveryError(); err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("missing device ACK")
		}
	}
	send()
	send()
	if err := f.checkDeliveries(t.Context()); err == nil || f.duplicates.Load() != 1 {
		t.Fatalf("first window: %v", err)
	}
	send()
	if err := f.checkDeliveries(t.Context()); err == nil || f.duplicates.Load() != 2 {
		t.Fatalf("second window: %v", err)
	}
}
