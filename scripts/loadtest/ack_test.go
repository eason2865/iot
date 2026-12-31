package main

import (
	"bytes"
	"net"
	"net/url"
	"testing"
	"testing/synctest"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/eclipse/paho.mqtt.golang/packets"
)

func TestMeterRecoversMissingResult(t *testing.T) {
	for _, name := range []string{"broker_confirmed", "connection_lost", "heartbeat_timeout", "receipt_timeout"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				exerciseMissingResult(t, name)
			})
		})
	}
}

func exerciseMissingResult(t *testing.T, name string) {
	dials := make(chan net.Conn, 1)
	f := fleet{broker: "tcp://broker:1883", meters: make([]*meter, 1)}
	f.dial = func(_ *url.URL, _ mqtt.ClientOptions) (net.Conn, error) {
		c, s := net.Pipe()
		dials <- s
		return c, nil
	}
	defer f.disconnect()
	accept := func() net.Conn {
		t.Helper()
		select {
		case conn := <-dials:
			if err := conn.SetDeadline(time.Now().Add(55 * time.Second)); err != nil {
				t.Fatal(err)
			}
			if _, err := packets.ReadPacket(conn); err != nil {
				t.Fatal(err)
			}
			grantSubscription(t, conn, 1)
			return conn
		case <-time.After(20 * time.Second):
			t.Fatal("missing MQTT connection")
		}
		return nil
	}
	ready := make(chan error, 1)
	go func() { ready <- f.connect(0) }()
	conn := accept()
	if err := <-ready; err != nil {
		t.Fatal(err)
	}
	if name == "heartbeat_timeout" {
		ping, err := packets.ReadPacket(conn)
		if err != nil || ping == nil {
			t.Fatalf("reading PINGREQ: %v %v", ping, err)
		}
		if _, ok := ping.(*packets.PingreqPacket); !ok {
			t.Fatalf("want ping, got %T", ping)
		}
		// No PINGRESP. Deliver a command while the heartbeat is in flight.
		time.Sleep(6 * time.Second)
	}
	const topic = "tenant/bench-0/device/meter-0/"
	cmd := packets.NewControlPacket(packets.Publish).(*packets.PublishPacket)
	cmd.TopicName = topic + "command"
	cmd.Qos = 1
	cmd.MessageID = 48
	cmd.Payload = []byte(`{"id":"16d34513-c988-4ab1-b750-09440b9ac001","tenantId":"bench-0","deviceId":"meter-0"}`)
	if err := cmd.Write(conn); err != nil {
		t.Fatal(err)
	}
	readAck := func() *packets.PublishPacket {
		t.Helper()
		for {
			packet, err := packets.ReadPacket(conn)
			if err != nil {
				t.Fatalf("missing device result: %v", err)
			}
			if _, ok := packet.(*packets.PubackPacket); ok {
				continue
			}
			result, ok := packet.(*packets.PublishPacket)
			if !ok || result.TopicName != topic+"ack" || result.Qos != 1 {
				t.Fatalf("unexpected packet %v", packet)
			}
			return result
		}
	}
	first := readAck()
	confirm := func(id uint16) {
		t.Helper()
		puback := packets.NewControlPacket(packets.Puback).(*packets.PubackPacket)
		puback.MessageID = id
		if err := puback.Write(conn); err != nil {
			t.Fatal(err)
		}
	}
	drop := name == "connection_lost" || name == "heartbeat_timeout"
	switch name {
	case "connection_lost":
		conn.Close()
		conn = accept()
	case "heartbeat_timeout":
		conn = accept()
	default:
		confirm(first.MessageID)
	}
	retry := readAck()
	if !bytes.Equal(first.Payload, retry.Payload) {
		t.Fatal("retry changed result")
	}
	confirm(retry.MessageID)
	if name == "receipt_timeout" {
		// Neither a receipt for another result nor a receipt on a
		// different device session may clear this reply.
		f.handleReceipt(f.meters[0], []byte(`{"commandId":"another"}`))
		f.handleReceipt(&meter{}, []byte(`{"commandId":"16d34513-c988-4ab1-b750-09440b9ac001"}`))
		confirm(readAck().MessageID)
	} else {
		receipt := packets.NewControlPacket(packets.Publish).(*packets.PublishPacket)
		receipt.TopicName = topic + "ack-receipt"
		receipt.Payload = []byte(`{"commandId":"16d34513-c988-4ab1-b750-09440b9ac001"}`)
		if err := receipt.Write(conn); err != nil {
			t.Fatal(err)
		}
	}
	f.results.active.Wait()
	synctest.Wait()
	if len(f.results.waiting) != 0 || len(f.deliveries.pending) != 1 || f.live() != 1 {
		t.Fatal("pending, duplicate or offline device")
	}
	if drop && (f.lost.Load() != 1 || f.failures.Load() != 1) {
		t.Fatalf("session loss or publish failure was hidden: %v", f.deliveryError())
	}
	if (name == "broker_confirmed") != (f.deliveryError() == nil) {
		t.Fatalf("lost=%d err=%v", f.lost.Load(), f.deliveryError())
	}
	if name == "receipt_timeout" {
		if f.results.retries.Load() != 2 || f.failures.Load() != 1 {
			t.Fatal("exhausted receipt retries did not fail")
		}
	} else if f.results.retries.Load() != 1 {
		t.Fatal("expected one retry")
	}
	conn.Close()
}
