package main

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"
)

// With a single dial slot, the first SUBACK is processed before the next
// connection arrives. Drop that session while the second dial is in flight.
func TestReconnectRestoresOnlyLostSession(t *testing.T) {
	for _, tc := range []struct {
		name string
		qos  byte
	}{
		{"restored", 1}, {"receipt subscription downgraded", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			deadline, _ := ctx.Deadline()
			if err := listener.SetDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			f := fleet{broker: "tcp://" + listener.Addr().String(), meters: make([]*meter, 2)}
			result := make(chan error, 1)
			go func() { result <- f.reconnect(ctx, 1) }()

			first := acceptMeter(t, listener, "load-meter-0", deadline)
			grantSubscription(t, first, 1)
			second := acceptMeter(t, listener, "load-meter-1", deadline)
			first.Close()
			for f.lost.Load() == 0 && ctx.Err() == nil {
				time.Sleep(time.Millisecond)
			}
			grantSubscription(t, second, 1)
			retry := acceptMeter(t, listener, "load-meter-0", deadline)
			grantSubscription(t, retry, tc.qos)
			select {
			case err := <-result:
				defer f.disconnect()
				want := 2
				if tc.qos == 0 {
					want = 1
				}
				if (err == nil) != (tc.qos == 1) || f.live() != want || f.lost.Load() != 1 {
					t.Fatalf("online=%d lost=%d err=%v", f.live(), f.lost.Load(), err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}

func acceptMeter(t *testing.T, listener net.Listener, want string, deadline time.Time) net.Conn {
	t.Helper()
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if err = conn.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	packet, err := packets.ReadPacket(conn)
	if err != nil {
		t.Fatal(err)
	}
	connect := packet.(*packets.ConnectPacket)
	if connect.Keepalive == 0 || connect.Keepalive+5 >= 30 {
		t.Fatalf("no margin for Paho's 5s ping check before the 30s broker check: %ds", connect.Keepalive)
	}
	if got := connect.ClientIdentifier; got != want {
		t.Fatalf("got %s want %s", got, want)
	}
	return conn
}

func grantSubscription(t *testing.T, conn net.Conn, qos byte) {
	t.Helper()
	if err := packets.NewControlPacket(packets.Connack).Write(conn); err != nil {
		t.Fatal(err)
	}
	packet, err := packets.ReadPacket(conn)
	if err != nil {
		t.Fatal(err)
	}
	ack := packets.NewControlPacket(packets.Suback).(*packets.SubackPacket)
	ack.MessageID = packet.(*packets.SubscribePacket).MessageID
	for _, topic := range packet.(*packets.SubscribePacket).Topics {
		granted := byte(1)
		if strings.HasSuffix(topic, "/ack-receipt") {
			granted = qos
		}
		ack.ReturnCodes = append(ack.ReturnCodes, granted)
	}
	if err := ack.Write(conn); err != nil {
		t.Fatal(err)
	}
}
