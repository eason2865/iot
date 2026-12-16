package kafkaclient

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

// Exercise both production client paths against the secured listener, before
// any publisher or consumer group is needed.
func TestSecureBroker(t *testing.T) {
	addr := os.Getenv("IOT_TEST_KAFKA_TLS")
	if addr == "" {
		t.Skip("run scripts/test-kafka-auth.sh")
	}
	if err := Validate(); err != nil {
		t.Fatal(err)
	}
	if Dialer().TLS == nil || Dialer().SASLMechanism == nil {
		t.Fatal("expected authenticated TLS")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	for {
		conn, err := Dialer().DialContext(ctx, "tcp", addr)
		if err == nil {
			conn.Close()
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("secure broker did not become ready: %v", err)
		case <-time.After(time.Second):
		}
	}
	client := kafka.Client{Addr: kafka.TCP(addr), Transport: Transport(), Timeout: 10 * time.Second}
	out, err := client.Metadata(ctx, &kafka.MetadataRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Brokers) != 1 {
		t.Fatalf("got %d brokers", len(out.Brokers))
	}
}
