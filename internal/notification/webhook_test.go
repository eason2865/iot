package notification

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"strings"
	"testing"
)

func TestWebhookSignsTransmittedBytesAndKeepsRetryIdentity(t *testing.T) {
	key := strings.Repeat("k", 32)
	hook, err := NewWebhook("tenant", "https://receiver.example/events", key, nil)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		req, err := hook.signedRequest(t.Context(), 42, "opened", []byte(`{"value": 12}`))
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(req.Body)
		req.Body.Close()
		if err != nil || string(body) != `{"id":42,"event":"opened","data":{"value":12}}` {
			t.Fatalf("body %s: %v", body, err)
		}
		mac := hmac.New(sha256.New, []byte(key))
		mac.Write(body)
		if req.Header.Get("Idempotency-Key") != "42" || req.Header.Get("X-IoT-Signature") != "sha256="+hex.EncodeToString(mac.Sum(nil)) {
			t.Fatal("invalid delivery headers")
		}
	}
}
