package kafkaclient

import (
	"bytes"
	"testing"
)

func TestBrokerAuthentication(t *testing.T) {
	for _, m := range []string{"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "MSK_IAM"} {
		env := map[string]string{"KAFKA_TOPIC_MODE": "external", "KAFKA_SASL_MECHANISM": m}
		get := func(key string) string { return env[key] }
		if _, err := load(get); err == nil {
			t.Fatal("allowed cleartext", m)
		}
		env["KAFKA_TLS"] = "true"
		if _, err := load(get); err == nil {
			t.Fatal("missing credentials or region", m)
		}
		if m == "MSK_IAM" {
			env["KAFKA_AWS_REGION"] = "eu-west-1"
			t.Setenv("AWS_ACCESS_KEY_ID", "test")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
		} else {
			env["KAFKA_USERNAME"] = "user"
			env["KAFKA_PASSWORD"] = "pass"
		}
		p, err := load(get)
		if err != nil {
			t.Fatal(err)
		}
		if !p.external || p.transport.TLS == nil || p.transport.TLS != p.dialer.TLS || p.dialer.SASLMechanism.Name() != p.transport.SASL.Name() {
			t.Fatal(m)
		}
		if m == "MSK_IAM" {
			_, initial, err := p.transport.SASL.Start(t.Context())
			if err != nil || !bytes.HasPrefix(initial, []byte("n,,\x01auth=Bearer ")) || !bytes.HasSuffix(initial, []byte("\x01\x01")) {
				t.Fatal("MSK token", err)
			}
		}
	}
}

func TestRejectAmbiguousConfig(t *testing.T) {
	for _, cfg := range []map[string]string{{"KAFKA_TLS": "yes"}, {"KAFKA_TLS": "true", "KAFKA_CA_PEM": "bad"}, {"KAFKA_TOPIC_MODE": "off"}, {"KAFKA_PASSWORD": "plain"}, {"KAFKA_TLS": "true", "KAFKA_SASL_MECHANISM": "invalid"}} {
		if _, err := load(func(k string) string { return cfg[k] }); err == nil {
			t.Fatal(cfg)
		}
	}
}
