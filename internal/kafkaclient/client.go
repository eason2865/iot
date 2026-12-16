// Package kafkaclient owns the process-wide broker security profile.
// kafka-go uses Dialer for readers and Transport for writers and protocol clients.
package kafkaclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"sync"
	"time"

	"github.com/aws/aws-msk-iam-sasl-signer-go/signer"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/plain"
	"github.com/segmentio/kafka-go/sasl/scram"
)

type profile struct {
	dialer    *kafka.Dialer
	transport *kafka.Transport
	external  bool
}

var current = sync.OnceValues(func() (*profile, error) { return load(os.Getenv) })

func Validate() error { _, err := current(); return err }

// Entrypoints validate the immutable profile before starting any service.
func active() *profile {
	p, err := current()
	if err != nil {
		panic(err)
	}
	return p
}
func Dialer() *kafka.Dialer { return active().dialer }
func Transport() kafka.RoundTripper {
	t := active().transport
	if t.TLS == nil {
		return kafka.DefaultTransport
	}
	return t
}
func ExternalTopics() bool { return active().external }

func load(get func(string) string) (*profile, error) {
	mode := get("KAFKA_TOPIC_MODE")
	if mode != "" && mode != "manage" && mode != "external" {
		return nil, errors.New("invalid KAFKA_TOPIC_MODE")
	}
	mechanism := get("KAFKA_SASL_MECHANISM")
	ca, user, password := get("KAFKA_CA_PEM"), get("KAFKA_USERNAME"), get("KAFKA_PASSWORD")
	var secure *tls.Config
	switch get("KAFKA_TLS") {
	case "true":
		secure = &tls.Config{MinVersion: tls.VersionTLS12}
		if ca != "" {
			secure.RootCAs = x509.NewCertPool()
			if !secure.RootCAs.AppendCertsFromPEM([]byte(ca)) {
				return nil, errors.New("invalid KAFKA_CA_PEM")
			}
		}
	case "", "false":
		if ca != "" || mechanism != "" {
			return nil, errors.New("Kafka SASL and CA require KAFKA_TLS=true")
		}
	default:
		return nil, errors.New("invalid KAFKA_TLS")
	}
	var auth sasl.Mechanism
	switch mechanism {
	case "", "MSK_IAM":
		if user != "" || password != "" {
			return nil, errors.New("unexpected Kafka user or password")
		}
		if mechanism != "" {
			region := get("KAFKA_AWS_REGION")
			if region == "" {
				return nil, errors.New("MSK_IAM requires KAFKA_AWS_REGION")
			}
			cfg, err := config.LoadDefaultConfig(context.Background(), config.WithRegion(region))
			if err != nil {
				return nil, err
			}
			auth = iam{region, cfg.Credentials}
		}
	case "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512":
		if user == "" || password == "" {
			return nil, errors.New("Kafka SASL requires username and password")
		}
		if mechanism == "PLAIN" {
			auth = plain.Mechanism{Username: user, Password: password}
		} else {
			algorithm := scram.SHA256
			if mechanism == "SCRAM-SHA-512" {
				algorithm = scram.SHA512
			}
			m, err := scram.Mechanism(algorithm, user, password)
			if err != nil {
				return nil, err
			}
			auth = m
		}
	default:
		return nil, errors.New("unsupported KAFKA_SASL_MECHANISM")
	}
	return &profile{
		dialer:    &kafka.Dialer{Timeout: 10 * time.Second, DualStack: true, TLS: secure, SASLMechanism: auth},
		transport: &kafka.Transport{TLS: secure, SASL: auth},
		external:  mode == "external",
	}, nil
}

type iam struct {
	region string
	creds  aws.CredentialsProvider
}

func (iam) Name() string { return "OAUTHBEARER" }
func (m iam) Start(ctx context.Context) (sasl.StateMachine, []byte, error) {
	token, _, err := signer.GenerateAuthTokenFromCredentialsProvider(ctx, m.region, m.creds)
	if err != nil {
		return nil, nil, err
	}
	return m, []byte("n,,\x01auth=Bearer " + token + "\x01\x01"), nil
}
func (iam) Next(_ context.Context, challenge []byte) (bool, []byte, error) {
	if len(challenge) != 0 {
		return false, nil, errors.New("MSK IAM authentication rejected")
	}
	return true, nil, nil
}
