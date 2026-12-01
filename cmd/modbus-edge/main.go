// Command modbus-edge collects one local device and publishes its model measurements.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/google/uuid"

	"iot/internal/contracts"
	"iot/internal/protocol/modbus"
)

type collector struct {
	profileURL string
	endpoint   string
	tenant     string
	device     string
	secret     string
	topic      string
	http       *http.Client
	mqtt       mqtt.Client
	interval   time.Duration
}

func main() {
	once := flag.Bool("once", false, "collect and publish one sample, then exit")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *once); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, once bool) error {
	c, err := configure()
	if err != nil {
		return err
	}
	defer c.http.CloseIdleConnections()
	defer func() {
		if c.mqtt.IsConnected() {
			c.mqtt.Disconnect(250)
		}
	}()
	for {
		sampleCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		err = c.collect(sampleCtx)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		if once {
			return err
		}
		if err != nil {
			log.Printf("sample failed: %v", err)
		}
		timer := time.NewTimer(c.interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}

func origin(raw, tlsScheme, localScheme string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("expected a server origin")
	}
	ip := net.ParseIP(u.Hostname())
	if u.Scheme != tlsScheme && !(u.Scheme == localScheme && (u.Hostname() == "localhost" || ip.IsLoopback())) {
		return nil, fmt.Errorf("expected %s or loopback %s", tlsScheme, localScheme)
	}
	return u, nil
}

func configure() (*collector, error) {
	c := &collector{
		tenant: os.Getenv("EDGE_TENANT_ID"), device: os.Getenv("EDGE_DEVICE_ID"),
		secret: os.Getenv("EDGE_DEVICE_SECRET"), endpoint: os.Getenv("MODBUS_ENDPOINT"),
		interval: 30 * time.Second,
	}
	user, err := contracts.BuildDeviceUsername(c.tenant, c.device)
	if err != nil || c.secret == "" || c.tenant == "." || c.tenant == ".." || c.device == "." || c.device == ".." {
		return nil, errors.New("invalid edge device credentials or identity")
	}
	c.topic, _ = contracts.BuildTelemetryTopic(c.tenant, c.device)
	host, port, err := net.SplitHostPort(c.endpoint)
	n, portErr := strconv.Atoi(port)
	if err != nil || portErr != nil || host == "" || n < 1 || n > 65535 {
		return nil, errors.New("MODBUS_ENDPOINT must be host:port")
	}
	if raw := os.Getenv("EDGE_POLL_INTERVAL"); raw != "" {
		c.interval, err = time.ParseDuration(raw)
		if err != nil || c.interval < time.Second || c.interval > 24*time.Hour {
			return nil, errors.New("EDGE_POLL_INTERVAL must be between 1s and 24h")
		}
	}
	api, err := origin(os.Getenv("EDGE_API_URL"), "https", "http")
	if err != nil {
		return nil, fmt.Errorf("EDGE_API_URL: %w", err)
	}
	api.Path = "/device-api/v1/tenants/" + c.tenant + "/devices/" + c.device + "/access"
	c.profileURL = api.String()
	c.http = &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	broker, err := origin(os.Getenv("EDGE_MQTT_URL"), "ssl", "tcp")
	if err != nil {
		return nil, fmt.Errorf("EDGE_MQTT_URL: %w", err)
	}
	if broker.Port() == "" {
		return nil, errors.New("EDGE_MQTT_URL requires an explicit broker port")
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: broker.Hostname()}
	c.mqtt = mqtt.NewClient(mqtt.NewClientOptions().AddBroker(broker.String()).SetTLSConfig(tlsConfig).SetClientID("edge-" + uuid.NewString()).
		SetUsername(user).SetPassword(c.secret).SetConnectTimeout(4 * time.Second).SetWriteTimeout(4 * time.Second).SetAutoReconnect(false))
	return c, nil
}

func (c *collector) collect(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.profileURL, nil)
	if err != nil {
		return err
	}
	req.SetBasicAuth(c.tenant, c.secret)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("access profile HTTP %d", resp.StatusCode)
	}
	const maxSize = 32 << 10
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxSize+1))
	if err != nil {
		return err
	}
	if len(data) > maxSize {
		return errors.New("access profile too large")
	}
	var profile contracts.AccessProfile
	if err := json.Unmarshal(data, &profile); err != nil {
		return fmt.Errorf("access profile: %w", err)
	}
	values, err := modbus.Read(ctx, c.endpoint, profile)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(values)
	if err != nil {
		return err
	}
	env := contracts.Envelope{
		MsgID: uuid.NewString(), Ts: time.Now().UnixMilli(),
		TenantID: c.tenant, DeviceID: c.device, ProductID: profile.ProductID,
		Type: "telemetry", Version: "v1", Payload: payload,
	}
	if err := contracts.ValidateEnvelope(env); err != nil {
		return err
	}
	body, err := json.Marshal(env)
	if err != nil {
		return err
	}
	if !c.mqtt.IsConnected() {
		if err := wait(ctx, c.mqtt.Connect()); err != nil {
			return fmt.Errorf("connect MQTT: %w", err)
		}
	}
	if err := wait(ctx, c.mqtt.Publish(c.topic, 1, false, body)); err != nil {
		c.mqtt.Disconnect(0)
		return fmt.Errorf("publish telemetry: %w", err)
	}
	return nil
}

func wait(ctx context.Context, token mqtt.Token) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-token.Done():
		return token.Error()
	}
}
