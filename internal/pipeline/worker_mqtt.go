package pipeline

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"iot/internal/contracts"
)

func (w *Worker) configureMQTT(cfg WorkerConfig) error {
	if cfg.MQTTBrokerURL != "" {
		opts := mqtt.NewClientOptions().AddBroker(cfg.MQTTBrokerURL).SetWriteTimeout(mqttPublishTimeout)
		if cfg.MQTTClientID != "" {
			opts.SetClientID(cfg.MQTTClientID)
		} else {
			opts.SetClientID("iot-device-worker")
		}
		if cfg.MQTTUsername != "" {
			opts.SetUsername(cfg.MQTTUsername)
		}
		if cfg.MQTTPassword != "" {
			opts.SetPassword(cfg.MQTTPassword)
		}
		opts.SetAutoReconnect(true)
		// ACK persistence can take several seconds during database retries.
		// Run callbacks independently so queued ACKs cannot block the MQTT
		// router from processing PUBACKs for unrelated command downlinks.
		// PostgreSQL row locks serialize duplicate ACK transitions.
		opts.SetOrderMatters(false)
		opts.SetAutoAckDisabled(true)
		// Keep the worker alive while EMQX is starting or briefly unavailable.
		opts.SetConnectRetry(true)
		opts.SetConnectRetryInterval(2 * time.Second)
		// Physical connection state covers loss; this synchronous callback
		// invalidates grants before a reconnect can open the next connection.
		opts.OnReconnecting = func(mqtt.Client, *mqtt.ClientOptions) {
			w.readiness.reset()
			w.metrics.SetWorkerComponent("mqtt", false)
		}
		ackTopics := normalizeAckTopicFilters(cfg)
		if len(w.tenantAllowlist) > 0 {
			ackTopics = scopedAckTopics(ackTopics, w.tenantAllowlist)
			if len(ackTopics) == 0 {
				return errors.New("no ACK subscription matches configured tenants")
			}
		}
		opts.OnConnect = func(client mqtt.Client) {
			w.subscribeDeviceTopics(client, ackTopics)
		}
		w.mqtt = mqtt.NewClient(opts)
	}
	return nil
}

// Preserve the configured share group and device filter, narrowing only the tenant segment.
func scopedAckTopics(filters []string, tenants map[string]struct{}) []string {
	out := make(map[string]struct{})
	for _, filter := range filters {
		parts := strings.Split(filter, "/")
		i := 0
		if len(parts) == 7 && parts[0] == "$share" {
			i = 2
		}
		if len(parts) != i+5 || parts[i] != "tenant" || parts[i+2] != "device" || parts[i+4] != "ack" {
			continue
		}
		requested := parts[i+1]
		for t := range tenants {
			if requested == "+" || requested == t {
				parts[i+1] = t
				out[strings.Join(parts, "/")] = struct{}{}
			}
		}
	}
	topics := make([]string, 0, len(out))
	for topic := range out {
		topics = append(topics, topic)
	}
	sort.Strings(topics)
	return topics
}

func normalizeAckTopicFilters(cfg WorkerConfig) []string {
	if len(cfg.AckTopicFilters) > 0 {
		topics := make([]string, 0, len(cfg.AckTopicFilters))
		for _, topic := range cfg.AckTopicFilters {
			if topic != "" {
				topics = append(topics, topic)
			}
		}
		if len(topics) > 0 {
			return topics
		}
	}
	if cfg.AckTopicFilter != "" {
		return []string{cfg.AckTopicFilter}
	}
	return []string{contracts.AckTopicFilter}
}

func (w *Worker) connectMQTT(ctx context.Context) error {
	if w.mqtt == nil {
		return nil
	}
	token := w.mqtt.Connect()
	for !token.WaitTimeout(100 * time.Millisecond) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	if err := token.Error(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-w.acks.ready:
		return nil
	}
}

func (w *Worker) downlinkReady() bool {
	return w != nil && w.mqtt != nil && w.mqtt.IsConnectionOpen() && w.readiness.ready()
}

func (w *Worker) CheckReady(context.Context) error {
	ready := w.downlinkReady()
	if w != nil {
		w.metrics.SetWorkerComponent("mqtt", ready)
	}
	if !ready {
		return errors.New("MQTT device subscriptions are not ready")
	}
	return nil
}
