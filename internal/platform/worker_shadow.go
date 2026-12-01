package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"iot/internal/contracts"
	"iot/internal/energy"
)

type MQTTShadowStore interface {
	DeviceShadow(context.Context, string, string) (EnergyShadow, error)
	SaveEnergyShadow(context.Context, string, string, int64, ShadowSettings, bool) error
}

func (w *Worker) shadowSubscriptions() []string {
	if w.shadow == nil {
		return nil
	}
	tenants := []string{"+"}
	if len(w.tenantAllowlist) > 0 {
		tenants = nil
		for t := range w.tenantAllowlist {
			tenants = append(tenants, t)
		}
	}
	var topics []string
	for _, t := range tenants {
		base := "$share/iot-device-worker/tenant/" + t + "/device/+/"
		topics = append(topics, base+contracts.TopicSuffixShadowGet, base+contracts.TopicSuffixShadowReport)
	}
	return topics
}

// Each request is scoped solely by the authenticated MQTT topic. A device
// retries a pull/report if it receives no state response before its deadline.
func (w *Worker) handleShadowMessage(client mqtt.Client, msg mqtt.Message) {
	if !w.admitMQTTMessage() {
		return
	}
	defer w.acks.pending.Done()
	select {
	case w.shadowSlots <- struct{}{}:
		defer func() { <-w.shadowSlots }()
	default:
		msg.Ack()
		return
	}
	tenant, device, suffix, ok := contracts.ParseDeviceTopic(msg.Topic())
	if !ok || !w.tenantAllowed(tenant) || msg.Retained() || len(msg.Payload()) > 1024 {
		msg.Ack()
		return
	}
	ctx, cancel := context.WithTimeout(w.acks.ctx, 5*time.Second)
	defer cancel()
	snapshot, err := w.processShadow(ctx, tenant, device, suffix, msg.Payload())
	if err == nil {
		topic, _ := contracts.BuildDeviceTopic(tenant, device, contracts.TopicSuffixShadowState)
		body, encodeErr := json.Marshal(snapshot)
		if encodeErr == nil {
			token := client.Publish(topic, 1, false, body)
			select {
			case <-ctx.Done():
				err = ctx.Err()
			case <-token.Done():
				err = token.Error()
			}
		} else {
			err = encodeErr
		}
	}
	if err != nil && !errors.Is(err, energy.ErrInvalidInput) && !errors.Is(err, ErrNotFound) {
		log.Printf("device shadow request: %v", err)
	}
	msg.Ack()
}

func (w *Worker) processShadow(ctx context.Context, tenant, device, suffix string, body []byte) (EnergyShadow, error) {
	switch suffix {
	case contracts.TopicSuffixShadowGet:
		if err := contracts.DecodeRequestJSON(bytes.NewReader(body), &struct{}{}); err != nil {
			return EnergyShadow{}, energy.ErrInvalidInput
		}
	case contracts.TopicSuffixShadowReport:
		var report struct {
			Version  int64          `json:"version"`
			Settings ShadowSettings `json:"settings"`
		}
		if err := contracts.DecodeRequestJSON(bytes.NewReader(body), &report); err != nil {
			return EnergyShadow{}, energy.ErrInvalidInput
		}
		if err := w.shadow.SaveEnergyShadow(ctx, tenant, device, report.Version, report.Settings, true); err != nil && !errors.Is(err, ErrConfigConflict) {
			return EnergyShadow{}, err
		}
	default:
		return EnergyShadow{}, energy.ErrInvalidInput
	}
	return w.shadow.DeviceShadow(ctx, tenant, device)
}
