package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/segmentio/kafka-go"

	"iot/internal/command"
	"iot/internal/contracts"
)

// ACK store retry policy: short and bounded, because the ACK handler runs on
// the MQTT client's callback goroutine and must not block it for long.
const (
	ackStoreAttempts = 3
	ackStoreBackoff  = 200 * time.Millisecond
)

type workerAckState struct {
	ctx       context.Context
	cancel    context.CancelFunc
	mu        sync.Mutex
	stopping  bool
	pending   sync.WaitGroup
	fatal     chan error
	ready     chan struct{}
	readyOnce sync.Once
}

func newWorkerAckState() *workerAckState {
	ctx, cancel := context.WithCancel(context.Background())
	return &workerAckState{ctx: ctx, cancel: cancel, fatal: make(chan error, 1), ready: make(chan struct{})}
}

func (w *Worker) failAck(err error) {
	w.readiness.stop()
	log.Print(err)
	select {
	case w.acks.fatal <- err:
	default:
	}
}

func (w *Worker) subscribeDeviceTopics(client mqtt.Client, topics []string) {
	generation := w.readiness.reset()
	ctx, cancel := context.WithTimeout(w.acks.ctx, 5*time.Second)
	defer cancel()
	shadowTopics := w.shadowSubscriptions()
	for i, topic := range append(topics, shadowTopics...) {
		handler := w.handleAckMessage
		if i >= len(topics) {
			handler = w.handleShadowMessage
		}
		// SubscribeMultiple keeps the wire filter as the SUBACK result key;
		// Paho Subscribe strips $share/<group>/ from that key.
		token := client.SubscribeMultiple(map[string]byte{topic: 1}, handler)
		select {
		case <-ctx.Done():
			if w.acks.ctx.Err() != nil {
				return
			} // Normal worker shutdown.
			w.failAck(fmt.Errorf("MQTT subscription incomplete: topic=%s: %w", topic, ctx.Err()))
			return
		case <-token.Done():
		}
		if err := token.Error(); err != nil {
			w.failAck(fmt.Errorf("MQTT subscribe: topic=%s: %w", topic, err))
			return
		}
		sub, ok := token.(*mqtt.SubscribeToken)
		if !ok {
			w.failAck(fmt.Errorf("MQTT subscribe: topic=%s: missing SUBACK result", topic))
			return
		}
		granted, ok := sub.Result()[topic]
		if !ok || granted != 1 {
			w.failAck(fmt.Errorf("MQTT subscribe: topic=%s: expected QoS 1, SUBACK=%#x present=%t", topic, granted, ok))
			return
		}
	}
	if w.readiness.confirm(generation) {
		w.metrics.SetWorkerComponent("mqtt", w.downlinkReady())
		w.acks.readyOnce.Do(func() { close(w.acks.ready) })
	}
}

func (w *Worker) admitMQTTMessage() bool {
	w.acks.mu.Lock()
	if w.acks.stopping {
		w.acks.mu.Unlock()
		return false
	}
	w.acks.pending.Add(1)
	w.acks.mu.Unlock()
	return true
}

func DecodeCommandAck(topic string, value []byte) (command.AckMessage, contracts.CommandResult, error) {
	var ack command.AckMessage
	if err := contracts.DecodeRequestJSON(bytes.NewReader(value), &ack); err != nil {
		return ack, contracts.CommandResult{}, err
	}
	tenant, device, suffix, ok := contracts.ParseDeviceTopic(topic)
	if !ok || suffix != contracts.TopicSuffixAck || tenant != ack.TenantID || device != ack.DeviceID || contracts.ValidateCommandID(ack.CommandID) != nil {
		return ack, contracts.CommandResult{}, fmt.Errorf("ACK identity does not match source topic")
	}
	result, err := contracts.NormalizeCommandResult(contracts.CommandResult{Status: contracts.CommandStatus(ack.Status), ErrorCode: ack.ErrorCode, Payload: ack.Payload})
	if err != nil {
		return ack, contracts.CommandResult{}, err
	}
	return ack, result, nil
}

// IsPermanentAckError keeps live consumption and batch replay from retrying
// foreign commands, unattempted downlinks or conflicting device results.
func IsPermanentAckError(err error) bool {
	return contracts.IsNotFound(err) || errors.Is(err, command.ErrAcknowledgementConflict)
}

func (w *Worker) handleAckMessage(client mqtt.Client, msg mqtt.Message) {
	if !w.admitMQTTMessage() {
		return
	}
	defer w.acks.pending.Done()
	ack, result, err := DecodeCommandAck(msg.Topic(), msg.Payload())
	if err != nil {
		w.rejectAck(msg, "invalid command acknowledgement")
		return
	}
	if !w.tenantAllowed(ack.TenantID) {
		msg.Ack()
		return
	}
	err = errors.New("ACK store is not configured")
	if w.store != nil {
		for attempt := 0; attempt < ackStoreAttempts; attempt++ {
			start := time.Now()
			err = w.applyAck(ack, result)
			w.metrics.ObserveStage("command_ack_store", start)
			if err == nil || IsPermanentAckError(err) {
				break
			}
			if attempt+1 < ackStoreAttempts {
				timer := time.NewTimer(ackStoreBackoff * time.Duration(attempt+1))
				select {
				case <-w.acks.ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
			}
		}
	}
	if IsPermanentAckError(err) {
		w.rejectAck(msg, err.Error())
		return
	}
	if err != nil {
		log.Printf("command ack store error after retries: %v", err)
		w.metrics.IncDeviceWorker("ack", "error")
		if w.dlqReady != nil {
			select {
			case <-w.dlqReady:
			default:
				w.failAck(fmt.Errorf("command ACK not persisted and DLQ not ready: %w", err))
				return
			}
		}
		dlqCtx, cancel := context.WithTimeout(w.acks.ctx, 5*time.Second)
		dlqErr := publishDeadLetter(dlqCtx, w.dlqWriter, kafka.Message{Topic: msg.Topic(), Key: []byte(ack.CommandID), Value: msg.Payload()}, contracts.StageCommandAck, err, w.metrics)
		cancel()
		if dlqErr != nil {
			failure := fmt.Errorf("command ACK not persisted: store: %v; DLQ: %w", err, dlqErr)
			w.failAck(failure)
			return // No MQTT PUBACK without a durable copy.
		}
	} else if w.metrics != nil {
		w.metrics.IncDeviceWorker("ack", "ok")
	}
	msg.Ack()
	// A transport PUBACK or a DLQ copy is insufficient for device-side cleanup.
	// A lost receipt is regenerated on the next idempotent result submission.
	if err == nil && client != nil {
		topic, _ := contracts.BuildDeviceTopic(ack.TenantID, ack.DeviceID, contracts.TopicSuffixAckReceipt)
		body, _ := json.Marshal(contracts.CommandReceipt{CommandID: ack.CommandID})
		token := client.Publish(topic, 1, false, body)
		if !token.WaitTimeout(mqttPublishTimeout) || token.Error() != nil {
			log.Printf("command receipt publish failed: command=%s", ack.CommandID)
		}
	}
}

func (w *Worker) rejectAck(msg mqtt.Message, reason string) {
	log.Printf("command ack rejected: %s", reason)
	w.metrics.IncDeviceWorker("ack", "error")
	msg.Ack() // Permanent invalid input must not become a redelivery loop.
}

func (w *Worker) applyAck(ack command.AckMessage, result contracts.CommandResult) error {
	ctx, cancel := context.WithTimeout(w.acks.ctx, 2*time.Second)
	defer cancel()
	_, err := w.store.AckCommandResultContext(ctx, ack.CommandID, ack.TenantID, ack.DeviceID, result)
	return err
}

// Stop admission before Wait so callbacks cannot race WaitGroup.Add. Keep MQTT
// and the DLQ writer alive while admitted ACKs finish their persistence attempt.
func (w *Worker) stopAckHandling() {
	w.readiness.stop()
	w.acks.mu.Lock()
	w.acks.stopping = true
	w.acks.mu.Unlock()
	done := make(chan struct{})
	go func() { w.acks.pending.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		w.acks.cancel()
		<-done
	}
	w.acks.cancel()
	if w.mqtt != nil {
		w.mqtt.Disconnect(250)
	}
}
