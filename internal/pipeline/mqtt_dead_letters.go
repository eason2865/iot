package pipeline

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
	"iot/internal/telemetry"
)

type DeadLetterOutbox interface {
	EnqueueMQTTDeadLetter(context.Context, string, string, []byte) error
	ClaimMQTTDeadLetter(context.Context) (telemetry.PendingLetter, error)
	CompleteMQTTDeadLetter(context.Context, telemetry.PendingLetter) error
}

// A short lease lets another replica take over a failed publish without holding
// a PostgreSQL connection across the Kafka call. Delivery is at least once.
func (b *MQTTBridge) drainDeadLetters(ctx context.Context) {
	select {
	case <-b.kafkaReady:
	case <-ctx.Done():
		return
	}
	for ctx.Err() == nil {
		err := b.forwardPendingDeadLetter(ctx)
		if err == nil {
			continue
		}
		if !errors.Is(err, contracts.ErrNotFound) && ctx.Err() == nil {
			log.Printf("mqtt dead-letter outbox: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (b *MQTTBridge) forwardPendingDeadLetter(ctx context.Context) error {
	item, err := b.deadLetters.ClaimMQTTDeadLetter(ctx)
	if err != nil {
		return err
	}
	sendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = b.dlqWriter.WriteMessages(sendCtx, kafka.Message{Key: item.Key, Value: item.Body})
	cancel()
	if b.metrics != nil {
		result := "ok"
		if err != nil {
			result = "error"
		}
		b.metrics.IncDLQPublish(item.Stage, result)
	}
	if err != nil {
		return err
	}
	return b.deadLetters.CompleteMQTTDeadLetter(ctx, item)
}
