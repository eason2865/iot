package platform

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// Keep the exact Kafka envelope, including the original bytes and failure time.
func (s *PostgresStore) enqueueMQTTDeadLetter(ctx context.Context, topic, stage string, body []byte) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO mqtt_dead_letter_outbox(source_topic,stage,body) VALUES ($1,$2,$3)`, topic, stage, body)
	return err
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
		if !errors.Is(err, sql.ErrNoRows) && ctx.Err() == nil {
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
	var id int64
	var lease time.Time
	var stage string
	var msg kafka.Message
	db := b.deadLetters.db
	err := db.QueryRowContext(ctx, `WITH next AS (
		SELECT id FROM mqtt_dead_letter_outbox WHERE available_at <= now()
		ORDER BY available_at,id LIMIT 1 FOR UPDATE SKIP LOCKED
	) UPDATE mqtt_dead_letter_outbox o SET available_at=now()+interval '30 seconds'
	FROM next WHERE o.id=next.id RETURNING o.id,o.available_at,o.source_topic,o.stage,o.body`).
		Scan(&id, &lease, &msg.Key, &stage, &msg.Value)
	if err != nil {
		return err
	}
	sendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = b.dlqWriter.WriteMessages(sendCtx, msg)
	cancel()
	if b.metrics != nil {
		result := "ok"
		if err != nil {
			result = "error"
		}
		b.metrics.IncDLQPublish(stage, result)
	}
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `DELETE FROM mqtt_dead_letter_outbox WHERE id=$1 AND available_at=$2`, id, lease)
	return err
}
