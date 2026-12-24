package pgstore

import (
	"context"
	"database/sql"
	"errors"

	"iot/internal/contracts"
	"iot/internal/telemetry"
)

// Keep the exact Kafka envelope, including the original bytes and failure time.
func (s *PostgresStore) EnqueueMQTTDeadLetter(ctx context.Context, topic, stage string, body []byte) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO mqtt_dead_letter_outbox(source_topic,stage,body) VALUES ($1,$2,$3)`, topic, stage, body)
	return err
}

func (s *PostgresStore) ClaimMQTTDeadLetter(ctx context.Context) (telemetry.PendingLetter, error) {
	var item telemetry.PendingLetter
	err := s.db.QueryRowContext(ctx, `WITH next AS (
		SELECT id FROM mqtt_dead_letter_outbox WHERE available_at <= now()
		ORDER BY available_at,id LIMIT 1 FOR UPDATE SKIP LOCKED
	) UPDATE mqtt_dead_letter_outbox o SET available_at=now()+interval '30 seconds'
	FROM next WHERE o.id=next.id RETURNING o.id,o.available_at,o.source_topic,o.stage,o.body`).
		Scan(&item.ID, &item.LeaseUntil, &item.Key, &item.Stage, &item.Body)
	if errors.Is(err, sql.ErrNoRows) {
		err = contracts.ErrNotFound
	}
	return item, err
}

func (s *PostgresStore) CompleteMQTTDeadLetter(ctx context.Context, item telemetry.PendingLetter) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM mqtt_dead_letter_outbox WHERE id=$1 AND available_at=$2`, item.ID, item.LeaseUntil)
	return err
}
