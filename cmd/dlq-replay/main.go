package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
	"iot/internal/platform"
	"iot/internal/runtimeconfig"
)

// dlq-replay republishes dead-letter records to their original topic, after the
// operator has fixed the root cause and inspected what is there.
//
// Replay runs in bounded batches under operator control:
//
//   - A record is only republished once the operator asked for it, and only
//     after the failing stage was actually fixed. A record replayed into a still
//     broken path simply lands back in the DLQ, and a replayed command re-sends
//     its MQTT downlink to the device.
//   - A run that does not ask to mutate anything cannot move the consumer group,
//     so -dry-run is safe to repeat.
func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	brokers := flag.String("brokers", "localhost:9092", "comma-separated Kafka brokers")
	dlqTopic := flag.String("topic", "iot.dlq", "dead-letter topic")
	limit := flag.Int("limit", 100, "maximum records to replay")
	stage := flag.String("stage", "", "only replay records from this stage; empty replays all stages. Known stages: "+strings.Join(platform.DeadLetterStages(), ", "))
	group := flag.String("group", "", "consumer group to resume from; defaults to one group per stage")
	dryRun := flag.Bool("dry-run", false, "inspect matching records without republishing or committing anything")
	idleTimeout := flag.Duration("idle-timeout", 5*time.Second, "stop successfully when no record arrives within this window")
	flag.Parse()

	groupID := *group
	if groupID == "" {
		groupID = replayGroupID(*stage)
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     splitCSV(*brokers),
		Topic:       *dlqTopic,
		GroupID:     groupID,
		StartOffset: kafka.FirstOffset,
		MaxBytes:    10e6,
	})
	defer reader.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	var ackStore *platform.PostgresStore
	defer func() {
		if ackStore != nil {
			_ = ackStore.Close()
		}
	}()
	var scanned, replayed, skipped, planned int
	for planned < *limit {
		// Bound each fetch so reaching the end of the topic ends the run
		// successfully, instead of blocking until the overall timeout and then
		// exiting non-zero as if something had failed.
		fetchCtx, cancelFetch := context.WithTimeout(ctx, *idleTimeout)
		msg, err := reader.FetchMessage(fetchCtx)
		cancelFetch()
		if err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("replay stopped after the overall timeout: %w", err)
			}
			if errors.Is(err, context.DeadlineExceeded) {
				break
			}
			return err
		}
		scanned++

		var item platform.DeadLetter
		err = json.Unmarshal(msg.Value, &item)
		if err == nil && *stage != "" && item.Stage != *stage {
			skipped++
			continue
		}
		var plan replayPlan
		if err == nil {
			plan, err = planReplay(item)
		}
		if err != nil {
			log.Printf("skip dlq=%s partition=%d offset=%d stage=%q reason=%v", msg.Topic, msg.Partition, msg.Offset, item.Stage, err)
			if err := commitReplay(ctx, reader, msg, *dryRun); err != nil {
				return err
			}
			skipped++
			continue
		}
		if *dryRun {
			planned++
			log.Printf("dry-run dlq=%s partition=%d offset=%d stage=%s source=%s", msg.Topic, msg.Partition, msg.Offset, item.Stage, item.SourceTopic)
			continue
		}
		if plan.ack != nil {
			if ackStore == nil {
				dsn := os.Getenv("POSTGRES_DSN")
				if dsn == "" {
					return errors.New("command.ack replay requires POSTGRES_DSN")
				}
				ackStore, err = openAckReplayStore(dsn)
				if err != nil {
					return errors.New("cannot open ACK replay store")
				}
			}
			err = plan.applyAck(ctx, ackStore)
			if errors.Is(err, platform.ErrAcknowledgementConflict) {
				log.Printf("skip dlq=%s partition=%d offset=%d stage=%s reason=%v", msg.Topic, msg.Partition, msg.Offset, item.Stage, err)
				if err := commitReplay(ctx, reader, msg, false); err != nil {
					return err
				}
				skipped++
				continue
			}
		} else {
			writer := &kafka.Writer{Addr: kafka.TCP(splitCSV(*brokers)...), Topic: plan.topic, RequiredAcks: kafka.RequireAll, BatchSize: 1}
			err = writer.WriteMessages(ctx, kafka.Message{Key: []byte(item.Key), Value: plan.payload, Headers: []kafka.Header{{Key: "x-replayed-from-dlq", Value: []byte("true")}}})
			_ = writer.Close()
		}
		if err != nil {
			return fmt.Errorf("replay dlq=%s partition=%d offset=%d stage=%s failed: %w", msg.Topic, msg.Partition, msg.Offset, item.Stage, err)
		}

		if err := commitReplay(ctx, reader, msg, false); err != nil {
			return err
		}
		planned++
		replayed++
		log.Printf("replayed stage=%s topic=%s offset=%d", item.Stage, item.SourceTopic, item.SourceOffset)
	}

	log.Printf("dlq-replay done: group=%s stage=%q scanned=%d planned=%d replayed=%d skipped=%d dryRun=%t",
		groupID, *stage, scanned, planned, replayed, skipped, *dryRun)
	return nil
}

func openAckReplayStore(dsn string) (*platform.PostgresStore, error) {
	autoMigrate, err := strconv.ParseBool(runtimeconfig.EnvOrDefault("POSTGRES_AUTO_MIGRATE", "true"))
	if err != nil {
		return nil, fmt.Errorf("POSTGRES_AUTO_MIGRATE must be true or false")
	}
	return platform.OpenPostgresStore(dsn, 5*time.Minute, autoMigrate)
}

// replayGroupID keeps one consumer group per stage. A single shared group loses
// records: committing any matching record moves the group position past every
// earlier record, so a later run targeting a different stage would never see
// them. Per-stage groups also keep "already replayed" durable within a stage,
// since a run only ever commits records of its own stage.
func replayGroupID(stage string) string {
	if stage == "" {
		return "iot-dlq-replay-all"
	}
	return "iot-dlq-replay-" + stage
}

// commitReplay advances the group position, unless this is a dry run: a run that
// promises not to change anything must not move the offset either.
func commitReplay(ctx context.Context, reader *kafka.Reader, msg kafka.Message, dryRun bool) error {
	if dryRun {
		return nil
	}
	if err := reader.CommitMessages(ctx, msg); err != nil {
		return fmt.Errorf("commit dlq=%s partition=%d offset=%d: %w", msg.Topic, msg.Partition, msg.Offset, err)
	}
	return nil
}

func splitCSV(value string) []string {
	var out []string
	for _, item := range strings.Split(value, ",") {
		if strings.TrimSpace(item) != "" {
			out = append(out, strings.TrimSpace(item))
		}
	}
	return out
}

type replayPlan struct {
	topic   string
	payload []byte
	ack     *platform.CommandAckMessage
	result  contracts.CommandResult
}

// Planning depends only on the immutable DLQ record. Execution failures retain the offset.
func planReplay(item platform.DeadLetter) (replayPlan, error) {
	var plan replayPlan
	if !slices.Contains(platform.DeadLetterStages(), item.Stage) {
		return plan, fmt.Errorf("unknown DLQ stage %q", item.Stage)
	}
	value, err := base64.StdEncoding.DecodeString(item.ValueBase64)
	if err != nil {
		return plan, err
	}
	if item.Stage == platform.StageCommandAck {
		ack, result, err := platform.DecodeReplayAck(item, value)
		if err != nil {
			return plan, err
		}
		plan.ack = &ack
		plan.result = result
		return plan, nil
	}
	plan.topic, plan.payload, err = replayKafkaPayload(item, value)
	if err == nil && plan.topic == "" {
		return plan, errors.New("missing replay destination")
	}
	return plan, err
}

func (p replayPlan) applyAck(ctx context.Context, store platform.CommandResultStore) error {
	_, err := store.AckCommandResultContext(ctx, p.ack.CommandID, p.ack.TenantID, p.ack.DeviceID, p.result)
	return err
}

func replayKafkaPayload(item platform.DeadLetter, value []byte) (string, []byte, error) {
	return platform.ReplayKafkaPayload(item, value, runtimeconfig.EnvOrDefault("KAFKA_TELEMETRY_TOPIC", "iot.telemetry"))
}
