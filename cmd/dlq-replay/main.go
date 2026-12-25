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

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/kafkaclient"
	"iot/internal/pgstore"
	"iot/internal/pipeline"
	"iot/internal/runtimeconfig"
)

// dlq-replay republishes dead-letter records to their original topic, after the
// operator has fixed the root cause and inspected what is there.
//
// Replay runs in bounded batches under operator control:
//
//   - A record is only republished once the operator asked for it, and only
//     after the failing stage was actually fixed. A record replayed into a still
//     broken path can return to the DLQ. Quarantined telemetry and already
//     admitted command notices are diagnostic only.
//   - A run that does not ask to mutate anything cannot move the consumer group,
//     so -dry-run is safe to repeat.
func main() {
	if err := run(); err != nil && !errors.Is(err, flag.ErrHelp) {
		log.Fatal(err)
	}
}

type options struct {
	brokers      []string
	topic, stage string
	limit        int
	idle         time.Duration
	dryRun       bool
}

func parseOptions(args []string) (options, error) {
	var o options
	fs := flag.NewFlagSet("dlq-replay", flag.ContinueOnError)
	brokers := fs.String("brokers", runtimeconfig.EnvOrDefault("KAFKA_BROKERS", "localhost:9092"), "comma-separated Kafka brokers")
	fs.StringVar(&o.topic, "topic", "iot.dlq", "dead-letter topic")
	fs.IntVar(&o.limit, "limit", 100, "maximum matching records to replay")
	fs.Func("stage", "required stage: "+strings.Join(contracts.DeadLetterStages(), ", "), func(stage string) error {
		if o.stage != "" || stage == "" {
			return errors.New("specify exactly one nonempty stage")
		}
		o.stage = stage
		return nil
	})
	fs.BoolVar(&o.dryRun, "dry-run", false, "inspect without publishing or committing")
	fs.DurationVar(&o.idle, "idle-timeout", 5*time.Second, "stop after this long without a record")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	o.brokers = runtimeconfig.SplitCSV(*brokers)
	switch {
	case fs.NArg() != 0:
		return o, errors.New("unexpected positional arguments")
	case !slices.Contains(contracts.DeadLetterStages(), o.stage):
		return o, fmt.Errorf("specify one valid -stage: %s", strings.Join(contracts.DeadLetterStages(), ", "))
	case o.limit <= 0 || o.idle <= 0:
		return o, errors.New("-limit and -idle-timeout must be positive")
	case len(o.brokers) == 0 || strings.TrimSpace(o.topic) == "":
		return o, errors.New("-brokers and -topic are required")
	}
	return o, nil
}

func run() error {
	o, err := parseOptions(os.Args[1:])
	if err != nil {
		return err
	}
	if err := kafkaclient.Validate(); err != nil {
		return err
	}
	groupID := replayGroupID(o.stage)

	reader := kafka.NewReader(kafka.ReaderConfig{
		Dialer:      kafkaclient.Dialer(),
		Brokers:     o.brokers,
		Topic:       o.topic,
		GroupID:     groupID,
		StartOffset: kafka.FirstOffset,
		MaxBytes:    10e6,
	})
	defer reader.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	writer := pipeline.NewBusinessKafkaWriter(o.brokers, "")
	defer writer.Close()
	var ackStore *pgstore.PostgresStore
	defer func() {
		if ackStore != nil {
			_ = ackStore.Close()
		}
	}()
	var scanned, replayed, skipped, planned int
	for planned < o.limit {
		// Bound each fetch so reaching the end of the topic ends the run
		// successfully, instead of blocking until the overall timeout and then
		// exiting non-zero as if something had failed.
		fetchCtx, cancelFetch := context.WithTimeout(ctx, o.idle)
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

		var item pipeline.DeadLetter
		err = json.Unmarshal(msg.Value, &item)
		if err == nil && item.Stage != o.stage {
			skipped++
			continue
		}
		var plan replayPlan
		if err == nil {
			plan, err = planReplay(item)
		}
		if err != nil {
			log.Printf("skip dlq=%s partition=%d offset=%d stage=%q reason=%v", msg.Topic, msg.Partition, msg.Offset, item.Stage, err)
			if err := commitReplay(ctx, reader, msg, o.dryRun); err != nil {
				return err
			}
			skipped++
			continue
		}
		if o.dryRun {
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
			if pipeline.IsPermanentAckError(err) {
				log.Printf("skip dlq=%s partition=%d offset=%d stage=%s reason=%v", msg.Topic, msg.Partition, msg.Offset, item.Stage, err)
				if err := commitReplay(ctx, reader, msg, false); err != nil {
					return err
				}
				skipped++
				continue
			}
		} else {
			err = writer.WriteMessages(ctx, plan.message)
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
		groupID, o.stage, scanned, planned, replayed, skipped, o.dryRun)
	return nil
}

func openAckReplayStore(dsn string) (*pgstore.PostgresStore, error) {
	autoMigrate, err := strconv.ParseBool(runtimeconfig.EnvOrDefault("POSTGRES_AUTO_MIGRATE", "true"))
	if err != nil {
		return nil, fmt.Errorf("POSTGRES_AUTO_MIGRATE must be true or false")
	}
	return pgstore.OpenPostgresStore(dsn, 5*time.Minute, autoMigrate)
}

// replayGroupID keeps one consumer group per stage. A single shared group loses
// records: committing any matching record moves the group position past every
// earlier record, so a later run targeting a different stage would never see
// them. Per-stage groups also keep "already replayed" durable within a stage,
// since a run only ever commits records of its own stage.
func replayGroupID(stage string) string {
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

type replayPlan struct {
	message kafka.Message
	ack     *command.AckMessage
	result  contracts.CommandResult
}

// Planning depends only on the immutable DLQ record. Execution failures retain the offset.
func planReplay(item pipeline.DeadLetter) (replayPlan, error) {
	var plan replayPlan
	if !slices.Contains(contracts.DeadLetterStages(), item.Stage) {
		return plan, fmt.Errorf("unknown DLQ stage %q", item.Stage)
	}
	value, err := base64.StdEncoding.DecodeString(item.ValueBase64)
	if err != nil {
		return plan, err
	}
	if item.Stage == contracts.StageCommandAck {
		ack, result, err := pipeline.DecodeCommandAck(item.SourceTopic, value)
		if err != nil {
			return plan, err
		}
		plan.ack = &ack
		plan.result = result
		return plan, nil
	}
	plan.message, err = pipeline.ReplayKafkaMessage(item, value, runtimeconfig.EnvOrDefault("KAFKA_TELEMETRY_TOPIC", "iot.telemetry"))
	return plan, err
}

func (p replayPlan) applyAck(ctx context.Context, store command.ResultStore) error {
	_, err := store.AckCommandResultContext(ctx, p.ack.CommandID, p.ack.TenantID, p.ack.DeviceID, p.result)
	return err
}
