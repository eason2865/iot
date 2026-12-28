package main

import (
	"context"
	"encoding/base64"
	"encoding/hex"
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
	brokers                []string
	topic, stage, confirm  string
	limit                  int
	idle                   time.Duration
	dryRun, resumeEarliest bool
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
	fs.BoolVar(&o.resumeEarliest, "resume-earliest", false, "accept the reported retention gap and resume at the first retained offset")
	fs.StringVar(&o.confirm, "confirm", "", "exact plan digest printed by -dry-run")
	fs.BoolVar(&o.dryRun, "dry-run", false, "inspect without publishing or committing")
	fs.DurationVar(&o.idle, "idle-timeout", 5*time.Second, "maximum wait for a Kafka metadata, group or fetch response")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	o.brokers = runtimeconfig.SplitCSV(*brokers)
	switch {
	case o.dryRun == (o.confirm != ""):
		return o, errors.New("choose -dry-run or -confirm <preview digest>")
	case fs.NArg() != 0:
		return o, errors.New("unexpected positional arguments")
	case !slices.Contains(contracts.DeadLetterStages(), o.stage):
		return o, fmt.Errorf("specify one valid -stage: %s", strings.Join(contracts.DeadLetterStages(), ", "))
	case o.limit <= 0 || o.idle <= 0:
		return o, errors.New("-limit and -idle-timeout must be positive")
	case len(o.brokers) == 0 || strings.TrimSpace(o.topic) == "":
		return o, errors.New("-brokers and -topic are required")
	}
	if o.confirm != "" {
		if raw, err := hex.DecodeString(o.confirm); err != nil || len(raw) != 32 {
			return o, errors.New("-confirm requires the 64 hexadecimal characters printed by -dry-run")
		}
		o.confirm = strings.ToLower(o.confirm)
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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	return replay(ctx, o)
}

func consume(ctx context.Context, o options, source *replaySource) error {
	batch, err := preview(ctx, o, source)
	if err != nil {
		return err
	}
	if o.dryRun {
		log.Printf("dlq-replay done: group=%s stage=%q scanned=%d planned=%d replayed=0 skipped=%d dryRun=true", replayGroupID(o.stage), o.stage, batch.scanned, len(batch.actions), batch.skipped)
		log.Printf("confirm=%s", batch.digest)
		return nil
	}
	if o.confirm != batch.digest {
		return errors.New("DLQ plan changed or confirmation invalid; preview again")
	}
	writer := pipeline.NewBusinessKafkaWriter(o.brokers, "")
	defer writer.Close()
	var ackStore *pgstore.PostgresStore
	defer func() {
		if ackStore != nil {
			_ = ackStore.Close()
		}
	}()
	replayed, skipped := 0, batch.skipped
	for _, action := range batch.actions {
		if err := ctx.Err(); err != nil {
			return err
		}
		msg, plan := action.position, action.plan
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
				log.Printf("skip dlq=%s partition=%d offset=%d stage=%s reason=%v", msg.Topic, msg.Partition, msg.Offset, o.stage, err)
				if err := source.commit(msg); err != nil {
					return err
				}
				skipped++
				continue
			}
		} else {
			err = writer.WriteMessages(ctx, plan.message)
		}
		if err != nil {
			return fmt.Errorf("replay dlq=%s partition=%d offset=%d stage=%s failed: %w", msg.Topic, msg.Partition, msg.Offset, o.stage, err)
		}

		if err := source.commit(msg); err != nil {
			return err
		}

		replayed++
		log.Printf("replayed stage=%s dlq=%s partition=%d offset=%d", o.stage, msg.Topic, msg.Partition, msg.Offset)
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	for _, m := range batch.trailing {
		source.note(m)
	}
	if err := source.flush(); err != nil {
		return err
	}
	log.Printf("dlq-replay done: group=%s stage=%q scanned=%d planned=%d replayed=%d skipped=%d dryRun=%t",
		replayGroupID(o.stage), o.stage, batch.scanned, len(batch.actions), replayed, skipped, o.dryRun)
	return nil
}

func openAckReplayStore(dsn string) (*pgstore.PostgresStore, error) {
	autoMigrate, err := strconv.ParseBool(runtimeconfig.EnvOrDefault("POSTGRES_AUTO_MIGRATE", "true"))
	if err != nil {
		return nil, fmt.Errorf("POSTGRES_AUTO_MIGRATE must be true or false")
	}
	return pgstore.OpenPostgresStore(dsn, 5*time.Minute, autoMigrate)
}

// Each stage can advance past unrelated records without changing another
// stage's next offset.
func replayGroupID(stage string) string {
	return "iot-dlq-replay-" + stage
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
