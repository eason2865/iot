package console

import (
	"context"
	"errors"
	"os"
	"time"

	"iot/internal/kafkaclient"
	"iot/internal/runtimeconfig"

	"github.com/segmentio/kafka-go"
)

type letterBroker struct {
	brokers                    []string
	topic, telemetry, commands string
}

func newLetterBroker() *letterBroker {
	brokers := runtimeconfig.SplitCSV(os.Getenv("KAFKA_BROKERS"))
	if len(brokers) == 0 {
		return nil
	}
	return &letterBroker{brokers, runtimeconfig.EnvOrDefault("KAFKA_DLQ_TOPIC", "iot.dlq"), runtimeconfig.EnvOrDefault("KAFKA_TELEMETRY_TOPIC", "iot.telemetry"), runtimeconfig.EnvOrDefault("KAFKA_COMMAND_TOPIC", "iot.command")}
}

var errLetterMissing = errors.New("selected dead letter is unavailable")

func (b *letterBroker) partitions(ctx context.Context) (string, []kafka.Partition, error) {
	c := kafka.Client{Transport: kafkaclient.Transport(), Addr: kafka.TCP(b.brokers...)}
	res, err := c.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{b.topic}})
	if err != nil {
		return "", nil, err
	}
	for _, t := range res.Topics {
		if t.Name == b.topic && t.Error == nil && res.ClusterID != "" {
			return res.ClusterID, t.Partitions, nil
		}
	}
	return "", nil, errors.New("DLQ metadata unavailable")
}
func (b *letterBroker) connect(ctx context.Context, p kafka.Partition) (*kafka.Conn, error) {
	if p.Error != nil {
		return nil, p.Error
	}
	p.Topic = b.topic
	conn, err := kafkaclient.Dialer().DialPartition(ctx, "tcp", b.brokers[0], p)
	if err == nil {
		deadline := time.Now().Add(8 * time.Second)
		if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
		conn.SetDeadline(deadline)
	}
	return conn, err
}

func (b *letterBroker) list(ctx context.Context, s alertScope, tenant string) ([]letterView, bool, error) {
	result := []letterView{}
	cluster, parts, err := b.partitions(ctx)
	if err != nil {
		return nil, false, err
	}
	remaining := 128
	seen := make(map[string]bool)
	for _, p := range parts[:min(16, len(parts))] {
		conn, err := b.connect(ctx, p)
		if err != nil {
			return nil, false, err
		}
		err = func() error {
			defer conn.Close()
			// Record times need not increase with offset. Bound this scan by
			// the partition high watermark and filter each record in describe.
			end, err := conn.ReadLastOffset()
			if err != nil {
				return err
			}
			start, err := conn.ReadOffset(s.start())
			if err != nil || start < 0 {
				return err
			}
			if start >= end {
				return nil
			}
			if _, err = conn.Seek(start, kafka.SeekAbsolute); err != nil {
				return err
			}
			for start < end && remaining > 0 && len(result) < 25 {
				msg, err := conn.ReadMessage(2 << 20)
				if err != nil {
					return err
				}
				if msg.Offset < start {
					return errors.New("unexpected Kafka offset")
				}
				if msg.Offset >= end {
					break
				}
				msg.Partition = p.ID
				if rec, ok := b.describe(cluster, msg, s, tenant); ok && !seen[rec.quarantineID] {
					if rec.quarantineID != "" {
						seen[rec.quarantineID] = true
					}
					result = append(result, rec.letterView)
				}
				remaining--
				start = msg.Offset + 1
			}
			return nil
		}()
		if err != nil {
			return nil, false, err
		}
		if remaining == 0 || len(result) == 25 {
			return result, true, nil
		}
	}
	return result, len(parts) > 16, nil
}
func (b *letterBroker) exact(ctx context.Context, s alertScope, tenant string, ref letterRef) (recoveryRecord, error) {
	cluster, parts, err := b.partitions(ctx)
	if err != nil {
		return recoveryRecord{}, err
	}
	if ref.Cluster != cluster || ref.Topic != b.topic {
		return recoveryRecord{}, errLetterMissing
	}
	for _, p := range parts {
		if p.ID == ref.Partition {
			conn, err := b.connect(ctx, p)
			if err != nil {
				return recoveryRecord{}, err
			}
			defer conn.Close()
			first, last, err := conn.ReadOffsets()
			if err != nil {
				return recoveryRecord{}, err
			}
			if ref.Offset < first || ref.Offset >= last {
				return recoveryRecord{}, errLetterMissing
			}
			if _, err = conn.Seek(ref.Offset, kafka.SeekAbsolute); err != nil {
				return recoveryRecord{}, err
			}
			msg, err := conn.ReadMessage(2 << 20)
			if err != nil {
				return recoveryRecord{}, err
			}
			msg.Partition = p.ID
			rec, ok := b.describe(cluster, msg, s, tenant)
			if !ok || !rec.Replayable || rec.Ref != ref {
				return recoveryRecord{}, errLetterMissing
			}
			return rec, nil
		}
	}
	return recoveryRecord{}, errLetterMissing
}
