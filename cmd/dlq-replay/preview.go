package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"

	"github.com/segmentio/kafka-go"

	"iot/internal/pipeline"
)

type partitionScope struct {
	ID                  int
	Committed, Earliest int64
}

type action struct {
	position kafka.Message
	plan     replayPlan
}

type batchPlan struct {
	actions          []action
	trailing         map[int]kafka.Message
	scanned, skipped int
	digest           string
}

// Finish planning before publishing, changing ACKs or committing any offset.
// Hash skipped rows too: accepting this plan also advances past those rows.
func preview(ctx context.Context, o options, src *replaySource) (batchPlan, error) {
	b := batchPlan{trailing: make(map[int]kafka.Message)}
	h := sha256.New()
	fmt.Fprintf(h, "v1 %q %q %q %d %t %v\n", o.brokers, o.topic, o.stage, o.limit, o.resumeEarliest, src.scope)
	remaining := 64 << 20
	for len(b.actions) < o.limit {
		m, err := src.next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return b, fmt.Errorf("read dead letters: %w", err)
		}
		b.scanned++
		sum := sha256.Sum256(m.Value)
		fmt.Fprintf(h, "%d %d %x ", m.Partition, m.Offset, sum)
		var item pipeline.DeadLetter
		err = json.Unmarshal(m.Value, &item)
		bytes := len(m.Value)
		m.Value = nil
		var plan replayPlan
		other := err == nil && item.Stage != o.stage
		if err == nil && !other {
			plan, err = planReplay(item)
		}
		if err != nil || other {
			if err != nil {
				log.Printf("skip dlq=%s partition=%d offset=%d stage=%q reason=%v", m.Topic, m.Partition, m.Offset, item.Stage, err)
			}
			fmt.Fprintln(h, "skip")
			b.skipped++
			b.trailing[m.Partition] = m
			continue
		}
		remaining -= bytes + 512
		if remaining < 0 {
			return b, errors.New("selected DLQ data exceeds 64 MiB preview budget; reduce -limit")
		}
		fmt.Fprintf(h, "apply %q %x %x\n", plan.message.Topic, plan.message.Key, sha256.Sum256(plan.message.Value))
		if o.dryRun {
			log.Printf("dry-run dlq=%s partition=%d offset=%d stage=%s source=%q sha256=%x", m.Topic, m.Partition, m.Offset, item.Stage, item.SourceTopic, sum)
		}
		b.actions = append(b.actions, action{m, plan})
		delete(b.trailing, m.Partition)
	}
	b.digest = fmt.Sprintf("%x", h.Sum(nil))
	return b, nil
}
