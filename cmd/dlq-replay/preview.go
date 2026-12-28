package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"strconv"
	"strings"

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
	token            string
}

var errPlanChanged = errors.New("DLQ plan changed or confirmation invalid; preview again")

// The token carries an exclusive end per partition in sorted ID order. The
// digest binds these bounds to the current assignments, starts and contents.
func parseToken(token string) ([]int64, error) {
	parts := strings.Split(token, ":")
	digest, err := hex.DecodeString(parts[0])
	if err != nil || len(digest) != sha256.Size || len(parts) < 2 {
		return nil, errPlanChanged
	}
	ends := make([]int64, len(parts)-1)
	for i, part := range parts[1:] {
		end, err := strconv.ParseInt(part, 10, 64)
		if err != nil || end < 0 {
			return nil, errPlanChanged
		}
		ends[i] = end
	}
	return ends, nil
}

func (p replayPlan) identity() string {
	if p.ack != nil {
		return fmt.Sprintf("tenantId=%q deviceId=%q commandId=%q", p.ack.TenantID, p.ack.DeviceID, p.ack.CommandID)
	}
	m := p.message
	if m.CommandID != "" {
		return fmt.Sprintf("tenantId=%q deviceId=%q commandId=%q", m.TenantID, m.Key, m.CommandID)
	}
	return fmt.Sprintf("tenantId=%q deviceId=%q msgId=%q", m.TenantID, m.Key, m.MsgID)
}

// Finish planning before publishing, changing ACKs or committing any offset.
// Hash skipped rows too: accepting this plan also advances past those rows.
func preview(ctx context.Context, o options, src *replaySource) (batchPlan, error) {
	b := batchPlan{trailing: make(map[int]kafka.Message)}
	// Use the last inspected record, never the prefetched cursor, as the
	// boundary. Unvisited and empty partitions remain at their starting offset.
	ends := make([]int64, len(src.scope))
	indexes := make(map[int]int, len(ends))
	var bounds []int64
	if !o.dryRun {
		var err error
		bounds, err = parseToken(o.confirm)
		if err != nil || len(bounds) != len(ends) {
			return b, errPlanChanged
		}
	}
	for i := range src.partitions {
		p := &src.partitions[i]
		indexes[p.ID] = p.index
		ends[p.index] = p.Offset
		if bounds != nil {
			p.end = bounds[p.index]
			if p.end < p.Offset {
				return b, errPlanChanged
			}
		}
	}
	h := sha256.New()
	fmt.Fprintf(h, "v2 %q %q %q %d %d %t %v\n", o.brokers, o.topic, o.stage, o.limit, o.scanLimit, o.resumeEarliest, src.scope)
	remaining := 64 << 20
	for len(b.actions) < o.limit && b.scanned < o.scanLimit {
		m, err := src.next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return b, fmt.Errorf("read dead letters: %w", err)
		}
		b.scanned++
		ends[indexes[m.Partition]] = m.Offset + 1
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
			log.Printf("dry-run dlq=%s partition=%d offset=%d stage=%s source=%q %s sha256=%x", m.Topic, m.Partition, m.Offset, item.Stage, item.SourceTopic, plan.identity(), sum)
		}
		b.actions = append(b.actions, action{m, plan})
		delete(b.trailing, m.Partition)
	}
	var suffix strings.Builder
	for i, end := range ends {
		fmt.Fprintf(&suffix, ":%d", end)
		if o.dryRun {
			log.Printf("partition=%d endExclusive=%d", src.scope[i].ID, end)
		}
	}
	fmt.Fprint(h, suffix.String())
	b.token = fmt.Sprintf("%x%s", h.Sum(nil), suffix.String())
	return b, nil
}
