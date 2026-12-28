package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"slices"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/kafkaclient"
)

// Use an explicit generation: an idle Reader cannot distinguish a failed
// join from an empty partition. A run must own the complete stage group.
func replay(ctx context.Context, o options) error {
	client := &kafka.Client{Addr: kafka.TCP(o.brokers...), Transport: kafkaclient.Transport(), Timeout: o.idle}
	metadata, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{o.topic}})
	if err != nil {
		return fmt.Errorf("Kafka metadata: %w", err)
	}
	if len(metadata.Topics) != 1 || metadata.Topics[0].Name != o.topic {
		return errors.New("missing DLQ metadata")
	}
	topic := metadata.Topics[0]
	if topic.Error != nil {
		return fmt.Errorf("DLQ topic: %w", topic.Error)
	}
	for _, p := range topic.Partitions {
		if p.Error != nil {
			return fmt.Errorf("DLQ partition %d: %w", p.ID, p.Error)
		}
	}
	group, err := kafka.NewConsumerGroup(kafka.ConsumerGroupConfig{
		ID: replayGroupID(o.stage), Topics: []string{o.topic}, Brokers: o.brokers,
		Dialer: kafkaclient.Dialer(), StartOffset: kafka.FirstOffset,
		JoinGroupBackoff: 250 * time.Millisecond,
	})
	if err != nil {
		return err
	}
	defer group.Close()
	join, cancel := context.WithTimeout(ctx, o.idle)
	gen, err := group.Next(join)
	// A newly started broker can still be creating its offsets topic.
	// The group backs off between generations; never extend the join budget.
	for errors.Is(err, kafka.GroupCoordinatorNotAvailable) || errors.Is(err, kafka.GroupLoadInProgress) ||
		errors.Is(err, kafka.NotCoordinatorForGroup) || errors.Is(err, kafka.RebalanceInProgress) {
		gen, err = group.Next(join)
	}
	cancel()
	if err != nil {
		return fmt.Errorf("join replay group: %w", err)
	}
	partitions := gen.Assignments[o.topic]
	if len(partitions) == 0 || len(partitions) != len(topic.Partitions) {
		return fmt.Errorf("incomplete group assignment: %d of %d partitions", len(partitions), len(topic.Partitions))
	}
	done := make(chan error, 1)
	gen.Start(func(lifetime context.Context) {
		current, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(lifetime, cancel)
		defer stop()
		src, err := newSource(current, client, o, partitions)
		if err != nil {
			done <- err
			return
		}
		if !o.dryRun {
			src.write = gen.CommitOffsets
		}
		done <- consume(current, o, src)
	})
	return <-done
}

type replaySource struct {
	fetch         func(context.Context, *kafka.FetchRequest) (*kafka.FetchResponse, error)
	topic         string
	partitions    []partitionCursor
	quantum, read int
	scope         []partitionScope
	pageBudget    int
	write         func(map[string]map[int]int64) error
	pending       map[int]int64
}

type partitionCursor struct {
	kafka.PartitionAssignment
	index    int
	end      int64
	buffered []kafka.Message
}

// Inspect all partitions before producing side effects, including when the
// requested limit is smaller than the number of partitions.
func newSource(ctx context.Context, client *kafka.Client, o options, assignments []kafka.PartitionAssignment) (*replaySource, error) {
	var requests []kafka.OffsetRequest
	for _, p := range assignments {
		requests = append(requests, kafka.FirstOffsetOf(p.ID))
	}
	offsets, err := client.ListOffsets(ctx, &kafka.ListOffsetsRequest{Topics: map[string][]kafka.OffsetRequest{o.topic: requests}})
	if err != nil {
		return nil, fmt.Errorf("list DLQ offsets: %w", err)
	}
	first := make(map[int]int64)
	for _, p := range offsets.Topics[o.topic] {
		if p.Error != nil {
			return nil, fmt.Errorf("offset for partition %d: %w", p.Partition, p.Error)
		}
		first[p.Partition] = p.FirstOffset
	}
	src, err := planPartitions(o, assignments, first)
	if err != nil {
		return nil, err
	}
	src.fetch = client.Fetch
	return src, nil
}

func planPartitions(o options, assignments []kafka.PartitionAssignment, first map[int]int64) (*replaySource, error) {
	if len(assignments) == 0 {
		return nil, errors.New("empty replay group assignment")
	}
	src := &replaySource{topic: o.topic, quantum: min(16, max(1, o.limit/len(assignments)))}
	assignments = slices.Clone(assignments)
	slices.SortFunc(assignments, func(a, b kafka.PartitionAssignment) int { return cmp.Compare(a.ID, b.ID) })
	rotation := 0
	src.pageBudget = (8 << 20) / len(assignments)
	for i, p := range assignments {
		start, ok := first[p.ID]
		if !ok || start < 0 {
			return nil, fmt.Errorf("missing earliest offset for %s[%d]", o.topic, p.ID)
		}
		src.scope = append(src.scope, partitionScope{p.ID, p.Offset, start})
		if p.Offset == kafka.FirstOffset {
			p.Offset = start
		}
		if p.Offset < start {
			gap := fmt.Sprintf("%s[%d] expired offsets [%d,%d)", o.topic, p.ID, p.Offset, start)
			if !o.resumeEarliest {
				return nil, fmt.Errorf("%s: inspect retention loss before -resume-earliest", gap)
			}
			log.Print(gap)
			p.Offset = start
			if !o.dryRun {
				src.note(kafka.Message{Partition: p.ID, Offset: start - 1})
			}
		}
		rotation = (rotation + int(p.Offset%int64(len(assignments)))) % len(assignments)
		src.partitions = append(src.partitions, partitionCursor{PartitionAssignment: p, index: i, end: -1})
	}
	// Small limits still rotate between runs, but a preview is reproducible
	// until a starting offset changes.
	src.partitions = append(src.partitions[rotation:], src.partitions[:rotation]...)
	return src, nil
}

func (s *replaySource) advance() {
	s.read++
	if len(s.partitions) < 2 || s.read < s.quantum {
		return
	}
	first := s.partitions[0]
	copy(s.partitions, s.partitions[1:])
	s.partitions[len(s.partitions)-1] = first
	s.read = 0
}

func (s *replaySource) next(ctx context.Context) (kafka.Message, error) {
	for len(s.partitions) > 0 {
		if err := ctx.Err(); err != nil {
			return kafka.Message{}, err
		}
		p := &s.partitions[0]
		if len(p.buffered) == 0 {
			if p.end < 0 || p.Offset < p.end {
				if err := s.fill(ctx, p); err != nil {
					return kafka.Message{}, err
				}
			}
			if len(p.buffered) == 0 {
				s.partitions = s.partitions[1:]
				s.read = 0
				continue
			}
		}
		msg := p.buffered[0]
		p.buffered[0] = kafka.Message{}
		p.buffered = p.buffered[1:]
		s.advance()
		return msg, nil
	}
	return kafka.Message{}, io.EOF
}

// Buffer a bounded page per partition across turns. Keep the fetch cursor
// separate from completed offsets. A single large first record must still
// make progress even if the broker returns more than the requested bytes.
func (s *replaySource) fill(ctx context.Context, p *partitionCursor) error {
	budget := s.pageBudget
	result, err := s.fetch(ctx, &kafka.FetchRequest{Topic: s.topic, Partition: p.ID, Offset: p.Offset, MinBytes: 1, MaxBytes: int64(max(1, min(256<<10, budget/2))), MaxWait: 100 * time.Millisecond})
	if err == nil {
		err = result.Error
	}
	if err != nil {
		return fmt.Errorf("fetch %s[%d]: %w", s.topic, p.ID, err)
	}
	if result.LogStartOffset > p.Offset {
		return fmt.Errorf("retention advanced on %s[%d], preview again", s.topic, p.ID)
	}
	if p.end < 0 {
		p.end = result.HighWatermark
	}
	if p.end > result.HighWatermark {
		return errPlanChanged
	}
	if p.Offset > result.HighWatermark {
		return fmt.Errorf("offset ahead of high watermark for %s[%d]", s.topic, p.ID)
	}
	for p.Offset < p.end && (len(p.buffered) == 0 || budget > 0 && len(p.buffered) < 256) {
		rec, err := result.Records.ReadRecord()
		if err == io.EOF {
			if len(p.buffered) == 0 {
				return fmt.Errorf("no fetch progress for %s[%d] at %d before end %d", s.topic, p.ID, p.Offset, p.end)
			}
			break
		}
		if err != nil {
			return fmt.Errorf("decode Kafka batch: %w", err)
		}
		if rec.Offset < p.Offset {
			continue
		}
		if rec.Offset >= p.end {
			p.Offset = p.end
			break
		}
		msg := kafka.Message{Topic: s.topic, Partition: p.ID, Offset: rec.Offset}
		if rec.Value != nil {
			msg.Value, err = io.ReadAll(rec.Value)
			if err != nil {
				return fmt.Errorf("read record: %w", err)
			}
		}
		cost := cap(msg.Value) + 256
		if cost > budget && len(p.buffered) > 0 {
			break
		}
		budget -= cost
		p.buffered = append(p.buffered, msg)
		p.Offset = rec.Offset + 1
	}
	return nil
}

func (s *replaySource) note(m kafka.Message) {
	if s.pending == nil {
		s.pending = make(map[int]int64)
	}
	s.pending[m.Partition] = m.Offset + 1
}

func (s *replaySource) commit(m kafka.Message) error {
	if s.write == nil {
		return nil
	}
	s.note(m)
	return s.flush()
}

func (s *replaySource) flush() error {
	if len(s.pending) == 0 {
		return nil
	}
	if err := s.write(map[string]map[int]int64{s.topic: s.pending}); err != nil {
		return fmt.Errorf("commit %s: %w", s.topic, err)
	}
	s.pending = nil
	return nil
}
