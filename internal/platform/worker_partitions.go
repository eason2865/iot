package platform

import (
	"context"
	"errors"
	"time"

	"github.com/segmentio/kafka-go"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

// One shared byte budget bounds queued and in-flight batches. A hot
// partition can exert backpressure at the budget, not at a per-lane cap.
func consumePartitions(ctx context.Context, fetch func(context.Context) (kafka.Message, error), batchSize int, handle func(context.Context, []kafka.Message) error) error {
	group, run := errgroup.WithContext(ctx)
	const capacity = 8 << 20
	queued := semaphore.NewWeighted(capacity)
	weight := func(msg kafka.Message) int64 {
		n := len(msg.Key) + len(msg.Value)
		for _, h := range msg.Headers {
			n += len(h.Key) + len(h.Value)
		}
		return min(int64(n)+256, capacity)
	}

	incoming := make(chan kafka.Message)
	jobs := make(chan []kafka.Message)
	finished := make(chan int)
	group.Go(func() error {
		for run.Err() == nil {
			msg, err := fetch(run)
			if run.Err() != nil {
				return nil
			}
			if err != nil {
				return err
			}
			if err := queued.Acquire(run, weight(msg)); err != nil {
				return nil
			}
			select {
			case <-run.Done():
				return nil
			case incoming <- msg:
			}
		}
		return nil
	})
	group.Go(func() error {
		defer close(jobs)
		schedulePartitions(run, incoming, jobs, finished, batchSize)
		return nil
	})
	for range 6 {
		group.Go(func() error {
			for batch := range jobs {
				if run.Err() != nil {
					return nil
				}
				partition := batch[0].Partition
				var cost int64
				for _, msg := range batch {
					cost += weight(msg)
				}
				if err := handle(run, batch); err != nil {
					return err
				}
				clear(batch)
				queued.Release(cost)
				select {
				case <-run.Done():
					return nil
				case finished <- partition:
				}
			}
			return nil
		})
	}
	err := group.Wait()
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// Only the scheduler touches queues. An entry stays present while a batch
// runs so arrivals cannot schedule a second handler for the same partition.
// Send one batch per turn, then put a still-busy partition last.
func schedulePartitions(ctx context.Context, incoming <-chan kafka.Message, jobs chan<- []kafka.Message, finished <-chan int, batchSize int) {
	queues := make(map[int][]kafka.Message)
	var ready []int
	// Give sparse telemetry lanes a short coalescing window. Full batches
	// bypass the tick. Commands (batchSize=1) never enter the waiting set.
	var tick <-chan time.Time
	if batchSize > 1 {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		tick = ticker.C
	}
	waiting := make(map[int]bool)
	schedule := func(p int) {
		if len(queues[p]) < batchSize {
			waiting[p] = true
			return
		}
		delete(waiting, p)
		ready = append(ready, p)
	}
	for ctx.Err() == nil {
		var send chan<- []kafka.Message
		var batch []kafka.Message
		if len(ready) > 0 {
			q := queues[ready[0]]
			n := min(len(q), batchSize)
			batch = q[:n:n]
			send = jobs
		}
		select {
		case <-ctx.Done():
			return
		case <-tick:
			for p := range waiting {
				ready = append(ready, p)
			}
			clear(waiting)
		case msg := <-incoming:
			q, exists := queues[msg.Partition]
			queues[msg.Partition] = append(q, msg)
			if !exists || waiting[msg.Partition] {
				schedule(msg.Partition)
			}
		case send <- batch:
			p := ready[0]
			ready = ready[1:]
			queues[p] = queues[p][len(batch):]
		case p := <-finished:
			if len(queues[p]) == 0 {
				delete(queues, p)
			} else {
				schedule(p)
			}
		}
	}
}
