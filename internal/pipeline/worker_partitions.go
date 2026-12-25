package pipeline

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

func (w *Worker) runConsumers(ctx context.Context) error {
	if err := PrepareKafka(ctx, w.metrics, w.prepareConsumers); err != nil {
		return err
	}
	defer func() { _ = w.telemetryReader.Close() }()
	defer func() { _ = w.commandReader.Close() }()
	consumers, consumerCtx := errgroup.WithContext(ctx)
	if w.metrics != nil {
		// Capture immutable group identities before either reader can rejoin.
		configs := []consumerProbe{
			{kind: "telemetry", ReaderConfig: w.telemetryReader.Config()},
			{kind: "command", ReaderConfig: w.commandReader.Config()},
		}
		consumers.Go(func() error { w.monitorConsumerLag(consumerCtx, configs); return nil })
	}
	consumers.Go(func() error { return w.consumeTelemetry(consumerCtx) })
	if w.mqtt != nil {
		consumers.Go(func() error { return w.consumeCommands(consumerCtx) })
	}
	return consumers.Wait()
}

// A lost generation invalidates the offsets of the whole consumer group.
// Drain its lanes before replacing the reader. The other group, MQTT and
// compensation remain live. Never retry an MQTT publish in this loop.
func (w *Worker) consume(ctx context.Context, slot *consumerReader, kind string, batchSize int, handle func(context.Context, []kafka.Message) error) error {
	for ctx.Err() == nil {
		var fatal error
		var once sync.Once
		w.metrics.SetWorkerComponent("kafka_"+kind, true)
		err := w.consumeGeneration(ctx, *slot, kind, batchSize, func(run context.Context, batch []kafka.Message) error {
			err := handle(run, batch)
			// A sibling can lose the coordinator while this lane is still
			// publishing. Preserve a fatal error even if errgroup saw it second.
			if err != nil && !rejoinConsumer(err) && (run.Err() == nil || !errors.Is(err, run.Err()) || errors.Is(err, errCommandPublishUnconfirmed)) {
				once.Do(func() { fatal = err })
			}
			return err
		})
		w.metrics.SetWorkerComponent("kafka_"+kind, false)
		if fatal != nil {
			return fatal
		}
		if ctx.Err() != nil || !rejoinConsumer(err) {
			return err
		}
		log.Printf("%s consumer rejoining: %v", kind, err)
		if errors.Is(err, errRejoinCommandGroup) {
			w.metrics.IncDeviceWorker(kind, "commit_error")
		} else {
			w.metrics.IncDeviceWorker(kind, "error")
		}
		cfg := (*slot).Config()
		_ = (*slot).Close()
		sleepBeforeKafkaRetry(ctx)
		if ctx.Err() == nil {
			*slot = kafka.NewReader(cfg)
		}
	}
	return ctx.Err()
}

func rejoinConsumer(err error) bool {
	if err == nil || errors.Is(err, errCommandPublishUnconfirmed) {
		return false
	}
	if cause := errors.Unwrap(err); cause != nil {
		return rejoinConsumer(cause)
	}
	if errors.Is(err, errRejoinCommandGroup) {
		return true
	}
	// A failed telemetry batch may also report a prefix commit failure.
	// Do not mask a business error joined with a coordinator interruption.
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, cause := range joined.Unwrap() {
			if !rejoinConsumer(cause) {
				return false
			}
		}
		return true
	}
	return errors.Is(err, kafka.NotCoordinatorForGroup) || errors.Is(err, kafka.GroupCoordinatorNotAvailable) ||
		errors.Is(err, kafka.RebalanceInProgress) || errors.Is(err, kafka.IllegalGeneration) || errors.Is(err, kafka.UnknownMemberId)
}

const (
	consumerQueueBytes         = 8 << 20 // per consumer, including active batches
	DefaultConsumerParallelism = 6
	telemetryBatchSize         = 16
	coalesceWindow             = 20 * time.Millisecond
)

// One consumer slot can hold at most one store connection. Leave room
// for one compensation operation and two non-telemetry operations.
func TelemetryConcurrency(requested, connections int) int {
	if requested <= 0 {
		requested = DefaultConsumerParallelism
	}
	if connections > 0 {
		requested = min(requested, max(1, connections-3))
	}
	return requested
}

// A partition has at most one batch in flight. Handlers submit offsets only
// after processing, so a failed record blocks later offsets in its partition
// even when the reader batches commits. Keep retained payloads bounded.
func (w *Worker) consumeGeneration(ctx context.Context, reader consumerReader, kind string, batchSize int, handle func(context.Context, []kafka.Message) error) error {
	parallelism := DefaultConsumerParallelism
	if kind == "telemetry" && w.telemetryConcurrency > 0 {
		parallelism = w.telemetryConcurrency
	}
	observe := w.metrics.FetchObserver(kind)
	return consumePartitions(ctx, func(ctx context.Context) (kafka.Message, error) {
		for {
			msg, err := reader.FetchMessage(ctx)
			if ctx.Err() == nil {
				observe(err)
			}
			if err == nil || ctx.Err() != nil || !retryConsumerError(err) {
				return msg, err
			}
			log.Printf("%s fetch error: %v", kind, err)
			w.metrics.IncDeviceWorker(kind, "error")
			sleepBeforeKafkaRetry(ctx)
		}
	}, batchSize, parallelism, handle)
}

// One shared byte budget bounds queued and in-flight batches. A hot
// partition can exert backpressure at the budget, not at a per-lane cap.
func consumePartitions(ctx context.Context, fetch func(context.Context) (kafka.Message, error), batchSize, parallelism int, handle func(context.Context, []kafka.Message) error) error {
	group, run := errgroup.WithContext(ctx)
	const capacity = consumerQueueBytes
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
	for range parallelism {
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
		ticker := time.NewTicker(coalesceWindow)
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
