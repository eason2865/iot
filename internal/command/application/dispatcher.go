// Package application coordinates creation, dispatch and device results through transactional ports.
package application

import (
	"context"
	"log"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"iot/internal/command"
	commandtrace "iot/internal/command/observe"
)

const DefaultConcurrency = 4

// Publisher only accepts a leased command. The adapter publishes its notice.
type Publisher interface {
	PublishCommand(context.Context, command.Record) error
}

type DispatchStore interface {
	ClaimCommandsForDispatchContext(ctx context.Context, limit int, lease time.Duration) ([]command.Record, error)
	MarkCommandPublishedContext(ctx context.Context, id string, attempt int) error
	RescheduleCommandContext(ctx context.Context, id string, attempt int, retryAfter time.Duration) error
	ExpireCommandsContext(ctx context.Context) (int64, error)
	RecoverStaleCommandsContext(ctx context.Context, staleFor time.Duration, maxAttempts int) (int64, int64, error)
}

type Dispatcher struct {
	store        DispatchStore
	publisher    Publisher
	timeout      time.Duration
	PollInterval time.Duration
	Wake         <-chan struct{}
	lease        time.Duration
	batchSize    int
	concurrency  int
}

func NewDispatcher(store DispatchStore, publisher Publisher, timeout time.Duration) *Dispatcher {
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	return &Dispatcher{
		store: store, publisher: publisher, timeout: timeout,
		PollInterval: time.Second, lease: 30 * time.Second,
		batchSize: 100, concurrency: DefaultConcurrency,
	}
}

func (d *Dispatcher) Run(ctx context.Context, preparePublisher func(context.Context) error) {
	if d == nil || d.store == nil || d.publisher == nil {
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	scansDone := make(chan struct{})
	go func() {
		defer close(scansDone)
		ticker := time.NewTicker(d.PollInterval)
		defer ticker.Stop()
		for {
			if ctx.Err() != nil {
				return
			}
			d.scanCommands(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	defer func() { cancel(); <-scansDone }()
	if preparePublisher != nil {
		if err := preparePublisher(ctx); err != nil {
			if ctx.Err() == nil {
				log.Printf("command publisher: %v", err)
			}
			return
		}
	}
	d.dispatch(ctx, true)
}

func (d *Dispatcher) scanCommands(ctx context.Context) {
	// Requeue commands stranded in 'published' (Kafka event never confirmed by
	// the worker) and fail commands that exhausted dispatch attempts.
	if requeued, ended, err := d.store.RecoverStaleCommandsContext(ctx, d.timeout, command.MaxDispatchAttempts); err != nil {
		log.Printf("command recovery scan error: %v", err)
	} else if requeued > 0 || ended > 0 {
		log.Printf("command recovery scan requeued %d, ended %d commands", requeued, ended)
	}
	if expired, err := d.store.ExpireCommandsContext(ctx); err != nil {
		log.Printf("command timeout scan error: %v", err)
	} else if expired > 0 {
		log.Printf("command expiry scan finalized %d commands", expired)
	}
}

// DispatchPending drains one bounded batch without starting periodic maintenance.
func (d *Dispatcher) DispatchPending(ctx context.Context) {
	d.dispatch(ctx, false)
}

// Each lane owns at most one Kafka publish. Do not wait for a slow peer
// between polls. SQL serializes claims for each device across replicas.
func (d *Dispatcher) dispatch(ctx context.Context, continuous bool) {
	var lanes sync.WaitGroup
	width := min(d.concurrency, d.batchSize)
	// One shared ticker lets any free lane take the fallback scan, even
	// when a previous claim is stalled. Without a creation signal, preserve
	// the original staggered polling rate.
	var poll <-chan time.Time
	if continuous {
		interval := d.PollInterval
		if d.Wake == nil {
			interval = max(time.Nanosecond, interval/time.Duration(width))
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		poll = ticker.C
	}
	for lane := range width {
		lanes.Go(func() {
			drain := !continuous || lane == 0
			for ctx.Err() == nil {
				if !drain {
					select {
					case <-ctx.Done():
						return
					case <-d.Wake:
					case <-poll:
					}
				}
				drain = d.publishBatch(ctx, lane, width)
				if !continuous {
					return
				}
			}
		})
	}
	lanes.Wait()
}

func (d *Dispatcher) publishBatch(ctx context.Context, lane, width int) bool {
	successful := true
	for i := lane; i < d.batchSize && ctx.Err() == nil; i += width {
		commands, err := d.store.ClaimCommandsForDispatchContext(ctx, 1, d.lease)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("command dispatch claim error: %v", err)
			}
			return false
		}
		if len(commands) == 0 {
			return false
		}
		if !d.dispatchClaimed(ctx, commands[0]) {
			successful = false
		}
	}
	return successful
}

func (d *Dispatcher) dispatchClaimed(ctx context.Context, cmd command.Record) bool {
	ctx, span := commandtrace.Start(commandtrace.WithParent(ctx, cmd.TraceParent), "command.dispatch", cmd.ID, trace.SpanKindInternal)
	span.SetAttributes(attribute.Int("iot.command.attempt", cmd.DispatchAttempts))
	commandtrace.Elapsed(span, "iot.command.age_at_dispatch_ms", cmd.CreatedAt, cmd.UpdatedAt)
	var err error
	defer func() { commandtrace.End(span, err) }()
	budget := d.lease / 2
	if !cmd.PublishUntil.IsZero() {
		budget = min(budget, time.Until(cmd.PublishUntil))
		if budget <= 0 {
			return false
		}
	}
	publishCtx, cancel := context.WithTimeout(ctx, budget)
	err = d.publisher.PublishCommand(publishCtx, cmd)
	cancel()
	if err != nil {
		backoff := command.RetryBackoff(cmd.DispatchAttempts)
		log.Printf("command dispatch error: id=%s err=%v", cmd.ID, err)
		if retryErr := d.store.RescheduleCommandContext(ctx, cmd.ID, cmd.DispatchAttempts, backoff); retryErr != nil {
			log.Printf("command reschedule error: id=%s err=%v", cmd.ID, retryErr)
		}
		return false
	}
	if err = d.store.MarkCommandPublishedContext(ctx, cmd.ID, cmd.DispatchAttempts); err != nil {
		log.Printf("command mark published error: id=%s err=%v", cmd.ID, err)
	}
	return err == nil
}
