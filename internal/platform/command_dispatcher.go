package platform

import (
	"context"
	"log"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"iot/internal/command"
)

const dispatchConcurrency = 4

const maxDispatchAttempts = command.MaxDispatchAttempts

// Defensive bounds also protect maintenance callers from a manually corrupted
// database counter; untrusted Kafka counters are rejected before lookup.
func commandRetryBackoff(attempt int) time.Duration {
	return time.Second * time.Duration(1<<min(max(attempt, 0), 6))
}

type CommandDispatchStore interface {
	ClaimCommandsForDispatchContext(ctx context.Context, limit int, lease time.Duration) ([]Command, error)
	MarkCommandPublishedContext(ctx context.Context, id string, attempt int) error
	RescheduleCommandContext(ctx context.Context, id string, attempt int, retryAfter time.Duration) error
	ExpireCommandsContext(ctx context.Context) (int64, error)
	RecoverStaleCommandsContext(ctx context.Context, staleFor time.Duration, maxAttempts int) (int64, int64, error)
}

type CommandDispatcher struct {
	store       CommandDispatchStore
	publisher   MessagePublisher
	timeout     time.Duration
	pollEvery   time.Duration
	lease       time.Duration
	batchSize   int
	concurrency int
}

func NewCommandDispatcher(store CommandDispatchStore, publisher MessagePublisher, timeout time.Duration) *CommandDispatcher {
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	return &CommandDispatcher{store: store, publisher: publisher, timeout: timeout, pollEvery: time.Second, lease: 30 * time.Second, batchSize: 100, concurrency: dispatchConcurrency}
}

func (d *CommandDispatcher) Run(ctx context.Context, preparePublisher func(context.Context) error) {
	if d == nil || d.store == nil || d.publisher == nil {
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	scansDone := make(chan struct{})
	go func() {
		defer close(scansDone)
		ticker := time.NewTicker(d.pollEvery)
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

func (d *CommandDispatcher) dispatchOnce(ctx context.Context) {
	d.scanCommands(ctx)
	d.dispatchPending(ctx)
}

func (d *CommandDispatcher) scanCommands(ctx context.Context) {
	// Requeue commands stranded in 'published' (Kafka event never confirmed by
	// the worker) and fail commands that exhausted dispatch attempts.
	if requeued, ended, err := d.store.RecoverStaleCommandsContext(ctx, d.timeout, maxDispatchAttempts); err != nil {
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

func (d *CommandDispatcher) dispatchPending(ctx context.Context) {
	d.dispatch(ctx, false)
}

// Each lane owns at most one Kafka publish. Do not wait for a slow peer
// between polls. SQL serializes claims for each device across replicas.
func (d *CommandDispatcher) dispatch(ctx context.Context, continuous bool) {
	var lanes sync.WaitGroup
	width := min(d.concurrency, d.batchSize)
	for lane := range width {
		lanes.Go(func() {
			ticker := time.NewTicker(d.pollEvery)
			defer ticker.Stop()
			for ctx.Err() == nil {
				for i := lane; i < d.batchSize && ctx.Err() == nil; i += width {
					commands, err := d.store.ClaimCommandsForDispatchContext(ctx, 1, d.lease)
					if err != nil {
						if ctx.Err() == nil {
							log.Printf("command dispatch claim error: %v", err)
						}
						break
					}
					if len(commands) == 0 {
						break
					}
					d.dispatchClaimed(ctx, commands[0])
				}
				if !continuous {
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		})
	}
	lanes.Wait()
}

func (d *CommandDispatcher) dispatchClaimed(ctx context.Context, command Command) {
	ctx, span := startCommandSpan(withCommandParent(ctx, command.traceParent), "command.dispatch", command.ID, trace.SpanKindInternal)
	span.SetAttributes(attribute.Int("iot.command.attempt", command.DispatchAttempts))
	commandElapsed(span, "iot.command.age_at_dispatch_ms", command.CreatedAt, command.UpdatedAt)
	var err error
	defer func() { endCommandSpan(span, err) }()
	budget := d.lease / 2
	if !command.publishUntil.IsZero() {
		budget = min(budget, time.Until(command.publishUntil))
		if budget <= 0 {
			return
		}
	}
	publishCtx, cancel := context.WithTimeout(ctx, budget)
	err = d.publisher.PublishCommand(publishCtx, command)
	cancel()
	if err != nil {
		backoff := commandRetryBackoff(command.DispatchAttempts)
		log.Printf("command dispatch error: id=%s err=%v", command.ID, err)
		if retryErr := d.store.RescheduleCommandContext(ctx, command.ID, command.DispatchAttempts, backoff); retryErr != nil {
			log.Printf("command reschedule error: id=%s err=%v", command.ID, retryErr)
		}
		return
	}
	if err = d.store.MarkCommandPublishedContext(ctx, command.ID, command.DispatchAttempts); err != nil {
		log.Printf("command mark published error: id=%s err=%v", command.ID, err)
	}
}
