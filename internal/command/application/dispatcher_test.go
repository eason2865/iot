package application

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"iot/internal/command"
)

type stubDispatchStore struct {
	mu       sync.Mutex
	claims   int
	commands []command.Record
	limits   []int
}

func (s *stubDispatchStore) ClaimCommandsForDispatchContext(_ context.Context, limit int, _ time.Duration) ([]command.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claims++
	s.limits = append(s.limits, limit)
	if len(s.commands) > 0 {
		commands := s.commands[:1]
		s.commands = s.commands[1:]
		return commands, nil
	}
	return nil, nil
}

type dispatchPublisher struct {
	publish func(context.Context, command.Record) error
}

func (p dispatchPublisher) PublishCommand(ctx context.Context, c command.Record) error {
	return p.publish(ctx, c)
}

func TestDispatcherClaimsJustBeforeEachBoundedPublish(t *testing.T) {
	s := &stubDispatchStore{commands: []command.Record{{ID: "a", DispatchAttempts: 1}, {ID: "b", DispatchAttempts: 10}}}
	count := 0
	p := dispatchPublisher{publish: func(ctx context.Context, c command.Record) error {
		count++
		if s.claims != count || s.limits[count-1] != 1 {
			t.Fatalf("batch preclaimed before publish: claims=%d limits=%v", s.claims, s.limits)
		}
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > time.Second/2 {
			t.Fatal("publish is not bounded within its lease")
		}
		return nil
	}}
	d := NewDispatcher(s, p, time.Minute)
	d.concurrency = 1
	d.batchSize = 2
	d.lease = time.Second
	d.scanCommands(t.Context())
	d.DispatchPending(t.Context())
	if count != 2 {
		t.Fatalf("published=%d", count)
	}
}

func (s *stubDispatchStore) MarkCommandPublishedContext(context.Context, string, int) error {
	return nil
}
func (s *stubDispatchStore) RescheduleCommandContext(context.Context, string, int, time.Duration) error {
	return nil
}
func (s *stubDispatchStore) ExpireCommandsContext(context.Context) (int64, error) {
	return 0, nil
}
func (s *stubDispatchStore) RecoverStaleCommandsContext(context.Context, time.Duration, int) (int64, int64, error) {
	return 0, 0, nil
}

// TestCommandDispatcherRunStopsOnContextCancel pins the shutdown contract of the
// dispatch loop: iot-core ties it to SIGINT/SIGTERM, so Run must return once the
// context is cancelled instead of polling forever.
func TestCommandDispatcherRunStopsOnContextCancel(t *testing.T) {
	store := &stubDispatchStore{}
	dispatcher := NewDispatcher(store, dispatchPublisher{}, time.Minute)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		dispatcher.Run(ctx, nil)
		close(done)
	}()
	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Dispatcher.Run kept running after the context was cancelled")
	}

}

func TestDispatchPollOnlyAfterIdleOrUnsuccessfulBatch(t *testing.T) {
	for _, failed := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			store := &stubDispatchStore{commands: []command.Record{{ID: "a"}, {ID: "b"}, {ID: "c"}}}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			start := time.Now()
			var thirdAt time.Duration
			d := NewDispatcher(store, dispatchPublisher{publish: func(_ context.Context, cmd command.Record) error {
				if cmd.ID == "c" {
					thirdAt = time.Since(start)
				}
				if cmd.ID == "a" && failed {
					return context.DeadlineExceeded
				}
				return nil
			}}, time.Minute)
			d.batchSize, d.concurrency = 2, 1
			done := make(chan struct{})
			go func() { d.dispatch(ctx, true); close(done) }()
			if failed {
				time.Sleep(d.PollInterval)
			}
			synctest.Wait()
			cancel()
			<-done
			// Three commands and one empty read. No sleep between successful batches.
			if (thirdAt >= d.PollInterval) != failed || store.claims != 4 || len(store.commands) != 0 {
				t.Fatalf("failed=%v: elapsed=%s claims=%d remaining=%d", failed, time.Since(start), store.claims, len(store.commands))
			}
		})
	}
}

func TestDispatchStaggersIdlePolls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &stubDispatchStore{}
		d := NewDispatcher(store, dispatchPublisher{}, time.Minute)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go d.dispatch(ctx, true)
		for i := 1; i <= 2*d.concurrency; i++ {
			synctest.Wait()
			store.mu.Lock()
			claims := store.claims
			store.mu.Unlock()
			if claims != i {
				t.Fatalf("poll %d: got %d claims", i, claims)
			}
			time.Sleep(d.PollInterval / time.Duration(d.concurrency))
		}
	})
}

type independentScanStore struct {
	stubDispatchStore
	scans chan struct{}
}

func (s *independentScanStore) ExpireCommandsContext(context.Context) (int64, error) {
	select {
	case s.scans <- struct{}{}:
	default:
	}
	return 0, nil
}
func TestTimeoutScanContinuesDuringSlowPublish(t *testing.T) {
	s := &independentScanStore{stubDispatchStore: stubDispatchStore{commands: []command.Record{{ID: "slow", DispatchAttempts: 1}}}, scans: make(chan struct{}, 32)}
	entered := make(chan struct{})
	release := make(chan struct{})
	p := dispatchPublisher{publish: func(ctx context.Context, _ command.Record) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	d := NewDispatcher(s, p, time.Minute)
	d.PollInterval = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); d.Run(ctx, nil) }()
	defer func() { cancel(); close(release); <-done }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("publish not reached")
	}
	// Drain initial scan and require a later scan while the publish is still blocked.
	for len(s.scans) > 0 {
		<-s.scans
	}
	select {
	case <-s.scans:
	case <-time.After(150 * time.Millisecond):
		t.Fatal("expiry stalled behind pending publish")
	}
}

func TestLocalWakeDrainsBetweenIdleScans(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := new(stubDispatchStore)
		wake := make(chan struct{}, 1)
		d := NewDispatcher(s, dispatchPublisher{publish: func(context.Context, command.Record) error { return nil }}, time.Minute)
		d.Wake = wake
		go d.dispatch(ctx, true)
		synctest.Wait()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if s.claims != 3 {
			t.Fatalf("idle claims=%d", s.claims)
		}
		s.commands = []command.Record{{ID: "new"}}
		wake <- struct{}{}
		synctest.Wait()
		if len(s.commands) != 0 {
			t.Fatal("missed immediate wake")
		}
	})
}
