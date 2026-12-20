package platform

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type stubDispatchStore struct {
	mu       sync.Mutex
	claims   int
	commands []Command
	limits   []int
}

func (s *stubDispatchStore) ClaimCommandsForDispatchContext(_ context.Context, limit int, _ time.Duration) ([]Command, error) {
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
	noopPublisher
	publish func(context.Context, Command) error
}

func (p dispatchPublisher) PublishCommand(ctx context.Context, c Command) error {
	return p.publish(ctx, c)
}

func TestDispatcherClaimsJustBeforeEachBoundedPublish(t *testing.T) {
	s := &stubDispatchStore{commands: []Command{{ID: "a", DispatchAttempts: 1}, {ID: "b", DispatchAttempts: 10}}}
	count := 0
	p := dispatchPublisher{publish: func(ctx context.Context, c Command) error {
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
	d := NewCommandDispatcher(s, p, time.Minute)
	d.concurrency = 1
	d.batchSize = 2
	d.lease = time.Second
	d.dispatchOnce(t.Context())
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
	dispatcher := NewCommandDispatcher(store, noopPublisher{}, time.Minute)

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
		t.Fatal("CommandDispatcher.Run kept running after the context was cancelled")
	}

}

func TestSlowPublishDoesNotBlockOtherDevices(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	if _, err := s.CreateDeviceContext(ctx, Device{TenantID: "t", DeviceID: "other", ProductID: "p", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	create := func(id string) Command {
		c, err := s.CreateCommandWithKey(ctx, "t", id, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	first := create("d")
	next := create("d")
	release := make(chan struct{})
	seen := make(chan string, 3)
	d := NewCommandDispatcher(s, dispatchPublisher{publish: func(ctx context.Context, c Command) error {
		seen <- c.ID
		if c.ID == first.ID {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}}, time.Minute)
	d.pollEvery = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); d.Run(ctx, nil) }()
	defer func() { cancel(); <-done }()
	expect := func(id string) {
		t.Helper()
		select {
		case got := <-seen:
			if got != id {
				t.Fatalf("expected %s, got %s", id, got)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("publish stalled: %s", id)
		}
	}
	expect(first.ID)
	expect(create("other").ID)
	close(release)
	expect(next.ID)
}

func TestDispatchPollOnlyAfterIdleOrUnsuccessfulBatch(t *testing.T) {
	for _, failed := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			store := &stubDispatchStore{commands: []Command{{ID: "a"}, {ID: "b"}, {ID: "c"}}}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			start := time.Now()
			var thirdAt time.Duration
			d := NewCommandDispatcher(store, dispatchPublisher{publish: func(_ context.Context, cmd Command) error {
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
				time.Sleep(d.pollEvery)
			}
			synctest.Wait()
			cancel()
			<-done
			// Three commands and one empty read. No sleep between successful batches.
			if (thirdAt >= d.pollEvery) != failed || store.claims != 4 || len(store.commands) != 0 {
				t.Fatalf("failed=%v: elapsed=%s claims=%d remaining=%d", failed, time.Since(start), store.claims, len(store.commands))
			}
		})
	}
}

func TestDispatchStaggersIdlePolls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &stubDispatchStore{}
		d := NewCommandDispatcher(store, dispatchPublisher{}, time.Minute)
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
			time.Sleep(d.pollEvery / time.Duration(d.concurrency))
		}
	})
}
