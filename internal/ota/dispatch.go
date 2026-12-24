package ota

import (
	"context"
	"log"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

const (
	notificationBatch       = 32
	notificationConcurrency = 4
)

func (s *Service) Run(ctx context.Context) {
	var loops sync.WaitGroup
	if s.notify != nil {
		loops.Go(func() { poll(ctx, "notifications", s.notifyBatch) })
	}
	poll(ctx, "expiration", s.store.Expire)
	loops.Wait()
}

// Each operation claims a bounded unit of work. Drain known backlog immediately,
// but back off on database errors and when no more work is available.
func poll(ctx context.Context, name string, work func(context.Context) (bool, error)) {
	for ctx.Err() == nil {
		more, err := work(ctx)
		if err != nil && ctx.Err() == nil {
			log.Printf("OTA %s: %v", name, err)
		} else if more {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

func (s *Service) notifyBatch(ctx context.Context) (bool, error) {

	batch, err := s.store.ClaimNotifications(ctx, notificationBatch)
	if err != nil {
		return false, err
	}
	var group errgroup.Group
	group.SetLimit(notificationConcurrency)
	for _, n := range batch {
		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			failed := false
			if err := s.notify(ctx, n); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				log.Printf("OTA notification failed tenant=%q job=%q device=%q: %v", n.Tenant, n.Job, n.Device, err)
				failed = true
			}

			return s.store.FinishNotification(ctx, n, failed)
		})
	}
	return len(batch) == notificationBatch, group.Wait()
}
