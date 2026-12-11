package edge

import (
	"context"
	"errors"
	"fmt"
	"time"

	"iot/internal/contracts"
)

type replayRound struct {
	rejections     error
	store          *Store
	publish        func(context.Context, Sample, bool) error
	lookupReceipts func(context.Context, []Sample) (contracts.TelemetryReceipts, error)
}

// Sync admits the live sample and drains a bounded window using durable platform receipts.
func (s *Store) Sync(ctx context.Context, env contracts.Envelope, publish func(context.Context, Sample, bool) error, lookup func(context.Context, []Sample) (contracts.TelemetryReceipts, error)) error {
	c := replayRound{store: s, publish: publish, lookupReceipts: lookup}
	err := c.sync(ctx, env)
	return errors.Join(err, c.rejections)
}

func (c *replayRound) sync(ctx context.Context, env contracts.Envelope) error {
	limit := contracts.MaxTelemetryReceiptBatch
	var live Sample
	var enqueueErr error
	if env.MsgID != "" {
		limit--
		live, enqueueErr = c.store.Enqueue(env)
		if enqueueErr != nil && !errors.Is(enqueueErr, ErrFull) {
			return enqueueErr
		}
	}
	pending, freed, err := c.pendingReplay(ctx, limit, live.Key)
	if err != nil {
		// A fresh sample can still reach the inbox while the receipt API is unavailable.
		return errors.Join(enqueueErr, err, c.deliver(ctx, live, nil))
	}
	var drainErr error
	if enqueueErr != nil {
		if !freed {
			// No receipt freed a slot. Try delivering this window before retrying admission.
			drainErr = c.deliver(ctx, Sample{}, pending)
			pending = nil
		}
		live, enqueueErr = c.store.Enqueue(env)
		if enqueueErr != nil {
			return errors.Join(enqueueErr, drainErr)
		}
	}
	return errors.Join(drainErr, c.deliver(ctx, live, pending))
}

// Reclaim receipts across both windows, querying each ID once before sending.
func (c *replayRound) pendingReplay(ctx context.Context, limit int, liveKey uint64) ([]Sample, bool, error) {
	checks, replay, err := c.store.RecoveryBatches(limit, liveKey)
	if err != nil {
		return nil, false, err
	}
	remaining, err := c.reconcile(ctx, checks)
	if err != nil {
		return nil, false, err
	}
	missing := make(map[uint64]bool, len(remaining))
	for _, s := range remaining {
		missing[s.Key] = true
	}
	var pending []Sample
	for _, s := range replay {
		if missing[s.Key] {
			pending = append(pending, s)
		}
	}
	return pending, len(remaining) < len(checks), nil
}

func (c *replayRound) deliver(ctx context.Context, live Sample, batch []Sample) error {
	if live.Key != 0 {
		batch = append([]Sample{live}, batch...)
	}
	// Confirm in small groups so a slow link or interrupted sweep still makes progress.
	const groupSize = 16
	missing := 0
	for len(batch) > 0 {
		group := batch[:min(len(batch), groupSize)]
		var attempted []Sample
		var publishErr error
		for i, s := range group {
			if publishErr = ctx.Err(); publishErr != nil {
				break
			}
			attempted = group[:i+1]
			if publishErr = c.publish(ctx, s, s.Key != live.Key); publishErr != nil {
				break
			}
		}
		if n := len(attempted); n > 0 && attempted[n-1].Key != live.Key {
			if err := c.store.MarkReplayAttempt(attempted[n-1].Key); err != nil {
				return errors.Join(err, publishErr)
			}
		}
		remaining, receiptErr := c.confirm(ctx, attempted)
		if err := errors.Join(publishErr, receiptErr); err != nil {
			return err
		}
		missing += remaining
		batch = batch[len(group):]
	}
	if missing > 0 {
		return fmt.Errorf("awaiting platform receipt for %d queued samples", missing)
	}
	return nil
}

func (c *replayRound) confirm(ctx context.Context, pending []Sample) (int, error) {
	if len(pending) == 0 {
		return 0, nil
	}
	for attempt := 0; attempt < 2; attempt++ {
		missing, err := c.reconcile(ctx, pending)
		if err != nil {
			return len(pending), err
		}
		if len(missing) == 0 {
			return 0, nil
		}
		pending = missing
		if attempt == 0 {
			select {
			case <-ctx.Done():
				return len(pending), ctx.Err()
			case <-time.After(250 * time.Millisecond):
			}
		}
	}
	return len(pending), nil
}

// Reconcile the entire selected window before MQTT retries can fail or time out.
func (c *replayRound) reconcile(ctx context.Context, queued []Sample) ([]Sample, error) {
	if len(queued) == 0 {
		return nil, nil
	}
	receipts, err := c.lookupReceipts(ctx, queued)
	if err != nil {
		return nil, err
	}
	stored := make(map[string]bool, len(receipts.MessageIDs))
	for _, id := range receipts.MessageIDs {
		stored[id] = true
	}
	var confirmed, missing []Sample
	for _, s := range queued {
		id := s.Envelope.MsgID
		if reason := receipts.Rejected[id]; reason != "" {
			c.rejections = errors.Join(c.rejections, fmt.Errorf("platform permanently rejected %q: %s", id, reason))
			confirmed = append(confirmed, s)
		} else if stored[id] {
			confirmed = append(confirmed, s)
		} else {
			missing = append(missing, s)
		}
	}
	if len(confirmed) > 0 {
		if err := c.store.Ack(confirmed); err != nil {
			return nil, err
		}
	}
	return missing, nil
}
