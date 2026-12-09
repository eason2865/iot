package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"iot/internal/contracts"
	"iot/internal/edge"
)

// An empty envelope lets a failed instrument read still drain the backlog.
func (c *collector) syncQueue(ctx context.Context, env contracts.Envelope) error {
	limit := contracts.MaxTelemetryReceiptBatch
	var live edge.Sample
	var enqueueErr error
	if env.MsgID != "" {
		limit--
		live, enqueueErr = c.store.Enqueue(env)
		if enqueueErr != nil && !errors.Is(enqueueErr, edge.ErrFull) {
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
			drainErr = c.deliver(ctx, edge.Sample{}, pending)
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
func (c *collector) pendingReplay(ctx context.Context, limit int, liveKey uint64) ([]edge.Sample, bool, error) {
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
	var pending []edge.Sample
	for _, s := range replay {
		if missing[s.Key] {
			pending = append(pending, s)
		}
	}
	return pending, len(remaining) < len(checks), nil
}

func (c *collector) deliver(ctx context.Context, live edge.Sample, batch []edge.Sample) error {
	if live.Key != 0 {
		batch = append([]edge.Sample{live}, batch...)
	}
	// Confirm in small groups so a slow link or interrupted sweep still makes progress.
	const groupSize = 16
	missing := 0
	for len(batch) > 0 {
		group := batch[:min(len(batch), groupSize)]
		var attempted []edge.Sample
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

func (c *collector) confirm(ctx context.Context, pending []edge.Sample) (int, error) {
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
func (c *collector) reconcile(ctx context.Context, queued []edge.Sample) ([]edge.Sample, error) {
	if len(queued) == 0 {
		return nil, nil
	}
	stored, err := c.lookupReceipts(ctx, queued)
	if err != nil {
		return nil, err
	}
	var confirmed, missing []edge.Sample
	for _, s := range queued {
		if stored[s.Envelope.MsgID] {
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

type receiptIDs struct {
	MessageIDs []string `json:"messageIds"`
}

func (c *collector) lookupReceipts(ctx context.Context, samples []edge.Sample) (map[string]bool, error) {
	var query receiptIDs
	for _, s := range samples {
		query.MessageIDs = append(query.MessageIDs, s.Envelope.MsgID)
	}
	body, err := json.Marshal(query)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.receiptURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.SetBasicAuth(c.tenant, c.secret)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("telemetry receipts HTTP %d", resp.StatusCode)
	}
	const maxSize = 32 << 10
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxSize+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxSize {
		return nil, errors.New("telemetry receipt response too large")
	}
	var result receiptIDs
	if err := json.Unmarshal(data, &result); err != nil {
		return nil, err
	}
	stored := make(map[string]bool, len(result.MessageIDs))
	for _, id := range result.MessageIDs {
		stored[id] = true
	}
	return stored, nil
}
