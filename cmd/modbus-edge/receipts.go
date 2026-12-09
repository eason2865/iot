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

	"iot/internal/edge"
)

// Include the fresh sample even when the oldest queued records fill the batch.
// Only its first publication is live; subsequent attempts retain its ID and time.
func (c *collector) flush(ctx context.Context, limit int, live edge.Sample) error {
	batch := make([]edge.Sample, 0, limit)
	if live.Key != 0 {
		batch = append(batch, live)
	}
	oldest, err := c.store.Oldest(limit - len(batch))
	if err != nil {
		return err
	}
	for _, s := range oldest {
		if s.Key != live.Key {
			batch = append(batch, s)
		}
	}

	// Confirm in small groups so a slow link or interrupted sweep still makes progress.
	const groupSize = 16
	missing := 0
	for len(batch) > 0 {
		group := batch[:min(len(batch), groupSize)]
		for i, s := range group {
			if err := c.publish(ctx, s, s.Key != live.Key); err != nil {
				_, receiptErr := c.confirm(ctx, group[:i])
				return errors.Join(err, receiptErr)
			}
		}
		remaining, err := c.confirm(ctx, group)
		if err != nil {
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
		stored, err := c.lookupReceipts(ctx, pending)
		if err != nil {
			return len(pending), err
		}
		var confirmed, missing []edge.Sample
		for _, s := range pending {
			if stored[s.Envelope.MsgID] {
				confirmed = append(confirmed, s)
			} else {
				missing = append(missing, s)
			}
		}
		if len(confirmed) > 0 {
			if err := c.store.Ack(confirmed); err != nil {
				return len(pending), err
			}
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
