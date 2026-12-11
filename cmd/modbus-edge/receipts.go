package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"iot/internal/edge"
)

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
