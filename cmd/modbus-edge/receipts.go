package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"iot/internal/contracts"
	"iot/internal/edge"
)

type receiptIDs struct {
	MessageIDs []string `json:"messageIds"`
}

func (c *collector) lookupReceipts(ctx context.Context, samples []edge.Sample) (contracts.TelemetryReceipts, error) {
	var result contracts.TelemetryReceipts
	var query receiptIDs
	for _, s := range samples {
		query.MessageIDs = append(query.MessageIDs, s.Envelope.MsgID)
	}
	body, err := json.Marshal(query)
	if err != nil {
		return result, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.receiptURL, bytes.NewReader(body))
	if err != nil {
		return result, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.SetBasicAuth(c.tenant, c.secret)
	resp, err := c.http.Do(req)
	if err != nil {
		return result, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return result, fmt.Errorf("telemetry receipts HTTP %d", resp.StatusCode)
	}
	const maxSize = 256 << 10
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxSize+1))
	if err != nil {
		return result, err
	}
	if len(data) > maxSize {
		return result, errors.New("telemetry receipt response too large")
	}
	if err := json.Unmarshal(data, &result); err != nil {
		return result, err
	}
	return result, nil
}
