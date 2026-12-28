package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/google/uuid"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"sync/atomic"
	"time"
)

// An exhausted gateway request may already have committed. Keep its key
// for read-only reconciliation, never resubmit it as a new command.
type unavailable struct {
	key string
	err error
}

func (e *unavailable) Error() string { return e.err.Error() }
func (e *unavailable) Unwrap() error { return e.err }

func (f *fleet) request(ctx context.Context, m *meter, command bool) (string, error) {
	method, path := http.MethodGet, m.path+"/status"
	var body io.Reader
	if command {
		method, path = http.MethodPost, m.path+"/commands"
		body = bytes.NewBufferString(`{"payload":{"switch":"toggle"}}`)
	}
	req, err := http.NewRequestWithContext(ctx, method, path, body)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+os.Getenv("MANAGEMENT_API_TOKEN"))
	if command {
		req.Header.Set("Content-Type", "application/json")
		// net/http can repeat a replayable request on a broken reused connection.
		// Give each logical command a unique, stable key and count those retries.
		req.Header.Set("Idempotency-Key", uuid.NewString())
	}
	var out struct{ ID string }
	var status struct{ TenantID, DeviceID string }
	var target any = &status
	if command {
		target = &out
	}
	if err := f.doRequest(req, target); err != nil {
		return "", err
	}
	if !command {
		if status.TenantID != m.tenant || status.DeviceID != m.id {
			return "", fmt.Errorf("mismatched status for %s", m.id)
		}
		return "", nil
	}
	if out.ID == "" {
		return "", &unavailable{req.Header.Get("Idempotency-Key"), errors.New("missing command ID")}
	}
	return out.ID, nil
}

func readResponseJSON(body io.Reader, target any) error {
	const limit = 1 << 20
	data, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err != nil {
		return err
	}
	if len(data) > limit {
		return errors.New("oversized HTTP response")
	}
	return json.Unmarshal(data, target)
}

// Retry only safe reads and keyed commands during a soak. Keep the original
// request clock and key even if the first response was lost after commit.
func (f *fleet) doRequest(req *http.Request, target any) error {
	for attempt := 0; ; attempt++ {
		current := req
		if req.Method == http.MethodPost {
			var attempts atomic.Int64
			trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) {
				if attempts.Add(1) > 1 {
					f.commandRetries.Add(1)
				}
			}}
			current = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
		}
		res, err := f.http.Do(current)
		status := 0
		if err == nil {
			status = res.StatusCode
			if status/100 == 2 {
				err = readResponseJSON(res.Body, target)
				res.Body.Close()
				if err == nil {
					return nil
				}
				// A successful POST may have committed. Only reconcile by key.
				if req.Method == http.MethodPost {
					return &unavailable{req.Header.Get("Idempotency-Key"), err}
				}
			} else {
				res.Body.Close()
				if !retryableResponse(res, nil) {
					return fmt.Errorf("HTTP %d", status)
				}
				err = fmt.Errorf("HTTP %d", status)
			}
		}
		if req.Context().Err() != nil {
			return req.Context().Err()
		}
		if status/100 == 2 || status == 0 {
			if !retryableResponse(nil, err) {
				return err
			}
		}
		if !f.soak || attempt >= 2 || req.Method != http.MethodGet && (req.Method != http.MethodPost || req.Header.Get("Idempotency-Key") == "" || req.GetBody == nil) {
			return &unavailable{req.Header.Get("Idempotency-Key"), err}
		}
		f.httpRetries.Add(1)
		log.Printf("http_retry method=%s status=%d err=%v", req.Method, status, err)
		select {
		case <-req.Context().Done():
			return req.Context().Err()
		case <-time.After(time.Duration(attempt+1) * 250 * time.Millisecond):
		}
		req = req.Clone(req.Context())
		if req.GetBody != nil {
			req.Body, err = req.GetBody()
			if err != nil {
				return err
			}
		}
	}
}

func retryableResponse(res *http.Response, err error) bool {
	if err != nil {
		var network net.Error
		return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &network) && network.Timeout()
	}
	switch res.StatusCode {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}
