package managementwire

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-kratos/kratos/v3/middleware/circuitbreaker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1 "iot/proto/core/v1"
)

type interruptedCommand struct {
	corev1.CoreServiceClient
	failure  error
	attempts int
	first    *corev1.CreateCommandRequest
	deadline time.Time
}

func (c *interruptedCommand) CreateCommand(ctx context.Context, req *corev1.CreateCommandRequest, _ ...grpc.CallOption) (*corev1.CreateCommandResponse, error) {
	c.attempts++
	deadline, ok := ctx.Deadline()
	if c.attempts == 1 {
		c.first, c.deadline = req, deadline
		return nil, c.failure
	}
	if !ok || !deadline.Equal(c.deadline) || c.first != req {
		return nil, status.Error(codes.Internal, "changed request or extended deadline")
	}
	return &corev1.CreateCommandResponse{Command: &corev1.Command{Id: "original"}}, nil
}

func TestSubmitRetriesOnlyKeyedUnavailableWithinOriginalDeadline(t *testing.T) {
	for _, tc := range []struct {
		key   string
		code  codes.Code
		calls int
	}{{"retry", codes.Unavailable, 2}, {"", codes.Unavailable, 1}, {"retry", codes.AlreadyExists, 1}, {"retry", codes.InvalidArgument, 1}} {
		synctest.Test(t, func(t *testing.T) {
			client := &interruptedCommand{failure: status.Error(tc.code, "interrupted")}
			got, err := SubmitCommand(t.Context(), client, "t", "d", tc.key, CommandRequest{})
			if client.attempts != tc.calls || client.first.IdempotencyKey != tc.key ||
				tc.calls == 2 && (err != nil || got.ID != "original") || tc.calls == 1 && status.Code(err) != tc.code {
				t.Fatalf("key=%q code=%s attempts=%d got=%+v err=%v", tc.key, tc.code, client.attempts, got, err)
			}
		})
	}
}

func TestKeyedCommandCircuitCooldown(t *testing.T) {
	for _, tt := range []struct {
		name, key string
		limit     time.Duration
		calls     int
		code      codes.Code
	}{
		{"recover", "same", RPCTimeout, 2, codes.OK},
		{"short deadline", "same", time.Second, 1, codes.DeadlineExceeded},
		{"unkeyed", "", RPCTimeout, 1, codes.Unavailable},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := &interruptedCommand{failure: circuitbreaker.ErrNotAllowed}
				start := time.Now()
				ctx, cancel := context.WithTimeout(t.Context(), tt.limit)
				defer cancel()
				got, err := SubmitCommand(ctx, client, "t", "d", tt.key, CommandRequest{})
				elapsed := time.Since(start)
				if client.attempts != tt.calls || status.Code(err) != tt.code || elapsed > tt.limit {
					t.Fatalf("attempts=%d elapsed=%s err=%v", client.attempts, elapsed, err)
				}
				if tt.calls == 2 && (got.ID != "original" || elapsed < 3*time.Second || elapsed >= 3500*time.Millisecond) {
					t.Fatalf("unexpected circuit retry at %s: %+v", elapsed, got)
				}
			})
		})
	}
}
