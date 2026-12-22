package managementwire

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1 "iot/proto/core/v1"
)

type interruptedCommand struct {
	corev1.CoreServiceClient
	code     codes.Code
	attempts int
	first    *corev1.CreateCommandRequest
	deadline time.Time
}

func (c *interruptedCommand) CreateCommand(ctx context.Context, req *corev1.CreateCommandRequest, _ ...grpc.CallOption) (*corev1.CreateCommandResponse, error) {
	c.attempts++
	deadline, ok := ctx.Deadline()
	if c.attempts == 1 {
		c.first, c.deadline = req, deadline
		return nil, status.Error(c.code, "interrupted")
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
			client := &interruptedCommand{code: tc.code}
			got, err := SubmitCommand(t.Context(), client, "t", "d", tc.key, CommandRequest{})
			if client.attempts != tc.calls || client.first.IdempotencyKey != tc.key ||
				tc.calls == 2 && (err != nil || got.ID != "original") || tc.calls == 1 && status.Code(err) != tc.code {
				t.Fatalf("key=%q code=%s attempts=%d got=%+v err=%v", tc.key, tc.code, client.attempts, got, err)
			}
		})
	}
}
