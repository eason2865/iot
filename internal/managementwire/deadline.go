package managementwire

import (
	"context"
	"time"

	"google.golang.org/grpc"
)

type callTimeout struct {
	grpc.EmptyCallOption
	limit time.Duration
}

// WithCallTimeout replaces the default RPC budget, never the caller's deadline.
func WithCallTimeout(limit time.Duration) grpc.CallOption { return callTimeout{limit: limit} }

func Deadline(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	limit := RPCTimeout
	for _, opt := range opts {
		if v, ok := opt.(callTimeout); ok {
			limit = v.limit
		}
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	return invoke(ctx, method, req, reply, cc, opts...)
}
