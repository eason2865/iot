package adminapi

import (
	"context"
	"errors"
	"strings"

	"github.com/go-kratos/kratos/v3/middleware/circuitbreaker"
	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc"

	"iot/internal/infrastructure/rpctls"
	"iot/internal/managementwire"
	"iot/internal/observability"
	"iot/internal/runtimeconfig"
)

func coreEndpoints() []string {
	return runtimeconfig.SplitCSV(runtimeconfig.EnvOrDefault("IOT_CORE_ENDPOINTS", "127.0.0.1:9001"))
}

func newRPCClient() (*grpc.ClientConn, error) {
	endpoints := coreEndpoints()
	if len(endpoints) == 0 {
		return nil, errors.New("empty IOT_CORE_ENDPOINTS")
	}
	creds, err := rpctls.ClientCredentials()
	if err != nil {
		return nil, err
	}
	tracing := otelgrpc.NewClientHandler(otelgrpc.WithPropagators(propagation.TraceContext{}))
	opts := []grpc.DialOption{grpc.WithStatsHandler(tracing)}
	if creds != nil {
		opts = append(opts, grpc.WithTransportCredentials(creds))
	}
	target := endpoints[0]
	if len(endpoints) > 1 {
		target = "direct:///" + strings.Join(endpoints, ",")
	}
	// Per-call budgets can be longer than the default, so apply them once.
	return kgrpc.NewClient(context.Background(),
		kgrpc.WithEndpoint(target),
		kgrpc.WithTimeout(0),
		kgrpc.WithHealthCheck(false),
		// Isolate failing Core methods at the caller, before consuming an RPC slot.
		kgrpc.WithMiddleware(circuitbreaker.Client()),
		kgrpc.WithUnaryInterceptor(managementwire.Deadline, observability.UnaryClientRequestIDInterceptor()),
		kgrpc.WithOptions(opts...),
	)
}
