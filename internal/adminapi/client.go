package adminapi

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/middleware/circuitbreaker"
	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/status"

	"iot/internal/infrastructure/rpctls"
	"iot/internal/instrument"
	"iot/internal/managementwire"
	"iot/internal/observability"
	"iot/internal/runtimeconfig"
	pb "iot/proto/core/v1"
)

func coreEndpoints() []string {
	return runtimeconfig.SplitCSV(runtimeconfig.EnvOrDefault("IOT_CORE_ENDPOINTS", "127.0.0.1:9001"))
}

func newRPCClient(metrics *instrument.Metrics) (*grpc.ClientConn, error) {
	endpoints := coreEndpoints()
	if len(endpoints) == 0 {
		return nil, errors.New("empty IOT_CORE_ENDPOINTS")
	}
	target := endpoints[0]
	if len(endpoints) > 1 {
		target = "direct:///" + strings.Join(endpoints, ",")
	}
	return dialCore(metrics, target, refreshingDNS{resolver.Get("dns"), 30 * time.Second})
}

func dialCore(metrics *instrument.Metrics, target string, discovery resolver.Builder) (*grpc.ClientConn, error) {
	creds, err := rpctls.ClientCredentials()
	if err != nil {
		return nil, err
	}
	tracing := otelgrpc.NewClientHandler(otelgrpc.WithPropagators(propagation.TraceContext{}))
	opts := []grpc.DialOption{grpc.WithStatsHandler(tracing)}
	if creds != nil {
		opts = append(opts, grpc.WithTransportCredentials(creds))
	}
	if strings.HasPrefix(target, "dns:///") {
		// Only explicit DNS targets opt in. Leave local and direct lists on Kratos defaults.
		opts = append(opts, grpc.WithResolvers(discovery), grpc.WithDisableServiceConfig(),
			grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`))
	}
	// Per-call budgets can be longer than the default, so apply them once.
	return kgrpc.NewClient(context.Background(),
		kgrpc.WithEndpoint(target),
		kgrpc.WithTimeout(0),
		kgrpc.WithHealthCheck(false),
		// Isolate failing Core methods at the caller, before consuming an RPC slot.
		kgrpc.WithMiddleware(observeCreateCommand(metrics), circuitbreaker.Client()),
		kgrpc.WithUnaryInterceptor(managementwire.Deadline, observability.UnaryClientRequestIDInterceptor()),
		kgrpc.WithOptions(opts...),
	)
}

// Observe attempts outside the breaker. Local rejections never reach Core
// and would be indistinguishable from upstream Unavailable in HTTP metrics.
func observeCreateCommand(metrics *instrument.Metrics) middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			if _, ok := req.(*pb.CreateCommandRequest); !ok {
				return next(ctx, req)
			}
			start := time.Now()
			reply, err := next(ctx, req)
			stage := "command_create_rpc"
			switch {
			case errors.Is(err, circuitbreaker.ErrNotAllowed):
				stage = "command_create_circuit_open"
			case status.Code(err) == codes.DeadlineExceeded:
				stage = "command_create_timeout"
			case status.Code(err) == codes.Unavailable:
				stage = "command_create_unavailable"
			case err != nil:
				stage = "command_create_error"
			}
			metrics.ObserveStage(stage, start)
			return reply, err
		}
	}
}
