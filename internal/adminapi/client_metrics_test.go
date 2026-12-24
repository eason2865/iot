package adminapi

import (
	"context"
	"testing"

	"github.com/go-kratos/kratos/v3/middleware/circuitbreaker"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"iot/internal/instrument"
	pb "iot/proto/core/v1"
)

func TestCommandMetricsSeparateCircuitFromUpstream(t *testing.T) {
	metrics := instrument.NewMetrics()
	want := map[string]error{
		"command_create_rpc":          nil,
		"command_create_timeout":      status.Error(codes.DeadlineExceeded, "slow"),
		"command_create_circuit_open": circuitbreaker.ErrNotAllowed,
		"command_create_unavailable":  status.Error(codes.Unavailable, "upstream"),
		"command_create_error":        status.Error(codes.InvalidArgument, "invalid"),
	}
	for stage, failure := range want {
		call := observeCreateCommand(metrics)(func(context.Context, any) (any, error) { return stage, failure })
		for _, req := range []any{&pb.CreateCommandRequest{}, &pb.ListTenantsRequest{}} {
			if got, err := call(t.Context(), req); got != stage || err != failure {
				t.Fatalf("%s changed response", stage)
			}
		}
	}
	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "iot_pipeline_duration_seconds" {
			continue
		}
		for _, metric := range family.Metric {
			stage := metric.Label[0].GetValue()
			if _, ok := want[stage]; ok {
				if metric.GetHistogram().GetSampleCount() != 1 {
					t.Fatalf("%s count=%d", stage, metric.GetHistogram().GetSampleCount())
				}
				delete(want, stage)
			}
		}
	}
	if len(want) != 0 {
		t.Fatalf("missing stages %v", want)
	}
}
