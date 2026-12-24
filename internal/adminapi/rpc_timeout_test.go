package adminapi

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"iot/internal/managementwire"
	pb "iot/proto/core/v1"
)

type deadlineCore struct {
	pb.UnimplementedCoreServiceServer
	observed chan time.Duration
}

func (s deadlineCore) ListTenants(ctx context.Context, _ *pb.ListTenantsRequest) (*pb.ListTenantsResponse, error) {
	end, _ := ctx.Deadline()
	s.observed <- time.Until(end)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(150 * time.Millisecond):
		return &pb.ListTenantsResponse{}, nil
	}
}

func TestRPCDeadlineDefaultsAndOverrides(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	ch := make(chan time.Duration, 3)
	pb.RegisterCoreServiceServer(srv, deadlineCore{observed: ch})
	go srv.Serve(ln)
	defer srv.Stop()
	t.Setenv("IOT_CORE_ENDPOINTS", ln.Addr().String())
	for _, key := range []string{"CA", "KEY", "CERT", "SERVER_NAME"} {
		t.Setenv("IOT_CORE_TLS_"+key, "")
	}
	client, err := newRPCClient(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	rpc := pb.NewCoreServiceClient(client)
	for _, test := range []struct {
		want time.Duration
		code codes.Code
		opts []grpc.CallOption
	}{
		{5 * time.Second, codes.OK, nil},
		{8 * time.Second, codes.OK, []grpc.CallOption{managementwire.WithCallTimeout(8 * time.Second)}},
		{40 * time.Millisecond, codes.DeadlineExceeded, []grpc.CallOption{managementwire.WithCallTimeout(40 * time.Millisecond)}},
	} {
		_, err = rpc.ListTenants(t.Context(), &pb.ListTenantsRequest{}, test.opts...)
		if status.Code(err) != test.code {
			t.Fatalf("timeout %v: %v", test.want, err)
		}
		select {
		case got := <-ch:
			if got <= 0 || got > test.want+100*time.Millisecond || got < test.want-time.Second {
				t.Fatalf("deadline %v want %v", got, test.want)
			}
		case <-time.After(time.Second):
			t.Fatal("missing server deadline")
		}
	}
}
