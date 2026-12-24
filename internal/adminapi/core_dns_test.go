package adminapi

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"

	pb "iot/proto/core/v1"
)

type replicaCore struct {
	pb.UnimplementedCoreServiceServer
	name string
}

func (s replicaCore) GetCommand(context.Context, *pb.GetCommandRequest) (*pb.GetCommandResponse, error) {
	return &pb.GetCommandResponse{Command: &pb.Command{Id: s.name}}, nil
}

func TestCoreDNSBalancesAndRefreshesHealthyReplicas(t *testing.T) {
	for _, k := range []string{"CERT", "KEY", "CA", "SERVER_NAME"} {
		t.Setenv("IOT_CORE_TLS_"+k, "")
	}
	var addresses []resolver.Address
	for i := range 3 {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		server := grpc.NewServer()
		pb.RegisterCoreServiceServer(server, replicaCore{name: strconv.Itoa(i)})
		go func() { _ = server.Serve(l) }()
		t.Cleanup(server.Stop)
		addresses = append(addresses, resolver.Address{Addr: l.Addr().String()})
	}
	dns := manual.NewBuilderWithScheme("dns")
	dns.InitialState(resolver.State{Addresses: addresses[:1]})
	refresh := make(chan struct{}, 1)
	dns.ResolveNowCallback = func(resolver.ResolveNowOptions) {
		select {
		case refresh <- struct{}{}:
		default:
		}
	}
	conn, err := dialCore(nil, "dns:///iot-core-grpc:9001", refreshingDNS{dns, 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rpc := pb.NewCoreServiceClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// Allow subchannels to connect before checking a complete set of rounds.
	check := func(want [3]int) {
		t.Helper()
		var got [3]int
		for ctx.Err() == nil {
			got = [3]int{}
			for range 12 {
				out, err := rpc.GetCommand(ctx, &pb.GetCommandRequest{})
				if err != nil {
					t.Fatal(err)
				}
				id, err := strconv.Atoi(out.Command.Id)
				if err != nil {
					t.Fatal(err)
				}
				got[id]++
			}
			if got == want {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("calls per Core = %v, want %v", got, want)
	}
	check([3]int{12, 0, 0})
	select {
	case <-refresh:
	case <-ctx.Done():
		t.Fatal("no refresh on healthy connection")
	}
	dns.UpdateState(resolver.State{Addresses: addresses})
	check([3]int{4, 4, 4})
	dns.UpdateState(resolver.State{Addresses: addresses[1:]})
	check([3]int{0, 6, 6})
}
