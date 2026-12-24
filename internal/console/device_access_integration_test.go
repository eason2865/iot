package console

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"iot/internal/device"
	"iot/internal/pgstore"
	pb "iot/proto/core/v1"
)

func TestModbusAddressRequiredAcrossGatewayAndCore(t *testing.T) {
	_, dsn := isolatedConsoleDB(t)
	store, err := pgstore.OpenPostgresStore(dsn, time.Minute, true)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := t.Context()
	if _, err := store.CreateTenantContext(ctx, device.Tenant{ID: "t", Name: "tenant"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateDeviceContext(ctx, device.Device{TenantID: "t", DeviceID: "d", ProductID: "p", Secret: "test-only-device-secret"}); err != nil {
		t.Fatal(err)
	}
	g := gateway{access: pb.NewDeviceAccessServiceClient(testCoreConnection(t, store))}
	for _, tc := range []struct {
		revision      int
		field         string
		want, address int
	}{
		{0, `,"address":65535`, 204, 65535}, {1, "", 400, 65535}, {1, `,"address":null`, 400, 65535}, {1, `,"address":0`, 204, 0},
	} {
		data := fmt.Sprintf(`{"revision":%d,"protocol":"modbus-tcp","productId":"p","unitId":1,"registers":[{"metric":"value","table":"input","encoding":"uint16","scale":1%s}]}`, tc.revision, tc.field)
		req := httptest.NewRequest(http.MethodPut, "/", strings.NewReader(data))
		req.SetPathValue("tenant", "t")
		req.SetPathValue("device", "d")
		w := httptest.NewRecorder()
		g.setAccessProfile(w, req)
		got, err := g.access.GetDeviceAccess(ctx, &pb.GetDeviceRequest{TenantId: "t", DeviceId: "d"})
		if err != nil || w.Code != tc.want || len(got.Registers) != 1 || got.Registers[0].Address == nil || int(got.Registers[0].GetAddress()) != tc.address {
			t.Fatal(tc, w.Code, w.Body.String(), got, err)
		}
	}
	_, err = g.access.SetDeviceAccess(ctx, &pb.SetDeviceAccessRequest{TenantId: "t", DeviceId: "d", Access: &pb.DeviceAccess{ProductId: "p", Revision: 2, Protocol: "modbus-tcp", UnitId: 1, Registers: []*pb.RegisterMapping{{Metric: "value", Table: "input", Encoding: "uint16", Scale: 1}}}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
}
