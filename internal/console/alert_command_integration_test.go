package console

import (
	"context"
	"encoding/json"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"iot/internal/contracts"
	"iot/internal/core"
	"iot/internal/insights"
	"iot/internal/platform"
	pb "iot/proto/core/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestConfirmedModelCommand(t *testing.T) {
	db, dsn := isolatedConsoleDB(t)
	ctx := t.Context()
	store, err := platform.OpenPostgresStore(dsn, time.Minute, true)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	_, err = store.CreateTenantContext(ctx, platform.Tenant{ID: "field", Name: "Field"})
	if err != nil {
		t.Fatal(err)
	}
	conn := testCoreConnection(t, store)
	g := gateway{core: pb.NewCoreServiceClient(conn), fleet: pb.NewFleetServiceClient(conn), access: pb.NewDeviceAccessServiceClient(conn), db: db, config: config{SessionKey: strings.Repeat("x", 32)}}
	actor := person{name: "operator", account: account{Access: Access{PlatformAlerts: true, Tenants: map[string]Grant{"field": {Write: true}}}}}
	r := httptest.NewRequest("POST", "/", strings.NewReader(`{"id":"meter","label":"Meter","version":1,"metrics":[{"key":"x","label":"x","min":0,"max":10}],"commands":[{"name":"capture","parameters":[{"key":"samples","min":1,"max":4}]}]}`))
	r.SetPathValue("tenant", "field")
	r.SetPathValue("id", strings.Repeat("a", 64))
	r = r.WithContext(context.WithValue(ctx, personKey{}, actor))
	w := httptest.NewRecorder()
	g.publishFleetModel(w, r)
	if w.Code != 204 {
		t.Fatal(w.Code, w.Body)
	}
	if err = store.ImportFleetDevices(ctx, "field", []platform.FleetRegistration{{DeviceID: "meter-07", ProductID: "meter", SiteID: "site", Secret: "test-only-device-secret"}}); err != nil {
		t.Fatal(err)
	}
	tool := contracts.AlertTool{Name: contracts.ProposeDeviceCommand, Target: "meter-07", Command: "capture", Parameters: map[string]json.RawMessage{"samples": []byte("10")}}
	w = httptest.NewRecorder()
	g.previewDeviceCommand(w, r, tool)
	if w.Code != 422 {
		t.Fatal("accepted out-of-range samples", w.Code, w.Body)
	}
	tool.Parameters["samples"] = []byte("3")
	w = httptest.NewRecorder()
	g.previewDeviceCommand(w, r, tool)
	var preview struct{ Preview struct{ Token string } }
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &preview) != nil || preview.Preview.Token == "" {
		t.Fatal("bad preview", w.Code, w.Body)
	}
	var count int
	if err = db.QueryRow("SELECT count(*) FROM commands").Scan(&count); err != nil || count != 0 {
		t.Fatal("preview dispatched", count, err)
	}
	body, _ := json.Marshal(map[string]string{"token": preview.Preview.Token})
	var id string
	for range 2 {
		confirm := httptest.NewRequest("POST", "/", strings.NewReader(string(body))).WithContext(r.Context())
		confirm.SetPathValue("tenant", "field")
		confirm.SetPathValue("id", r.PathValue("id"))
		w = httptest.NewRecorder()
		g.confirmAlertAction(w, confirm)
		var reply struct{ ID string }
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &reply) != nil || reply.ID == "" || id != "" && id != reply.ID {
			t.Fatal("command confirm", w.Code, w.Body)
		}
		id = reply.ID
	}
	if err = db.QueryRow("SELECT count(*) FROM commands WHERE tenant_id='field' AND payload=$1::jsonb", `{"action":"capture","parameters":{"samples":3}}`).Scan(&count); err != nil || count != 1 {
		t.Fatal("expected one exact command", count, err)
	}
}

func testCoreConnection(t testing.TB, store *platform.PostgresStore, extra ...func(*grpc.Server)) *grpc.ClientConn {
	t.Helper()
	server := grpc.NewServer()
	for _, register := range extra {
		register(server)
	}
	pb.RegisterCoreServiceServer(server, core.NewService(store, nil))
	pb.RegisterFleetServiceServer(server, core.NewFleetService(store))
	providers, err := insights.LoadProviders()
	if err != nil {
		t.Fatal(err)
	}
	pb.RegisterInsightServiceServer(server, insights.New(store, providers))
	pb.RegisterDeviceAccessServiceServer(server, core.NewDeviceAccessService(store))
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go server.Serve(l)
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient(l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}
