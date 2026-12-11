package console

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"iot/internal/contracts"
	"iot/internal/core"
	"iot/internal/insights"
	"iot/internal/platform"
	pb "iot/proto/core/v1"

	"github.com/zeromicro/go-zero/rest/router"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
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

type missingCommandDevice struct{ pb.FleetServiceClient }

func (missingCommandDevice) GetFleetDevice(ctx context.Context, in *pb.FleetDeviceRequest, _ ...grpc.CallOption) (*pb.FleetDevice, error) {
	if _, ok := ctx.Deadline(); !ok {
		return nil, status.Error(codes.Internal, "missing confirmation deadline")
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(3600 * time.Millisecond):
		return nil, status.Error(codes.NotFound, "device not found")
	}
}

func TestSlowAlertCommandConfirmation(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	routes, err := Wrap(router.NewRouter(), "", "", nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	g := routes.(*gateway)
	g.db, g.fleet = db, missingCommandDevice{}
	g.core, g.access = pb.NewCoreServiceClient(nil), pb.NewDeviceAccessServiceClient(nil)
	g.SessionKey = strings.Repeat("s", 32)
	actor := person{name: "operator", account: account{Access: Access{PlatformAlerts: true, Tenants: map[string]Grant{"field": {Write: true}}}}}
	a := alertAction{Kind: contracts.ProposeDeviceCommand, Actor: actor.name, Tenant: "field", Device: "meter", Alert: strings.Repeat("a", 64), Expires: time.Now().Add(time.Minute).Unix()}
	body, err := json.Marshal(map[string]string{"token": g.signAlertAction(a, actor)})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), personKey{}, actor)))
	}))
	server.Config.WriteTimeout = 3300 * time.Millisecond
	server.Start()
	defer server.Close()
	res, err := server.Client().Post(server.URL+"/console/api/tenants/field/alerts/"+a.Alert+"/confirmations", "application/json", strings.NewReader(string(body)))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != http.StatusNotFound || !strings.Contains(string(data), "不存在") {
		t.Fatalf("response=%d %q err=%v", res.StatusCode, data, err)
	}
	var code int
	if err := db.QueryRow(`SELECT http_status FROM console_audit WHERE actor='operator' AND action='command.create' AND tenant='field' AND target='meter' AND finished_at IS NOT NULL`).Scan(&code); err != nil || code != res.StatusCode {
		t.Fatalf("audit status=%d err=%v", code, err)
	}
}
