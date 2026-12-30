package adminapi

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"iot/internal/command"
	"iot/internal/core"
	"iot/internal/device"
	"iot/internal/httpkit"
	"iot/internal/pgstore"
	"iot/internal/pgtest"
	"iot/internal/telemetry"
	corev1 "iot/proto/core/v1"
)

// Exercise the production router/middleware -> real gRPC -> isolated PostgreSQL.
func contractIntegrationServer(t *testing.T) (http.Handler, *sql.DB, string) {
	return contractServerWithFleetGateway(t, func(_ grpc.ClientConnInterface, h http.Handler) http.Handler { return h })
}

func contractServerWithFleetGateway(t *testing.T, newGateway func(grpc.ClientConnInterface, http.Handler) http.Handler) (http.Handler, *sql.DB, string) {
	t.Helper()
	fixture := pgtest.Isolated(t)
	admin, schema := fixture.DB, fixture.Schema
	store, err := pgstore.OpenPostgresStore(fixture.DSN, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rpc := grpc.NewServer()
	corev1.RegisterCoreServiceServer(rpc, core.NewService(core.StorePorts(store), nil))
	corev1.RegisterDeviceAccessServiceServer(rpc, core.NewDeviceAccessService(store))
	corev1.RegisterFleetServiceServer(rpc, core.NewFleetService(store))
	go func() { _ = rpc.Serve(listener) }()
	t.Cleanup(rpc.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	api := &Server{rpc: corev1.NewCoreServiceClient(conn)}
	handler := managementServer(newGateway(conn, api.managementHandler(httpkit.BearerTokenMiddlewareWithTenants("admin", map[string]string{"tenant-t": "t"}, nil))))
	return handler, admin, schema
}

func contractRequest(t *testing.T, h http.Handler, method, path, token, body string, want int) map[string]json.RawMessage {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	if rec.Code != want {
		t.Fatalf("%s %s: HTTP %d want %d: %s", method, path, rec.Code, want, rec.Body.String())
	}
	var response map[string]json.RawMessage
	if want == http.StatusNoContent {
		if rec.Body.Len() != 0 {
			t.Fatalf("unexpected body for HTTP 204: %s", rec.Body.String())
		}
	} else if want != 404 {
		if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
			t.Fatal(err)
		}
	}
	return response
}

func TestIngestAcknowledgesArchivedReceipt(t *testing.T) {
	h, db, _ := contractIntegrationServer(t)
	contractRequest(t, h, "POST", "/api/v1/tenants", "admin", `{"id":"t","name":"Tenant"}`, 201)
	contractRequest(t, h, "POST", "/api/v1/tenants/t/devices", "admin", `{"deviceId":"d","productId":"p","secret":"example-device-secret"}`, 201)
	if _, err := db.Exec(`INSERT INTO telemetry_receipts (tenant_id,device_id,msg_id,received_at,archived_at)
 VALUES ('t','d','old',now()-interval '40 days',now())`); err != nil {
		t.Fatal(err)
	}
	const path = "/api/v1/tenants/t/devices/d/telemetry"
	body := fmt.Sprintf(`{"msgId":"old","ts":%d,"type":"temp","version":"v1","payload":{"value":45}}`, time.Now().UnixMilli())
	contractRequest(t, h, "POST", path, "tenant-t", body, http.StatusNoContent)
	contractRequest(t, h, "POST", path, "tenant-t", strings.Replace(body, `{"value":45}`, "null", 1), http.StatusBadRequest)
	if rows := contractRequest(t, h, "GET", path, "tenant-t", "", http.StatusOK); string(rows["items"]) != "[]" {
		t.Fatalf("archived payload was inserted again: %s", rows["items"])
	}
}

func TestCanonicalAPIContract(t *testing.T) {
	h, db, schema := contractIntegrationServer(t)
	for _, tenant := range []string{"t", "u"} {
		contractRequest(t, h, "POST", "/api/v1/tenants", "admin", fmt.Sprintf(`{"id":%q,"name":"Tenant"}`, tenant), 201)
	}
	for _, scope := range []string{"t", "u"} {
		for _, id := range []string{".", ".."} {
			contractRequest(t, h, "POST", "/api/v1/tenants/"+scope+"/devices", "admin", fmt.Sprintf(`{"deviceId":%q,"productId":"p","secret":"example-device-secret"}`, id), 400)
		}
		for _, device := range []string{"d", "other"} {
			contractRequest(t, h, "POST", "/api/v1/tenants/"+scope+"/devices", "admin", fmt.Sprintf(`{"deviceId":%q,"productId":"p","secret":"example-device-secret"}`, device), 201)
		}
	}
	list := contractRequest(t, h, "GET", "/api/v1/tenants/t/devices?pageSize=1", "tenant-t", "", 200)
	var devices []device.Device
	_ = json.Unmarshal(list["items"], &devices)
	if len(devices) != 1 || devices[0].TenantID != "t" {
		t.Fatalf("tenant listing: %s", list["items"])
	}
	var cursor string
	_ = json.Unmarshal(list["nextCursor"], &cursor)
	if cursor == "" {
		t.Fatal("device cursor missing")
	}
	contractRequest(t, h, "GET", "/api/v1/tenants/u/devices?cursor="+url.QueryEscape(cursor), "admin", "", 400)
	contractRequest(t, h, "GET", "/api/v1/tenants/u/devices", "tenant-t", "", 403)
	for _, query := range []string{"tenantId=u", "pageSize=0", "pageSize=1&pageSize=2", "cursor=", "bad=%zz", "unknown=value"} {
		contractRequest(t, h, "GET", "/api/v1/tenants/t/devices?"+query, "tenant-t", "", 400)
	}
	contractRequest(t, h, "POST", "/api/v1/tenants/t/devices", "tenant-t", `{"tenantId":"t","deviceId":"new","productId":"p","secret":"example-device-secret"}`, 400)
	for _, body := range []string{`{"deviceId":"x","deviceId":"y","productId":"p","secret":"example-device-secret"}`, `{"deviceId":"x","productId":"   ","secret":"example-device-secret"}`} {
		contractRequest(t, h, "POST", "/api/v1/tenants/t/devices", "tenant-t", body, 400)
	}
	contractRequest(t, h, "POST", "/api/v1/tenants", "admin", `{"id":"bad-name","name":"   "}`, 400)
	for _, old := range []string{"/api/v1/devices", "/api/v1/commands", "/api/v1/telemetry", "/api/v1/devices/t/d"} {
		contractRequest(t, h, "GET", old, "admin", "", 404)
	}

	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Millisecond)
	for i := 0; i < 6; i++ {
		kind := "temp"
		if i%2 != 0 {
			kind = "voltage"
		}
		contractRequest(t, h, "POST", "/api/v1/tenants/t/devices/d/telemetry", "tenant-t", fmt.Sprintf(`{"msgId":"m%d","ts":%d,"type":%q,"version":"v1","payload":{"value":%d}}`, i, base.Add(time.Duration(i)*time.Minute).UnixMilli(), kind, i), 202)
	}
	filter := url.Values{"startTime": {base.Add(time.Minute).Format(time.RFC3339Nano)}, "endTime": {base.Add(5 * time.Minute).Format(time.RFC3339Nano)}, "type": {"temp"}, "pageSize": {"1"}, "sort": {"desc"}}
	var seen []string
	for {
		body := contractRequest(t, h, "GET", "/api/v1/tenants/t/devices/d/telemetry?"+filter.Encode(), "tenant-t", "", 200)
		var rows []telemetry.Record
		_ = json.Unmarshal(body["items"], &rows)
		for _, row := range rows {
			seen = append(seen, row.MsgID)
		}
		_ = json.Unmarshal(body["nextCursor"], &cursor)
		if cursor == "" {
			break
		}
		filter.Set("cursor", cursor)
		changed, _ := url.ParseQuery(filter.Encode())
		changed.Set("type", "voltage")
		contractRequest(t, h, "GET", "/api/v1/tenants/t/devices/d/telemetry?"+changed.Encode(), "tenant-t", "", 400)
	}
	if strings.Join(seen, ",") != "m4,m2" {
		t.Fatalf("event-time/type/pagination %v", seen)
	}
	boundQuery := url.Values{"startTime": {base.Add(2 * time.Minute).Format(time.RFC3339Nano)}, "endTime": {base.Add(4 * time.Minute).Format(time.RFC3339Nano)}, "type": {"temp"}}
	bounded := contractRequest(t, h, "GET", "/api/v1/tenants/t/devices/d/telemetry?"+boundQuery.Encode(), "tenant-t", "", 200)
	var boundaryRows []telemetry.Record
	_ = json.Unmarshal(bounded["items"], &boundaryRows)
	if len(boundaryRows) != 1 || boundaryRows[0].MsgID != "m2" {
		t.Fatalf("half-open range failed: %s", bounded["items"])
	}
	for _, query := range []string{"startTime=bad", "startTime=" + url.QueryEscape(base.Add(time.Hour).Format(time.RFC3339Nano)) + "&endTime=" + url.QueryEscape(base.Format(time.RFC3339Nano)), "sort=wrong", "type="} {
		contractRequest(t, h, "GET", "/api/v1/tenants/t/devices/d/telemetry?"+query, "tenant-t", "", 400)
	}

	created := contractRequest(t, h, "POST", "/api/v1/tenants/t/devices/d/commands", "tenant-t", `{"payload":{"switch":"on"}}`, 201)
	var id string
	_ = json.Unmarshal(created["id"], &id)
	ackPath := "/api/v1/tenants/t/devices/d/commands/" + id + "/acknowledgements"
	result := `{"status":"failed","errorCode":"MOTOR_BLOCKED","payload":{"reason":"jammed"}}`
	contractRequest(t, h, "POST", ackPath, "tenant-t", result, 409)
	// Simulate the Worker admitting a publish before the broker confirms it.
	if _, err := db.Exec("UPDATE "+schema+".commands SET delivery_attempt=1,delivery_admitted_at=now(),delivery_lease_until=now()+interval '1 minute' WHERE id=$1", id); err != nil {
		t.Fatal(err)
	}
	ack := contractRequest(t, h, "POST", ackPath, "tenant-t", result, 200)
	var state string
	_ = json.Unmarshal(ack["status"], &state)
	if state != "failed" || !strings.Contains(string(ack["result"]), "MOTOR_BLOCKED") {
		t.Fatalf("result lost: %s", ack["result"])
	}
	contractRequest(t, h, "POST", ackPath, "tenant-t", result, 200)
	contractRequest(t, h, "POST", ackPath, "tenant-t", `{"status":"acked"}`, 409)
	detail := contractRequest(t, h, "GET", "/api/v1/tenants/t/commands/"+id, "tenant-t", "", 200)
	if !strings.Contains(string(detail["result"]), "jammed") {
		t.Fatal("stored result not exposed")
	}
	body := contractRequest(t, h, "GET", "/api/v1/tenants/t/commands?deviceId=d&status=failed&sort=asc", "tenant-t", "", 200)
	var cmds []command.Record
	_ = json.Unmarshal(body["items"], &cmds)
	if len(cmds) != 1 || cmds[0].ID != id || cmds[0].Result == nil {
		t.Fatalf("command filter/result: %s", body["items"])
	}
	contractRequest(t, h, "POST", "/api/v1/tenants/t/devices/other/commands", "tenant-t", `{"payload":{}}`, 201)
	deviceCommands := contractRequest(t, h, "GET", "/api/v1/tenants/t/devices/d/commands", "tenant-t", "", 200)
	var deviceRows []command.Record
	_ = json.Unmarshal(deviceCommands["items"], &deviceRows)
	if len(deviceRows) != 1 || deviceRows[0].ID != id {
		t.Fatalf("device-scoped commands leaked: %s", deviceCommands["items"])
	}
	oldest := contractRequest(t, h, "GET", "/api/v1/tenants/t/commands?endTime=0001-01-01T00:00:00Z", "tenant-t", "", 200)
	var oldestRows []command.Record
	_ = json.Unmarshal(oldest["items"], &oldestRows)
	if len(oldestRows) != 0 {
		t.Fatal("explicit minimum endTime was treated as absent")
	}
	contractRequest(t, h, "GET", "/api/v1/tenants/t/commands?status=unknown", "tenant-t", "", 400)
	for _, payload := range []string{"null", "[]", "true", "123"} {
		contractRequest(t, h, "POST", "/api/v1/tenants/t/devices/d/commands", "tenant-t", `{"payload":`+payload+`}`, 400)
	}
	var acknowledgements, events int
	if err := db.QueryRow("SELECT count(*) FROM "+schema+".command_ack WHERE command_id=$1", id).Scan(&acknowledgements); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow("SELECT count(*) FROM "+schema+".command_events WHERE command_id=$1 AND event_type='failed'", id).Scan(&events); err != nil {
		t.Fatal(err)
	}
	if acknowledgements != 1 || events != 1 {
		t.Fatalf("duplicate audit: %d/%d", acknowledgements, events)
	}
}

func TestRegisterDeviceSecretBoundaries(t *testing.T) {
	h, _, _ := contractIntegrationServer(t)
	contractRequest(t, h, "POST", "/api/v1/tenants", "admin", `{"id":"t","name":"Test"}`, 201)
	for _, tc := range []struct {
		secret string
		status int
	}{
		{"a", 400}, {strings.Repeat("a", 15), 400}, {strings.Repeat("密", 5) + "a", 201},
		{strings.Repeat("密", 24), 201}, {strings.Repeat("密", 24) + "a", 400},
	} {
		contractRequest(t, h, "POST", "/api/v1/tenants/t/devices", "admin", fmt.Sprintf(`{"deviceId":"d%d","productId":"p","secret":%q}`, len(tc.secret), tc.secret), tc.status)
	}
}

// Exercise the external management API used by the load generator.
func TestKeyedCommandRecovery(t *testing.T) {
	for _, fault := range []string{"slow-device-lock", "deadline", "serialization-failure"} {
		t.Run(fault, func(t *testing.T) {
			h, db, schema := contractIntegrationServer(t)
			contractRequest(t, h, "POST", "/api/v1/tenants", "admin", `{"id":"t","name":"Tenant"}`, 201)
			contractRequest(t, h, "POST", "/api/v1/tenants/t/devices", "admin", `{"deviceId":"d","productId":"p","secret":"example-device-secret"}`, 201)
			server := httptest.NewServer(h)
			defer server.Close()
			submit := func(want int) []byte {
				t.Helper()
				req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/api/v1/tenants/t/devices/d/commands", strings.NewReader(`{"payload":{"switch":"on"}}`))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer tenant-t")
				req.Header.Set("Idempotency-Key", "retry-key")
				response, err := server.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				body, err := io.ReadAll(response.Body)
				if err != nil || response.StatusCode != want || !json.Valid(body) {
					t.Fatalf("status=%d body=%s err=%v", response.StatusCode, body, err)
				}
				return body
			}
			switch fault {
			case "slow-device-lock", "deadline":
				tx, err := db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				if _, err := tx.Exec("SELECT 1 FROM " + schema + ".devices FOR UPDATE"); err != nil {
					t.Fatal(err)
				}
				if fault == "deadline" {
					submit(http.StatusGatewayTimeout)
					var count int
					if err := tx.QueryRow("SELECT count(*) FROM " + schema + ".commands").Scan(&count); err != nil || count != 0 {
						t.Fatalf("commands=%d err=%v", count, err)
					}
					if err := tx.Rollback(); err != nil {
						t.Fatal(err)
					}
				} else {
					timer := time.AfterFunc(3600*time.Millisecond, func() { _ = tx.Rollback() })
					defer timer.Stop()
				}
			case "serialization-failure":
				_, err := db.Exec(fmt.Sprintf(`
 CREATE SEQUENCE %[1]s.attempt;
 CREATE FUNCTION %[1]s.fail_once() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF nextval('%[1]s.attempt')=1 THEN RAISE serialization_failure; END IF;
 RETURN NEW;
 END $$;
 CREATE TRIGGER fail_once BEFORE INSERT ON %[1]s.commands FOR EACH ROW EXECUTE FUNCTION %[1]s.fail_once();`, schema))
				if err != nil {
					t.Fatal(err)
				}
			}
			var first string
			for range 2 {
				body := submit(http.StatusCreated)
				var cmd struct{ ID string }
				if json.Unmarshal(body, &cmd) != nil || cmd.ID == "" || first != "" && first != cmd.ID {
					t.Fatalf("first=%q body=%s", first, body)
				}
				first = cmd.ID
			}
			var commands, events int
			if err := db.QueryRow(fmt.Sprintf("SELECT (SELECT count(*) FROM %[1]s.commands), (SELECT count(*) FROM %[1]s.command_events WHERE event_type='created')", schema)).Scan(&commands, &events); err != nil || commands != 1 || events != 1 {
				t.Fatalf("commands=%d events=%d err=%v", commands, events, err)
			}
		})
	}
}
