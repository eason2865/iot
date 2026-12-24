package console

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"iot/internal/device"
	"iot/internal/pgstore"
	pb "iot/proto/core/v1"
)

func TestWebhookFailureConsole(t *testing.T) {
	db, dsn := isolatedConsoleDB(t)
	store, err := pgstore.OpenPostgresStore(dsn, time.Minute, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	g := gateway{mux: http.NewServeMux(), db: db, fleet: pb.NewFleetServiceClient(testCoreConnection(t, store))}
	g.registerFleet()
	if _, err := store.CreateTenantContext(t.Context(), device.Tenant{ID: "t", Name: "test"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateDeviceContext(t.Context(), device.Device{TenantID: "t", DeviceID: "d", ProductID: "p", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	var id int64
	err = db.QueryRow(`WITH rule AS (INSERT INTO fleet_rules(tenant_id,product_id,model_version,metric,threshold,direction,duration_seconds)
		VALUES ('t','p',1,'offline',0,'above',1) RETURNING id),
		alarm AS (INSERT INTO fleet_alarms(tenant_id,device_id,rule_id,opened_at) SELECT 't','d',id,now() FROM rule RETURNING id)
		INSERT INTO fleet_webhook_outbox(tenant_id,alarm_id,event,body,attempts) SELECT 't',id,'opened','{}',8 FROM alarm RETURNING id`).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	key := strconv.FormatInt(id, 10)
	grants := map[string]Grant{"t": {}, "other": {Write: true}}
	call := func(method, tenant, path string, code int) *httptest.ResponseRecorder {
		t.Helper()
		actor := person{name: "operator", account: account{Access: Access{Tenants: grants}}}
		r := httptest.NewRequestWithContext(context.WithValue(t.Context(), personKey{}, actor), method, "/console/api/tenants/"+tenant+"/fleet/webhook-failures"+path, nil)
		w := httptest.NewRecorder()
		g.mux.ServeHTTP(w, r)
		if w.Code != code {
			t.Fatalf("%s %s: %d %s", method, r.URL, w.Code, w.Body)
		}
		return w
	}
	var page struct{ Items []struct{ ID string } }
	if err := json.Unmarshal(call("GET", "t", "", 200).Body.Bytes(), &page); err != nil || len(page.Items) != 1 || page.Items[0].ID != key {
		t.Fatalf("page=%+v err=%v", page, err)
	}
	path := "/" + key + "/retries"
	call("POST", "t", path, 403)
	call("POST", "other", path, 409)
	grants["t"] = Grant{Write: true}
	call("POST", "t", path, 204)
	call("POST", "t", path, 409)
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM console_audit WHERE action='fleet.webhook.retry' AND actor='operator' AND tenant='t' AND target=$1 AND http_status=204`, key).Scan(&count); err != nil || count != 1 {
		t.Fatal("successful audit", count, err)
	}
}
