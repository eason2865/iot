package adminapi

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"iot/internal/energy"

	"iot/internal/alarm"

	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/router"
	"google.golang.org/grpc"

	"iot/internal/console"
	"iot/internal/contracts"
	"iot/internal/platform"
)

func TestFleetGatewayUsesCore(t *testing.T) {
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/fleet/analyses" || r.Header.Get("Authorization") != "Bearer "+strings.Repeat("a", 32) {
			t.Errorf("unexpected agent request %s", r.URL.Path)
		}
		var analysis struct {
			Alarm        platform.FleetAlarm
			Measurements []platform.FleetPoint
		}
		if err := json.NewDecoder(r.Body).Decode(&analysis); err != nil {
			t.Error(err)
		}
		if analysis.Alarm.DeviceID != "battery" || analysis.Alarm.Note != "" || analysis.Alarm.ConfirmedBy != "" || len(analysis.Measurements) != 1 {
			t.Errorf("unexpected analysis evidence: %+v", analysis)
		}
		w.Write([]byte(`{"summary":"checked"}`))
	}))
	defer agent.Close()
	var deviceGateway http.Handler
	h, db, schema := contractServerWithFleetGateway(t, func(conn grpc.ClientConnInterface) *rest.Server {
		cfg := fmt.Sprintf(`{"alertToken":%q,"sessionKey":"local-test-signing-key-12345678901234","users":{"operator":{"keyHash":"%x","tenants":{"t":{"registerDevices":true,"write":true,"diagnose":true}}},"reader":{"keyHash":"%x","tenants":{"t":{}}}},"tenants":{"t":{"management":"tenant-t","operator":"diagnosis-only"}}}`,
			strings.Repeat("a", 32), sha256.Sum256([]byte(consoleTestKey)), sha256.Sum256([]byte(consoleTestKey)))
		routes, err := console.Wrap(router.NewRouter(), cfg, agent.URL, map[string]string{"tenant-t": "t"}, nil, conn, nil)
		if err != nil {
			t.Fatal(err)
		}
		deviceGateway, err = console.Wrap(router.NewRouter(), "", "", nil, nil, conn, nil)
		if err != nil {
			t.Fatal(err)
		}
		return managementServer(routes)
	})
	contractRequest(t, h, "POST", "/api/v1/tenants", "admin", `{"id":"t","name":"Factory"}`, 201)
	var cookie *http.Cookie
	request := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("X-Console-Request", "1")
		if cookie != nil {
			r.AddCookie(cookie)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s: HTTP %d want %d: %s", method, path, w.Code, want, w.Body.String())
		}
		return w
	}
	login := func(name string) {
		cookie = request("POST", "/console/api/session", fmt.Sprintf(`{"user":%q,"key":%q}`, name, consoleTestKey), 204).Result().Cookies()[0]
	}
	const base = "/console/api/tenants/t/fleet"
	const secret = "example-local-device-secret"
	const registration = "deviceId,productId,siteId,secret\nbattery,energy-storage,station-1," + secret
	const terminalModel = `{"id":"fleet-terminal","label":"Vehicle terminal","version":1,"metrics":[{"key":"speedKmh","label":"Speed","unit":"km/h","min":0,"max":100}]}`
	const shadow = `{"version":0,"settings":{"reportIntervalSeconds":30}}`
	const profile = `{"revision":0,"productId":"energy-storage","protocol":"modbus-tcp","unitId":1,"registers":[{"metric":"soc","address":0,"table":"input","encoding":"uint16","scale":0.1}]}`

	request("GET", base+"/models", "", 401)
	login("reader")
	request("GET", base+"/models", "", 200)
	request("POST", base+"/models", terminalModel, 403)
	request("GET", "/console/api/tenants/other/fleet/models", "", 403)
	request("POST", base+"/devices/import", registration, 403)
	request("PUT", "/console/api/tenants/t/devices/battery/access", profile, 403)

	login("operator")
	request("POST", base+"/models", strings.Replace(terminalModel, `"version":1`, `"version":2`, 1), 409)
	request("POST", base+"/models", terminalModel, 204)
	filtered := request("GET", base+"/models?product=fleet-terminal", "", 200).Body.String()
	if !strings.Contains(filtered, `"id":"fleet-terminal"`) || strings.Contains(filtered, `"id":"energy-storage"`) {
		t.Fatalf("unexpected filtered catalog: %s", filtered)
	}
	request("GET", base+"/models?product=fleet-terminal&afterProduct=energy-storage&afterVersion=1", "", 400)
	request("POST", base+"/models", terminalModel, 204)
	request("POST", base+"/models", strings.Replace(terminalModel, "Vehicle terminal", "Different label", 1), 409)
	request("POST", base+"/models", strings.Replace(terminalModel, "fleet-terminal", "energy-storage", 1), 409)
	request("POST", "/console/api/tenants/t/devices", `{"deviceId":"terminal","productId":"fleet-terminal","secret":"example-local-device-secret"}`, 201)
	const terminalProfile = `{"revision":0,"productId":"fleet-terminal","protocol":"modbus-tcp","unitId":1,"registers":[{"metric":"speedKmh","address":0,"table":"input","encoding":"uint16","scale":0.1}]}`
	request("PUT", "/console/api/tenants/t/devices/terminal/access", strings.Replace(terminalProfile, "speedKmh", "unknown", 1), 400)
	request("PUT", "/console/api/tenants/t/devices/terminal/access", terminalProfile, 204)
	gotTerminal := request("GET", "/console/api/tenants/t/devices/terminal/access", "", 200)
	if !strings.Contains(gotTerminal.Body.String(), `"metric":"speedKmh"`) {
		t.Fatal(gotTerminal.Body.String())
	}
	request("POST", base+"/devices/import", registration, 204)
	request("POST", base+"/devices/import", registration, 409)
	request("GET", base+"/devices?site=station-1", "", 200)
	request("GET", base+"/devices?site=invalid%2Fsite", "", 400)
	w := request("GET", base+"/devices/battery/shadow", "", 200)
	if !strings.Contains(w.Body.String(), `"desired":{}`) || !strings.Contains(w.Body.String(), `"reported":{}`) {
		t.Fatalf("unexpected initial shadow: %s", w.Body.String())
	}
	for _, body := range []string{`{"version":0,"settings":{}}`, `{"version":0,"settings":{"reportIntervalSeconds":3601}}`} {
		request("PUT", base+"/devices/battery/shadow", body, 400)
	}
	request("PUT", base+"/devices/battery/shadow", shadow, 204)
	request("PUT", base+"/devices/battery/shadow", shadow, 409)

	const devicePath = "/device-api/v1/tenants/t/devices/battery"
	checkDeviceAccess := func(handler http.Handler, user, password string, want int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest("GET", devicePath+"/access", nil)
		r.SetBasicAuth(user, password)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != want || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("device access HTTP %d want %d: %s", w.Code, want, w.Body.String())
		}
		if want == 401 && w.Header().Get("WWW-Authenticate") == "" {
			t.Fatal("missing device authentication challenge")
		}
		return w
	}
	checkDeviceAccess(h, "other", secret, 401)
	checkDeviceAccess(h, "t", "invalid-secret", 401)
	// Only this test owns the schema. Make the credential query fail independently of the device.
	if _, err := db.Exec("ALTER TABLE " + schema + ".devices RENAME TO unavailable_devices"); err != nil {
		t.Fatal(err)
	}
	checkDeviceAccess(deviceGateway, "t", secret, 503)
	if _, err := db.Exec("ALTER TABLE " + schema + ".unavailable_devices RENAME TO devices"); err != nil {
		t.Fatal(err)
	}
	checkDeviceAccess(deviceGateway, "t", secret, 200)
	request("GET", devicePath+"/shadow", "", 404)
	request("PUT", "/console/api/tenants/t/devices/battery/access", profile, 204)
	request("GET", "/console/api/tenants/t/devices/battery/access", "", 200)
	w = checkDeviceAccess(h, "t", secret, 200)
	var access contracts.AccessProfile
	if err := json.Unmarshal(w.Body.Bytes(), &access); err != nil || access.Protocol != contracts.ProtocolModbusTCP ||
		access.UnitID != 1 || len(access.Registers) != 1 || access.Registers[0].Metric != "soc" {
		t.Fatalf("device access profile: %s, %v", w.Body.String(), err)
	}
	request("PUT", base+"/devices/battery/shadow", `{"version":1,"settings":{"reportIntervalSeconds":60}}`, 400)

	request("POST", base+"/models", strings.NewReplacer(`"version":1`, `"version":2`, "speedKmh", "odometerKm", "Speed", "Odometer", "km/h", "km").Replace(terminalModel), 204)
	if got := request("GET", base+"/devices/terminal", "", 200); !strings.Contains(got.Body.String(), `"modelVersion":1`) {
		t.Fatalf("model version missing in device detail: %s", got.Body.String())
	}
	if got := request("GET", base+"/models/fleet-terminal/versions/1", "", 200); !strings.Contains(got.Body.String(), "speedKmh") {
		t.Fatalf("wrong bound version: %s", got.Body)
	}
	request("POST", base+"/rules", `{"productId":"fleet-terminal","modelVersion":2,"metric":"speedKmh","threshold":15,"direction":"above","durationSeconds":1}`, 400)
	request("POST", base+"/rules", `{"productId":"fleet-terminal","modelVersion":1,"metric":"speedKmh","threshold":15,"direction":"above","durationSeconds":1}`, 204)
	readingAt := time.Now().UTC()
	sample := fmt.Sprintf(`{"msgId":"terminal-1","ts":%d,"type":"telemetry","version":"v1","payload":{"speedKmh":23}}`, readingAt.UnixMilli())
	contractRequest(t, h, "POST", "/api/v1/tenants/t/devices/terminal/telemetry", "tenant-t", sample, 202)
	terminalQuery := url.Values{"from": {readingAt.Add(-time.Minute).Format(time.RFC3339Nano)}, "to": {readingAt.Add(time.Minute).Format(time.RFC3339Nano)}, "metric": {"speedKmh"}}
	if got := request("GET", base+"/devices/terminal/history?"+terminalQuery.Encode(), "", 200); !strings.Contains(got.Body.String(), `"value":23`) {
		t.Fatalf("first model version no longer available: %s", got.Body.String())
	}
	request("POST", base+"/rules", `{"productId":"energy-storage","metric":"soc","threshold":50,"direction":"above","durationSeconds":3}`, 204)
	request("GET", base+"/rules", "", 200)
	at := time.Now().UTC()
	contractRequest(t, h, "POST", "/api/v1/tenants/t/devices/battery/telemetry", "tenant-t",
		fmt.Sprintf(`{"msgId":"sample","ts":%d,"type":"telemetry","version":"v1","payload":{"soc":60,"activePowerKw":2}}`, at.UnixMilli()), 202)
	for _, check := range []struct {
		secret string
		body   string
		want   int
	}{
		{"invalid-secret", `{"messageIds":["sample"]}`, 401},
		{secret, `{"messageIds":[]}`, 422},
		{secret, `{"messageIds":["sample","terminal-1","missing"]}`, 200},
	} {
		r := httptest.NewRequest("POST", devicePath+"/telemetry/receipts", strings.NewReader(check.body))
		r.SetBasicAuth("t", check.secret)
		resp := httptest.NewRecorder()
		deviceGateway.ServeHTTP(resp, r)
		if resp.Code != check.want {
			t.Fatalf("receipts: %d %s", resp.Code, resp.Body)
		}
		if check.want == 200 {
			var receipts struct {
				MessageIDs []string `json:"messageIds"`
			}
			if err := json.Unmarshal(resp.Body.Bytes(), &receipts); err != nil || len(receipts.MessageIDs) != 1 || receipts.MessageIDs[0] != "sample" {
				t.Fatalf("incorrect device receipts: %s", resp.Body)
			}
		}
	}
	w = request("GET", base+"/sites", "", 200)
	var sites struct{ Items []energy.Site }
	if err := json.Unmarshal(w.Body.Bytes(), &sites); err != nil || len(sites.Items) != 1 {
		t.Fatalf("site response: %s, %v", w.Body.String(), err)
	}
	power := sites.Items[0].Metrics["activePowerKw"]
	capacity, present := sites.Items[0].Metrics["availableEnergyKwh"]
	if power.Value == nil || *power.Value != 2 || power.FreshDevices != 1 || !present || capacity.Value != nil || capacity.FreshDevices != 0 {
		t.Fatalf("site aggregates lost optional values: %s", w.Body.String())
	}
	q := url.Values{"from": {at.Add(-time.Minute).Format(time.RFC3339Nano)}, "to": {at.Add(time.Minute).Format(time.RFC3339Nano)}, "metric": {"soc"}}
	w = request("GET", base+"/devices/battery/history?"+q.Encode(), "", 200)
	if !strings.Contains(w.Body.String(), `"samples":1`) {
		t.Fatalf("missing history measurement: %s", w.Body.String())
	}
	q.Set("format", "csv")
	w = request("GET", base+"/devices/battery/history?"+q.Encode(), "", 200)
	if !strings.Contains(w.Body.String(), ",soc,%,60,1") {
		t.Fatalf("missing CSV measurement: %s", w.Body.String())
	}
	var id int64
	if err := db.QueryRowContext(t.Context(), `INSERT INTO `+schema+`.fleet_alarms (tenant_id,device_id,rule_id,opened_at,observed_value)
		SELECT 't','battery',id,now(),60 FROM `+schema+`.fleet_rules WHERE metric='soc' RETURNING id`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	request("GET", base+"/alarms", "", 200)
	alarmPath := fmt.Sprintf("%s/alarms/%d", base, id)
	request("POST", alarmPath+"/confirmation", `{"note":"private operator note"}`, 204)
	if got := request("GET", alarmPath, "", 200); !strings.Contains(got.Body.String(), "private operator note") {
		t.Fatalf("confirmation missing in detail: %s", got.Body)
	}
	request("POST", alarmPath+"/analysis", `{"question":"why"}`, 200)
	request("PATCH", base+"/devices/battery", `{"revoke":true}`, 400)
	request("PATCH", base+"/devices/battery", `{"revision":1,"revoke":true}`, 204)
	request("PATCH", base+"/devices/battery", `{"revision":1,"siteId":"stale"}`, 409)
	if current := request("GET", base+"/devices/battery", "", 200); !strings.Contains(current.Body.String(), `"revision":2`) {
		t.Fatal("missing updated revision")
	}
	checkDeviceAccess(h, "t", secret, 401)
	// Check the management contract across real gRPC pages and a lookup beyond page one.
	if _, err := db.Exec(`INSERT INTO ` + schema + `.fleet_rules(tenant_id,product_id,model_version,metric,threshold,direction,duration_seconds)
		SELECT 't','test-meter',1,'metric-'||n,1,'above',1 FROM generate_series(1,120) n`); err != nil {
		t.Fatal(err)
	}
	readPage := func(path string) ([]alarm.Rule, string) {
		t.Helper()
		var page struct {
			Items []alarm.Rule
			Next  string
		}
		if err := json.Unmarshal(request("GET", path, "", 200).Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		return page.Items, page.Next
	}
	path := base + "/rules"
	var last int64
	for _, size := range []int{50, 50, 22} {
		items, next := readPage(path)
		if len(items) != size || (next == "") != (size < 50) {
			t.Fatalf("rules page size=%d next=%q", len(items), next)
		}
		for _, r := range items {
			if r.ID <= last {
				t.Fatalf("out-of-order rule %d after %d", r.ID, last)
			}
			last = r.ID
		}
		path = base + "/rules?after=" + next
	}
	items, next := readPage(base + "/rules?productId=test-meter&modelVersion=1&metric=metric-120")
	if len(items) != 1 || items[0].ID != last || next != "" {
		t.Fatalf("exact lookup: %+v next=%s", items, next)
	}
	request("GET", base+"/rules?after=-1", "", 400)

}
