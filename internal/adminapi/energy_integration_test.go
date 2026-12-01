package adminapi

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"google.golang.org/grpc"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/router"

	"iot/internal/console"
	"iot/internal/contracts"
	"iot/internal/platform"
)

func TestEnergyGatewayUsesCore(t *testing.T) {
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/energy/analyses" || r.Header.Get("Authorization") != "Bearer "+strings.Repeat("a", 32) {
			t.Errorf("unexpected agent request %s", r.URL.Path)
		}
		var analysis struct {
			Alarm        platform.EnergyAlarm
			Measurements []platform.EnergyPoint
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
	h, db, schema := contractServerWithEnergyGateway(t, func(conn grpc.ClientConnInterface) *rest.Server {
		cfg := fmt.Sprintf(`{"alertToken":%q,"sessionKey":"local-test-signing-key-12345678901234","users":{"operator":{"keyHash":"%x","tenants":{"t":{"registerDevices":true,"write":true,"diagnose":true}}},"reader":{"keyHash":"%x","tenants":{"t":{}}}},"tenants":{"t":{"management":"tenant-t","operator":"diagnosis-only"}}}`,
			strings.Repeat("a", 32), sha256.Sum256([]byte(consoleTestKey)), sha256.Sum256([]byte(consoleTestKey)))
		routes, err := console.Wrap(router.NewRouter(), cfg, agent.URL, map[string]string{"tenant-t": "t"}, nil, conn)
		if err != nil {
			t.Fatal(err)
		}
		deviceGateway, err = console.Wrap(router.NewRouter(), "", "", nil, nil, conn)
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
	const base = "/console/api/tenants/t/energy"
	const secret = "example-local-device-secret"
	const registration = "deviceId,productId,siteId,secret\nbattery,energy-storage,station-1," + secret
	const shadow = `{"version":0,"settings":{"reportIntervalSeconds":30}}`
	const profile = `{"productId":"energy-storage","protocol":"modbus-tcp","unitId":1,"registers":[{"metric":"soc","address":0,"table":"input","encoding":"uint16","scale":0.1}]}`

	request("GET", base+"/models", "", 401)
	login("reader")
	request("GET", base+"/models", "", 200)
	request("GET", "/console/api/tenants/other/energy/models", "", 403)
	request("POST", base+"/devices/import", registration, 403)
	request("PUT", "/console/api/tenants/t/devices/battery/access", profile, 403)

	login("operator")
	request("POST", "/console/api/tenants/t/devices", `{"deviceId":"meter","productId":"water-meter","secret":"example-local-device-secret"}`, 201)
	const meterProfile = `{"productId":"water-meter","protocol":"modbus-tcp","unitId":1,"registers":[{"metric":"flowLpm","address":0,"table":"input","encoding":"uint16","scale":0.1}]}`
	request("PUT", "/console/api/tenants/t/devices/meter/access", meterProfile, 204)
	gotMeter := request("GET", "/console/api/tenants/t/devices/meter/access", "", 200)
	if !strings.Contains(gotMeter.Body.String(), `"metric":"flowLpm"`) {
		t.Fatal(gotMeter.Body.String())
	}
	request("POST", base+"/devices/import", registration, 204)
	request("POST", base+"/devices/import", registration, 409)
	request("GET", base+"/devices?site=station-1", "", 200)
	request("GET", base+"/devices?site=invalid%2Fsite", "", 400)
	w := request("GET", base+"/devices/battery/shadow", "", 200)
	if !strings.Contains(w.Body.String(), `"desired":{}`) || !strings.Contains(w.Body.String(), `"reported":{}`) {
		t.Fatalf("unexpected initial shadow: %s", w.Body.String())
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

	request("POST", base+"/rules", `{"productId":"energy-storage","metric":"soc","threshold":50,"direction":"above","durationSeconds":3}`, 204)
	request("GET", base+"/rules", "", 200)
	at := time.Now().UTC()
	contractRequest(t, h, "POST", "/api/v1/tenants/t/devices/battery/telemetry", "tenant-t",
		fmt.Sprintf(`{"msgId":"sample","ts":%d,"type":"telemetry","version":"v1","payload":{"soc":60,"activePowerKw":2}}`, at.UnixMilli()), 202)
	w = request("GET", base+"/sites", "", 200)
	var sites []platform.EnergySite
	if err := json.Unmarshal(w.Body.Bytes(), &sites); err != nil || len(sites) != 1 {
		t.Fatalf("site response: %s, %v", w.Body.String(), err)
	}
	power := sites[0].Metrics["activePowerKw"]
	capacity, present := sites[0].Metrics["availableEnergyKwh"]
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
	if err := db.QueryRowContext(t.Context(), `INSERT INTO `+schema+`.energy_alarms (tenant_id,device_id,rule_id,opened_at,observed_value)
		SELECT 't','battery',id,now(),60 FROM `+schema+`.energy_rules WHERE metric='soc' RETURNING id`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	request("GET", base+"/alarms", "", 200)
	alarm := fmt.Sprintf("%s/alarms/%d", base, id)
	request("POST", alarm+"/confirmation", `{"note":"private operator note"}`, 204)
	request("POST", alarm+"/analysis", `{"question":"why"}`, 200)
	request("PATCH", base+"/devices/battery", `{"revoke":true}`, 204)
	checkDeviceAccess(h, "t", secret, 401)
}
