package console

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/pgstore"
	"iot/internal/productmodel"
	pb "iot/proto/core/v1"
)

func TestVehicleAssistant(t *testing.T) {
	db, dsn := isolatedConsoleDB(t)
	ctx := t.Context()
	store, err := pgstore.OpenPostgresStore(dsn, time.Minute, true)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model    string
			Messages []struct{ Content string }
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model != "vehicle-fixture" || r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer fixture-key" || len(body.Messages) != 2 {
			t.Error("invalid shared model call")
			return
		}
		var evidence struct {
			Evidence struct {
				ObservedKm float64
				Metrics    map[string]json.RawMessage
			}
			Question string
		}
		if err := json.Unmarshal([]byte(body.Messages[1].Content), &evidence); err != nil || evidence.Evidence.ObservedKm != 12 || evidence.Evidence.Metrics["fuelLevelPct"] != nil || evidence.Question != "行驶了多远？" {
			t.Errorf("incorrect vehicle evidence: %s", body.Messages[1].Content)
		}
		fmt.Fprint(w, `{"choices":[{"message":{"content":"建议行驶后仍有 99% 电量。"}}]}`)
	}))
	defer endpoint.Close()
	t.Setenv("LANGUAGE_MODEL_URL", endpoint.URL+"/v1")
	t.Setenv("LANGUAGE_MODEL_NAME", "vehicle-fixture")
	t.Setenv("LANGUAGE_MODEL_KEY", "fixture-key")
	conn := testCoreConnection(t, store)
	g := gateway{mux: http.NewServeMux(), db: db, insights: pb.NewInsightServiceClient(conn)}
	g.registerInsights()
	_, err = store.CreateTenantContext(ctx, device.Tenant{ID: "t", Name: "Depot"})
	if err != nil {
		t.Fatal(err)
	}
	err = store.ImportFleetDevices(ctx, "t", []device.Registration{
		{DeviceID: "ev", ProductID: productmodel.VehicleProduct, SiteID: "depot", Secret: "local-test-secret-1"},
		{DeviceID: "van", ProductID: productmodel.VehicleProduct, SiteID: "depot", Secret: "local-test-secret-2"},
		{DeviceID: "battery", ProductID: productmodel.StorageProduct, SiteID: "depot", Secret: "local-test-secret-3"},
	})
	if err != nil {
		t.Fatal(err)
	}
	grants := map[string]Grant{"t": {}}
	call := func(tenant, device, route string, input *pb.VehicleReportRequest, want int) []byte {
		t.Helper()
		actor := person{name: "dispatcher", account: account{Access: Access{Tenants: grants}}}
		data, err := protojson.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(context.WithValue(ctx, personKey{}, actor), "POST", "/console/api/tenants/"+tenant+"/fleet/devices/"+device+"/vehicle/"+route, strings.NewReader(string(data)))
		w := httptest.NewRecorder()
		g.mux.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("%s %s: got %d want %d: %s", device, route, w.Code, want, w.Body.String())
		}
		return w.Body.Bytes()
	}
	put := func(device string, at time.Time, payload string) {
		t.Helper()
		_, err := db.Exec(`INSERT INTO telemetry_records (tenant_id,device_id,msg_id,ts,type,version,payload,received_at) VALUES ('t',$1,$2,$3,'telemetry','1',$4,$5)`, device, fmt.Sprintf("%d-%s", at.UnixMilli(), payload), at.UnixMilli(), payload, at)
		if err != nil {
			t.Fatal(err)
		}
	}
	zone := time.FixedZone("CST", 8*3600)
	now := time.Now().UTC()
	date := now.In(zone).AddDate(0, 0, -2).Format(time.DateOnly)
	start, _ := time.ParseInLocation(time.DateOnly, date, zone)
	put("ev", start.Add(-time.Minute), `{"speedKmh":345}`)
	put("ev", start, `{"odometerKm":100,"speedKmh":0}`)
	put("ev", start, `{"tractionBatterySocPct":18}`)
	put("ev", start.Add(10*time.Minute), `{"odometerKm":112,"tractionBatterySocPct":15}`)
	put("ev", start.Add(time.Hour), `{"odometerKm":9,"tractionBatterySocPct":95}`)
	put("ev", now.Add(-time.Minute), `{"tractionBatterySocPct":40}`)
	put("van", start, `{"fuelLevelPct":0}`)
	put("van", start.Add(24*time.Hour), `{"fuelLevelPct":99}`)
	// A prior-day alarm overlaps the report window, while one recovered at midnight does not.
	var rule int64
	err = db.QueryRow(`INSERT INTO fleet_rules(tenant_id,product_id,model_version,metric,threshold,direction,duration_seconds)
		VALUES ('t','connected-vehicle',1,'tractionBatterySocPct',20,'below',60) RETURNING id`).Scan(&rule)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`INSERT INTO fleet_alarms(tenant_id,device_id,rule_id,opened_at,recovered_at) VALUES
		('t','ev',$1,$2,$3),('t','ev',$1,$2,$4),('t','van',$1,$2,NULL)`, rule, start.Add(-time.Hour), start.Add(time.Minute), start)
	if err != nil {
		t.Fatal(err)
	}
	in := &pb.VehicleReportRequest{Date: date, TimeZone: "Asia/Shanghai", PlannedKm: new(float64(100)), Question: "行驶了多远？", Device: "van"}
	read := func(device string) *pb.VehicleReportResult {
		t.Helper()
		out := new(pb.VehicleReportResult)
		if err := protojson.Unmarshal(call("t", device, "report", in, 200), out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	ev := read("ev")
	if len(ev.Alarms) != 1 || ev.Alarms[0].Metric != "tractionBatterySocPct" || ev.Alarms[0].Recovered != start.Add(time.Minute).UTC().Format(time.RFC3339Nano) || ev.MoreAlarms {
		t.Fatalf("overlapping vehicle alarms: %v", ev.Alarms)
	}
	if !ev.ChatEnabled || ev.ObservedKm == nil || *ev.ObservedKm != 12 || ev.OdometerResets != 1 || ev.OdometerGaps != 1 || ev.LowSocMinutes != 10 || ev.SocCoveredMinutes != 10 || ev.LowSocEpisodes != 1 || ev.SocGaps != 1 || ev.Metrics["speedKmh"].Maximum != 0 || ev.Metrics["fuelLevelPct"] != nil {
		t.Fatalf("daily evidence: %v", ev)
	}
	if e := ev.Estimate; e.FinishPct == nil || *e.FinishPct != 15 || !e.BelowReserve || e.HistoryKm != 12 {
		t.Fatalf("unexpected estimate: %v", e)
	}
	in.PlannedKm = new(float64(20))
	if e := read("ev").Estimate; e.GetFinishPct() != 35 || e.BelowReserve {
		t.Fatal(e)
	}
	van := read("van")
	if van.ObservedKm != nil || van.Metrics["fuelLevelPct"].Samples != 1 || van.Metrics["fuelLevelPct"].Last != 0 || van.Estimate.FinishPct != nil || van.Estimate.Reason == "" {
		t.Fatal(van)
	}
	call("t", "battery", "report", in, 422)
	call("other", "ev", "report", in, 403)
	call("t", "ev", "questions", in, 403)
	grants["t"] = Grant{Write: true}
	answer := new(pb.VehicleAnswer)
	if err := protojson.Unmarshal(call("t", "ev", "questions", in, 200), answer); err != nil || !strings.Contains(answer.Answer, "当日观测里程 12 km") || !strings.Contains(answer.Answer, "预计剩余约 35%") || strings.Contains(answer.Answer, "99%") || answer.Evidence.GetObservedKm() != 12 {
		t.Fatal(answer, err)
	}
}

func TestVehicleReportUsesBoundModelForDayAndEstimate(t *testing.T) {
	_, dsn := isolatedConsoleDB(t)
	ctx := t.Context()
	store, err := pgstore.OpenPostgresStore(dsn, time.Minute, true)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.CreateTenantContext(ctx, device.Tenant{ID: "t", Name: "Depot"}); err != nil {
		t.Fatal(err)
	}
	client := pb.NewInsightServiceClient(testCoreConnection(t, store))
	now := time.Now().UTC()
	start := now.AddDate(0, 0, -2).Truncate(24 * time.Hour)
	read := func(id string) *pb.VehicleReportResult {
		t.Helper()
		out, err := client.VehicleReport(ctx, &pb.VehicleReportRequest{TimeZone: "UTC", Tenant: "t", Device: id, Date: start.Format(time.DateOnly), PlannedKm: new(float64(100))})
		if err != nil {
			t.Fatal(id, err)
		}
		return out
	}
	model := productmodel.Model{ID: "custom-vehicle", Label: "车辆", Version: 1, Metrics: []productmodel.Metric{
		{Key: "speedKmh", Label: "车速", Unit: "km/h", Max: 200},
		{Key: "odometerKm", Label: "里程", Unit: "km", Max: 1000000},
	}}
	register := func(id string) {
		t.Helper()
		if err := store.PublishProductModel(ctx, "t", model); err != nil {
			t.Fatal(err)
		}
		if err := store.ImportFleetDevices(ctx, "t", []device.Registration{
			{DeviceID: id, ProductID: model.ID, SiteID: "depot", Secret: "custom-vehicle-secret"},
		}); err != nil {
			t.Fatal(err)
		}
	}
	register("basic")
	model.Version++
	model.Metrics = append(model.Metrics, productmodel.Metric{Key: "tractionBatterySocPct", Label: "电量", Unit: "%", Max: 100})
	register("electric")
	record := func(device, id string, at time.Time, payload string) {
		t.Helper()
		_, err := store.RecordTelemetryContext(ctx, contracts.Envelope{
			TenantID: "t", DeviceID: device, MsgID: id, Ts: at.UnixMilli(),
			Type: "telemetry", Version: "v1", Payload: json.RawMessage(payload),
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	record("basic", "daily", start, `{"speedKmh":30,"odometerKm":120,"fuelLevelPct":1e-400}`)
	record("basic", "extra", start.Add(time.Minute), `{"speedKmh":30,"tractionBatterySocPct":1e400}`)
	basic := read("basic")
	if len(basic.Metrics) != 2 || basic.Metrics["speedKmh"].GetSamples() != 2 || basic.Metrics["speedKmh"].GetLast() != 30 || basic.Metrics["odometerKm"].GetLast() != 120 || basic.Estimate.GetReason() == "" {
		t.Fatal(basic)
	}
	// This unmodeled fuel reading is outside the report day but inside the seven-day estimate.
	record("electric", "daily", start, `{"tractionBatterySocPct":70}`)
	record("electric", "first", now.Add(-5*time.Minute), `{"odometerKm":100,"tractionBatterySocPct":65,"fuelLevelPct":1e-400}`)
	record("electric", "last", now.Add(-time.Minute), `{"odometerKm":120,"tractionBatterySocPct":60}`)
	electric := read("electric")
	if electric.Metrics["tractionBatterySocPct"].GetLast() != 70 || electric.Estimate.GetFinishPct() != 35 {
		t.Fatal(electric)
	}
}
