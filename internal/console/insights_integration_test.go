package console

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"

	"iot/internal/device"
	"iot/internal/pgstore"
	"iot/internal/productmodel"
	pb "iot/proto/core/v1"
)

func TestInsightWorkspace(t *testing.T) {
	db, dsn := isolatedConsoleDB(t)
	ctx := t.Context()
	store, err := pgstore.OpenPostgresStore(dsn, time.Minute, true)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	modelServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer local-fixture" {
			t.Error("missing provider credential")
		}
		if r.URL.Path == "/forecast" {
			var input struct {
				Model   string
				History []*float64
				Horizon int
				Unit    string
			}
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil || input.Horizon != 96 || len(input.History) != 14*96 || input.Unit != "kW" || input.Model != "forecast-fixture" {
				t.Errorf("invalid forecast payload: %v", err)
			}
			samples := make([]float64, 96)
			for i := range samples {
				samples[i] = 20
			}
			json.NewEncoder(w).Encode(map[string]any{"values": samples})
			return
		}
		if r.URL.Path != "/v1/chat/completions" {
			t.Error(r.URL.Path)
		}
		fmt.Fprint(w, `{"choices":[{"message":{"content":"{\"explanation\":\"建议备用电量 30%\",\"reservePct\":30}"}}]}`)
	}))
	defer modelServer.Close()
	for key, v := range map[string]string{"INSIGHT_FORECAST_URL": modelServer.URL + "/forecast", "INSIGHT_FORECAST_MODEL": "forecast-fixture", "LANGUAGE_MODEL_URL": modelServer.URL + "/v1", "LANGUAGE_MODEL_NAME": "chat-fixture", "LANGUAGE_MODEL_KEY": "local-fixture", "INSIGHT_FORECAST_KEY": "local-fixture"} {
		t.Setenv(key, v)
	}
	conn := testCoreConnection(t, store)
	g := gateway{mux: http.NewServeMux(), db: db, insights: pb.NewInsightServiceClient(conn)}
	g.registerInsights()
	if _, err = store.CreateTenantContext(ctx, device.Tenant{ID: "t", Name: "test"}); err != nil {
		t.Fatal(err)
	}
	model := productmodel.Model{ID: "custom-meter", Label: "Energy monitor", Version: 1, Metrics: []productmodel.Metric{{Key: "temperatureC", Label: "温度", Unit: "°C", Min: 0, Max: 1000}, {Key: "importKw", Label: "净购电", Unit: "kW", Min: -1000, Max: 1000}}}
	if err = store.PublishProductModel(ctx, "t", model); err != nil {
		t.Fatal(err)
	}
	if err = store.ImportFleetDevices(ctx, "t", []device.Registration{{DeviceID: "meter", ProductID: model.ID, SiteID: "site", Secret: "test-only-device-secret"}, {DeviceID: "bat", ProductID: "energy-storage", SiteID: "site", Secret: "test-only-battery-secret"}}); err != nil {
		t.Fatal(err)
	}
	// A consistently positive discharge contributes to underlying demand.
	_, err = db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,payload,received_at)
 SELECT 't',d,t::text,extract(epoch FROM t)*1000,'telemetry','1',CASE WHEN d='bat' THEN '{"activePowerKw":5}'::jsonb ELSE '{"temperatureC":3,"importKw":15}'::jsonb END,t
 FROM generate_series('2025-05-01'::timestamptz,'2025-05-16'::timestamptz,'15 minutes') t CROSS JOIN (VALUES ('meter'),('bat')) dev(d)`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,payload,received_at) VALUES('t','meter','late',1747260000000,'telemetry','1','{"temperatureC":999,"importKw":999}','2025-06-01')`)
	if err != nil {
		t.Fatal(err)
	}
	grants := map[string]Grant{"t": {}}
	call := func(method, path string, data string, want int) []byte {
		t.Helper()
		actor := person{name: "operator", account: account{Access: Access{Tenants: grants}}}
		r := httptest.NewRequestWithContext(context.WithValue(ctx, personKey{}, actor), method, "/console/api/tenants/"+path, strings.NewReader(data))
		w := httptest.NewRecorder()
		g.mux.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s: got %d want %d %s", method, path, w.Code, want, w.Body.String())
		}
		return w.Body.Bytes()
	}
	const root = "t/fleet/devices/meter/insights/"
	const local = `{"intervalMinutes":15,"timeZone":"UTC","provider":"local"}`
	call("GET", root+"temperatureC", "", 200)
	call("PUT", root+"temperatureC", local, 403)
	grants["t"] = Grant{Write: true}
	call("PUT", root+"temperatureC", local, 200)
	call("PUT", root+"temperatureC", local, 409)
	prices := make([]float64, 24)
	for i := range prices {
		prices[i] = 0.3
		if i > 12 {
			prices[i] = 1.2
		}
	}
	s := &pb.StorageSettings{Currency: "USD", BatteryDevice: "bat", BatteryPowerMetric: "activePowerKw", CapacityKwh: 100, InitialPct: 50, ReservePct: 20, MaxPct: 90, ChargeKw: 40, DischargeKw: 40, ChargeEfficiency: .95, DischargeEfficiency: .95, HourlyPrices: prices}
	profile, _ := protojson.Marshal(&pb.InsightProfile{TimeZone: "UTC", IntervalMinutes: 15, Provider: "external", Storage: s})
	call("PUT", root+"importKw", string(profile), 200)
	for _, metric := range []string{"temperatureC", "importKw"} {
		id := uuid.NewString()
		body := fmt.Sprintf(`{"revision":1,"id":%q,"date":"2025-05-15"}`, id)
		path := root + metric + "/runs"
		run := new(pb.InsightRun)
		if err := protojson.Unmarshal(call("POST", path, body, 200), run); err != nil {
			t.Fatal(err)
		}
		call("POST", path, body, 200)
		call("POST", path, strings.Replace(body, "2025-05-15", "2025-05-14", 1), 409)
		review := new(pb.InsightReview)
		if err := protojson.Unmarshal(call("GET", path+"/"+id+"/review", "", 200), review); err != nil {
			t.Fatal(err)
		}
		if len(run.Forecast) != 96 || len(review.Actual) != 96 || run.Forecast[0] != review.Actual[0] || review.Mae > 1e-8 || review.BaselineMae > 1e-8 {
			t.Fatal("projection mismatch", metric, run.Forecast[0], review.Actual[0], review.Mae, review.BaselineMae)
		}
		if metric == "importKw" {
			if run.Forecast[0] != 20 || len(run.PowerKw) != 96 || math.Abs(run.SocPct[95]-50) > 1e-8 || run.Model != "forecast-fixture" {
				t.Fatal("invalid storage plan")
			}
			call("POST", path+"/"+id+"/suggestions", `{"question":"明天保留30%"}`, 200)
		} else if run.Forecast[0] != 3 || len(run.PowerKw) != 0 {
			t.Fatal("invalid temperature forecast")
		}
		call("GET", "another"+strings.TrimPrefix(path, "t")+"/"+id, "", 403)
	}
	// A second site publishes a different product and measurement key without a catalog change.
	model.ID = "terminal-b"
	model.Label = "另一厂商车载终端"
	model.Metrics = []productmodel.Metric{{Key: "vehicleSpeed", Label: "车速", Unit: "km/h", Min: 0, Max: 100}}
	if err = store.PublishProductModel(ctx, "t", model); err != nil {
		t.Fatal(err)
	}
	if err = store.ImportFleetDevices(ctx, "t", []device.Registration{{DeviceID: "terminal-b", ProductID: model.ID, SiteID: "west", Secret: "another-test-only-secret"}}); err != nil {
		t.Fatal(err)
	}
	const second = "t/fleet/devices/terminal-b/insights/vehicleSpeed"
	call("PUT", second, local, 200)
	newRun := fmt.Sprintf(`{"revision":1,"id":%q,"date":"2025-05-15"}`, uuid.NewString())
	call("POST", second+"/runs", newRun, 422)
	_, err = db.Exec(`INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,payload,received_at)
 SELECT 't','terminal-b',t::text,extract(epoch FROM t)*1000,'telemetry','1','{"vehicleSpeed":12.5}'::jsonb,t
 FROM generate_series('2025-05-01'::timestamptz,'2025-05-16'::timestamptz,'15 minutes') t`)
	if err != nil {
		t.Fatal(err)
	}
	secondRun := new(pb.InsightRun)
	if err := protojson.Unmarshal(call("POST", second+"/runs", newRun, 200), secondRun); err != nil || len(secondRun.Forecast) != 96 || secondRun.Forecast[95] != 12.5 || secondRun.Unit != "km/h" {
		t.Fatal("second site failed", err)
	}
	call("GET", root+"temperatureC/runs/"+secondRun.Summary.Id, "", 404)

}

type delayedReviewClient struct{ pb.InsightServiceClient }

func (delayedReviewClient) ReviewRun(ctx context.Context, in *pb.ReadInsightRun, _ ...grpc.CallOption) (*pb.InsightReview, error) {
	if in.Id == "timeout" {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(3600 * time.Millisecond):
		return &pb.InsightReview{Actual: []float64{17, 21}, Mae: 2}, nil
	}
}

func TestForecastReviewOutlivesDefaultWriteDeadline(t *testing.T) {
	g := gateway{mux: http.NewServeMux(), insights: delayedReviewClient{}}
	g.registerInsights()
	reader := person{account: account{Access: Access{Tenants: map[string]Grant{"factory": {}}}}}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), personKey{}, reader)))
	}))
	server.Config.WriteTimeout = 3300 * time.Millisecond
	server.Start()
	t.Cleanup(server.Close)
	client := server.Client()
	client.Timeout = 8 * time.Second

	for _, tc := range []struct {
		id     string
		status int
	}{{"slow", http.StatusOK}, {"timeout", http.StatusServiceUnavailable}} {
		t.Run(tc.id, func(t *testing.T) {
			t.Parallel()
			res, err := client.Get(server.URL + "/console/api/tenants/factory/fleet/devices/meter/insights/power/runs/" + tc.id + "/review")
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			body, err := io.ReadAll(res.Body)
			if err != nil || res.StatusCode != tc.status {
				t.Fatalf("response=%d %q err=%v", res.StatusCode, body, err)
			}
			if tc.status == http.StatusOK {
				var review pb.InsightReview
				if err := protojson.Unmarshal(body, &review); err != nil || len(review.Actual) != 2 || review.Actual[0] != 17 || review.Actual[1] != 21 || review.Mae != 2 {
					t.Fatalf("invalid review: %q err=%v", body, err)
				}
			}
		})
	}
}
