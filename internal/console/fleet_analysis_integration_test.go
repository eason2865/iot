package console

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	pb "iot/proto/core/v1"
)

type offlineAlarmClient struct{ pb.FleetServiceClient }

func (offlineAlarmClient) GetFleetAlarm(_ context.Context, in *pb.FleetAlarmRequest, _ ...grpc.CallOption) (*pb.FleetAlarm, error) {
	return &pb.FleetAlarm{Id: in.Id, DeviceId: "meter", Rule: &pb.FleetRule{Metric: "offline"}}, nil
}

func TestAuditedAgentRequestsOutliveSocketDeadline(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	const answer = `{"answer":"checked meter"}`
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		want := "tenant-only"
		if r.URL.Path == "/api/v1/fleet/analyses" {
			want = strings.Repeat("a", 32)
		}
		if r.Header.Get("Authorization") != "Bearer "+want {
			t.Errorf("wrong agent credential on %s", r.URL.Path)
		}
		time.Sleep(300 * time.Millisecond)
		io.WriteString(w, answer)
	}))
	defer agent.Close()
	g := gateway{mux: http.NewServeMux(), db: db, fleet: offlineAlarmClient{}, agent: agent.URL, client: agent.Client(), config: config{AlertToken: strings.Repeat("a", 32), Tenants: map[string]credential{"t": {Operator: "tenant-only"}}}}
	g.registerFleet()
	g.registerCommandDiagnosis()
	operator := person{name: "operator", account: account{Access: Access{Tenants: map[string]Grant{"t": {Diagnose: true}}}}}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), personKey{}, operator)))
	}))
	server.Config.WriteTimeout = 100 * time.Millisecond
	server.Start()
	defer server.Close()

	for _, tc := range []struct{ path, action, target, command string }{
		{"/fleet/alarms/7/analysis", "fleet.alarm.analysis", "7", ""},
		{"/commands/c/diagnoses", "command.diagnose", "", "c"},
	} {
		t.Run(tc.action, func(t *testing.T) {
			res, err := server.Client().Post(server.URL+"/console/api/tenants/t"+tc.path, "application/json", strings.NewReader("{}"))
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			body, err := io.ReadAll(res.Body)
			if err != nil || res.StatusCode != 200 || string(body) != answer {
				t.Fatalf("response=%d %q err=%v", res.StatusCode, body, err)
			}
			var n int
			if err := db.QueryRow(`SELECT count(*) FROM console_audit WHERE actor='operator' AND tenant='t' AND action=$1 AND target=$2 AND command_id=$3 AND http_status=200 AND finished_at IS NOT NULL`, tc.action, tc.target, tc.command).Scan(&n); err != nil || n != 1 {
				t.Fatalf("successful audits=%d err=%v", n, err)
			}
		})
	}
}
