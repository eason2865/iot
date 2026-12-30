package console

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "iot/proto/core/v1"
)

type slowRuleClient struct{ pb.FleetServiceClient }

func (slowRuleClient) CreateFleetRule(ctx context.Context, in *pb.CreateFleetRuleRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	if in.ReplacesId != 0 {
		select {
		case <-time.After(4250 * time.Millisecond):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &emptypb.Empty{}, nil
}

func TestAuditedRuleReplacement(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	// Each operation fits its own timeout, but together they exceed the old
	// seven-second write deadline. Exercise the actual HTTP connection.
	if _, err := db.Exec(`CREATE FUNCTION delay_rule_audit() RETURNS trigger AS $$
 BEGIN
   PERFORM pg_sleep(CASE WHEN TG_OP='INSERT' THEN 3.05 ELSE 0.25 END);
   RETURN NEW;
 END; $$ LANGUAGE plpgsql;
 CREATE TRIGGER delay_rule_audit BEFORE INSERT OR UPDATE ON console_audit
 FOR EACH ROW WHEN (NEW.action='fleet.rule.update') EXECUTE FUNCTION delay_rule_audit()`); err != nil {
		t.Fatal(err)
	}
	g := gateway{mux: http.NewServeMux(), db: db, fleet: slowRuleClient{}}
	g.registerFleet()
	grant := Grant{Permissions: []string{"alarm:rule:create", "alarm:rule:update"}}
	operator := person{name: "operator", account: account{Access: Access{Tenants: map[string]Grant{"t": grant}}}}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), personKey{}, operator)))
	}))
	server.Config.WriteTimeout = 3300 * time.Millisecond
	server.Start()
	defer server.Close()

	for _, tc := range []struct{ body, action, target string }{
		{`{"replacesId":"9007199254740993"}`, "fleet.rule.update", "9007199254740993"},
		{`{}`, "fleet.rule.create", ""},
	} {
		resp, err := server.Client().Post(server.URL+"/console/api/tenants/t/fleet/rules", "application/json", strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("%s: HTTP %d", tc.action, resp.StatusCode)
		}
		var n int
		err = db.QueryRow(`SELECT count(*) FROM console_audit WHERE actor='operator' AND tenant='t'
 AND action=$1 AND target=$2 AND http_status=204 AND finished_at IS NOT NULL`, tc.action, tc.target).Scan(&n)
		if err != nil || n != 1 {
			t.Fatalf("%s: successful audits=%d err=%v", tc.action, n, err)
		}
	}
}
