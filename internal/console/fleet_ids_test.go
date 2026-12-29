package console

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
	corev1 "iot/proto/core/v1"
)

type replacementClient struct {
	corev1.FleetServiceClient
	replaced int64
}

func (c *replacementClient) CreateFleetRule(_ context.Context, req *corev1.CreateFleetRuleRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	c.replaced = req.GetReplacesId()
	return &emptypb.Empty{}, nil
}

func TestConsoleIDsRoundTripAboveSafeInteger(t *testing.T) {
	const id = 9007199254740993
	const digits = "9007199254740993"
	row := fleetAlarm(&corev1.FleetAlarm{Id: id, Rule: &corev1.FleetRule{Id: id}})
	for _, v := range []any{row, row.Rule, auditEvent{ID: id}} {
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		var item struct {
			ID string `json:"id"`
		}
		if err = json.Unmarshal(data, &item); err != nil || item.ID != digits {
			t.Fatalf("%s: %v", data, err)
		}
	}
	if fleetCursor(id) != digits || fleetCursor(0) != "" {
		t.Fatal("invalid pagination cursor")
	}
	client := new(replacementClient)
	g := &gateway{fleet: client}
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"replacesId":"9007199254740993"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	req.SetPathValue("tenant", "t")
	actor := person{account: account{Access: Access{Tenants: map[string]Grant{"t": {Permissions: []string{"alarm:rule:update"}}}}}}
	g.addFleetRule(w, req.WithContext(context.WithValue(req.Context(), personKey{}, actor)))
	if w.Code >= 300 || client.replaced != id {
		t.Fatal(w.Code, w.Body.String(), client.replaced)
	}
}
