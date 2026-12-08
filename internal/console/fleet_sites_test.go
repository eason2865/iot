package console

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc"
	corev1 "iot/proto/core/v1"
)

type siteClient struct{ corev1.FleetServiceClient }

func (siteClient) ListEnergySites(_ context.Context, req *corev1.ListEnergySitesRequest, _ ...grpc.CallOption) (*corev1.ListEnergySitesResponse, error) {
	value := 0.0
	return &corev1.ListEnergySitesResponse{Sites: []*corev1.EnergySite{{SiteId: req.GetTenantId(), ProductId: "energy-storage", Devices: 3, Metrics: map[string]*corev1.SiteMetric{
		"activePowerKw": {Value: &value, FreshDevices: 1, StaleDevices: 1}, "availableEnergyKwh": {},
	}}}}, nil
}

func TestSiteRoutePreservesZeroAndCoverage(t *testing.T) {
	g := &gateway{mux: http.NewServeMux(), fleet: siteClient{}}
	g.registerFleet()
	account := person{account: account{Access: Access{Tenants: map[string]Grant{"t": {}}}}}
	r := httptest.NewRequest(http.MethodGet, "/console/api/tenants/t/fleet/sites", nil)
	w := httptest.NewRecorder()
	g.mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), personKey{}, account)))
	var page struct {
		Items []struct {
			SiteID  string
			Devices int
			Metrics map[string]struct {
				Value                      *float64
				FreshDevices, StaleDevices int
			}
		}
	}
	if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || w.Code != 200 || len(page.Items) != 1 {
		t.Fatalf("response: %d %s", w.Code, w.Body)
	}
	p := page.Items[0].Metrics["activePowerKw"]
	cap, ok := page.Items[0].Metrics["availableEnergyKwh"]
	if page.Items[0].SiteID != "t" || page.Items[0].Devices != 3 || p.Value == nil || *p.Value != 0 || p.FreshDevices != 1 || p.StaleDevices != 1 || !ok || cap.Value != nil {
		t.Fatalf("unexpected coverage %s", w.Body)
	}
}
