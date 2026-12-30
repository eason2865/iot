package console

import (
	"context"
	"net/http"
	"time"

	"iot/internal/managementwire"
	pb "iot/proto/core/v1"
)

func insightKey(r *http.Request) *pb.InsightKey {
	return &pb.InsightKey{Tenant: r.PathValue("tenant"), Device: r.PathValue("device"), Metric: r.PathValue("metric")}
}
func (g *gateway) registerInsights() {
	const base = "/devices/{device}/insights/{metric}"
	read := allow("fleet:view")
	const vehicle = fleetPrefix + "/devices/{device}/vehicle"
	vehicleInput := func(w http.ResponseWriter, r *http.Request) *pb.VehicleReportRequest {
		in := new(pb.VehicleReportRequest)
		if !protoBody(w, r, in) {
			return nil
		}
		in.Language = consoleLanguage(r)
		in.Tenant = r.PathValue("tenant")
		in.Device = r.PathValue("device")
		return in
	}
	g.tenantRoute("POST", vehicle+"/report", auditRule{}, read, func(w http.ResponseWriter, r *http.Request) {
		if in := vehicleInput(w, r); in != nil {
			out, err := g.insights.VehicleReport(r.Context(), in, managementwire.WithCallTimeout(20*time.Second))
			protoResult(w, out, err)
		}
	}, 25*time.Second)
	g.tenantRoute("POST", vehicle+"/questions", auditRule{action: "insight.vehicle.question", path: "device"}, allow("vehicle:ask"), func(w http.ResponseWriter, r *http.Request) {
		if in := vehicleInput(w, r); in != nil {
			out, err := g.insights.VehicleQuestion(r.Context(), in, managementwire.WithCallTimeout(55*time.Second))
			protoResult(w, out, err)
		}
	}, 60*time.Second)
	g.fleetRoute("GET", base, auditRule{}, read, func(w http.ResponseWriter, r *http.Request) {
		out, err := g.insights.GetProfile(r.Context(), insightKey(r))
		protoResult(w, out, err)
	})
	g.fleetRoute("PUT", base, auditRule{action: "insight.profile.save", path: "device"}, allow("forecast:configure"), func(w http.ResponseWriter, r *http.Request) {
		profile := new(pb.InsightProfile)
		if !protoBody(w, r, profile) {
			return
		}
		out, err := g.insights.SaveProfile(r.Context(), &pb.SaveInsightProfile{Key: insightKey(r), Profile: profile})
		protoResult(w, out, err)
	})
	g.tenantRoute("POST", fleetPrefix+base+"/runs", auditRule{action: "insight.run.create", path: "device"}, allow("forecast:run"), func(w http.ResponseWriter, r *http.Request) {
		in := new(pb.InsightRunRequest)
		if !protoBody(w, r, in) {
			return
		}
		in.Key = insightKey(r)
		out, err := g.insights.CreateRun(r.Context(), in, managementwire.WithCallTimeout(45*time.Second))
		protoResult(w, out, err)
	}, 50*time.Second)
	readRun := func(r *http.Request) *pb.ReadInsightRun {
		return &pb.ReadInsightRun{Key: insightKey(r), Id: r.PathValue("id")}
	}
	g.fleetRoute("GET", base+"/runs/{id}", auditRule{}, read, func(w http.ResponseWriter, r *http.Request) {
		out, err := g.insights.GetRun(r.Context(), readRun(r))
		protoResult(w, out, err)
	})
	const reviewTimeout = 5 * time.Second
	g.tenantRoute("GET", fleetPrefix+base+"/runs/{id}/review", auditRule{}, read, func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), reviewTimeout)
		defer cancel()
		out, err := g.insights.ReviewRun(ctx, readRun(r))
		protoResult(w, out, err)
	}, reviewTimeout+2*time.Second)
	g.tenantRoute("POST", fleetPrefix+base+"/runs/{id}/suggestions", auditRule{action: "insight.scenario.suggest", path: "device"}, allow("forecast:ask"), func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Question string `json:"question"`
		}
		if !decodeTenantRequest(w, r, &in) {
			return
		}
		out, err := g.insights.SuggestScenario(r.Context(), &pb.ScenarioQuestion{Key: insightKey(r), Id: r.PathValue("id"), Question: in.Question, Language: consoleLanguage(r)}, managementwire.WithCallTimeout(45*time.Second))
		protoResult(w, out, err)
	}, 50*time.Second)
}
