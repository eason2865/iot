package console

import (
	"io"
	"net/http"
	"time"

	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	pb "iot/proto/core/v1"
)

func insightKey(r *http.Request) *pb.InsightKey {
	return &pb.InsightKey{Tenant: r.PathValue("tenant"), Device: r.PathValue("device"), Metric: r.PathValue("metric")}
}
func insightBody(w http.ResponseWriter, r *http.Request, m proto.Message) bool {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32<<10))
	if err != nil || protojson.Unmarshal(data, m) != nil {
		invalidTenantRequest(w)
		return false
	}
	return true
}
func insightResult(w http.ResponseWriter, m proto.Message, err error) {
	if err != nil {
		code := status.Code(err)
		if code == codes.FailedPrecondition || code == codes.InvalidArgument || code == codes.Unavailable {
			httpCode := http.StatusUnprocessableEntity
			if code == codes.Unavailable {
				httpCode = http.StatusServiceUnavailable
			}
			http.Error(w, status.Convert(err).Message(), httpCode)
			return
		}
		tenantRPCError(w, err)
		return
	}
	data, err := (protojson.MarshalOptions{EmitDefaultValues: true}).Marshal(m)
	if err != nil {
		http.Error(w, "响应编码失败", 500)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}
func (g *gateway) registerInsights() {
	const base = "/devices/{device}/insights/{metric}"
	read := func(Grant) bool { return true }
	write := func(grant Grant) bool { return grant.Write }
	const vehicle = fleetPrefix + "/devices/{device}/vehicle"
	vehicleInput := func(w http.ResponseWriter, r *http.Request) *pb.VehicleReportRequest {
		in := new(pb.VehicleReportRequest)
		if !insightBody(w, r, in) {
			return nil
		}
		in.Tenant = r.PathValue("tenant")
		in.Device = r.PathValue("device")
		return in
	}
	g.tenantRoute("POST", vehicle+"/report", "", read, func(w http.ResponseWriter, r *http.Request) {
		if in := vehicleInput(w, r); in != nil {
			out, err := g.insights.VehicleReport(r.Context(), in, zrpc.WithCallTimeout(20*time.Second))
			insightResult(w, out, err)
		}
	}, 25*time.Second)
	g.tenantRoute("POST", vehicle+"/questions", "insight.vehicle.question", write, func(w http.ResponseWriter, r *http.Request) {
		if in := vehicleInput(w, r); in != nil {
			out, err := g.insights.VehicleQuestion(r.Context(), in, zrpc.WithCallTimeout(55*time.Second))
			insightResult(w, out, err)
		}
	}, 60*time.Second)
	g.fleetRoute("GET", base, "", read, func(w http.ResponseWriter, r *http.Request) {
		out, err := g.insights.GetProfile(r.Context(), insightKey(r))
		insightResult(w, out, err)
	})
	g.fleetRoute("PUT", base, "insight.profile.save", write, func(w http.ResponseWriter, r *http.Request) {
		profile := new(pb.InsightProfile)
		if !insightBody(w, r, profile) {
			return
		}
		out, err := g.insights.SaveProfile(r.Context(), &pb.SaveInsightProfile{Key: insightKey(r), Profile: profile})
		insightResult(w, out, err)
	})
	g.tenantRoute("POST", fleetPrefix+base+"/runs", "insight.run.create", write, func(w http.ResponseWriter, r *http.Request) {
		in := new(pb.InsightRunRequest)
		if !insightBody(w, r, in) {
			return
		}
		in.Key = insightKey(r)
		out, err := g.insights.CreateRun(r.Context(), in, zrpc.WithCallTimeout(45*time.Second))
		insightResult(w, out, err)
	}, 50*time.Second)
	readRun := func(r *http.Request) *pb.ReadInsightRun {
		return &pb.ReadInsightRun{Key: insightKey(r), Id: r.PathValue("id")}
	}
	g.fleetRoute("GET", base+"/runs/{id}", "", read, func(w http.ResponseWriter, r *http.Request) {
		out, err := g.insights.GetRun(r.Context(), readRun(r))
		insightResult(w, out, err)
	})
	g.fleetRoute("GET", base+"/runs/{id}/review", "", read, func(w http.ResponseWriter, r *http.Request) {
		out, err := g.insights.ReviewRun(r.Context(), readRun(r))
		insightResult(w, out, err)
	})
	g.tenantRoute("POST", fleetPrefix+base+"/runs/{id}/suggestions", "insight.scenario.suggest", write, func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Question string `json:"question"`
		}
		if !decodeTenantRequest(w, r, &in) {
			return
		}
		out, err := g.insights.SuggestScenario(r.Context(), &pb.ScenarioQuestion{Key: insightKey(r), Id: r.PathValue("id"), Question: in.Question}, zrpc.WithCallTimeout(45*time.Second))
		insightResult(w, out, err)
	}, 50*time.Second)
}
