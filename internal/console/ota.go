package console

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"regexp"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	pb "iot/proto/core/v1"
)

const rolloutRequestLimit = 192 << 10

var uploadHost = regexp.MustCompile(`^[a-zA-Z0-9.-]+(:[0-9]{1,5})?$`)

func otaUploadOrigin(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || !uploadHost.MatchString(u.Host) || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return "", errors.New("OTA_UPLOAD_ORIGIN must be an HTTPS origin")
	}
	return "https://" + u.Host, nil
}
func otaList[T proto.Message](fn func(context.Context, *pb.OTAListRequest, ...grpc.CallOption) (T, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		out, err := fn(r.Context(), &pb.OTAListRequest{Tenant: r.PathValue("tenant"), After: r.URL.Query().Get("after")})
		protoResult(w, out, err)
	}
}
func (g *gateway) registerOTA() {
	read := func(Grant) bool { return true }
	release := func(grant Grant) bool { return grant.RegisterDevices && grant.Write }
	g.fleetRoute("GET", "/devices/{device}/firmware", "", read, func(w http.ResponseWriter, r *http.Request) {
		out, err := g.ota.DeviceFirmware(r.Context(), &pb.OTADeviceKey{Tenant: r.PathValue("tenant"), Device: r.PathValue("device")})
		protoResult(w, out, err)
	})
	g.fleetRoute("GET", "/ota/firmware", "", read, otaList(g.ota.ListFirmware))
	g.fleetRoute("GET", "/ota/inventory", "", read, otaList(g.ota.ListInventory))
	g.fleetRoute("GET", "/ota/jobs", "", read, otaList(g.ota.ListRollouts))
	g.fleetRoute("POST", "/ota/firmware", "ota.firmware.publish", release, func(w http.ResponseWriter, r *http.Request) {
		f := new(pb.Firmware)
		if !protoBody(w, r, f) {
			return
		}
		_, err := g.ota.PublishFirmware(r.Context(), &pb.PublishFirmwareRequest{Tenant: r.PathValue("tenant"), Firmware: f})
		protoResult(w, nil, err)
	})
	g.fleetRoute("POST", "/ota/jobs", "ota.rollout.create", release, func(w http.ResponseWriter, r *http.Request) {
		in := new(pb.CreateRolloutRequest)
		// Up to 500 IDs of 64 bytes, each byte potentially escaped as \uXXXX.
		if !decodeProtoBody(w, r, in, rolloutRequestLimit) {
			return
		}
		in.Tenant = r.PathValue("tenant")
		_, err := g.ota.CreateRollout(r.Context(), in)
		protoResult(w, nil, err)
	})
	key := func(r *http.Request) *pb.RolloutKey {
		return &pb.RolloutKey{Tenant: r.PathValue("tenant"), Id: r.PathValue("job")}
	}
	g.fleetRoute("GET", "/ota/jobs/{job}", "", read, func(w http.ResponseWriter, r *http.Request) {
		out, err := g.ota.ReadRollout(r.Context(), key(r))
		protoResult(w, out, err)
	})
	g.fleetRoute("POST", "/ota/jobs/{job}/control", "ota.rollout.control", release, func(w http.ResponseWriter, r *http.Request) {
		in := new(pb.RolloutControl)
		if !protoBody(w, r, in) {
			return
		}
		in.Key = key(r)
		_, err := g.ota.ControlRollout(r.Context(), in)
		protoResult(w, nil, err)
	})
}
func (g *gateway) registerOTADevices() {
	const path = "/device-api/v1/tenants/{tenant}/devices/{device}/ota"
	g.deviceMux.HandleFunc("POST "+path+"/poll", func(w http.ResponseWriter, r *http.Request) {
		a := deviceCredential(w, r)
		if a == nil {
			return
		}
		in := new(pb.OTAPoll)
		if !protoBody(w, r, in) {
			return
		}
		in.Auth = a
		out, err := g.ota.PollOTA(r.Context(), in)
		protoResult(w, out, err)
	})
	g.deviceMux.HandleFunc("POST "+path+"/jobs/{job}/report", func(w http.ResponseWriter, r *http.Request) {
		a := deviceCredential(w, r)
		if a == nil {
			return
		}
		in := new(pb.OTAReport)
		if !protoBody(w, r, in) {
			return
		}
		in.Auth = a
		in.JobId = r.PathValue("job")
		_, err := g.ota.ReportOTA(r.Context(), in)
		protoResult(w, nil, err)
	})
}
