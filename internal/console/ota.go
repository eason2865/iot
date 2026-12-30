package console

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"iot/internal/objectstore"
	"iot/internal/ota"
	pb "iot/proto/core/v1"
)

const rolloutRequestLimit = 192 << 10

var uploadHost = regexp.MustCompile(`^[a-zA-Z0-9.-]+(:[0-9]{1,5})?$`)

// An external publisher can upload via authenticated SDK calls. The gateway
// still verifies the stored bytes even when browser uploads are disabled.
func (g *gateway) configureFirmwareStorage() error {
	var err error
	g.uploadOrigin, err = otaOrigin("OTA_UPLOAD_ORIGIN")
	if err != nil {
		return err
	}
	g.downloadOrigin, err = otaOrigin("OTA_DOWNLOAD_ORIGIN")
	if err != nil {
		return err
	}
	if g.downloadOrigin == "" {
		if g.uploadOrigin != "" {
			return errors.New("OTA_UPLOAD_ORIGIN requires OTA_DOWNLOAD_ORIGIN")
		}
		return nil
	}
	if g.objects, err = objectstore.OpenFirmware(); err != nil {
		return err
	}
	if err = json.Unmarshal([]byte(os.Getenv("OTA_SIGNING_KEYS")), &g.firmwareKeys); err != nil || len(g.firmwareKeys) == 0 {
		return errors.New("missing firmware verification keys")
	}
	return nil
}

func otaOrigin(variable string) (string, error) {
	raw := os.Getenv(variable)
	if raw == "" {
		return "", nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || !uploadHost.MatchString(u.Host) || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return "", errors.New(variable + " must be an HTTPS origin")
	}
	return "https://" + u.Host, nil
}

func otaList[T proto.Message](fn func(context.Context, *pb.OTAListRequest, ...grpc.CallOption) (T, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		out, err := fn(r.Context(), &pb.OTAListRequest{Tenant: r.PathValue("tenant"), After: q.Get("after"), FirmwareId: q.Get("firmwareId"), DevicePrefix: q.Get("devicePrefix")})
		protoResult(w, out, err)
	}
}
func (g *gateway) registerOTA() {
	read := allow("ota:view")
	release := allow("ota:firmware")
	g.fleetRoute("GET", "/devices/{device}/firmware", auditRule{}, read, func(w http.ResponseWriter, r *http.Request) {
		out, err := g.ota.DeviceFirmware(r.Context(), &pb.OTADeviceKey{Tenant: r.PathValue("tenant"), Device: r.PathValue("device")})
		protoResult(w, out, err)
	})
	g.fleetRoute("GET", "/ota/firmware", auditRule{}, read, otaList(g.ota.ListFirmware))
	g.fleetRoute("GET", "/ota/inventory", auditRule{}, read, otaList(g.ota.ListInventory))
	g.fleetRoute("GET", "/ota/jobs", auditRule{}, read, otaList(g.ota.ListRollouts))
	if g.uploadOrigin != "" {
		g.fleetRoute("POST", "/ota/uploads", auditRule{action: "ota.firmware.upload", field: "product", limit: protoRequestLimit}, release, func(w http.ResponseWriter, r *http.Request) {
			f := new(pb.Firmware)
			if !protoBody(w, r, f) {
				return
			}
			key, ok := g.firmwareKey(w, r.PathValue("tenant"), f)
			if !ok {
				return
			}
			target, err := g.objects.PresignFirmware(r.Context(), g.uploadOrigin, key, f.Sha256, f.Size)
			w.Header().Set("Cache-Control", "no-store")
			tenantResult(w, map[string]string{"url": target}, err)
		})
	}
	g.tenantRoute("POST", fleetPrefix+"/ota/firmware", auditRule{action: "ota.firmware.publish", field: "product", limit: protoRequestLimit}, release, func(w http.ResponseWriter, r *http.Request) {
		f := new(pb.Firmware)
		if !protoBody(w, r, f) {
			return
		}
		if g.objects != nil {
			key, ok := g.firmwareKey(w, r.PathValue("tenant"), f)
			if !ok {
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 4*time.Minute)
			defer cancel()
			if err := g.objects.Verify(ctx, key, f.Sha256, f.Size); err != nil {
				http.Error(w, "固件不存在或内容校验失败", http.StatusUnprocessableEntity)
				return
			}
		}
		_, err := g.ota.PublishFirmware(r.Context(), &pb.PublishFirmwareRequest{Tenant: r.PathValue("tenant"), Firmware: f})
		protoResult(w, nil, err)
	}, 5*time.Minute)
	g.fleetRoute("POST", "/ota/jobs", auditRule{action: "ota.rollout.create", field: "id", limit: rolloutRequestLimit}, allow("ota:publish"), func(w http.ResponseWriter, r *http.Request) {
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
	g.fleetRoute("GET", "/ota/jobs/{job}", auditRule{}, read, func(w http.ResponseWriter, r *http.Request) {
		out, err := g.ota.ReadRollout(r.Context(), key(r))
		protoResult(w, out, err)
	})
	g.fleetRoute("POST", "/ota/jobs/{job}/control", auditRule{action: "ota.rollout.control", path: "job"}, allow("ota:pause", "ota:resume", "ota:cancel"), func(w http.ResponseWriter, r *http.Request) {
		in := new(pb.RolloutControl)
		if !protoBody(w, r, in) {
			return
		}
		switch in.Action {
		case "pause", "resume", "cancel":
			if !requirePermission(w, r, "ota:"+in.Action) {
				return
			}
		default:
			invalidTenantRequest(w)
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

func (g *gateway) firmwareKey(w http.ResponseWriter, tenant string, f *pb.Firmware) (string, bool) {
	pub := g.firmwareKeys[tenant][f.Product]
	key, err := objectstore.ImageKey(g.downloadOrigin, tenant, f.Product, f.Hardware, f.Version, f.Url)
	if err != nil || len(pub) != ed25519.PublicKeySize || ota.VerifyManifest(tenant, f, pub) != nil {
		invalidTenantRequest(w)
		return "", false
	}
	return key, true
}
