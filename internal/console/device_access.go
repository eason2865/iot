package console

import (
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"iot/internal/contracts"
	corev1 "iot/proto/core/v1"
)

func (g *gateway) registerDeviceAccess() {
	const path = "/console/api/tenants/{tenant}/devices/{device}/access"
	g.tenantRoute("GET", path, auditRule{}, allow("device:view", "fleet:view"), g.getAccessProfile)
	g.tenantRoute("PUT", path, auditRule{action: "device.access.update", path: "device"}, allow("device:access"), g.setAccessProfile)
}
func (g *gateway) getAccessProfile(w http.ResponseWriter, r *http.Request) {
	profile, err := g.access.GetDeviceAccess(r.Context(), &corev1.GetDeviceRequest{TenantId: r.PathValue("tenant"), DeviceId: r.PathValue("device")})
	tenantResult(w, accessProfile(profile), err)
}

func (g *gateway) setAccessProfile(w http.ResponseWriter, r *http.Request) {
	var input struct {
		contracts.AccessProfile
		ExpectedRevision *int64 `json:"revision"`
	}
	if !decodeTenantRequest(w, r, &input) {
		return
	}
	if input.ExpectedRevision == nil || *input.ExpectedRevision < 0 {
		invalidTenantRequest(w)
		return
	}
	input.AccessProfile.Revision = *input.ExpectedRevision
	_, err := g.access.SetDeviceAccess(r.Context(), &corev1.SetDeviceAccessRequest{
		TenantId: r.PathValue("tenant"), DeviceId: r.PathValue("device"), Access: accessProfileToPB(input.AccessProfile),
	})
	if status.Code(err) == codes.Aborted {
		http.Error(w, status.Convert(err).Message(), http.StatusConflict)
		return
	}
	tenantResult(w, nil, err)
}

func deviceCredential(w http.ResponseWriter, r *http.Request) *corev1.DeviceCredentials {
	w.Header().Set("Cache-Control", "no-store")
	tenant := r.PathValue("tenant")
	user, secret, ok := r.BasicAuth()
	if !ok || user != tenant {
		tenantRPCError(w, status.Error(codes.Unauthenticated, "invalid device credential"))
		return nil
	}
	return &corev1.DeviceCredentials{TenantId: tenant, DeviceId: r.PathValue("device"), Secret: secret}
}
func (g *gateway) readDeviceAccess(w http.ResponseWriter, r *http.Request) {
	credential := deviceCredential(w, r)
	if credential == nil {
		return
	}
	profile, err := g.access.ReadDeviceAccess(r.Context(), credential)
	tenantResult(w, accessProfile(profile), err)
}

func accessProfile(a *corev1.DeviceAccess) contracts.AccessProfile {
	out := contracts.AccessProfile{Revision: a.GetRevision(), ProductID: a.GetProductId(), Protocol: a.GetProtocol(), UnitID: int(a.GetUnitId())}
	out.Registers = mapItems(a.GetRegisters(), func(r *corev1.RegisterMapping) contracts.RegisterMapping {
		return contracts.RegisterMapping{Metric: r.GetMetric(), Address: int(r.GetAddress()), Table: r.GetTable(), Encoding: r.GetEncoding(), Scale: r.GetScale()}
	})
	return out
}

func accessProfileToPB(a contracts.AccessProfile) *corev1.DeviceAccess {
	out := &corev1.DeviceAccess{Revision: a.Revision, ProductId: a.ProductID, Protocol: a.Protocol, UnitId: int64(a.UnitID)}
	out.Registers = mapItems(a.Registers, func(r contracts.RegisterMapping) *corev1.RegisterMapping {
		return &corev1.RegisterMapping{Metric: r.Metric, Address: proto.Int64(int64(r.Address)), Table: r.Table, Encoding: r.Encoding, Scale: r.Scale}
	})
	return out
}

func (g *gateway) readTelemetryReceipts(w http.ResponseWriter, r *http.Request) {
	auth := deviceCredential(w, r)
	if auth == nil {
		return
	}
	var ids corev1.TelemetryMessageIDs
	if !protoBody(w, r, &ids) {
		return
	}
	out, err := g.access.ReadTelemetryReceipts(r.Context(), &corev1.ReadTelemetryReceiptsRequest{Auth: auth, Samples: &ids})
	protoResult(w, out, err)
}
