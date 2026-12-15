package core

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"iot/internal/contracts"
	"iot/internal/deviceauth"
	corev1 "iot/proto/core/v1"
)

type DeviceAccessRepository interface {
	TelemetryReceipts(context.Context, string, string, []string) (contracts.TelemetryReceipts, error)
	AuthenticateDeviceContext(context.Context, string, string, string) (bool, error)
	DeviceAccess(context.Context, string, string) (contracts.AccessProfile, error)
	SetDeviceAccess(context.Context, string, string, contracts.AccessProfile) error
}
type DeviceAccessService struct {
	corev1.UnimplementedDeviceAccessServiceServer
	repo DeviceAccessRepository
}

func NewDeviceAccessService(repo DeviceAccessRepository) *DeviceAccessService {
	return &DeviceAccessService{repo: repo}
}
func (s *DeviceAccessService) GetDeviceAccess(ctx context.Context, req *corev1.GetDeviceRequest) (*corev1.DeviceAccess, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, mapRepoError(err)
	}
	return s.readAccess(ctx, req.GetTenantId(), req.GetDeviceId())
}

func (s *DeviceAccessService) ReadDeviceAccess(ctx context.Context, req *corev1.DeviceCredentials) (*corev1.DeviceAccess, error) {
	if err := deviceauth.Check(ctx, req, s.repo.AuthenticateDeviceContext); err != nil {
		return nil, err
	}
	return s.readAccess(ctx, req.GetTenantId(), req.GetDeviceId())
}

func (s *DeviceAccessService) readAccess(ctx context.Context, tenant, device string) (*corev1.DeviceAccess, error) {
	profile, err := s.repo.DeviceAccess(ctx, tenant, device)
	if err != nil {
		return nil, mapRepoError(err)
	}
	out := &corev1.DeviceAccess{Revision: profile.Revision, ProductId: profile.ProductID, Protocol: profile.Protocol, UnitId: int64(profile.UnitID)}
	for _, r := range profile.Registers {
		out.Registers = append(out.Registers, &corev1.RegisterMapping{Metric: r.Metric, Address: proto.Int64(int64(r.Address)), Table: r.Table, Encoding: r.Encoding, Scale: r.Scale})
	}
	return out, nil
}

func (s *DeviceAccessService) SetDeviceAccess(ctx context.Context, req *corev1.SetDeviceAccessRequest) (*emptypb.Empty, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, mapRepoError(err)
	}
	profile := req.GetAccess()
	if profile == nil || profile.GetUnitId() < 0 || profile.GetUnitId() > 247 || len(profile.GetRegisters()) > 64 {
		return nil, status.Error(codes.InvalidArgument, "invalid device access profile")
	}
	in := contracts.AccessProfile{Revision: profile.GetRevision(), ProductID: profile.GetProductId(), Protocol: profile.GetProtocol(), UnitID: int(profile.GetUnitId())}
	for _, r := range profile.GetRegisters() {
		if r == nil || r.Address == nil || r.GetAddress() < 0 || r.GetAddress() > 65535 {
			return nil, status.Error(codes.InvalidArgument, "invalid device access profile")
		}
		in.Registers = append(in.Registers, contracts.RegisterMapping{Metric: r.GetMetric(), Address: int(r.GetAddress()), Table: r.GetTable(), Encoding: r.GetEncoding(), Scale: r.GetScale()})
	}
	return &emptypb.Empty{}, mapRepoError(s.repo.SetDeviceAccess(ctx, req.GetTenantId(), req.GetDeviceId(), in))
}

func (s *DeviceAccessService) ReadTelemetryReceipts(ctx context.Context, req *corev1.ReadTelemetryReceiptsRequest) (*corev1.TelemetryReceipts, error) {
	ids := req.GetSamples().GetMessageIds()
	if len(ids) == 0 || len(ids) > contracts.MaxTelemetryReceiptBatch {
		return nil, status.Error(codes.InvalidArgument, "invalid receipt batch size")
	}
	for _, id := range ids {
		if err := contracts.ValidateStorageField("msgId", id, contracts.TelemetryFieldMaxBytes); err != nil {
			return nil, status.Error(codes.InvalidArgument, "invalid telemetry message ID")
		}
	}
	auth := req.GetAuth()
	if err := deviceauth.Check(ctx, auth, s.repo.AuthenticateDeviceContext); err != nil {
		return nil, err
	}
	stored, err := s.repo.TelemetryReceipts(ctx, auth.TenantId, auth.DeviceId, ids)
	if err != nil {
		return nil, mapRepoError(err)
	}
	return &corev1.TelemetryReceipts{MessageIds: stored.MessageIDs, Rejected: stored.Rejected}, nil
}
