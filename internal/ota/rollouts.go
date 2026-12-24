package ota

import (
	"context"
	"encoding/base64"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"

	"iot/internal/ota/application"
	"iot/internal/ota/domain"
	pb "iot/proto/core/v1"
)

func (s *Service) CreateRollout(ctx context.Context, in *pb.CreateRolloutRequest) (*emptypb.Empty, error) {
	if in == nil {
		return nil, invalid("缺少发布任务")
	}
	plan := domain.Plan{Tenant: in.Tenant, ID: in.Id, FirmwareID: in.FirmwareId, Devices: in.Devices, BatchSize: in.BatchSize, FailureLimit: in.FailureLimit, BatchTimeoutMinutes: in.BatchTimeoutMinutes}
	err := application.Create(ctx, s.store, plan, func(f domain.Firmware) error {
		trusted, _ := base64.StdEncoding.DecodeString(s.keys[in.Tenant][f.Product])
		return VerifyManifest(in.Tenant, manifest(f), trusted)
	})
	return empty(err)
}

func (s *Service) ControlRollout(ctx context.Context, in *pb.RolloutControl) (*emptypb.Empty, error) {
	k := in.GetKey()
	return empty(application.Control(ctx, s.store, k.GetTenant(), k.GetId(), in.GetAction(), in.GetRevision()))
}

func summary(v domain.Summary) *pb.RolloutSummary {
	return &pb.RolloutSummary{Id: v.ID, Product: v.Product, Version: v.Version, Status: v.Status, Batch: v.Batch, Revision: v.Revision, FirmwareId: v.FirmwareID, CreatedAt: v.CreatedAt.UTC().Format(time.RFC3339)}
}

func (s *Service) ListRollouts(ctx context.Context, in *pb.OTAListRequest) (*pb.RolloutList, error) {
	page, err := s.store.ListRollouts(ctx, in.Tenant, in.After)
	if err != nil {
		return nil, rpcError(err)
	}
	out := &pb.RolloutList{Next: page.Next}
	for _, v := range page.Items {
		out.Items = append(out.Items, summary(v))
	}
	return out, nil
}

func (s *Service) ReadRollout(ctx context.Context, k *pb.RolloutKey) (*pb.RolloutDetail, error) {
	detail, err := s.store.ReadRollout(ctx, k.Tenant, k.Id)
	if err != nil {
		return nil, rpcError(err)
	}
	out := &pb.RolloutDetail{Rollout: summary(detail.Rollout)}
	for _, v := range detail.Targets {
		out.Targets = append(out.Targets, &pb.OTATarget{Device: v.Device, Batch: v.Batch, Status: v.Status, Detail: v.Detail})
	}
	return out, nil
}
