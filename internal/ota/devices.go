package ota

import (
	"context"
	"encoding/base64"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"

	"iot/internal/deviceauth"
	"iot/internal/ota/application"
	"iot/internal/ota/domain"
	pb "iot/proto/core/v1"
)

func (s *Service) PollOTA(ctx context.Context, in *pb.OTAPoll) (*pb.OTAAssignment, error) {
	if err := deviceauth.Check(ctx, in.Auth, s.authenticate); err != nil {
		return nil, err
	}
	t, d := in.Auth.TenantId, in.Auth.DeviceId

	a, err := application.Poll(ctx, s.store, t, domain.Device{Device: d, Hardware: in.Hardware, Version: in.Version}, func(f domain.Firmware) bool {
		key, _ := base64.StdEncoding.DecodeString(s.keys[t][f.Product])
		return VerifyManifest(t, manifest(f), key) == nil
	})
	if err != nil {
		return nil, rpcError(err)
	}
	if a == nil {
		return &pb.OTAAssignment{}, nil
	}
	return &pb.OTAAssignment{JobId: a.Job, Status: a.Status, Deadline: a.Deadline.UTC().Format(time.RFC3339Nano), Firmware: manifest(a.Firmware)}, nil
}

func (s *Service) ReportOTA(ctx context.Context, in *pb.OTAReport) (*emptypb.Empty, error) {
	if err := deviceauth.Check(ctx, in.Auth, s.authenticate); err != nil {
		return nil, err
	}
	t, d := in.Auth.TenantId, in.Auth.DeviceId

	return empty(application.Report(ctx, s.store, domain.Report{Tenant: t, Device: d, Job: in.JobId, Status: in.Status, Detail: in.Detail, RunningVersion: in.RunningVersion, InstallReady: in.InstallReady, SelfTestPassed: in.SelfTestPassed}))
}
