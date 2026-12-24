package ota

import (
	"context"
	"encoding/base64"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/types/known/emptypb"

	"iot/internal/contracts"
	"iot/internal/deviceauth"
	"iot/internal/ota/domain"
	pb "iot/proto/core/v1"
)

func (s *Service) PollOTA(ctx context.Context, in *pb.OTAPoll) (*pb.OTAAssignment, error) {
	if err := deviceauth.Check(ctx, in.Auth, s.authenticate); err != nil {
		return nil, err
	}
	if !identifier.MatchString(in.Hardware) || !identifier.MatchString(in.Version) {
		return nil, invalid("需要实际硬件型号和运行版本")
	}
	t, d := in.Auth.TenantId, in.Auth.DeviceId

	a, err := s.store.Poll(ctx, t, domain.Device{Device: d, Hardware: in.Hardware, Version: in.Version}, func(f domain.Firmware) bool {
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
	if !utf8.ValidString(in.Detail) || len(in.Detail) > 512 || contracts.ValidateStorageField("detail", in.Detail, 512) != nil && in.Detail != "" {
		return nil, invalid("升级说明无效")
	}
	if in.Status != "installing" && in.Status != "failed" && in.Status != "succeeded" {
		return nil, invalid("未知升级阶段")
	}
	t, d := in.Auth.TenantId, in.Auth.DeviceId

	return empty(s.store.Report(ctx, domain.Report{Tenant: t, Device: d, Job: in.JobId, Status: in.Status, Detail: in.Detail, RunningVersion: in.RunningVersion, InstallReady: in.InstallReady, SelfTestPassed: in.SelfTestPassed}))
}
