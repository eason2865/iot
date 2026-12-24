package ota

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"iot/internal/contracts"
	"iot/internal/ota/domain"
	pb "iot/proto/core/v1"
)

var identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$`)

func manifest(f domain.Firmware) *pb.Firmware {
	return &pb.Firmware{Product: f.Product, Hardware: f.Hardware, FromVersion: f.FromVersion, Version: f.Version, Url: f.URL, Sha256: f.SHA256, Size: f.Size, Signature: f.Signature}
}

// SigningBytes binds an artifact to its intended tenant, hardware and update path.
func SigningBytes(tenant string, f *pb.Firmware) []byte {
	return []byte(strings.Join([]string{"iot-ota-v1", tenant, f.Product, f.Hardware, f.FromVersion, f.Version, strconv.FormatInt(f.Size, 10), f.Sha256, f.Url}, "\n"))
}

func VerifyManifest(tenant string, f *pb.Firmware, key ed25519.PublicKey) error {
	if f == nil || !contracts.IsValidTenantID(tenant) || contracts.ValidateProductID(f.Product) != nil || !identifier.MatchString(f.Hardware) || !identifier.MatchString(f.FromVersion) || !identifier.MatchString(f.Version) || f.Version == f.FromVersion || !domain.ValidDigest(f.Sha256) || f.Size <= 0 || f.Size > 4<<30 {
		return invalid("固件的产品、硬件、版本、长度或摘要无效")
	}
	u, err := url.Parse(f.Url)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" || len(f.Url) > 2048 || strings.ContainsAny(f.Url, "\r\n") {
		return invalid("需要有效的 HTTPS 固件地址")
	}
	sig, err := base64.StdEncoding.DecodeString(f.Signature)
	if err != nil || len(key) != ed25519.PublicKeySize || !ed25519.Verify(key, SigningBytes(tenant, f), sig) {
		return invalid("固件清单签名验证失败")
	}
	return nil
}

func (s *Service) PublishFirmware(ctx context.Context, in *pb.PublishFirmwareRequest) (*emptypb.Empty, error) {
	f := in.Firmware
	key := s.keys[in.Tenant][f.GetProduct()]
	if key == "" {
		return nil, status.Error(codes.FailedPrecondition, "尚未配置该租户和产品的固件签名公钥")
	}
	pub, _ := base64.StdEncoding.DecodeString(key)
	if err := VerifyManifest(in.Tenant, f, pub); err != nil {
		return nil, err
	}

	hash := sha256.Sum256(SigningBytes(in.Tenant, f))
	return empty(s.store.Publish(ctx, in.Tenant, hex.EncodeToString(hash[:]), domain.Firmware{Product: f.Product, Hardware: f.Hardware, FromVersion: f.FromVersion, Version: f.Version, URL: f.Url, SHA256: f.Sha256, Size: f.Size, Signature: f.Signature}))
}

func (s *Service) ListFirmware(ctx context.Context, in *pb.OTAListRequest) (*pb.FirmwareList, error) {
	page, err := s.store.ListFirmware(ctx, in.Tenant, in.After)
	if err != nil {
		return nil, rpcError(err)
	}
	out := &pb.FirmwareList{Next: page.Next}
	for _, v := range page.Items {
		out.Items = append(out.Items, &pb.FirmwareEntry{Id: v.ID, Firmware: manifest(v.Firmware)})
	}
	return out, nil
}

func (s *Service) ListInventory(ctx context.Context, in *pb.OTAListRequest) (*pb.OTAInventory, error) {
	page, err := s.store.ListInventory(ctx, in.Tenant, in.After)
	if err != nil {
		return nil, rpcError(err)
	}
	out := &pb.OTAInventory{Next: page.Next}
	for _, v := range page.Items {
		out.Items = append(out.Items, &pb.OTADevice{Device: v.Device, Product: v.Product, Hardware: v.Hardware, Version: v.Version})
	}
	return out, nil
}

func (s *Service) DeviceFirmware(ctx context.Context, k *pb.OTADeviceKey) (*pb.OTADeviceState, error) {
	v, err := s.store.DeviceFirmware(ctx, k.Tenant, k.Device)
	if err != nil {
		return nil, rpcError(err)
	}
	return &pb.OTADeviceState{Hardware: v.Hardware, Version: v.Version, LastJob: v.LastJob, Status: v.Status, TargetVersion: v.TargetVersion}, nil
}
