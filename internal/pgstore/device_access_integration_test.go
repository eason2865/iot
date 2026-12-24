package pgstore

import (
	"errors"
	"reflect"
	"testing"

	"iot/internal/contracts"
	inventory "iot/internal/device"
	"iot/internal/productmodel"
)

func TestAccessProfileOwnsDeviceCapabilities(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	const device = "battery"
	if err := s.ImportFleetDevices(ctx, "t", []inventory.Registration{{DeviceID: device, ProductID: productmodel.StorageProduct, SiteID: "site", Secret: "test-device-secret"}}); err != nil {
		t.Fatal(err)
	}
	profile, err := s.DeviceAccess(ctx, "t", device)
	if err != nil || profile.Protocol != contracts.ProtocolMQTT || profile.ProductID != productmodel.StorageProduct {
		t.Fatalf("initial profile: %+v %v", profile, err)
	}
	profile.Protocol = contracts.ProtocolModbusTCP
	profile.UnitID = 1
	profile.Registers = []contracts.RegisterMapping{{Metric: "soc", Address: 0, Table: "input", Encoding: "uint16", Scale: 0.1}}
	if err := s.SetDeviceAccess(ctx, "other", device, profile); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("cross-tenant update: %v", err)
	}
	invalid := profile
	invalid.ProductID = productmodel.VPPProduct
	if err := s.SetDeviceAccess(ctx, "t", device, invalid); !errors.Is(err, contracts.ErrInvalidPayload) {
		t.Fatalf("wrong model: %v", err)
	}
	if err := s.SetDeviceAccess(ctx, "t", device, profile); err != nil {
		t.Fatal(err)
	}
	stored, err := s.DeviceAccess(ctx, "t", device)
	profile.Revision++
	if err != nil || !reflect.DeepEqual(profile, stored) {
		t.Fatalf("stored profile: %+v %v", stored, err)
	}
	if _, err := s.CreateCommandWithKey(ctx, "t", device, "", nil); !errors.Is(err, contracts.ErrReadOnlyProtocol) {
		t.Fatalf("read-only command: %v", err)
	}
	if err := s.SetDesiredShadow(ctx, "t", device, 0, contracts.ShadowSettings{ReportIntervalSeconds: new(int64(10))}); !errors.Is(err, contracts.ErrReadOnlyProtocol) {
		t.Fatalf("read-only shadow: %v", err)
	}
	if err := s.SetDeviceAccess(ctx, "t", device, contracts.AccessProfile{Revision: profile.Revision, ProductID: productmodel.StorageProduct, Protocol: contracts.ProtocolMQTT}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetDeviceAccess(ctx, "t", device, profile); !errors.Is(err, contracts.ErrConfigConflict) {
		t.Fatalf("stale update: %v", err)
	}
	profile.Revision++
	if _, err := s.CreateCommandWithKey(ctx, "t", device, "", nil); err != nil {
		t.Fatal(err)
	}
	if err := s.SetDeviceAccess(ctx, "t", device, profile); !errors.Is(err, contracts.ErrConfigConflict) {
		t.Fatalf("pending command lost downlink: %v", err)
	}
}
