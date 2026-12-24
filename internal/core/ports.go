package core

import (
	"context"
	"encoding/json"
	"time"

	"iot/internal/command"
	"iot/internal/device"
	"iot/internal/readmodel"
	"iot/internal/telemetry"
)

type TenantCreator interface {
	CreateTenantContext(context.Context, device.Tenant) (device.Tenant, error)
}

type TenantReader interface {
	TenantOverview(context.Context, string, time.Time) (readmodel.TenantOverview, error)
	ListTenantsPageContext(context.Context, readmodel.PageRequest) ([]device.Tenant, string, error)
}

type DeviceCreator interface {
	CreateDeviceContext(context.Context, device.Device) (device.Device, error)
}

type DeviceReader interface {
	GetDeviceContext(context.Context, string, string) (device.Device, error)
	GetDeviceStatusContext(context.Context, string, string) (device.DeviceStatus, error)
	ListDevicesPageContext(context.Context, readmodel.PageRequest) ([]device.Device, string, error)
}

type CommandCreator interface {
	CreateCommandWithTTL(context.Context, string, string, string, json.RawMessage, *int32) (command.Record, error)
}

type CommandReader interface {
	GetCommandContext(context.Context, string) (command.Record, error)
	GetCommandByKeyContext(context.Context, string, string, string) (command.Record, error)
	ListCommandsPageContext(context.Context, readmodel.PageRequest) ([]command.Record, string, error)
}

type TelemetryReader interface {
	ListTelemetryPageContext(context.Context, readmodel.PageRequest) ([]telemetry.Record, string, error)
}

// Ports separates reads, mutations and device results. Only the composition
// root needs to know that one PostgreSQL store can implement them all.
type Ports struct {
	Tenants        TenantReader
	RegisterTenant TenantCreator
	Devices        DeviceReader
	RegisterDevice DeviceCreator
	Commands       CommandReader
	CreateCommand  CommandCreator
	Results        command.ResultStore
	Telemetry      TelemetryReader
	Inbox          telemetry.Inbox
}

func StorePorts(store interface {
	TenantReader
	TenantCreator
	DeviceReader
	DeviceCreator
	CommandReader
	CommandCreator
	command.ResultStore
	TelemetryReader
	telemetry.Inbox
}) Ports {
	return Ports{
		Tenants: store, RegisterTenant: store,
		Devices: store, RegisterDevice: store,
		Commands: store, CreateCommand: store, Results: store,
		Telemetry: store, Inbox: store,
	}
}

type telemetryPublisher interface {
	PublishTelemetry(context.Context, telemetry.Record) error
}
