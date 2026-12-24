package managementwire

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/managementroute"
	"iot/internal/readmodel"
	"iot/internal/telemetry"
	corev1 "iot/proto/core/v1"
)

// RPCTimeout is the fallback for Core calls without a shorter parent deadline.
const RPCTimeout = 5 * time.Second

// RequestTimeout bounds ordinary management queries in both HTTP entry points.
const RequestTimeout = 3 * time.Second

// Resource is invoked after the caller has authorized the tenant and parsed
// the request. Both gateways use the same typed queries and response format.
type Resource func(http.ResponseWriter, *http.Request, corev1.CoreServiceClient, managementroute.ManagementParameters)

func Read[T any](query func(context.Context, corev1.CoreServiceClient, managementroute.ManagementParameters) (T, error)) Resource {
	return func(w http.ResponseWriter, r *http.Request, client corev1.CoreServiceClient, p managementroute.ManagementParameters) {
		value, err := query(r.Context(), client, p)
		WriteResult(w, http.StatusOK, value, err)
	}
}

// WriteResult applies the common HTTP status and JSON contract to a Core call.
func WriteResult(w http.ResponseWriter, code int, value any, err error) {
	if err != nil {
		code = HTTPStatus(err)
		value = map[string]string{"error": status.Convert(err).Message()}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}

type DeviceRequest struct {
	DeviceID  string `json:"deviceId"`
	ProductID string `json:"productId"`
	Secret    string `json:"secret"`
}

func RegisterDevice(w http.ResponseWriter, r *http.Request, client corev1.CoreServiceClient, p managementroute.ManagementParameters) {
	var req DeviceRequest
	if err := contracts.DecodeRequestJSON(http.MaxBytesReader(w, r.Body, 1<<20), &req); err != nil {
		WriteResult(w, http.StatusBadRequest, map[string]string{"error": err.Error()}, nil)
		return
	}
	device, err := CreateDevice(r.Context(), client, p.TenantID, req)
	WriteResult(w, http.StatusCreated, device, err)
}

func CreateDevice(ctx context.Context, client corev1.CoreServiceClient, tenant string, req DeviceRequest) (device.Device, error) {
	device, err := client.CreateDevice(ctx, &corev1.CreateDeviceRequest{
		TenantId: tenant, DeviceId: req.DeviceID, ProductId: req.ProductID, Secret: req.Secret,
	})
	return deviceFromPB(device), err
}

func TenantOverview(ctx context.Context, client corev1.CoreServiceClient, p managementroute.ManagementParameters) (readmodel.TenantOverview, error) {
	o, err := client.GetTenantOverview(ctx, &corev1.TenantOverviewRequest{TenantId: p.TenantID})
	if err != nil {
		return readmodel.TenantOverview{}, err
	}
	return readmodel.TenantOverview{DeviceCount: o.DeviceCount, CommandCount: o.CommandCount, UnsuccessfulCommands: o.UnsuccessfulCommands, HourlyTelemetry: o.HourlyTelemetry, WindowStart: o.WindowStart.AsTime()}, nil
}

func GetDevice(ctx context.Context, client corev1.CoreServiceClient, p managementroute.ManagementParameters) (device.Device, error) {
	res, err := client.GetDevice(ctx, &corev1.GetDeviceRequest{TenantId: p.TenantID, DeviceId: p.DeviceID})
	return deviceFromPB(res.GetDevice()), err
}

func GetDeviceStatus(ctx context.Context, client corev1.CoreServiceClient, p managementroute.ManagementParameters) (device.DeviceStatus, error) {
	res, err := client.GetDeviceStatus(ctx, &corev1.GetDeviceStatusRequest{TenantId: p.TenantID, DeviceId: p.DeviceID})
	return deviceStatusFromPB(res.GetStatus()), err
}

func GetCommand(ctx context.Context, client corev1.CoreServiceClient, p managementroute.ManagementParameters) (contracts.CommandResponse, error) {
	res, err := client.GetCommand(ctx, &corev1.GetCommandRequest{Id: p.CommandID, TenantId: p.TenantID})
	return Command(res.GetCommand()), err
}

type Page[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"nextCursor"`
}

func pageOf[P, T any](items []P, cursor string, convert func(P) T) Page[T] {
	page := Page[T]{Items: make([]T, len(items)), NextCursor: cursor}
	for i, item := range items {
		page.Items[i] = convert(item)
	}
	return page
}

func Pagination(p managementroute.ManagementParameters) (readmodel.PageRequest, error) {
	size := 0
	if raw := p.Query.Get("pageSize"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			return readmodel.PageRequest{}, status.Error(codes.InvalidArgument, err.Error())
		}
		size = n
	}
	page, err := readmodel.NormalizePageRequest(size, p.Query.Get("cursor"))
	if err != nil {
		return readmodel.PageRequest{}, status.Error(codes.InvalidArgument, err.Error())
	}
	return page, nil
}

func ListDevices(ctx context.Context, client corev1.CoreServiceClient, p managementroute.ManagementParameters) (Page[device.Device], error) {
	page, err := Pagination(p)
	if err != nil {
		return Page[device.Device]{}, err
	}
	res, err := client.ListDevices(ctx, &corev1.ListDevicesRequest{TenantId: p.TenantID, PageSize: int32(page.Size), Cursor: page.Cursor})
	return pageOf(res.GetDevices(), res.GetNextCursor(), deviceFromPB), err
}

func ListTelemetry(ctx context.Context, client corev1.CoreServiceClient, p managementroute.ManagementParameters) (Page[telemetry.Record], error) {
	page, err := Pagination(p)
	if err != nil {
		return Page[telemetry.Record]{}, err
	}
	start, end, err := requestTimes(p.Query.Get("startTime"), p.Query.Get("endTime"))
	if err != nil {
		return Page[telemetry.Record]{}, status.Error(codes.InvalidArgument, err.Error())
	}
	res, err := client.ListTelemetry(ctx, &corev1.ListTelemetryRequest{
		TenantId: p.TenantID, DeviceId: p.DeviceID, PageSize: int32(page.Size), Cursor: page.Cursor,
		StartTime: start, EndTime: end, Type: p.Query.Get("type"), Sort: p.Query.Get("sort"),
	})
	return pageOf(res.GetRecords(), res.GetNextCursor(), Telemetry), err
}

func ListCommands(ctx context.Context, client corev1.CoreServiceClient, p managementroute.ManagementParameters) (Page[contracts.CommandResponse], error) {
	page, err := Pagination(p)
	if err != nil {
		return Page[contracts.CommandResponse]{}, err
	}
	start, end, err := requestTimes(p.Query.Get("startTime"), p.Query.Get("endTime"))
	if err != nil {
		return Page[contracts.CommandResponse]{}, status.Error(codes.InvalidArgument, err.Error())
	}
	device := p.DeviceID
	if device == "" {
		device = p.Query.Get("deviceId")
	}
	res, err := client.ListCommands(ctx, &corev1.ListCommandsRequest{
		TenantId: p.TenantID, DeviceId: device, PageSize: int32(page.Size), Cursor: page.Cursor,
		Status: p.Query.Get("status"), StartTime: start, EndTime: end, Sort: p.Query.Get("sort"),
	})
	return pageOf(res.GetCommands(), res.GetNextCursor(), Command), err
}

func requestTimes(start, end string) (*timestamppb.Timestamp, *timestamppb.Timestamp, error) {
	parse := func(raw string) (*timestamppb.Timestamp, error) {
		if raw == "" {
			return nil, nil
		}
		stamp, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil || stamp.Nanosecond()%1000000 != 0 {
			return nil, fmt.Errorf("time filters must be RFC3339 with at most millisecond precision")
		}
		value := timestamppb.New(stamp)
		if err = value.CheckValid(); err != nil {
			return nil, err
		}
		return value, nil
	}
	a, err := parse(start)
	if err != nil {
		return nil, nil, err
	}
	b, err := parse(end)
	return a, b, err
}

func deviceFromPB(d *corev1.Device) device.Device {
	if d == nil {
		return device.Device{}
	}
	return device.Device{
		TenantID:  d.GetTenantId(),
		DeviceID:  d.GetDeviceId(),
		ProductID: d.GetProductId(),
		CreatedAt: Timestamp(d.GetCreatedAt()),
	}
}

func deviceStatusFromPB(status *corev1.DeviceStatus) device.DeviceStatus {
	if status == nil {
		return device.DeviceStatus{}
	}
	return device.DeviceStatus{
		TenantID:   status.GetTenantId(),
		DeviceID:   status.GetDeviceId(),
		Online:     status.GetOnline(),
		LastSeenAt: Timestamp(status.GetLastSeenAt()),
	}
}

func Telemetry(record *corev1.TelemetryRecord) telemetry.Record {
	if record == nil {
		return telemetry.Record{}
	}
	return telemetry.Record{
		MsgID:      record.GetMsgId(),
		TenantID:   record.GetTenantId(),
		DeviceID:   record.GetDeviceId(),
		Ts:         record.GetTs(),
		Type:       record.GetType(),
		Version:    record.GetVersion(),
		Payload:    json.RawMessage(record.GetPayload()),
		ReceivedAt: Timestamp(record.GetReceivedAt()),
		Backfill:   record.GetBackfill(),
	}
}
