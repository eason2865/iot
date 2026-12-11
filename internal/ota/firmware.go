// Package ota coordinates signed firmware releases for individual hardware models.
package ota

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"iot/internal/contracts"
	"iot/internal/productmodel"
	pb "iot/proto/core/v1"
)

type Service struct {
	pb.UnimplementedOTAServiceServer
	db            *sql.DB
	keys          map[string]map[string]string
	builtinModels []byte
	authenticate  func(context.Context, string, string, string) (bool, error)
	notify        func(context.Context, string, string, string) error
}

func New(db *sql.DB, keys string, authenticate func(context.Context, string, string, string) (bool, error), notify func(context.Context, string, string, string) error) (*Service, error) {
	versions := make(map[string]int)
	for _, model := range productmodel.Templates() {
		if model.SupportsOTA {
			versions[model.ID] = model.Version
		}
	}
	templates, err := json.Marshal(versions)
	if err != nil {
		return nil, err
	}
	s := &Service{db: db, authenticate: authenticate, notify: notify, builtinModels: templates}
	if keys != "" {
		if err := json.Unmarshal([]byte(keys), &s.keys); err != nil {
			return nil, fmt.Errorf("invalid OTA_SIGNING_KEYS JSON")
		}
	}
	for tenant, products := range s.keys {
		for product, encoded := range products {
			key, err := base64.StdEncoding.DecodeString(encoded)
			if !contracts.IsValidTenantID(tenant) || contracts.ValidateProductID(product) != nil || err != nil || len(key) != ed25519.PublicKeySize {
				return nil, fmt.Errorf("invalid OTA signing key for tenant/product")
			}
		}
	}
	return s, nil
}

// Published versions are immutable. A release can serve any capable version of
// its product; an individual device must match its exact registration version.
const otaModels = `WITH ota_models(product,version) AS (
 SELECT product_id,version FROM product_models WHERE tenant_id=$1 AND definition @> '{"supportsOta":true}'
 UNION ALL
 SELECT key,value::int FROM jsonb_each_text($2::jsonb)
) `

const boundOTAModel = ` JOIN ota_models m ON (m.product,m.version)=(d.product_id,d.model_version) `

// All live OTA entry points use the same device predicate and bound model join.
const eligibleDevice = `d.lifecycle='active' AND d.secret_hash<>'' AND NOT EXISTS
 (SELECT 1 FROM device_modbus_access a WHERE (a.tenant_id,a.device_id)=(d.tenant_id,d.device_id))`

var identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$`)
var digest = regexp.MustCompile(`^[0-9a-f]{64}$`)

func invalid(s string) error  { return status.Error(codes.InvalidArgument, s) }
func conflict(s string) error { return status.Error(codes.Aborted, s) }
func dbError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return status.Error(codes.NotFound, "记录不存在")
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) && (pg.Code == "23505" || pg.Code == "23503") {
		return conflict("版本或设备任务冲突，请刷新")
	}
	return err
}

// SigningBytes binds an artifact to its intended tenant, hardware and update path.
func SigningBytes(tenant string, f *pb.Firmware) []byte {
	return []byte(strings.Join([]string{"iot-ota-v1", tenant, f.Product, f.Hardware, f.FromVersion, f.Version, strconv.FormatInt(f.Size, 10), f.Sha256, f.Url}, "\n"))
}
func VerifyManifest(tenant string, f *pb.Firmware, key ed25519.PublicKey) error {
	if f == nil || !contracts.IsValidTenantID(tenant) || contracts.ValidateProductID(f.Product) != nil || !identifier.MatchString(f.Hardware) || !identifier.MatchString(f.FromVersion) || !identifier.MatchString(f.Version) || f.Version == f.FromVersion || !digest.MatchString(f.Sha256) || f.Size <= 0 || f.Size > 4<<30 {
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
	var enabled bool
	if err := s.db.QueryRowContext(ctx, otaModels+`SELECT EXISTS(SELECT 1 FROM ota_models WHERE product=$3)`, in.Tenant, s.builtinModels, f.Product).Scan(&enabled); err != nil {
		return nil, err
	}
	if !enabled {
		return nil, status.Error(codes.FailedPrecondition, "该租户没有支持 OTA 的此产品物模型版本")
	}
	hash := sha256.Sum256(SigningBytes(in.Tenant, f))
	raw, err := json.Marshal(f)
	if err != nil {
		return nil, err
	}
	result, err := s.db.ExecContext(ctx, `INSERT INTO ota_firmware(tenant,id,product,hardware,from_version,version,manifest) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(tenant,id) DO UPDATE SET manifest=EXCLUDED.manifest
 WHERE ota_firmware.manifest=EXCLUDED.manifest`, in.Tenant, hex.EncodeToString(hash[:]), f.Product, f.Hardware, f.FromVersion, f.Version, raw)
	if err != nil {
		return nil, dbError(err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if count == 0 {
		return nil, conflict("该版本已登记不同签名，请使用新版本号发布")
	}
	return &emptypb.Empty{}, nil
}

const pageSize = 50

func (s *Service) ListFirmware(ctx context.Context, in *pb.OTAListRequest) (*pb.FirmwareList, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,manifest FROM ota_firmware WHERE tenant=$1 AND id>$2 ORDER BY id LIMIT 51`, in.Tenant, in.After)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := new(pb.FirmwareList)
	for rows.Next() {
		if len(out.Items) == pageSize {
			out.Next = out.Items[pageSize-1].Id
			break
		}
		e := &pb.FirmwareEntry{Firmware: new(pb.Firmware)}
		var raw []byte
		if err = rows.Scan(&e.Id, &raw); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(raw, e.Firmware); err != nil {
			return nil, err
		}
		out.Items = append(out.Items, e)
	}
	return out, rows.Err()
}
func (s *Service) ListInventory(ctx context.Context, in *pb.OTAListRequest) (*pb.OTAInventory, error) {
	rows, err := s.db.QueryContext(ctx, otaModels+`SELECT i.device,d.product_id,i.hardware,i.version FROM ota_inventory i JOIN devices d ON (d.tenant_id,d.device_id)=(i.tenant,i.device)`+boundOTAModel+`WHERE i.tenant=$1 AND i.device>$3 AND `+eligibleDevice+` ORDER BY i.device LIMIT 51`, in.Tenant, s.builtinModels, in.After)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := new(pb.OTAInventory)
	for rows.Next() {
		if len(out.Items) == pageSize {
			out.Next = out.Items[pageSize-1].Device
			break
		}
		d := new(pb.OTADevice)
		if err = rows.Scan(&d.Device, &d.Product, &d.Hardware, &d.Version); err != nil {
			return nil, err
		}
		out.Items = append(out.Items, d)
	}
	return out, rows.Err()
}

func (s *Service) DeviceFirmware(ctx context.Context, k *pb.OTADeviceKey) (*pb.OTADeviceState, error) {
	out := new(pb.OTADeviceState)
	err := s.db.QueryRowContext(ctx, otaModels+`SELECT coalesce(i.hardware,''),coalesce(i.version,''),coalesce(last.job,''),coalesce(last.status,''),coalesce(last.version,'')
 FROM devices d`+boundOTAModel+`LEFT JOIN ota_inventory i ON (i.tenant,i.device)=(d.tenant_id,d.device_id)
 LEFT JOIN LATERAL (SELECT t.job,t.status,f.version FROM ota_targets t JOIN ota_rollouts r ON (r.tenant,r.id)=(t.tenant,t.job)
 JOIN ota_firmware f ON (f.tenant,f.id)=(r.tenant,r.firmware) WHERE t.tenant=d.tenant_id AND t.device=d.device_id ORDER BY r.created_at DESC,r.id DESC LIMIT 1) last ON true
 WHERE d.tenant_id=$1 AND d.device_id=$3`, k.Tenant, s.builtinModels, k.Device).Scan(&out.Hardware, &out.Version, &out.LastJob, &out.Status, &out.TargetVersion)
	return out, dbError(err)
}
