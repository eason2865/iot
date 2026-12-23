package ota

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	commandpg "iot/internal/command/postgres"
	"iot/internal/contracts"
	"iot/internal/deviceauth"
	pb "iot/proto/core/v1"
)

func (s *Service) deviceProduct(ctx context.Context, tx *sql.Tx, tenant, device string) (string, error) {
	var product string
	err := tx.QueryRowContext(ctx, otaModels+`SELECT d.product_id FROM devices d`+boundOTAModel+`WHERE tenant_id=$1 AND device_id=$3 AND `+eligibleDevice+` FOR SHARE OF d`, tenant, s.builtinModels, device).Scan(&product)
	if errors.Is(err, sql.ErrNoRows) {
		return "", status.Error(codes.FailedPrecondition, "设备不支持 OTA 或已停用")
	}
	return product, err
}
func (s *Service) PollOTA(ctx context.Context, in *pb.OTAPoll) (*pb.OTAAssignment, error) {
	if err := deviceauth.Check(ctx, in.Auth, s.authenticate); err != nil {
		return nil, err
	}
	if !identifier.MatchString(in.Hardware) || !identifier.MatchString(in.Version) {
		return nil, invalid("需要实际硬件型号和运行版本")
	}
	t, d := in.Auth.TenantId, in.Auth.DeviceId
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	product, err := s.deviceProduct(ctx, tx, t, d)
	if err != nil {
		return nil, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO ota_inventory(tenant,device,hardware,version) VALUES($1,$2,$3,$4) ON CONFLICT(tenant,device) DO UPDATE SET hardware=EXCLUDED.hardware,version=EXCLUDED.version WHERE (ota_inventory.hardware,ota_inventory.version)<>(EXCLUDED.hardware,EXCLUDED.version)`, t, d, in.Hardware, in.Version)
	if err != nil {
		return nil, err
	}
	var j string
	err = tx.QueryRowContext(ctx, `SELECT job FROM ota_targets WHERE tenant=$1 AND device=$2 AND status IN ('ready','downloading','installing')`, t, d).Scan(&j)
	if errors.Is(err, sql.ErrNoRows) {
		return &pb.OTAAssignment{}, tx.Commit()
	}
	if err != nil {
		return nil, err
	}
	var state string
	var raw []byte
	err = tx.QueryRowContext(ctx, `SELECT r.status,f.manifest FROM ota_rollouts r JOIN ota_firmware f ON (f.tenant,f.id)=(r.tenant,r.firmware) WHERE r.tenant=$1 AND r.id=$2 FOR UPDATE OF r`, t, j).Scan(&state, &raw)
	if err != nil {
		return nil, err
	}
	var phase string
	var notification sql.NullString
	var deadline time.Time
	err = tx.QueryRowContext(ctx, `WITH target AS MATERIALIZED (SELECT status,deadline,notification_command_id FROM ota_targets WHERE tenant=$1 AND job=$2 AND device=$3 FOR UPDATE) SELECT status,deadline,notification_command_id FROM target WHERE deadline>clock_timestamp()`, t, j, d).Scan(&phase, &deadline, &notification)
	if errors.Is(err, sql.ErrNoRows) {
		return &pb.OTAAssignment{}, tx.Commit()
	}
	if err != nil {
		return nil, err
	}
	if phase != "downloading" && phase != "installing" && (phase != "ready" || state != "running") {
		return &pb.OTAAssignment{}, tx.Commit()
	}
	if phase == "ready" && notification.Valid {
		if err := commandpg.RevokeIDs(ctx, tx, t, []string{notification.String}, "ota_target_polled"); err != nil {
			return nil, err
		}
	}
	f := new(pb.Firmware)
	if err = json.Unmarshal(raw, f); err != nil {
		return nil, err
	}
	key, _ := base64.StdEncoding.DecodeString(s.keys[t][product])
	if product != f.Product || in.Hardware != f.Hardware || (in.Version != f.FromVersion && !(phase == "installing" && in.Version == f.Version)) || VerifyManifest(t, f, key) != nil {
		_, err = tx.ExecContext(ctx, `UPDATE ota_targets SET status='failed',detail='设备兼容条件或签名信任已变化' WHERE tenant=$1 AND job=$2 AND device=$3`, t, j, d)
		if err != nil {
			return nil, err
		}
		if err = advance(ctx, tx, t, j); err != nil {
			return nil, err
		}
		return &pb.OTAAssignment{}, tx.Commit()
	}
	if phase == "ready" {
		phase = "downloading"
		err = tx.QueryRowContext(ctx, `UPDATE ota_targets SET status='downloading',notify_after=NULL WHERE tenant=$1 AND job=$2 AND device=$3 AND status='ready' AND deadline>clock_timestamp() RETURNING deadline`, t, j, d).Scan(&deadline)
		if errors.Is(err, sql.ErrNoRows) {
			return &pb.OTAAssignment{}, tx.Commit()
		}
		if err != nil {
			return nil, err
		}
	}
	return &pb.OTAAssignment{JobId: j, Firmware: f, Deadline: deadline.UTC().Format(time.RFC3339Nano), Status: phase}, tx.Commit()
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
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err = s.deviceProduct(ctx, tx, t, d); err != nil {
		return nil, err
	}
	// Acquire the inventory lock before the rollout lock, as in PollOTA.
	var hardware string
	err = tx.QueryRowContext(ctx, `SELECT hardware FROM ota_inventory WHERE tenant=$1 AND device=$2 FOR UPDATE`, t, d).Scan(&hardware)
	if err != nil {
		return nil, dbError(err)
	}
	var version, requiredHardware string
	err = tx.QueryRowContext(ctx, `SELECT f.version,f.hardware FROM ota_rollouts r JOIN ota_firmware f ON (f.tenant,f.id)=(r.tenant,r.firmware) WHERE r.tenant=$1 AND r.id=$2 FOR UPDATE OF r`, t, in.JobId).Scan(&version, &requiredHardware)
	if err != nil {
		return nil, dbError(err)
	}
	var phase, detail string
	var expired bool
	err = tx.QueryRowContext(ctx, `WITH target AS MATERIALIZED (
 SELECT status,detail,deadline FROM ota_targets WHERE tenant=$1 AND job=$2 AND device=$3 FOR UPDATE
 ) SELECT status,detail,coalesce(deadline<=clock_timestamp(),false) FROM target`, t, in.JobId, d).Scan(&phase, &detail, &expired)
	if err != nil {
		return nil, dbError(err)
	}
	if in.Status == "installing" && !in.InstallReady {
		return nil, conflict("设备必须先确认本地安装条件")
	}
	if in.Status == "succeeded" && (in.RunningVersion != version || !in.SelfTestPassed || hardware != requiredHardware) {
		return nil, conflict("成功回报需要匹配目标固件、硬件并通过启动自检")
	}
	if phase == in.Status && detail == in.Detail && (phase != "installing" || !expired) {
		return &emptypb.Empty{}, nil
	}
	if expired || phase != "downloading" && phase != "installing" || in.Status == "succeeded" && phase != "installing" {
		return nil, conflict("任务已过期或升级阶段无效")
	}
	updated, err := tx.ExecContext(ctx, `UPDATE ota_targets SET status=$4,detail=$5 WHERE tenant=$1 AND job=$2 AND device=$3 AND deadline>clock_timestamp()`, t, in.JobId, d, in.Status, in.Detail)
	if err != nil {
		return nil, err
	}
	if n, err := updated.RowsAffected(); err != nil {
		return nil, err
	} else if n == 0 {
		return nil, conflict("任务已过期")
	}
	if in.Status == "succeeded" {
		_, err = tx.ExecContext(ctx, `UPDATE ota_inventory SET version=$3 WHERE tenant=$1 AND device=$2`, t, d, in.RunningVersion)
		if err != nil {
			return nil, err
		}
	}
	if err = advance(ctx, tx, t, in.JobId); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, tx.Commit()
}
