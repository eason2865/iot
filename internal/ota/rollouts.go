package ota

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/emptypb"

	"iot/internal/contracts"
	pb "iot/proto/core/v1"
)

func validateRollout(in *pb.CreateRolloutRequest) error {
	if in == nil {
		return invalid("缺少发布任务")
	}
	if id, err := uuid.Parse(in.Id); err != nil || id.String() != in.Id {
		return invalid("发布任务 ID 必须为规范格式的 UUID")
	}
	switch {
	case !digest.MatchString(in.FirmwareId):
		return invalid("固件 ID 必须为 SHA-256 摘要")
	case len(in.Devices) == 0 || len(in.Devices) > 500:
		return invalid("请选择 1–500 台设备")
	case in.BatchSize < 1 || in.BatchSize > 500:
		return invalid("每批设备数必须为 1–500")
	case in.FailureLimit < 1 || in.FailureLimit > in.BatchSize:
		return invalid("失败阈值必须在 1 和每批设备数之间")
	case in.BatchTimeoutMinutes < 1 || in.BatchTimeoutMinutes > 10080:
		return invalid("每批时限必须为 1–10080 分钟")
	}
	seen := map[string]bool{}
	for _, d := range in.Devices {
		if seen[d] || contracts.ValidateDeviceIdentity(in.Tenant, d) != nil {
			return invalid("设备重复或标识无效")
		}
		seen[d] = true
	}
	return nil
}

func (s *Service) CreateRollout(ctx context.Context, in *pb.CreateRolloutRequest) (*emptypb.Empty, error) {
	if err := validateRollout(in); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(raw)
	fingerprint := hex.EncodeToString(hash[:])
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO ota_rollouts(tenant,id,firmware,request_hash,status,failure_limit,timeout_minutes) VALUES($1,$2,$3,$4,'running',$5,$6) ON CONFLICT(tenant,id) DO NOTHING`, in.Tenant, in.Id, in.FirmwareId, fingerprint, in.FailureLimit, in.BatchTimeoutMinutes)
	if err != nil {
		return nil, dbError(err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if n == 0 {
		var existing string
		if err = tx.QueryRowContext(ctx, `SELECT request_hash FROM ota_rollouts WHERE tenant=$1 AND id=$2`, in.Tenant, in.Id).Scan(&existing); err != nil {
			return nil, err
		}
		if existing != fingerprint {
			return nil, conflict("任务 ID 已用于其他发布")
		}
		return &emptypb.Empty{}, nil
	}
	var release []byte
	if err = tx.QueryRowContext(ctx, `SELECT manifest FROM ota_firmware WHERE tenant=$1 AND id=$2`, in.Tenant, in.FirmwareId).Scan(&release); err != nil {
		return nil, dbError(err)
	}
	firmware := new(pb.Firmware)
	if err = json.Unmarshal(release, firmware); err != nil {
		return nil, err
	}
	trusted, _ := base64.StdEncoding.DecodeString(s.keys[in.Tenant][firmware.Product])
	if err = VerifyManifest(in.Tenant, firmware, trusted); err != nil {
		return nil, err
	}
	// Array order specifies the canary and later batches. Insert in device order
	// so concurrent campaigns acquire overlapping unique-index entries consistently.
	// Take device locks in a separate statement so eligibility sees any access
	// changes committed while waiting for those locks under READ COMMITTED.
	if _, err = tx.ExecContext(ctx, `SELECT device_id FROM devices WHERE tenant_id=$1 AND device_id=ANY($2) ORDER BY device_id FOR SHARE`, in.Tenant, in.Devices); err != nil {
		return nil, err
	}
	result, err = tx.ExecContext(ctx, otaModels+`INSERT INTO ota_targets(tenant,job,device,batch,status)
 SELECT $1,$3,d.device_id,1+((x.ordinal-1)/$6)::int,'queued' FROM unnest($5::text[]) WITH ORDINALITY x(device,ordinal)
 JOIN devices d ON d.tenant_id=$1 AND d.device_id=x.device
 `+boundOTAModel+`JOIN ota_inventory i ON (i.tenant,i.device)=(d.tenant_id,d.device_id)
 JOIN ota_firmware f ON f.tenant=$1 AND f.id=$4 AND (f.product,f.hardware,f.from_version)=(d.product_id,i.hardware,i.version)
 WHERE `+eligibleDevice+`
 ORDER BY d.device_id FOR SHARE OF d`, in.Tenant, s.builtinModels, in.Id, in.FirmwareId, in.Devices, in.BatchSize)
	if err != nil {
		return nil, dbError(err)
	}
	n, err = result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if n != int64(len(in.Devices)) {
		return nil, conflict("有设备不满足产品、硬件、源版本或接入条件")
	}
	if err = activate(ctx, tx, in.Tenant, in.Id, 1); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, tx.Commit()
}
func activate(ctx context.Context, tx *sql.Tx, tenant, job string, batch int) error {
	_, err := tx.ExecContext(ctx, `UPDATE ota_targets t
 SET status='ready', notify_after=statement_timestamp(),
     deadline=statement_timestamp()+make_interval(mins=>r.timeout_minutes)
 FROM ota_rollouts r WHERE (t.tenant,t.job)=(r.tenant,r.id)
 AND t.tenant=$1 AND t.job=$2 AND t.batch=$3 AND t.status='queued'`, tenant, job, batch)
	return err
}

func ActiveDeviceJob(ctx context.Context, tx *sql.Tx, tenant, device string) (string, error) {
	var job string
	err := tx.QueryRowContext(ctx, `SELECT job FROM ota_targets WHERE tenant=$1 AND device=$2 AND status IN ('queued','ready','downloading','installing')`, tenant, device).Scan(&job)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return job, err
}

// WithdrawDevice resolves the target while its device row is locked by the caller.
func WithdrawDevice(ctx context.Context, tx *sql.Tx, tenant, device string) error {
	var job string
	err := tx.QueryRowContext(ctx, `SELECT r.id FROM ota_rollouts r JOIN ota_targets t
 ON (r.tenant,r.id)=(t.tenant,t.job) WHERE t.tenant=$1 AND t.device=$2
 AND t.status IN ('queued','ready','downloading','installing') FOR UPDATE OF r`, tenant, device).Scan(&job)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE ota_targets SET
 status=CASE WHEN status='queued' THEN 'cancelled' ELSE 'failed' END,
 detail=CASE WHEN status IN ('downloading','installing') THEN '设备已失去升级资格，无法确认安装结果' ELSE '设备领取前已失去升级资格' END,
 notify_after=NULL WHERE tenant=$1 AND job=$2 AND device=$3 AND status IN ('queued','ready','downloading','installing')`, tenant, job, device)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n == 0 {
		return err
	}
	return advance(ctx, tx, tenant, job)
}

// All state transitions lock the rollout first, then its targets.
func advance(ctx context.Context, tx *sql.Tx, tenant, job string) error {
	var state string
	var batch, limit, ack int
	err := tx.QueryRowContext(ctx, `SELECT status,batch,failure_limit,acknowledged_failures FROM ota_rollouts WHERE tenant=$1 AND id=$2 FOR UPDATE`, tenant, job).Scan(&state, &batch, &limit, &ack)
	if err != nil {
		return err
	}
	// A paused rollout still accepts outcomes from devices already in flight.
	// Fence controls against the target snapshot returned by ReadRollout.
	if state == "paused" {
		_, err = tx.ExecContext(ctx, `UPDATE ota_rollouts SET revision=revision+1 WHERE tenant=$1 AND id=$2`, tenant, job)
		return err
	}
	if state != "running" {
		return nil
	}
	var failed, active, totalFailed int
	var next sql.NullInt32
	err = tx.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE batch=$3 AND status IN ('failed','expired')),count(*) FILTER(WHERE batch=$3 AND status IN ('ready','downloading','installing')),min(batch) FILTER(WHERE status='queued'),count(*) FILTER(WHERE status IN ('failed','expired','cancelled')) FROM ota_targets WHERE tenant=$1 AND job=$2`, tenant, job, batch).Scan(&failed, &active, &next, &totalFailed)
	if err != nil {
		return err
	}
	switch {
	case failed-ack >= limit:
		state = "paused"
	case active > 0:
		return nil
	case next.Valid:
		batch = int(next.Int32)
		ack = 0
		if err = activate(ctx, tx, tenant, job, batch); err != nil {
			return err
		}
	case totalFailed > 0:
		state = "completed_with_failures"
	default:
		state = "completed"
	}
	_, err = tx.ExecContext(ctx, `UPDATE ota_rollouts SET status=$3,batch=$4,acknowledged_failures=$5,revision=revision+1 WHERE tenant=$1 AND id=$2`, tenant, job, state, batch, ack)
	return err
}
func (s *Service) ControlRollout(ctx context.Context, in *pb.RolloutControl) (*emptypb.Empty, error) {
	k := in.GetKey()
	t, j := k.GetTenant(), k.GetId()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var state string
	var rev int32
	err = tx.QueryRowContext(ctx, `SELECT status,revision FROM ota_rollouts WHERE tenant=$1 AND id=$2 FOR UPDATE`, t, j).Scan(&state, &rev)
	if err != nil {
		return nil, dbError(err)
	}
	if rev != in.Revision {
		return nil, conflict("任务已变化，请刷新")
	}
	switch {
	case in.Action == "pause" && state == "running":
		state = "paused"
	case in.Action == "resume" && state == "paused":
		state = "running"
	case in.Action == "cancel" && (state == "running" || state == "paused"):
		state = "cancelled"
	default:
		return nil, conflict("当前状态不支持此操作")
	}
	if state == "cancelled" {
		_, err = closeTargets(ctx, tx, t, j, "ota_cancelled", `UPDATE ota_targets SET status='cancelled',notify_after=NULL WHERE tenant=$1 AND job=$2 AND status IN ('queued','ready')`)
		if err != nil {
			return nil, err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE ota_rollouts r SET status=$3,revision=revision+1,acknowledged_failures=CASE WHEN $3='running' THEN (SELECT count(*) FROM ota_targets WHERE tenant=$1 AND job=$2 AND batch=r.batch AND status IN ('failed','expired')) ELSE acknowledged_failures END WHERE tenant=$1 AND id=$2`, t, j, state)
	if err != nil {
		return nil, err
	}
	if state == "running" {
		if err = resumeNotifications(ctx, tx, t, j); err != nil {
			return nil, err
		}
		if err = advance(ctx, tx, t, j); err != nil {
			return nil, err
		}
	}
	return &emptypb.Empty{}, tx.Commit()
}

const rolloutQuery = `SELECT r.id,f.product,f.version,r.status,r.batch,r.revision,r.created_at,r.firmware FROM ota_rollouts r JOIN ota_firmware f ON (f.tenant,f.id)=(r.tenant,r.firmware) `

func summary(row interface{ Scan(...any) error }) (*pb.RolloutSummary, error) {
	v := new(pb.RolloutSummary)
	var at time.Time
	err := row.Scan(&v.Id, &v.Product, &v.Version, &v.Status, &v.Batch, &v.Revision, &at, &v.FirmwareId)
	v.CreatedAt = at.UTC().Format(time.RFC3339)
	return v, dbError(err)
}
func (s *Service) ListRollouts(ctx context.Context, in *pb.OTAListRequest) (*pb.RolloutList, error) {
	rows, err := s.db.QueryContext(ctx, rolloutQuery+`WHERE r.tenant=$1 AND ($2='' OR (r.created_at,r.id)<(SELECT created_at,id FROM ota_rollouts WHERE tenant=$1 AND id=$2)) ORDER BY r.created_at DESC,r.id DESC LIMIT 51`, in.Tenant, in.After)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := new(pb.RolloutList)
	for rows.Next() {
		if len(out.Items) == pageSize {
			out.Next = out.Items[pageSize-1].Id
			break
		}
		v, err := summary(rows)
		if err != nil {
			return nil, err
		}
		out.Items = append(out.Items, v)
	}
	return out, rows.Err()
}
func (s *Service) ReadRollout(ctx context.Context, k *pb.RolloutKey) (*pb.RolloutDetail, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	v, err := summary(tx.QueryRowContext(ctx, rolloutQuery+`WHERE r.tenant=$1 AND r.id=$2`, k.Tenant, k.Id))
	if err != nil {
		return nil, err
	}
	out := &pb.RolloutDetail{Rollout: v}
	rows, err := tx.QueryContext(ctx, `SELECT device,batch,status,detail FROM ota_targets WHERE tenant=$1 AND job=$2 ORDER BY batch,device`, k.Tenant, k.Id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		item := new(pb.OTATarget)
		if err = rows.Scan(&item.Device, &item.Batch, &item.Status, &item.Detail); err != nil {
			return nil, err
		}
		out.Targets = append(out.Targets, item)
	}
	return out, rows.Err()
}
