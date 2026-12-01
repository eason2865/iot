package platform

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"iot/internal/contracts"
)

const StorageProduct = "energy-storage"
const VPPProduct = "virtual-power-plant"

type EnergyMetric struct {
	Key   string  `json:"key"`
	Label string  `json:"label"`
	Unit  string  `json:"unit"`
	Min   float64 `json:"min"`
	Max   float64 `json:"max"`
}

type EnergyModel struct {
	ID      string         `json:"id"`
	Label   string         `json:"label"`
	Version int            `json:"version"`
	Metrics []EnergyMetric `json:"metrics"`
}

func EnergyModels() []EnergyModel {
	return []EnergyModel{
		{StorageProduct, "储能系统", 1, []EnergyMetric{
			{"soc", "荷电状态", "%", 0, 100}, {"soh", "健康状态", "%", 0, 100},
			{"activePowerKw", "有功功率", "kW", -1e7, 1e7},
			{"batteryTemperatureC", "电池温度", "°C", -60, 180},
			{"availableEnergyKwh", "可用能量", "kWh", 0, 1e8},
		}},
		{VPPProduct, "虚拟电厂聚合资源", 1, []EnergyMetric{
			{"activePowerKw", "有功功率", "kW", -1e7, 1e7},
			{"availableUpKw", "可上调容量", "kW", 0, 1e7},
			{"availableDownKw", "可下调容量", "kW", 0, 1e7},
			{"baselinePowerKw", "基线功率", "kW", -1e7, 1e7},
		}},
	}
}

func energyModel(id string) (EnergyModel, bool) {
	for _, model := range EnergyModels() {
		if model.ID == id {
			return model, true
		}
	}
	return EnergyModel{}, false
}

func energyMetric(product, key string) (EnergyMetric, bool) {
	model, _ := energyModel(product)
	for _, metric := range model.Metrics {
		if metric.Key == key {
			return metric, true
		}
	}
	return EnergyMetric{}, false
}

var ErrEnergyInput = errors.New("invalid energy input")
var ErrEnergyVersion = errors.New("configuration version conflict")

func energyMeasurements(product string, payload json.RawMessage) (map[string]float64, error) {
	model, ok := energyModel(product)
	if !ok {
		return nil, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		return nil, ErrEnergyInput
	}
	values := make(map[string]float64, len(model.Metrics))
	for _, metric := range model.Metrics {
		raw, exists := fields[metric.Key]
		if !exists {
			continue
		}
		var value *float64
		if err := json.Unmarshal(raw, &value); err != nil || value == nil || *value < metric.Min || *value > metric.Max {
			return nil, fmt.Errorf("%w: %s", ErrEnergyInput, metric.Key)
		}
		values[metric.Key] = *value
	}
	return values, nil
}

type EnergyDevice struct {
	DeviceID  string     `json:"deviceId"`
	ProductID string     `json:"productId"`
	SiteID    string     `json:"siteId"`
	Lifecycle string     `json:"lifecycle"`
	Revoked   bool       `json:"revoked"`
	LastSeen  *time.Time `json:"lastSeenAt,omitempty"`
}

type EnergyRegistration struct {
	DeviceID  string `json:"deviceId"`
	ProductID string `json:"productId"`
	SiteID    string `json:"siteId"`
	Secret    string `json:"secret"`
}

func validEnergyID(id string) bool {
	return contracts.IsValidTopicPart(id) && id != "." && id != ".."
}

func (s *PostgresStore) ImportEnergyDevices(ctx context.Context, tenant string, devices []EnergyRegistration) error {
	if len(devices) == 0 || len(devices) > 20 {
		return ErrEnergyInput
	}
	hashes := make([]string, len(devices))
	seen := make(map[string]bool, len(devices))
	for i, device := range devices {
		if !validEnergyID(device.DeviceID) || !validEnergyID(device.SiteID) || seen[device.DeviceID] {
			return ErrEnergyInput
		}
		if _, ok := energyModel(device.ProductID); !ok || len(device.Secret) < 16 {
			return ErrEnergyInput
		}
		hash, err := HashDeviceSecret(device.Secret)
		if err != nil {
			return ErrEnergyInput
		}
		seen[device.DeviceID], hashes[i] = true, hash
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for i, device := range devices {
		_, err := tx.ExecContext(ctx, `INSERT INTO devices (tenant_id, device_id, product_id, secret_hash, site_id) VALUES ($1,$2,$3,$4,$5)`,
			tenant, device.DeviceID, device.ProductID, hashes[i], device.SiteID)
		if err != nil {
			return translateSQLError(err, "device")
		}
	}
	return tx.Commit()
}

func (s *PostgresStore) EnergyDevices(ctx context.Context, tenant, site, product, after string) ([]EnergyDevice, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT d.device_id,d.product_id,d.site_id,d.lifecycle,d.secret_hash='',st.last_seen_at
		FROM devices d LEFT JOIN device_state st USING (tenant_id,device_id)
		WHERE d.tenant_id=$1 AND ($2='' OR d.site_id=$2) AND ($3='' OR d.product_id=$3) AND d.device_id>$4
		ORDER BY d.device_id LIMIT 101`, tenant, site, product, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []EnergyDevice{}
	for rows.Next() {
		var d EnergyDevice
		if err := rows.Scan(&d.DeviceID, &d.ProductID, &d.SiteID, &d.Lifecycle, &d.Revoked, &d.LastSeen); err != nil {
			return nil, err
		}
		result = append(result, d)
	}
	return result, rows.Err()
}

type EnergyDeviceUpdate struct {
	SiteID    *string `json:"siteId,omitempty"`
	Lifecycle string  `json:"lifecycle,omitempty"`
	Secret    string  `json:"secret,omitempty"`
	Revoke    bool    `json:"revoke,omitempty"`
}

func (s *PostgresStore) UpdateEnergyDevice(ctx context.Context, tenant, device string, update EnergyDeviceUpdate) error {
	if update.SiteID != nil && *update.SiteID != "" && !validEnergyID(*update.SiteID) ||
		update.Lifecycle != "" && update.Lifecycle != "active" && update.Lifecycle != "disabled" && update.Lifecycle != "retired" ||
		update.Revoke && update.Secret != "" {
		return ErrEnergyInput
	}
	var nextHash *string
	if update.Secret != "" {
		hash, err := HashDeviceSecret(update.Secret)
		if err != nil || len(update.Secret) < 16 {
			return ErrEnergyInput
		}
		nextHash = &hash
	}
	if update.Revoke || update.Lifecycle == "retired" {
		empty := ""
		nextHash = &empty
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE devices SET site_id=COALESCE($3,site_id),lifecycle=COALESCE(NULLIF($4,''),lifecycle),
		secret_hash=COALESCE($5,secret_hash),updated_at=now()
		WHERE tenant_id=$1 AND device_id=$2 AND lifecycle<>'retired'`, tenant, device, update.SiteID, update.Lifecycle, nextHash)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	if nextHash != nil || (update.Lifecycle != "" && update.Lifecycle != "active") {
		_, err = tx.ExecContext(ctx, `UPDATE device_state SET connected=false,last_seen_at=NULL,updated_at=now() WHERE tenant_id=$1 AND device_id=$2`, tenant, device)
		if err != nil {
			return err
		}
	}
	if update.Revoke || update.Lifecycle == "disabled" || update.Lifecycle == "retired" {
		_, err = tx.ExecContext(ctx, `WITH canceled AS (
			UPDATE commands SET status='failed',updated_at=now() WHERE tenant_id=$1 AND device_id=$2
			AND status IN ('created','published') RETURNING id)
			INSERT INTO command_events(command_id,event_type,detail)
			SELECT id,'failed','{"reason":"device_access_disabled"}'::jsonb FROM canceled`, tenant, device)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ShadowSettings is limited to device observability settings.
type ShadowSettings struct {
	ReportIntervalSeconds int `json:"reportIntervalSeconds"`
}

func (s ShadowSettings) valid() bool {
	return s.ReportIntervalSeconds >= 1 && s.ReportIntervalSeconds <= 3600
}

type EnergyShadow struct {
	Version         int64           `json:"version"`
	Desired         json.RawMessage `json:"desired"`
	ReportedVersion int64           `json:"reportedVersion"`
	Reported        json.RawMessage `json:"reported"`
	InSync          bool            `json:"inSync"`
}

func (s *PostgresStore) EnergyShadow(ctx context.Context, tenant, device string) (EnergyShadow, error) {
	var value EnergyShadow
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(sh.version,0),COALESCE(sh.desired,'{}'),COALESCE(sh.reported_version,0),
		COALESCE(sh.reported,'{}'),COALESCE(sh.version>0 AND sh.version=sh.reported_version AND sh.desired=sh.reported,false)
		FROM devices d LEFT JOIN device_shadows sh USING (tenant_id,device_id) WHERE d.tenant_id=$1 AND d.device_id=$2`, tenant, device).
		Scan(&value.Version, &value.Desired, &value.ReportedVersion, &value.Reported, &value.InSync)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	}
	return value, err
}

func (s *PostgresStore) SaveEnergyShadow(ctx context.Context, tenant, device string, version int64, settings ShadowSettings, reported bool) error {
	if version < 0 || !settings.valid() || (reported && version == 0) {
		return ErrEnergyInput
	}
	body, _ := json.Marshal(settings)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := requireDevice(ctx, tx, tenant, device); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO device_shadows(tenant_id,device_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, tenant, device); err != nil {
		return err
	}
	query := `UPDATE device_shadows SET desired=$4,version=version+CASE WHEN desired=$4 THEN 0 ELSE 1 END
		WHERE tenant_id=$1 AND device_id=$2 AND version=$3`
	if reported {
		query = `UPDATE device_shadows SET reported_version=$3,reported=$4 WHERE tenant_id=$1 AND device_id=$2 AND version=$3`
	}
	res, err := tx.ExecContext(ctx, query, tenant, device, version, body)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrEnergyVersion
	}
	return tx.Commit()
}

func validEnergyThreshold(value float64, metric EnergyMetric) bool {
	return !math.IsNaN(value) && value >= metric.Min && value <= metric.Max
}

func ValidEnergyFilter(filter string) bool {
	return filter == "" || strings.TrimSpace(filter) == filter && validEnergyID(filter)
}
