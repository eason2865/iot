package platform

import (
	"context"
	"fmt"
	"time"
)

type EnergyPoint struct {
	At    time.Time `json:"at"`
	Value float64   `json:"value"`
	Count int       `json:"samples"`
}

func (s *PostgresStore) EnergyHistory(ctx context.Context, tenant, device, metric string, from, to time.Time, received bool) ([]EnergyPoint, EnergyMetric, error) {
	record, err := s.GetDeviceContext(ctx, tenant, device)
	if err != nil {
		return nil, EnergyMetric{}, err
	}
	field, ok := energyMetric(record.ProductID, metric)
	if !ok || !from.Before(to) || to.Sub(from) > 31*24*time.Hour {
		return nil, EnergyMetric{}, ErrEnergyInput
	}
	bucket := max(int64(time.Minute/time.Millisecond), to.Sub(from).Milliseconds()/240+1)
	clock, filter := "t.ts", "t.ts >= $4 AND t.ts < $5"
	if received {
		clock = "(EXTRACT(EPOCH FROM t.received_at)*1000)::bigint"
		filter = "t.received_at >= to_timestamp($4/1000.0) AND t.received_at < to_timestamp($5/1000.0)"
	}
	rows, err := s.db.QueryContext(ctx, `SELECT (`+clock+`-$4::bigint)/$6::bigint,AVG((t.payload->>$3)::numeric),count(*)
		FROM telemetry_records t WHERE tenant_id=$1 AND device_id=$2 AND `+filter+` AND jsonb_typeof(payload->$3::text)='number'
		GROUP BY 1 ORDER BY 1`, tenant, device, metric, from.UnixMilli(), to.UnixMilli(), bucket)
	if err != nil {
		return nil, field, err
	}
	defer rows.Close()
	points := []EnergyPoint{}
	for rows.Next() {
		var point EnergyPoint
		var index int64
		if err := rows.Scan(&index, &point.Value, &point.Count); err != nil {
			return nil, field, err
		}
		point.At = time.UnixMilli(from.UnixMilli() + index*bucket).UTC()
		points = append(points, point)
	}
	return points, field, rows.Err()
}

type EnergySite struct {
	SiteID             string   `json:"siteId"`
	ProductID          string   `json:"productId"`
	Devices            int      `json:"devices"`
	FreshSamples       int      `json:"freshSamples"`
	ActivePowerKw      *float64 `json:"activePowerKw"`
	AvailableEnergyKwh *float64 `json:"availableEnergyKwh"`
	AvailableUpKw      *float64 `json:"availableUpKw"`
	AvailableDownKw    *float64 `json:"availableDownKw"`
}

// Sum separate product groups to avoid double-counting the aggregate VPP meter
// and an individual storage system.
func (s *PostgresStore) EnergySites(ctx context.Context, tenant string) ([]EnergySite, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT d.site_id,d.product_id,count(*),count(t.payload),
		sum(CASE WHEN jsonb_typeof(t.payload->'activePowerKw')='number' THEN (t.payload->>'activePowerKw')::numeric END),
		sum(CASE WHEN jsonb_typeof(t.payload->'availableEnergyKwh')='number' THEN (t.payload->>'availableEnergyKwh')::numeric END),
		sum(CASE WHEN jsonb_typeof(t.payload->'availableUpKw')='number' THEN (t.payload->>'availableUpKw')::numeric END),
		sum(CASE WHEN jsonb_typeof(t.payload->'availableDownKw')='number' THEN (t.payload->>'availableDownKw')::numeric END)
		FROM devices d LEFT JOIN LATERAL (
			SELECT payload FROM telemetry_records
			WHERE tenant_id=d.tenant_id AND device_id=d.device_id AND received_at>=now()-interval '15 minutes'
			ORDER BY received_at DESC,id DESC LIMIT 1) t ON true
		WHERE d.tenant_id=$1 AND d.site_id<>'' AND d.lifecycle='active' AND d.secret_hash<>'' AND product_id IN ($2,$3)
		GROUP BY d.site_id,d.product_id ORDER BY d.site_id,d.product_id LIMIT 100`, tenant, StorageProduct, VPPProduct)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	sites := []EnergySite{}
	for rows.Next() {
		var site EnergySite
		if err := rows.Scan(&site.SiteID, &site.ProductID, &site.Devices, &site.FreshSamples, &site.ActivePowerKw, &site.AvailableEnergyKwh, &site.AvailableUpKw, &site.AvailableDownKw); err != nil {
			return nil, fmt.Errorf("read energy site: %w", err)
		}
		sites = append(sites, site)
	}
	return sites, rows.Err()
}
