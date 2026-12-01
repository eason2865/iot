package platform

import (
	"context"
	"database/sql"
	"encoding/json"

	"iot/internal/energy"
)

// The inbox insert, latest measurements and alarm evaluation share one transaction.
// Sorting the source rows gives concurrent batches the same metric lock order.
func updateLatestMeasurements(ctx context.Context, tx *sql.Tx, rec TelemetryRecord, values map[string]float64) error {
	data, err := json.Marshal(values)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO device_metric_latest (tenant_id,device_id,metric,value,received_at,msg_id)
		SELECT $1,$2,key,value::double precision,$3,$4 FROM jsonb_each_text($5::jsonb) ORDER BY key
		ON CONFLICT (tenant_id,device_id,metric) DO UPDATE SET
			value=EXCLUDED.value,received_at=EXCLUDED.received_at,msg_id=EXCLUDED.msg_id
		WHERE (device_metric_latest.received_at,device_metric_latest.msg_id)<(EXCLUDED.received_at,EXCLUDED.msg_id)`,
		rec.TenantID, rec.DeviceID, rec.ReceivedAt, rec.MsgID, data)
	return err
}

type SiteMetric struct {
	Value        *float64 `json:"value"`
	FreshDevices int      `json:"freshDevices"`
	StaleDevices int      `json:"staleDevices"`
}

type EnergySite struct {
	SiteID    string                `json:"siteId"`
	ProductID string                `json:"productId"`
	Devices   int                   `json:"devices"`
	Metrics   map[string]SiteMetric `json:"metrics"`
}

func (s *PostgresStore) EnergySites(ctx context.Context, tenant string) ([]EnergySite, error) {
	// Only additive metrics qualify for a site sum. Storage and VPP meters
	// remain in separate groups to avoid double-counting an aggregate meter.
	totals := []string{"activePowerKw", "availableEnergyKwh", "availableUpKw", "availableDownKw"}
	rows, err := s.db.QueryContext(ctx, `WITH active AS (
			SELECT device_id,site_id,product_id FROM devices WHERE tenant_id=$1 AND site_id<>'' AND lifecycle='active'
				AND secret_hash<>'' AND product_id IN ($2,$3)
		), sites AS (
			SELECT site_id,product_id,count(*) AS devices FROM active GROUP BY site_id,product_id
			ORDER BY site_id,product_id LIMIT 100
		)
		SELECT s.site_id,s.product_id,s.devices,COALESCE(m.metric,''),
			sum(m.value) FILTER (WHERE m.received_at>=now()-interval '15 minutes'),
			count(m.value) FILTER (WHERE m.received_at>=now()-interval '15 minutes'),
			count(m.value) FILTER (WHERE m.received_at<now()-interval '15 minutes')
		FROM sites s JOIN active d USING(site_id,product_id)
		LEFT JOIN device_metric_latest m ON m.tenant_id=$1 AND m.device_id=d.device_id AND m.metric=ANY($4)
		GROUP BY s.site_id,s.product_id,s.devices,m.metric ORDER BY s.site_id,s.product_id`, tenant, energy.StorageProduct, energy.VPPProduct, totals)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	sites := []EnergySite{}
	for rows.Next() {
		var siteID, product, key string
		var devices int
		var coverage SiteMetric
		if err := rows.Scan(&siteID, &product, &devices, &key, &coverage.Value, &coverage.FreshDevices, &coverage.StaleDevices); err != nil {
			return nil, err
		}
		if len(sites) == 0 || sites[len(sites)-1].SiteID != siteID || sites[len(sites)-1].ProductID != product {
			metrics := map[string]SiteMetric{}
			for _, key := range totals {
				if _, ok := energy.FindMetric(product, key); ok {
					metrics[key] = SiteMetric{}
				}
			}
			sites = append(sites, EnergySite{SiteID: siteID, ProductID: product, Devices: devices, Metrics: metrics})
		}
		if key != "" {
			sites[len(sites)-1].Metrics[key] = coverage
		}
	}
	return sites, rows.Err()
}
