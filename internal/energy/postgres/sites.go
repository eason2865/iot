package postgres

import (
	"context"
	"database/sql"

	"iot/internal/energy"
	"iot/internal/productmodel"
)

func ListSites(ctx context.Context, db *sql.DB, tenant, afterSite, afterProduct string) ([]energy.Site, error) {
	rows, err := db.QueryContext(ctx, `WITH active AS (
			SELECT device_id,site_id,product_id,GREATEST(site_bound_at,reactivated_at) AS valid_from FROM devices WHERE tenant_id=$1 AND site_id<>'' AND lifecycle='active'
				AND (site_id,product_id)>($5,$6) AND secret_hash<>'' AND product_id IN ($2,$3)
		), sites AS (
			SELECT site_id,product_id,count(*) AS devices FROM active GROUP BY site_id,product_id
			ORDER BY site_id,product_id LIMIT 101
		)
		SELECT s.site_id,s.product_id,s.devices,COALESCE(m.metric,''),
			sum(m.value) FILTER (WHERE m.received_at>=now()-interval '15 minutes'),
			count(m.value) FILTER (WHERE m.received_at>=now()-interval '15 minutes'),
			count(m.value) FILTER (WHERE m.received_at<now()-interval '15 minutes')
		FROM sites s JOIN active d USING(site_id,product_id)
		LEFT JOIN device_metric_latest m ON m.tenant_id=$1 AND m.device_id=d.device_id AND m.metric=ANY($4)
            AND (d.valid_from IS NULL OR m.received_at>=d.valid_from)
		GROUP BY s.site_id,s.product_id,s.devices,m.metric ORDER BY s.site_id,s.product_id`, tenant, productmodel.StorageProduct, productmodel.VPPProduct, energy.AdditiveMetrics(), afterSite, afterProduct)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	sites := []energy.Site{}
	for rows.Next() {
		var siteID, product, key string
		var devices int
		var coverage energy.SiteMetric
		if err := rows.Scan(&siteID, &product, &devices, &key, &coverage.Value, &coverage.FreshDevices, &coverage.StaleDevices); err != nil {
			return nil, err
		}
		if len(sites) == 0 || sites[len(sites)-1].SiteID != siteID || sites[len(sites)-1].ProductID != product {
			sites = append(sites, energy.Site{SiteID: siteID, ProductID: product, Devices: devices, Metrics: energy.EmptyMetrics(product)})
		}
		if key != "" {
			sites[len(sites)-1].Metrics[key] = coverage
		}
	}
	return sites, rows.Err()
}
