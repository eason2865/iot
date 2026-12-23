package postgres

import (
	"context"
	"database/sql"
	"encoding/json"

	"iot/internal/contracts"
	"iot/internal/telemetry"
)

// Both paths supply one input per device. Lock devices in the same order
// before updating individual metrics, whose most recent samples can differ.
// A device without a model has JSON null for its measurements.
const liveUpdates = `seen AS (
        INSERT INTO device_state (tenant_id, device_id, connected, last_seen_at, last_msg_id, updated_at)
        SELECT tenant,device,true,stamp,msg,statement_timestamp() FROM inputs ORDER BY tenant,device
        ON CONFLICT (tenant_id, device_id) DO UPDATE SET connected = true,
            last_seen_at = EXCLUDED.last_seen_at, last_msg_id = EXCLUDED.last_msg_id,
            updated_at = GREATEST(device_state.updated_at, EXCLUDED.updated_at)
        WHERE device_state.last_seen_at IS NULL OR device_state.last_seen_at < EXCLUDED.last_seen_at
        RETURNING 1
    ), latest AS (
        INSERT INTO device_metric_latest (tenant_id,device_id,metric,value,received_at,msg_id)
        SELECT tenant,device,key,value::double precision,stamp,msg
        FROM inputs CROSS JOIN LATERAL jsonb_each_text(NULLIF(points,'null'::jsonb))
        CROSS JOIN (SELECT count(*) FROM seen) barrier ORDER BY tenant,device,key
        ON CONFLICT (tenant_id,device_id,metric) DO UPDATE SET
            value=EXCLUDED.value,received_at=EXCLUDED.received_at,msg_id=EXCLUDED.msg_id
        WHERE (device_metric_latest.received_at,device_metric_latest.msg_id)<(EXCLUDED.received_at,EXCLUDED.msg_id)
    )`

// ApplyLiveSample follows alarm evaluation in single-sample admission.
func ApplyLiveSample(ctx context.Context, tx *sql.Tx, rec telemetry.Record) error {
	points, err := json.Marshal(rec.Measurements)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `WITH inputs AS MATERIALIZED (
        SELECT $1::timestamptz stamp, $2::text tenant, $3::text device, $4::text msg, $5::jsonb points
    ), `+liveUpdates+` SELECT 1`, rec.ReceivedAt, rec.TenantID, rec.DeviceID, rec.MsgID, points)
	return err
}

// InsertLiveBatch updates live state directly from the inserted rows. The caller
// holds identity locks and must roll back on any miss or validation error.
// Use the regular transaction for any active alarm rule, including offline.
func InsertLiveBatch(ctx context.Context, tx *sql.Tx, records []telemetry.Record, products []string) bool {
	type sample struct {
		telemetry.Record
		Product string
		Model   int
		Points  map[string]float64
	}
	input := make([]sample, len(records))
	for i, r := range records {
		input[i] = sample{r, products[i], r.ModelVersion, r.Measurements}
	}
	body, err := json.Marshal(input)
	if err != nil {
		return false
	}
	rows, err := tx.QueryContext(ctx, `WITH incoming AS MATERIALIZED (
 SELECT v,i,v->>'tenantId' tenant,v->>'deviceId' device,v->>'msgId' msg FROM jsonb_array_elements($1::jsonb) WITH ORDINALITY b(v,i)
 ), inputs AS (
 INSERT INTO telemetry_records(msg_id,tenant_id,device_id,ts,type,version,payload,received_at,activation_version,model_version,measurements)
 SELECT msg,tenant,device,(v->>'ts')::bigint,v->>'type',v->>'version',v->'payload',(v->>'receivedAt')::timestamptz,
 COALESCE((v->>'activationVersion')::bigint,0),(v->>'Model')::int,v->'Points'
 FROM incoming
 WHERE NOT EXISTS (SELECT 1 FROM telemetry_rejections WHERE (tenant_id,device_id,msg_id)=(tenant,device,msg))
 -- One PK probe per input. A cached hash anti-join can scan the entire
 -- growing receipt table per batch until the next autoanalyze.
 AND (SELECT 1 FROM telemetry_receipts WHERE (tenant_id,device_id,msg_id)=(tenant,device,msg)) IS NULL
 AND NOT EXISTS (SELECT 1 FROM fleet_rules WHERE tenant_id=tenant AND product_id=v->>'Product' AND model_version=(v->>'Model')::int AND disabled_at IS NULL)
 RETURNING id,tenant_id tenant,device_id device,payload,received_at stamp,msg_id msg,measurements points
 ), `+liveUpdates+`
 SELECT i,id,payload FROM inputs JOIN incoming USING(tenant,device,msg)`, body)
	if err != nil {
		return false
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var i int
		var id int64
		var payload []byte
		if rows.Scan(&i, &id, &payload) != nil || contracts.ValidateTelemetryPayload(payload) != nil {
			return false
		}
		records[i-1].ReceiptID, records[i-1].Payload = id, payload
		count++
	}
	return rows.Err() == nil && count == len(records)
}
