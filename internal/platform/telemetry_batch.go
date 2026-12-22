package platform

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"iot/internal/contracts"
	"iot/internal/telemetry"
)

// MQTTAdmission is scoped to one bridge. API and Kafka recovery already
// have their own clocks and continue to use individual admission.
func (s *PostgresStore) MQTTAdmission() telemetry.AdmitOne {
	return telemetry.GroupIngress(s.AdmitTelemetryContext, func(ctx context.Context, records []telemetry.Record) []telemetry.Admission {
		started := time.Now()
		result := s.admitBatch(ctx, records)
		stage := "mqtt_batch_fallback"
		if result[0].Outcome == telemetry.Stored {
			stage = "mqtt_batch_commit"
		}
		s.metrics.observeStage(stage, started)
		return result
	})
}

// Only independent devices can share a commit. On contention, duplicate IDs,
// rules, or validation failures, roll back before individual admission.
func (s *PostgresStore) admitBatch(ctx context.Context, records []telemetry.Record) []telemetry.Admission {
	result := make([]telemetry.Admission, len(records))
	tenants, devices, ids := make([]string, len(records)), make([]string, len(records)), make([]string, len(records))
	seen := make(map[[2]string]bool)
	for i, r := range records {
		result[i].Record = r
		tenants[i], devices[i], ids[i] = r.TenantID, r.DeviceID, r.MsgID
		seen[[2]string{r.TenantID, r.DeviceID}] = true
	}
	if len(seen) != len(records) {
		return result
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return result
	}
	defer tx.Rollback()
	// Capture the activation before locking, exactly as in telemetry.Admit.
	rows, err := tx.QueryContext(ctx, `SELECT i,statement_timestamp(),d.activation_version
 FROM unnest($1::text[],$2::text[]) WITH ORDINALITY b(tenant,device,i)
 LEFT JOIN devices d ON (d.tenant_id,d.device_id)=(b.tenant,b.device)
 AND d.lifecycle='active' AND d.secret_hash<>''`, tenants, devices)
	if err != nil {
		return result
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var i int
		var at time.Time
		var version sql.NullInt64
		if rows.Scan(&i, &at, &version) != nil {
			return result
		}
		if !version.Valid {
			result[i-1] = telemetry.Admission{Outcome: telemetry.Denied, Err: telemetry.ErrDeviceUnavailable}
			continue
		}
		r := &result[i-1].Record
		r.ReceivedAt, r.ActivationVersion = at, version.Int64
		count++
	}
	if rows.Err() != nil || count != len(records) {
		return result
	}

	// Never wait behind one device while holding locks for the entire group.
	rows, err = tx.QueryContext(ctx, `SELECT i,d.product_id,d.model_version,d.activation_version,
 pg_try_advisory_xact_lock(hashtextextended(jsonb_build_array(tenant,device,msg)::text,0))
 FROM unnest($1::text[],$2::text[],$3::text[]) WITH ORDINALITY b(tenant,device,msg,i)
 JOIN devices d ON (d.tenant_id,d.device_id)=(b.tenant,b.device)
 WHERE d.lifecycle='active' AND d.secret_hash<>'' ORDER BY tenant,device FOR SHARE OF d NOWAIT`, tenants, devices, ids)
	if err != nil {
		return result
	}
	defer rows.Close()
	products := make([]string, len(records))
	count = 0
	for rows.Next() {
		var i, version int
		var activation int64
		var product string
		var locked bool
		if rows.Scan(&i, &product, &version, &activation, &locked) != nil || !locked {
			return result
		}
		r := result[i-1].Record
		if !r.AppliesToLiveState(activation) || contracts.ValidateTelemetryTime(r.Ts, r.ReceivedAt) != nil || contracts.ValidateTelemetryPayload(r.Payload) != nil {
			return result
		}
		r.ModelVersion = version
		products[i-1], records[i-1] = product, r
		count++
	}
	if rows.Err() != nil || count != len(records) {
		return result
	}
	for i, r := range records {
		model, err := lookupProductModel(ctx, tx, r.TenantID, products[i], r.ModelVersion)
		if err != nil {
			return result
		}
		records[i].Measurements, err = model.Measurements(r.Payload)
		if err != nil {
			return result
		}
	}
	if !insertLiveBatch(ctx, tx, records, products) || telemetry.ApplyLiveSamples(ctx, tx, records...) != nil || tx.Commit() != nil {
		return result
	}
	for i, r := range records {
		result[i] = telemetry.Admission{Outcome: telemetry.Stored, Record: r}
	}
	return result
}

// A fresh statement after acquiring the identity locks sees prior commits.
// Use the regular transaction for any active alarm rule, including offline.
func insertLiveBatch(ctx context.Context, tx *sql.Tx, records []telemetry.Record, products []string) bool {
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
 ), inserted AS (
 INSERT INTO telemetry_records(msg_id,tenant_id,device_id,ts,type,version,payload,received_at,activation_version,model_version,measurements)
 SELECT msg,tenant,device,(v->>'ts')::bigint,v->>'type',v->>'version',v->'payload',(v->>'receivedAt')::timestamptz,
 COALESCE((v->>'activationVersion')::bigint,0),(v->>'Model')::int,v->'Points'
 FROM incoming
 WHERE NOT EXISTS (SELECT 1 FROM telemetry_rejections WHERE (tenant_id,device_id,msg_id)=(tenant,device,msg))
 AND NOT EXISTS (SELECT 1 FROM telemetry_receipts WHERE (tenant_id,device_id,msg_id)=(tenant,device,msg))
 AND NOT EXISTS (SELECT 1 FROM fleet_rules WHERE tenant_id=tenant AND product_id=v->>'Product' AND model_version=(v->>'Model')::int AND disabled_at IS NULL)
 RETURNING id,tenant_id,device_id,payload
 ) SELECT i,id,payload FROM inserted JOIN incoming ON (tenant_id,device_id)=(tenant,device)`, body)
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
