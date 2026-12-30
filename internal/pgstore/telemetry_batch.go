package pgstore

import (
	"context"
	"database/sql"
	"time"

	"iot/internal/contracts"
	"iot/internal/productmodel"
	"iot/internal/telemetry"
	telemetrypg "iot/internal/telemetry/postgres"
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
		s.metrics.ObserveStage(stage, started)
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
		return telemetry.BatchSnapshotFailure(result, err)
	}
	defer tx.Rollback()
	// Capture the activation before locking, exactly as in telemetrypg.Admit.
	rows, err := tx.QueryContext(ctx, `SELECT i,statement_timestamp(),d.activation_version
 FROM unnest($1::text[],$2::text[]) WITH ORDINALITY b(tenant,device,i)
 LEFT JOIN devices d ON (d.tenant_id,d.device_id)=(b.tenant,b.device)
 AND d.lifecycle='active' AND d.secret_hash<>''`, tenants, devices)
	if err != nil {
		return telemetry.BatchSnapshotFailure(result, err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var i int
		var at time.Time
		var version sql.NullInt64
		if err := rows.Scan(&i, &at, &version); err != nil {
			return telemetry.BatchSnapshotFailure(result, err)
		}
		if !version.Valid {
			result[i-1] = telemetry.Admission{Outcome: telemetry.Denied, Err: telemetry.ErrDeviceUnavailable}
			continue
		}
		r := &result[i-1].Record
		r.ReceivedAt, r.ActivationVersion = at, version.Int64
		count++
	}
	if err := rows.Err(); err != nil {
		return telemetry.BatchSnapshotFailure(result, err)
	}
	if count != len(records) {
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
	if measureBatch(ctx, tx, records, products) != nil || !telemetrypg.InsertLiveBatch(ctx, tx, records, products) {
		return result
	}
	// Separate commit acknowledgement (including WAL flush and network)
	// from validation, row locking and the batch SQL itself.
	started := time.Now()
	err = tx.Commit()
	s.metrics.ObserveStage("mqtt_batch_tx_commit", started)
	if err != nil {
		return result
	}
	for i, r := range records {
		result[i] = telemetry.Admission{Outcome: telemetry.Stored, Record: r}
	}
	return result
}

// Bindings are locked for this transaction. Reuse only the immutable model,
// never the measurements extracted from a particular device's payload.
func measureBatch(ctx context.Context, tx rowQuerier, records []telemetry.Record, products []string) error {
	type binding struct {
		tenant, product string
		version         int
	}
	models := make(map[binding]productmodel.Model)
	for i, r := range records {
		if r.ModelVersion == 0 {
			records[i].Measurements = nil
			continue
		}
		key := binding{r.TenantID, products[i], r.ModelVersion}
		model, ok := models[key]
		if !ok {
			var err error
			model, err = lookupProductModel(ctx, tx, key.tenant, key.product, key.version)
			if err != nil {
				return err
			}
			models[key] = model
		}
		values, err := model.Measurements(r.Payload)
		if err != nil {
			return err
		}
		records[i].Measurements = values
	}
	return nil
}
