package postgres

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"

	"iot/internal/ota/domain"
	"iot/internal/productmodel"
)

type Store struct {
	db            *sql.DB
	builtinModels modelVersions
}

type modelVersions map[string]int

func (v modelVersions) Value() (driver.Value, error) { return json.Marshal(v) }

func New(db *sql.DB) *Store {
	versions := make(map[string]int)
	for _, model := range productmodel.Templates() {
		if model.SupportsOTA {
			versions[model.ID] = model.Version
		}
	}
	return &Store{db: db, builtinModels: versions}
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

func dbError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ErrNotFound
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) && (pg.Code == "23505" || pg.Code == "23503") {
		return domain.Conflict("版本或设备任务冲突，请刷新")
	}
	return err
}
