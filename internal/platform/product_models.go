package platform

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"iot/internal/productmodel"
)

const maxPublishedModels = 100

func latestProductModel(ctx context.Context, db rowQuerier, tenant, product string) (productmodel.Model, error) {
	if template, ok := productmodel.Template(product); ok {
		return template, nil
	}
	model, err := readProductModel(db.QueryRowContext(ctx, `SELECT definition FROM product_models
		WHERE tenant_id=$1 AND product_id=$2 ORDER BY version DESC LIMIT 1`, tenant, product))
	if errors.Is(err, sql.ErrNoRows) {
		return productmodel.Model{}, nil
	}
	return model, err
}

// Version zero is the persisted binding for a device without a model.
func lookupProductModel(ctx context.Context, db rowQuerier, tenant, product string, version int) (productmodel.Model, error) {
	if version == 0 {
		return productmodel.Model{}, nil
	}
	if template, ok := productmodel.Template(product); ok && version == template.Version {
		return template, nil
	}
	return readProductModel(db.QueryRowContext(ctx, `SELECT definition FROM product_models
		WHERE tenant_id=$1 AND product_id=$2 AND version=$3`, tenant, product, version))
}

func readProductModel(row *sql.Row) (productmodel.Model, error) {
	var body []byte
	if err := row.Scan(&body); err != nil {
		return productmodel.Model{}, err
	}
	var model productmodel.Model
	err := json.Unmarshal(body, &model)
	return model, err
}

type ModelSummary struct {
	SupportsOTA  bool              `json:"supportsOta"`
	ID           string            `json:"id"`
	Label        string            `json:"label"`
	Version      int               `json:"version"`
	MetricLabels map[string]string `json:"metricLabels"`
}

func (s *PostgresStore) ProductModel(ctx context.Context, tenant, product string, version int) (productmodel.Model, error) {
	model, err := lookupProductModel(ctx, s.db, tenant, product, version)
	if errors.Is(err, sql.ErrNoRows) {
		return model, ErrNotFound
	}
	return model, err
}

func (s *PostgresStore) ListProductModels(ctx context.Context, tenant, product, afterProduct string, afterVersion int) ([]ModelSummary, error) {
	// Include built-ins in the same order and cursor space as tenant versions.
	templates, err := json.Marshal(productmodel.Templates())
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `WITH catalog(product_id,version,definition) AS (
   SELECT product_id,version,definition FROM product_models WHERE tenant_id=$1
   UNION ALL
   SELECT item->>'id',(item->>'version')::int,item FROM jsonb_array_elements($4::jsonb) item
 ), page AS (
   SELECT * FROM catalog WHERE ($5 = '' OR product_id=$5) AND (product_id>$2 OR (product_id=$2 AND version<$3))
   ORDER BY product_id,version DESC LIMIT 51
 )
 SELECT product_id,version,definition->>'label',definition @> '{"supportsOta":true}',
   (SELECT jsonb_object_agg(metric->>'key',metric->>'label') FROM jsonb_array_elements(definition->'metrics') metric)
 FROM page ORDER BY product_id,version DESC`, tenant, afterProduct, afterVersion, templates, product)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var models []ModelSummary
	for rows.Next() {
		var m ModelSummary
		var labels []byte
		if err := rows.Scan(&m.ID, &m.Version, &m.Label, &m.SupportsOTA, &labels); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(labels, &m.MetricLabels); err != nil {
			return nil, err
		}
		models = append(models, m)
	}
	return models, rows.Err()
}

func (s *PostgresStore) PublishProductModel(ctx context.Context, tenant string, model productmodel.Model) error {
	if err := model.Validate(); err != nil {
		return err
	}
	if _, reserved := productmodel.Template(model.ID); reserved {
		return ErrConfigConflict
	}
	body, err := json.Marshal(model)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Serialize catalog publication per tenant so concurrent requests share
	// both the version sequence and the catalog size limit.
	var id string
	err = tx.QueryRowContext(ctx, `SELECT id FROM tenants WHERE id=$1 FOR NO KEY UPDATE`, tenant).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	var count, current int
	err = tx.QueryRowContext(ctx, `SELECT count(*),COALESCE(max(version) FILTER (WHERE product_id=$2),0)
		FROM product_models WHERE tenant_id=$1`, tenant, model.ID).Scan(&count, &current)
	if err != nil {
		return err
	}
	// A lost response can be retried even after a later release or at quota.
	// Compare the normalized immutable definition under the catalog lock.
	if model.Version <= current {
		var matches bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM product_models
			WHERE tenant_id=$1 AND product_id=$2 AND version=$3 AND definition=$4::jsonb)`,
			tenant, model.ID, model.Version, body).Scan(&matches); err != nil {
			return err
		}
		if matches {
			return nil
		}
		return ErrConfigConflict
	}
	if model.Version != current+1 || count >= maxPublishedModels {
		return ErrConfigConflict
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO product_models(tenant_id,product_id,version,definition)
		VALUES($1,$2,$3,$4)`, tenant, model.ID, model.Version, body)
	if err != nil {
		return err
	}
	return tx.Commit()
}
