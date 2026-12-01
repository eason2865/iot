package platform

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"iot/internal/productmodel"
)

const maxPublishedModels = 100

type modelReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// A device binds to the published version at registration. Version zero
// represents an unmodeled device. A negative version requests the latest model.
func lookupProductModel(ctx context.Context, db modelReader, tenant, product string, version int) (productmodel.Model, error) {
	if version == 0 {
		return productmodel.Model{}, nil
	}
	if template, ok := productmodel.Template(product); ok && (version < 0 || version == template.Version) {
		return template, nil
	}
	var body []byte
	err := db.QueryRowContext(ctx, `SELECT definition FROM product_models
		WHERE tenant_id=$1 AND product_id=$2 AND ($3<0 OR version=$3)
		ORDER BY version DESC LIMIT 1`, tenant, product, version).Scan(&body)
	if errors.Is(err, sql.ErrNoRows) && version < 0 {
		return productmodel.Model{}, nil
	}
	if err != nil {
		return productmodel.Model{}, err
	}
	var model productmodel.Model
	err = json.Unmarshal(body, &model)
	return model, err
}

func (s *PostgresStore) ListProductModels(ctx context.Context, tenant string) ([]productmodel.Model, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT definition FROM product_models
		WHERE tenant_id=$1 ORDER BY product_id,version DESC`, tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	models := productmodel.Templates()
	for rows.Next() {
		var body []byte
		var model productmodel.Model
		if err := rows.Scan(&body); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(body, &model); err != nil {
			return nil, err
		}
		models = append(models, model)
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
