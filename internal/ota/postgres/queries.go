package postgres

import (
	"context"
	"database/sql"

	"iot/internal/ota/domain"
)

const pageSize = 50

// Keep each query’s sort key as its cursor. Only the lookahead row
// distinguishes a full final page from a page with a successor.
func readPage[T any](rows *sql.Rows, scan func(*sql.Rows) (T, string, error)) (*domain.Page[T], error) {
	defer rows.Close()
	var cursor string
	out := new(domain.Page[T])
	for rows.Next() {
		if len(out.Items) == pageSize {
			out.Next = cursor
			break
		}
		item, id, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out.Items = append(out.Items, item)
		cursor = id
	}
	return out, rows.Err()
}

const rolloutQuery = `SELECT r.id,f.product,f.version,r.status,r.batch,r.revision,r.created_at,r.firmware FROM ota_rollouts r JOIN ota_firmware f ON (f.tenant,f.id)=(r.tenant,r.firmware) `

func summary(row interface{ Scan(...any) error }) (*domain.Summary, error) {
	v := new(domain.Summary)

	err := row.Scan(&v.ID, &v.Product, &v.Version, &v.Status, &v.Batch, &v.Revision, &v.CreatedAt, &v.FirmwareID)

	return v, dbError(err)
}

func (s *Store) ListRollouts(ctx context.Context, tenant, after string) (*domain.Page[domain.Summary], error) {
	rows, err := s.db.QueryContext(ctx, rolloutQuery+`WHERE r.tenant=$1 AND ($2='' OR (r.created_at,r.id)<(SELECT created_at,id FROM ota_rollouts WHERE tenant=$1 AND id=$2)) ORDER BY r.created_at DESC,r.id DESC LIMIT $3`, tenant, after, pageSize+1)
	if err != nil {
		return nil, err
	}
	return readPage(rows, func(r *sql.Rows) (domain.Summary, string, error) {
		v, err := summary(r)
		if err != nil {
			return domain.Summary{}, "", err
		}
		return *v, v.ID, nil
	})
}

func (s *Store) ReadRollout(ctx context.Context, tenant, job string) (*domain.Detail, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	v, err := summary(tx.QueryRowContext(ctx, rolloutQuery+`WHERE r.tenant=$1 AND r.id=$2`, tenant, job))
	if err != nil {
		return nil, err
	}
	out := &domain.Detail{Rollout: *v}
	rows, err := tx.QueryContext(ctx, `SELECT device,batch,status,detail FROM ota_targets WHERE tenant=$1 AND job=$2 ORDER BY batch,device`, tenant, job)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		item := new(domain.Target)
		if err = rows.Scan(&item.Device, &item.Batch, &item.Status, &item.Detail); err != nil {
			return nil, err
		}
		out.Targets = append(out.Targets, *item)
	}
	return out, rows.Err()
}
