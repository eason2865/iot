package postgres

import (
	"context"
	"database/sql"

	"iot/internal/ota/domain"
)

const rolloutQuery = `SELECT r.id,f.product,f.version,r.status,r.batch,r.revision,r.created_at,r.firmware FROM ota_rollouts r JOIN ota_firmware f ON (f.tenant,f.id)=(r.tenant,r.firmware) `

func summary(row interface{ Scan(...any) error }) (*domain.Summary, error) {
	v := new(domain.Summary)

	err := row.Scan(&v.ID, &v.Product, &v.Version, &v.Status, &v.Batch, &v.Revision, &v.CreatedAt, &v.FirmwareID)

	return v, dbError(err)
}

func (s *Store) ListRollouts(ctx context.Context, tenant, after string) (*domain.Page[domain.Summary], error) {
	rows, err := s.db.QueryContext(ctx, rolloutQuery+`WHERE r.tenant=$1 AND ($2='' OR (r.created_at,r.id)<(SELECT created_at,id FROM ota_rollouts WHERE tenant=$1 AND id=$2)) ORDER BY r.created_at DESC,r.id DESC LIMIT 51`, tenant, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := new(domain.Page[domain.Summary])
	for rows.Next() {
		if len(out.Items) == pageSize {
			out.Next = out.Items[pageSize-1].ID
			break
		}
		v, err := summary(rows)
		if err != nil {
			return nil, err
		}
		out.Items = append(out.Items, *v)
	}
	return out, rows.Err()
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
