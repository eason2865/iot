package pgstore

import (
	"context"
	"time"

	"iot/internal/command"
	commandpg "iot/internal/command/postgres"
	otapg "iot/internal/ota/postgres"
)

// Keep LIMIT visible to PostgreSQL even when it reuses a generic plan.
const dispatchWindowSQL = "32"

const dispatchReady = commandpg.DispatchCandidateSQL + ` AND ` + otapg.DispatchAllowedSQL
const earlierCommand = `SELECT FROM blockers prior
  WHERE (prior.tenant_id,prior.device_id)=(c.tenant_id,c.device_id)
    AND (prior.created_at,prior.id)<(c.created_at,c.id)`

// Look up predecessors individually for a small, globally ordered window.
// When that window is blocked or locked, find the remaining device heads
// in bulk. Skip this scan if the request is full or the queue ran out.
// Both paths lock the actual commands and recheck eligibility on the row.
const claimDispatchSQL = `WITH blockers AS NOT MATERIALIZED (
  SELECT tenant_id,device_id,created_at,id FROM commands c
  WHERE ` + commandpg.DispatchBlockerSQL + ` AND ` + otapg.DispatchAllowedSQL + `
), candidates AS MATERIALIZED (
  SELECT id,created_at FROM commands c WHERE ` + dispatchReady + `
  ORDER BY created_at,id LIMIT ` + dispatchWindowSQL + `
), fast AS MATERIALIZED (
  SELECT c.id FROM candidates q JOIN commands c ON c.id=q.id
  WHERE ` + commandpg.DispatchCandidateSQL + ` AND NOT EXISTS (` + earlierCommand + `)
  ORDER BY q.created_at,q.id LIMIT $1 FOR UPDATE OF c SKIP LOCKED
), remaining AS MATERIALIZED (
  SELECT id,created_at FROM commands c
  WHERE (c.created_at,c.id)>(SELECT created_at,id FROM candidates ORDER BY created_at DESC,id DESC LIMIT 1)
    AND ` + dispatchReady + ` AND NOT EXISTS (` + earlierCommand + `)
), rest AS (
  SELECT c.id FROM remaining q JOIN commands c ON c.id=q.id
  WHERE ` + commandpg.DispatchCandidateSQL + `
  ORDER BY q.created_at,q.id
  LIMIT CASE WHEN (SELECT count(*) FROM candidates) < ` + dispatchWindowSQL + `
             THEN 0 ELSE $1-(SELECT count(*) FROM fast) END
  FOR UPDATE OF c SKIP LOCKED
), claimed AS (
  SELECT id FROM fast UNION ALL SELECT id FROM rest
)
UPDATE commands c SET dispatch_attempts=c.dispatch_attempts+1,
  dispatch_lease_until=NOW()+$2::interval,updated_at=NOW()
FROM claimed WHERE c.id=claimed.id RETURNING ` + commandpg.DispatchColumns

func (s *PostgresStore) ClaimCommandsForDispatchContext(ctx context.Context, limit int, lease time.Duration) ([]command.Record, error) {
	if limit < 1 {
		return nil, nil
	}
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	started := time.Now()
	defer s.commandTiming("dispatch", "", started)
	rows, err := s.db.QueryContext(ctx, claimDispatchSQL, limit, lease.String(), command.MaxDispatchAttempts)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return commandpg.Dispatched(rows, started)
}
