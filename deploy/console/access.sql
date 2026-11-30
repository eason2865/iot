-- Install as the owner in a dedicated console database.
CREATE TABLE IF NOT EXISTS console_accounts (
    username text PRIMARY KEY,
    key_hash text NOT NULL,
    access jsonb NOT NULL,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0)
);

CREATE TABLE IF NOT EXISTS console_audit (
    id bigserial PRIMARY KEY,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    actor text NOT NULL,
    action text NOT NULL,
    tenant text NOT NULL DEFAULT '',
    target text NOT NULL DEFAULT '',
    command_id text NOT NULL DEFAULT '',
    http_status integer,
    changes jsonb
);
CREATE INDEX IF NOT EXISTS console_audit_tenant_id ON console_audit(tenant,id DESC);
CREATE INDEX IF NOT EXISTS console_audit_actor_id ON console_audit(actor,id DESC);
