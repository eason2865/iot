-- Install as the owner in a dedicated console database.
CREATE TABLE IF NOT EXISTS console_accounts (
    username text PRIMARY KEY,
    key_hash text NOT NULL,
    access jsonb NOT NULL,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0)
);

-- Role names are immutable. Recreating a deleted name must not reuse its revision.
CREATE SEQUENCE IF NOT EXISTS console_role_revision_seq;
CREATE TABLE IF NOT EXISTS console_roles (
    name text PRIMARY KEY,
    permissions jsonb NOT NULL CHECK (jsonb_typeof(permissions)='array' AND jsonb_array_length(permissions)>0),
    revision bigint NOT NULL DEFAULT nextval('console_role_revision_seq')
);

-- A console account can be linked to one verified identity. Profile fields
-- are for display only. Grants and account revisions stay in console_accounts.
CREATE TABLE IF NOT EXISTS console_oidc_identities (
    issuer text NOT NULL,
    subject text NOT NULL,
    username text NOT NULL UNIQUE REFERENCES console_accounts(username),
    display_name text NOT NULL,
    email text NOT NULL,
    last_login_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (issuer, subject)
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

-- Claim the exact Kafka position before issuing an external side effect.
CREATE TABLE IF NOT EXISTS console_dlq_replays (
    cluster_id text NOT NULL,
    topic text NOT NULL,
    partition_id integer NOT NULL,
    record_offset bigint NOT NULL,
    digest text NOT NULL,
    actor text NOT NULL,
    tenant text NOT NULL,
    event_id text NOT NULL,
    claimed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    completed_at timestamptz,
    PRIMARY KEY (cluster_id, topic, partition_id, record_offset)
);
