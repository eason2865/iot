CREATE TABLE IF NOT EXISTS tenants (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS product_models (
  tenant_id text NOT NULL REFERENCES tenants ON DELETE CASCADE,
  product_id text NOT NULL,
  version integer NOT NULL CHECK (version > 0),
  definition jsonb NOT NULL,
  PRIMARY KEY (tenant_id,product_id,version)
);

CREATE TABLE IF NOT EXISTS devices (
  tenant_id TEXT NOT NULL,
  device_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  access_revision bigint NOT NULL DEFAULT 0,
  model_version integer NOT NULL DEFAULT 0 CHECK (model_version >= 0),
  site_id text NOT NULL DEFAULT '',
  registry_revision BIGINT NOT NULL DEFAULT 1 CHECK (registry_revision > 0),
  lifecycle text NOT NULL DEFAULT 'active' CHECK (lifecycle IN ('active','disabled','retired')),
  reactivated_at TIMESTAMPTZ,
  activation_version BIGINT NOT NULL DEFAULT 0,
  site_bound_at TIMESTAMPTZ,
  secret_hash TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (tenant_id, device_id),
  CONSTRAINT fk_devices_tenant FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_devices_site ON devices(tenant_id,site_id,device_id);

-- MQTT devices need no fieldbus configuration. Only an explicitly bound device
-- can be polled by the Modbus adapter.
CREATE TABLE IF NOT EXISTS device_modbus_access (
  tenant_id text NOT NULL,
  device_id text NOT NULL,
  unit_id integer NOT NULL CHECK (unit_id BETWEEN 1 AND 247),
  registers jsonb NOT NULL CHECK (jsonb_typeof(registers)='array' AND jsonb_array_length(registers) BETWEEN 1 AND 64),
  PRIMARY KEY (tenant_id,device_id),
  FOREIGN KEY (tenant_id,device_id) REFERENCES devices ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS device_state (
  tenant_id TEXT NOT NULL,
  device_id TEXT NOT NULL,
  connected BOOLEAN NOT NULL DEFAULT FALSE,
  last_seen_at TIMESTAMPTZ,
  last_msg_id TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (tenant_id, device_id)
);

CREATE TABLE IF NOT EXISTS telemetry_records (
  id BIGSERIAL PRIMARY KEY,
  msg_id TEXT NOT NULL,
  tenant_id TEXT NOT NULL,
  device_id TEXT NOT NULL,
  ts BIGINT NOT NULL,
  type TEXT NOT NULL,
  version TEXT NOT NULL,
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  activation_version BIGINT NOT NULL DEFAULT 0,
  backfill BOOLEAN NOT NULL DEFAULT FALSE,
  compensation_until timestamptz,
  payload_bytes INTEGER GENERATED ALWAYS AS (octet_length(payload::text)) STORED,
  tdengine_written BOOLEAN NOT NULL DEFAULT FALSE,
  tdengine_dlq_sent BOOLEAN NOT NULL DEFAULT FALSE,
  tdengine_rejection TEXT CHECK (tdengine_rejection IS NULL OR (tdengine_rejection IN ('invalid_field','timestamp_range') AND NOT tdengine_written)),
  received_at TIMESTAMPTZ NOT NULL,
  UNIQUE (msg_id, tenant_id, device_id)
);

CREATE TABLE IF NOT EXISTS telemetry_rejections (
  tenant_id TEXT NOT NULL,
  device_id TEXT NOT NULL,
  msg_id TEXT NOT NULL,
  ts BIGINT NOT NULL,
  received_at TIMESTAMPTZ NOT NULL,
  payload JSONB NOT NULL,
  reason TEXT NOT NULL,
  PRIMARY KEY (tenant_id, device_id, msg_id)
);

CREATE TABLE IF NOT EXISTS commands (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  device_id TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('created','published','sent','acked','failed','timeout','expired')),
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  idempotency_key TEXT,
  result JSONB,
  next_dispatch_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  dispatch_lease_until TIMESTAMPTZ,
  dispatch_attempts INTEGER NOT NULL DEFAULT 0,
  trace_parent TEXT NOT NULL DEFAULT '',
  -- All Kafka notices up to this sequence belong to the last MQTT lease.
  delivery_dispatch INTEGER NOT NULL DEFAULT 0,
  notification_pending BOOLEAN NOT NULL DEFAULT FALSE,
  delivery_attempt INTEGER NOT NULL DEFAULT 0,
  delivery_lease_until TIMESTAMPTZ,
  delivery_revoked BOOLEAN NOT NULL DEFAULT FALSE,
  expires_at TIMESTAMPTZ NOT NULL DEFAULT (now() + interval '5 minutes'),
  deadline_at TIMESTAMPTZ CHECK (status <> 'sent' OR deadline_at IS NOT NULL),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS command_ack (
  id BIGSERIAL PRIMARY KEY,
  command_id TEXT NOT NULL UNIQUE REFERENCES commands(id) ON DELETE CASCADE,
  tenant_id TEXT NOT NULL,
  device_id TEXT NOT NULL,
  ack_status TEXT NOT NULL,
  ack_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS command_events (
  id BIGSERIAL PRIMARY KEY,
  command_id TEXT NOT NULL REFERENCES commands(id) ON DELETE CASCADE,
  event_type TEXT NOT NULL,
  detail JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_devices_tenant ON devices(tenant_id);
CREATE INDEX IF NOT EXISTS idx_commands_tenant_device ON commands(tenant_id, device_id);
CREATE INDEX IF NOT EXISTS idx_commands_expiry ON commands(expires_at) WHERE status IN ('created','published');
CREATE INDEX IF NOT EXISTS idx_commands_device_queue ON commands(tenant_id,device_id,created_at,id) WHERE status='created';
CREATE INDEX IF NOT EXISTS idx_commands_dispatch_order ON commands(created_at,id) WHERE status='created';
CREATE INDEX IF NOT EXISTS idx_commands_dispatch ON commands(status, next_dispatch_at);
CREATE INDEX IF NOT EXISTS idx_telemetry_tenant_device ON telemetry_records(tenant_id, device_id, received_at DESC);

CREATE INDEX IF NOT EXISTS idx_telemetry_unwritten ON telemetry_records(id) WHERE NOT tdengine_written AND tdengine_rejection IS NULL;
CREATE INDEX IF NOT EXISTS idx_telemetry_rejected ON telemetry_records(received_at) WHERE tdengine_rejection IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_commands_idempotency
  ON commands(tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_telemetry_event_page ON telemetry_records(tenant_id,device_id,ts DESC,msg_id DESC);
CREATE INDEX IF NOT EXISTS idx_commands_filter_page ON commands(tenant_id,created_at DESC,id DESC);

CREATE INDEX IF NOT EXISTS idx_telemetry_tenant_received ON telemetry_records(tenant_id, received_at);

-- MQTT acknowledgements can precede Kafka availability once the complete DLQ record is durable.
CREATE TABLE IF NOT EXISTS mqtt_dead_letter_outbox (
    id BIGSERIAL PRIMARY KEY,
    source_topic TEXT NOT NULL,
    stage TEXT NOT NULL,
    body BYTEA NOT NULL,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_mqtt_dead_letter_outbox_ready ON mqtt_dead_letter_outbox (available_at, id);
