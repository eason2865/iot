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
) WITH (fillfactor=80);

-- Identity survives payload removal and is unique across receipt-time partitions.
CREATE TABLE IF NOT EXISTS telemetry_receipts (
  tenant_id text NOT NULL, device_id text NOT NULL, msg_id text NOT NULL,
  received_at timestamptz NOT NULL, archived_at timestamptz,
  PRIMARY KEY (tenant_id, device_id, msg_id)
);
CREATE INDEX IF NOT EXISTS receipt_clock ON telemetry_receipts(tenant_id,received_at);
CREATE INDEX IF NOT EXISTS receipt_expiry ON telemetry_receipts(received_at) WHERE archived_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS telemetry_minutes (
  tenant_id text NOT NULL, minute_at timestamptz NOT NULL,
  shard smallint NOT NULL, samples bigint NOT NULL,
  PRIMARY KEY (tenant_id, minute_at, shard)
) WITH (fillfactor=80);
CREATE INDEX IF NOT EXISTS telemetry_minutes_expiry ON telemetry_minutes(minute_at);
CREATE TABLE IF NOT EXISTS telemetry_archives (
  tenant_id text NOT NULL, object_key text NOT NULL, sha256 text NOT NULL,
  samples bigint NOT NULL, bytes bigint NOT NULL, first_at timestamptz NOT NULL,
  last_at timestamptz NOT NULL, verified_at timestamptz NOT NULL DEFAULT statement_timestamp(),
  PRIMARY KEY (tenant_id, object_key)
);
CREATE INDEX IF NOT EXISTS telemetry_archives_verified ON telemetry_archives(verified_at);
CREATE TABLE IF NOT EXISTS telemetry_archive_status (
  singleton boolean PRIMARY KEY CHECK (singleton),
  generation bigint NOT NULL DEFAULT 0, lease_until timestamptz,
  objects bigint NOT NULL DEFAULT 0, samples bigint NOT NULL DEFAULT 0, bytes bigint NOT NULL DEFAULT 0,
  verified_at timestamptz, last_batch_samples integer NOT NULL DEFAULT 0,
  last_batch_bytes bigint NOT NULL DEFAULT 0, last_batch_seconds double precision NOT NULL DEFAULT 0,
  net_due_day bigint NOT NULL DEFAULT 0,
  failed boolean NOT NULL,
  finished_at timestamptz, last_success_at timestamptz
);
-- Only unresolved tenants have a row. Successful verification clears it.
CREATE TABLE IF NOT EXISTS telemetry_archive_failures (
  tenant_id text PRIMARY KEY,
  attempts integer NOT NULL CHECK (attempts > 0),
  failed_at timestamptz NOT NULL,
  retry_at timestamptz NOT NULL
);
-- A catalog object can mix devices. Keep bounded, per-device coverage
-- independently of both object batches and the shorter deduplication window.
CREATE TABLE IF NOT EXISTS telemetry_archive_coverage (
  tenant_id text NOT NULL, device_id text NOT NULL,
  clock text NOT NULL CHECK (clock IN ('event','received')),
  utc_day date NOT NULL, first_at timestamptz NOT NULL, last_at timestamptz NOT NULL,
  PRIMARY KEY (tenant_id,device_id,clock,utc_day),
  CHECK (first_at <= last_at)
);
CREATE TABLE IF NOT EXISTS telemetry_records (
  id BIGSERIAL,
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
  model_version integer NOT NULL DEFAULT 0,
  measurements jsonb NOT NULL DEFAULT '{}',
  PRIMARY KEY (received_at,id)
) PARTITION BY RANGE (received_at);

-- Precreate monthly partitions; late, out-of-range receipts remain recoverable.
CREATE OR REPLACE FUNCTION prepare_telemetry_months() RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  m date;
BEGIN
  FOR m IN SELECT generate_series(date_trunc('month',now() AT TIME ZONE 'UTC') - interval '1 month',
             date_trunc('month',now() AT TIME ZONE 'UTC') + interval '3 months',interval '1 month')::date
  LOOP
    IF to_regclass('telemetry_records_'||to_char(m,'YYYYMM')) IS NOT NULL THEN
      CONTINUE;
    END IF;
    -- After a missed maintenance window, leave occupied ranges in the default
    -- partition. Never move or discard rows during startup.
    IF to_regclass('telemetry_records_overflow') IS NOT NULL THEN
      IF EXISTS (SELECT 1 FROM telemetry_records_overflow
                 WHERE received_at>=m::timestamp AT TIME ZONE 'UTC'
                 AND received_at<(m + interval '1 month') AT TIME ZONE 'UTC') THEN
        CONTINUE;
      END IF;
    END IF;
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I PARTITION OF telemetry_records FOR VALUES FROM (%L) TO (%L)',
        'telemetry_records_'||to_char(m,'YYYYMM'), m::timestamp AT TIME ZONE 'UTC', (m + interval '1 month') AT TIME ZONE 'UTC');
  END LOOP;
END $$;
SELECT prepare_telemetry_months();
CREATE TABLE IF NOT EXISTS telemetry_records_overflow PARTITION OF telemetry_records DEFAULT;

-- A backend runs one transaction at a time. Stripe by backend so one batch
-- touches only one counter per tenant/minute, even across many sample IDs.
CREATE OR REPLACE FUNCTION index_telemetry() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO telemetry_receipts(tenant_id,device_id,msg_id,received_at)
    SELECT tenant_id,device_id,msg_id,received_at FROM accepted;
  INSERT INTO telemetry_minutes(tenant_id,minute_at,shard,samples)
    SELECT tenant_id,date_trunc('minute',received_at,'UTC'),(pg_backend_pid()%128)::smallint,count(*)
    FROM accepted GROUP BY 1,2,3 ORDER BY 1,2,3
    ON CONFLICT (tenant_id,minute_at,shard) DO UPDATE SET samples=telemetry_minutes.samples+excluded.samples;
  RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER telemetry_accepted AFTER INSERT ON telemetry_records
 REFERENCING NEW TABLE AS accepted FOR EACH STATEMENT EXECUTE FUNCTION index_telemetry();
CREATE INDEX IF NOT EXISTS telemetry_ready_archive ON telemetry_records(received_at,id) WHERE tdengine_written AND tdengine_rejection IS NULL AND compensation_until IS NULL;

CREATE TABLE IF NOT EXISTS telemetry_rejections (
  tenant_id TEXT NOT NULL,
  device_id TEXT NOT NULL,
  msg_id TEXT NOT NULL,
  ts BIGINT NOT NULL,
  received_at TIMESTAMPTZ NOT NULL,
  payload JSONB,
  reason TEXT NOT NULL,
  PRIMARY KEY (tenant_id, device_id, msg_id)
);
CREATE INDEX IF NOT EXISTS rejection_expiry ON telemetry_rejections(received_at);
CREATE INDEX IF NOT EXISTS rejection_payload_expiry ON telemetry_rejections(received_at) WHERE payload IS NOT NULL;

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
-- Dispatch already walks the ordered created queue. Only sent commands
-- need ACK deadline scans. Keep terminal history out of both paths.
CREATE INDEX IF NOT EXISTS idx_commands_ack_deadline ON commands(deadline_at) WHERE status='sent';
-- Receipt lookups already have received_at from telemetry_receipts. Reuse
-- this index for them and avoid indexing msg_id again on every sink update.
CREATE INDEX IF NOT EXISTS idx_telemetry_tenant_device ON telemetry_records(tenant_id, device_id, received_at DESC);

CREATE INDEX IF NOT EXISTS idx_telemetry_pending_device ON telemetry_records(tenant_id,device_id,ts) WHERE NOT tdengine_written;
CREATE INDEX IF NOT EXISTS idx_telemetry_unwritten ON telemetry_records(id) WHERE NOT tdengine_written AND tdengine_rejection IS NULL;
CREATE INDEX IF NOT EXISTS idx_telemetry_rejected ON telemetry_records(received_at) WHERE tdengine_rejection IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_commands_idempotency
  ON commands(tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_telemetry_event_page ON telemetry_records(tenant_id,device_id,ts DESC,msg_id DESC);
CREATE INDEX IF NOT EXISTS idx_commands_filter_page ON commands(tenant_id,created_at DESC,id DESC);


-- MQTT acknowledgements can precede Kafka availability once the complete DLQ record is durable.
CREATE TABLE IF NOT EXISTS mqtt_dead_letter_outbox (
    id BIGSERIAL PRIMARY KEY,
    source_topic TEXT NOT NULL,
    stage TEXT NOT NULL,
    body BYTEA NOT NULL,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_mqtt_dead_letter_outbox_ready ON mqtt_dead_letter_outbox (available_at, id);
