-- IoT PostgreSQL schema. Run once in an empty database as its owner.
-- Keep business, console and alert queue runtime grants separate.
BEGIN;

-- Tenants, devices, telemetry and commands
CREATE TABLE tenants (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE product_models (
  tenant_id text NOT NULL REFERENCES tenants ON DELETE CASCADE,
  product_id text NOT NULL,
  version integer NOT NULL CHECK (version > 0),
  definition jsonb NOT NULL,
  PRIMARY KEY (tenant_id,product_id,version)
);

CREATE TABLE devices (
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

CREATE INDEX idx_devices_site ON devices(tenant_id,site_id,device_id);

-- MQTT devices need no fieldbus configuration. Only an explicitly bound device
-- can be polled by the Modbus adapter.
CREATE TABLE device_modbus_access (
  tenant_id text NOT NULL,
  device_id text NOT NULL,
  unit_id integer NOT NULL CHECK (unit_id BETWEEN 1 AND 247),
  registers jsonb NOT NULL CHECK (jsonb_typeof(registers)='array' AND jsonb_array_length(registers) BETWEEN 1 AND 64),
  PRIMARY KEY (tenant_id,device_id),
  FOREIGN KEY (tenant_id,device_id) REFERENCES devices ON DELETE CASCADE
);

CREATE TABLE device_state (
  tenant_id TEXT NOT NULL,
  device_id TEXT NOT NULL,
  connected BOOLEAN NOT NULL DEFAULT FALSE,
  last_seen_at TIMESTAMPTZ,
  last_msg_id TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (tenant_id, device_id)
) WITH (fillfactor=80);

-- Identity survives payload removal and is unique across receipt-time partitions.
CREATE TABLE telemetry_receipts (
  tenant_id text NOT NULL, device_id text NOT NULL, msg_id text NOT NULL,
  received_at timestamptz NOT NULL, archived_at timestamptz,
  PRIMARY KEY (tenant_id, device_id, msg_id)
);
CREATE INDEX receipt_clock ON telemetry_receipts(tenant_id,received_at);
CREATE INDEX receipt_expiry ON telemetry_receipts(received_at) WHERE archived_at IS NOT NULL;
CREATE TABLE telemetry_minutes (
  tenant_id text NOT NULL, minute_at timestamptz NOT NULL,
  shard smallint NOT NULL, samples bigint NOT NULL,
  PRIMARY KEY (tenant_id, minute_at, shard)
) WITH (fillfactor=80);
CREATE INDEX telemetry_minutes_expiry ON telemetry_minutes(minute_at);
CREATE TABLE telemetry_archives (
  tenant_id text NOT NULL, object_key text NOT NULL, sha256 text NOT NULL,
  samples bigint NOT NULL, bytes bigint NOT NULL, first_at timestamptz NOT NULL,
  last_at timestamptz NOT NULL, verified_at timestamptz NOT NULL DEFAULT statement_timestamp(),
  PRIMARY KEY (tenant_id, object_key)
);
CREATE INDEX telemetry_archives_verified ON telemetry_archives(verified_at);
CREATE TABLE telemetry_archive_status (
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
CREATE TABLE telemetry_archive_failures (
  tenant_id text PRIMARY KEY,
  attempts integer NOT NULL CHECK (attempts > 0),
  failed_at timestamptz NOT NULL,
  retry_at timestamptz NOT NULL
);
-- A catalog object can mix devices. Keep bounded, per-device coverage
-- independently of both object batches and the shorter deduplication window.
CREATE TABLE telemetry_archive_coverage (
  tenant_id text NOT NULL, device_id text NOT NULL,
  clock text NOT NULL CHECK (clock IN ('event','received')),
  utc_day date NOT NULL, first_at timestamptz NOT NULL, last_at timestamptz NOT NULL,
  PRIMARY KEY (tenant_id,device_id,clock,utc_day),
  CHECK (first_at <= last_at)
);
CREATE TABLE telemetry_records (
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
CREATE FUNCTION prepare_telemetry_months() RETURNS void LANGUAGE plpgsql
SET lock_timeout = '5s' AS $$
DECLARE
  m date;
BEGIN
  PERFORM pg_advisory_xact_lock(hashtext(current_database()), hashtext(current_schema() || ':iot-schema'));
  FOR m IN SELECT generate_series(date_trunc('month',now() AT TIME ZONE 'UTC') - interval '1 month',
             date_trunc('month',now() AT TIME ZONE 'UTC') + interval '3 months',interval '1 month')::date
  LOOP
    IF to_regclass('telemetry_records_'||to_char(m,'YYYYMM')) IS NOT NULL THEN
      CONTINUE;
    END IF;
    -- After a missed maintenance window, leave occupied ranges in the default
    -- partition. Never move or discard rows during partition maintenance.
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
CREATE TABLE telemetry_records_overflow PARTITION OF telemetry_records DEFAULT;

-- A backend runs one transaction at a time. Stripe by backend so one batch
-- touches only one counter per tenant/minute, even across many sample IDs.
CREATE FUNCTION index_telemetry() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO telemetry_receipts(tenant_id,device_id,msg_id,received_at)
    SELECT tenant_id,device_id,msg_id,received_at FROM accepted;
  INSERT INTO telemetry_minutes(tenant_id,minute_at,shard,samples)
    SELECT tenant_id,date_trunc('minute',received_at,'UTC'),(pg_backend_pid()%128)::smallint,count(*)
    FROM accepted GROUP BY 1,2,3 ORDER BY 1,2,3
    ON CONFLICT (tenant_id,minute_at,shard) DO UPDATE SET samples=telemetry_minutes.samples+excluded.samples;
  RETURN NULL;
END $$;
CREATE TRIGGER telemetry_accepted AFTER INSERT ON telemetry_records
 REFERENCING NEW TABLE AS accepted FOR EACH STATEMENT EXECUTE FUNCTION index_telemetry();
CREATE INDEX telemetry_ready_archive ON telemetry_records(received_at,id) WHERE tdengine_written AND tdengine_rejection IS NULL AND compensation_until IS NULL;

CREATE TABLE telemetry_rejections (
  tenant_id TEXT NOT NULL,
  device_id TEXT NOT NULL,
  msg_id TEXT NOT NULL,
  ts BIGINT NOT NULL,
  received_at TIMESTAMPTZ NOT NULL,
  payload JSONB,
  reason TEXT NOT NULL,
  PRIMARY KEY (tenant_id, device_id, msg_id)
);
CREATE INDEX rejection_expiry ON telemetry_rejections(received_at);
CREATE INDEX rejection_payload_expiry ON telemetry_rejections(received_at) WHERE payload IS NOT NULL;

CREATE TABLE commands (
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
  -- Non-null while an unconsumed Kafka notice is outstanding.
  notification_published_at TIMESTAMPTZ,
  delivery_attempt INTEGER NOT NULL DEFAULT 0,
  -- Only a new MQTT admission starts another unconfirmed-delivery window.
  delivery_admitted_at TIMESTAMPTZ,
  CHECK ((delivery_attempt = 0 AND delivery_admitted_at IS NULL)
      OR (delivery_attempt > 0 AND delivery_admitted_at IS NOT NULL)),
  delivery_lease_until TIMESTAMPTZ,
  delivery_revoked BOOLEAN NOT NULL DEFAULT FALSE,
  expires_at TIMESTAMPTZ NOT NULL DEFAULT (now() + interval '5 minutes'),
  deadline_at TIMESTAMPTZ CHECK (status <> 'sent' OR deadline_at IS NOT NULL),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE command_ack (
  id BIGSERIAL PRIMARY KEY,
  command_id TEXT NOT NULL UNIQUE REFERENCES commands(id) ON DELETE CASCADE,
  tenant_id TEXT NOT NULL,
  device_id TEXT NOT NULL,
  ack_status TEXT NOT NULL,
  -- The immutable execution result, including its payload, lives in commands.result.
  error_code TEXT NOT NULL DEFAULT '',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE command_events (
  id BIGSERIAL PRIMARY KEY,
  command_id TEXT NOT NULL REFERENCES commands(id) ON DELETE CASCADE,
  event_type TEXT NOT NULL,
  detail JSONB NOT NULL DEFAULT '{}'::jsonb,
  -- The state transition supplies its observation time, including after a lock wait.
  created_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_devices_tenant ON devices(tenant_id);
CREATE INDEX idx_commands_tenant_device ON commands(tenant_id, device_id);
CREATE INDEX idx_commands_expiry ON commands(expires_at) WHERE status IN ('created','published');
CREATE INDEX idx_commands_device_queue ON commands(tenant_id,device_id,created_at,id) WHERE status='created';
CREATE INDEX idx_commands_dispatch_order ON commands(created_at,id) WHERE status='created';
-- Dispatch already walks the ordered created queue. Only sent commands
-- need ACK deadline scans. Keep terminal history out of both paths.
CREATE INDEX idx_commands_ack_deadline ON commands(deadline_at) WHERE status='sent';
-- Receipt lookups already have received_at from telemetry_receipts. Reuse
-- this index for them and avoid indexing msg_id again on every sink update.
CREATE INDEX idx_telemetry_tenant_device ON telemetry_records(tenant_id, device_id, received_at DESC);

CREATE INDEX idx_telemetry_pending_device ON telemetry_records(tenant_id,device_id,ts) WHERE NOT tdengine_written;
CREATE INDEX idx_telemetry_unwritten ON telemetry_records(id) WHERE NOT tdengine_written AND tdengine_rejection IS NULL;
CREATE INDEX idx_telemetry_rejected ON telemetry_records(received_at) WHERE tdengine_rejection IS NOT NULL;

CREATE UNIQUE INDEX idx_commands_idempotency
  ON commands(tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE INDEX idx_telemetry_event_page ON telemetry_records(tenant_id,device_id,ts DESC,msg_id DESC);
CREATE INDEX idx_commands_filter_page ON commands(tenant_id,created_at DESC,id DESC);


-- MQTT acknowledgements can precede Kafka availability once the complete DLQ record is durable.
CREATE TABLE mqtt_dead_letter_outbox (
    id BIGSERIAL PRIMARY KEY,
    source_topic TEXT NOT NULL,
    stage TEXT NOT NULL,
    body BYTEA NOT NULL,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_mqtt_dead_letter_outbox_ready ON mqtt_dead_letter_outbox (available_at, id);

-- Device shadows, alarms and notifications
CREATE TABLE device_shadows (
  tenant_id text NOT NULL,
  device_id text NOT NULL,
  version bigint NOT NULL DEFAULT 0,
  desired jsonb NOT NULL DEFAULT '{}',
  reported_version bigint NOT NULL DEFAULT 0,
  reported jsonb NOT NULL DEFAULT '{}',
  PRIMARY KEY (tenant_id,device_id),
  FOREIGN KEY (tenant_id,device_id) REFERENCES devices ON DELETE CASCADE
);

CREATE TABLE fleet_rules (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id text NOT NULL REFERENCES tenants ON DELETE CASCADE,
  product_id text NOT NULL,
  model_version integer NOT NULL CHECK (model_version > 0),
  metric text NOT NULL,
  threshold numeric NOT NULL,
  direction text NOT NULL CHECK (direction IN ('above','below')),
  duration_seconds int NOT NULL CHECK (duration_seconds BETWEEN 1 AND 86400),
  created_at timestamptz NOT NULL DEFAULT now(),
  disabled_at timestamptz
);
CREATE INDEX idx_fleet_rules_page ON fleet_rules(tenant_id,id) WHERE disabled_at IS NULL;
CREATE UNIQUE INDEX idx_fleet_rule_active ON fleet_rules(tenant_id,product_id,model_version,metric) WHERE disabled_at IS NULL;

CREATE TABLE fleet_alarm_state (
  rule_id bigint NOT NULL REFERENCES fleet_rules ON DELETE CASCADE,
  tenant_id text NOT NULL,
  device_id text NOT NULL,
  since timestamptz,
  last_sample timestamptz NOT NULL,
  PRIMARY KEY (rule_id,device_id),
  FOREIGN KEY (tenant_id,device_id) REFERENCES devices ON DELETE CASCADE
);
CREATE INDEX idx_fleet_alarm_state_device ON fleet_alarm_state(tenant_id,device_id);

CREATE TABLE fleet_alarms (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id text NOT NULL,
  device_id text NOT NULL,
  rule_id bigint NOT NULL REFERENCES fleet_rules ON DELETE CASCADE,
  opened_at timestamptz NOT NULL,
  observed_value numeric,
  confirmed_at timestamptz,
  confirmed_by text,
  resolution_note text,
  recovered_at timestamptz,
  retired_at timestamptz,
  CHECK (recovered_at IS NULL OR retired_at IS NULL),
  FOREIGN KEY (tenant_id,device_id) REFERENCES devices ON DELETE CASCADE
);
CREATE UNIQUE INDEX idx_fleet_alarms_open ON fleet_alarms(rule_id,device_id) WHERE recovered_at IS NULL AND retired_at IS NULL;
CREATE INDEX idx_fleet_alarms_tenant ON fleet_alarms(tenant_id,id DESC);

-- Keep pending deliveries during worker outages. Configuration can precede device registration.
CREATE TABLE fleet_webhook_destinations (
  tenant_id text PRIMARY KEY
);

CREATE TABLE fleet_webhook_outbox (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id text NOT NULL,
  alarm_id bigint NOT NULL REFERENCES fleet_alarms ON DELETE CASCADE,
  event text NOT NULL,
  body jsonb NOT NULL,
  attempts int NOT NULL DEFAULT 0,
  available_at timestamptz NOT NULL DEFAULT now(),
  created_at timestamptz NOT NULL DEFAULT now(),
  requeued_at timestamptz,
  sent_at timestamptz,
  UNIQUE (alarm_id,event)
);
CREATE INDEX idx_fleet_webhook_pending ON fleet_webhook_outbox(tenant_id,available_at,id) WHERE sent_at IS NULL AND attempts < 8;

CREATE INDEX idx_fleet_webhook_failed ON fleet_webhook_outbox(tenant_id,id DESC) WHERE sent_at IS NULL AND attempts = 8;

-- Keep each measurement independently when devices send partial telemetry.
CREATE TABLE device_metric_latest (
  tenant_id text NOT NULL,
  device_id text NOT NULL,
  metric text NOT NULL,
  value double precision NOT NULL,
  received_at timestamptz NOT NULL,
  msg_id text NOT NULL,
  PRIMARY KEY (tenant_id, device_id, metric),
  FOREIGN KEY (tenant_id, device_id) REFERENCES devices ON DELETE CASCADE
) WITH (fillfactor=80);

-- Measurement forecasts
CREATE TABLE insight_profiles (
  tenant_id text NOT NULL,
  device_id text NOT NULL,
  metric text NOT NULL,
  revision integer NOT NULL,
  settings jsonb NOT NULL,
  PRIMARY KEY (tenant_id,device_id,metric),
  FOREIGN KEY (tenant_id,device_id) REFERENCES devices ON DELETE CASCADE
);
CREATE TABLE insight_runs (
  tenant_id text NOT NULL,
  device_id text NOT NULL,
  metric text NOT NULL,
  id uuid NOT NULL,
  target_date date NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  snapshot jsonb NOT NULL,
  PRIMARY KEY (tenant_id,device_id,metric,id),
  FOREIGN KEY (tenant_id,device_id,metric) REFERENCES insight_profiles ON DELETE CASCADE
);
CREATE INDEX idx_insight_runs_recent ON insight_runs(tenant_id,device_id,metric,created_at DESC);

-- Firmware and OTA rollouts
CREATE TABLE ota_firmware (
 tenant text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
 id text NOT NULL, product text NOT NULL, hardware text NOT NULL,
 from_version text NOT NULL, version text NOT NULL, manifest jsonb NOT NULL,
 PRIMARY KEY(tenant,id), UNIQUE(tenant,product,hardware,from_version,version)
);
CREATE TABLE ota_inventory (
 tenant text NOT NULL, device text NOT NULL, hardware text NOT NULL, version text NOT NULL,
 PRIMARY KEY(tenant,device), FOREIGN KEY(tenant,device) REFERENCES devices ON DELETE CASCADE
);
CREATE INDEX ota_inventory_compatible ON ota_inventory(tenant,hardware,version,device);
CREATE TABLE ota_rollouts (
 tenant text NOT NULL, id text NOT NULL, firmware text NOT NULL, request_hash text NOT NULL,
 status text NOT NULL CHECK (status IN ('running','paused','cancelled','completed','completed_with_failures')),
 batch integer NOT NULL DEFAULT 1, revision integer NOT NULL DEFAULT 1,
 failure_limit integer NOT NULL, acknowledged_failures integer NOT NULL DEFAULT 0,
 timeout_minutes integer NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(tenant,id), FOREIGN KEY(tenant,firmware) REFERENCES ota_firmware(tenant,id) ON DELETE CASCADE
);
CREATE TABLE ota_targets (
 tenant text NOT NULL, job text NOT NULL, device text NOT NULL, batch integer NOT NULL,
 status text NOT NULL CHECK(status IN ('queued','ready','downloading','installing','succeeded','failed','cancelled','expired')),
 detail text NOT NULL DEFAULT '', deadline timestamptz, notify_after timestamptz,
 notification_command_id text REFERENCES commands(id),
 PRIMARY KEY(tenant,job,device), FOREIGN KEY(tenant,job) REFERENCES ota_rollouts ON DELETE CASCADE,
 FOREIGN KEY(tenant,device) REFERENCES devices ON DELETE CASCADE
);
CREATE UNIQUE INDEX ota_notification_command ON ota_targets(notification_command_id)
 WHERE notification_command_id IS NOT NULL;
CREATE UNIQUE INDEX ota_one_assignment ON ota_targets(tenant,device)
 WHERE status IN ('queued','ready','downloading','installing');
CREATE INDEX ota_target_batch ON ota_targets(tenant,job,batch);
CREATE INDEX ota_notify ON ota_targets(notify_after) WHERE status='ready';
CREATE INDEX ota_expiry ON ota_targets(deadline) WHERE status IN ('ready','downloading','installing');
CREATE INDEX ota_rollout_created ON ota_rollouts(tenant,created_at DESC,id DESC);
CREATE INDEX ota_device_history ON ota_targets(tenant,device,job);

-- Console identities, roles, audit and replay claims
CREATE TABLE console_accounts (
    username text PRIMARY KEY,
    -- All account types share one canonical mailbox, including disabled accounts.
    email text COLLATE "C" NOT NULL UNIQUE CHECK (email = lower(email) AND email ~ '^[^@[:space:]]+@[^@[:space:]]+[.][^@[:space:]]+$'),
    display_name text NOT NULL DEFAULT '',
    last_oidc_login_at timestamptz,
    key_hash text NOT NULL,
    access jsonb NOT NULL,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0)
);

-- Role names are immutable. Recreating a deleted name must not reuse its revision.
CREATE SEQUENCE console_role_revision_seq;
CREATE TABLE console_roles (
    name text PRIMARY KEY,
    permissions jsonb NOT NULL CHECK (jsonb_typeof(permissions)='array' AND jsonb_array_length(permissions)>0),
    revision bigint NOT NULL DEFAULT nextval('console_role_revision_seq')
);

CREATE TABLE console_audit (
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
CREATE INDEX console_audit_tenant_id ON console_audit(tenant,id DESC);
CREATE INDEX console_audit_actor_id ON console_audit(actor,id DESC);

-- Claim the exact Kafka position before issuing an external side effect.
CREATE TABLE console_dlq_replays (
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

-- Ops Agent alert queue
CREATE TABLE ops_alert_jobs (
  event_id text PRIMARY KEY,
  event jsonb NOT NULL,
  event_at timestamptz NOT NULL,
  report jsonb,
  attempts integer NOT NULL DEFAULT 0,
  available_at timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz,
  delivery_unknown boolean NOT NULL DEFAULT false,
  channel_count integer NOT NULL,
  pending_channels text[] NOT NULL
);
CREATE INDEX ops_alert_jobs_recent ON ops_alert_jobs (event_at DESC, event_id DESC);
CREATE INDEX ops_alert_jobs_pending ON ops_alert_jobs (available_at, event_id) WHERE finished_at IS NULL;
CREATE INDEX ops_alert_jobs_finished ON ops_alert_jobs (finished_at) WHERE finished_at IS NOT NULL;

-- Optional, pre-provisioned login roles. Supply their names through PGOPTIONS.
-- Never create logins, store passwords or grant access to unrelated tables.
DO $grants$
DECLARE
  app text := nullif(current_setting('iot.app_role', true), '');
  console text := nullif(current_setting('iot.console_role', true), '');
  agent text := nullif(current_setting('iot.agent_role', true), '');
  grantee text;
BEGIN
  IF app = console OR app = agent OR console = agent THEN
    RAISE EXCEPTION 'Runtime roles must be distinct';
  END IF;
  FOREACH grantee IN ARRAY ARRAY[app, console, agent] LOOP
    CONTINUE WHEN grantee IS NULL;
    IF grantee = current_user OR NOT EXISTS (SELECT FROM pg_roles WHERE rolname = grantee) THEN
      RAISE EXCEPTION 'Expected a pre-provisioned non-owner role: %', grantee;
    END IF;
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I', current_schema(), grantee);
  END LOOP;

  IF app IS NOT NULL THEN
    EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON
      tenants, product_models, devices, device_modbus_access, device_state, device_shadows,
      device_metric_latest, commands, command_ack, command_events, mqtt_dead_letter_outbox,
      telemetry_receipts, telemetry_records, telemetry_rejections, telemetry_minutes,
      telemetry_archives, telemetry_archive_status, telemetry_archive_failures, telemetry_archive_coverage,
      fleet_rules, fleet_alarm_state, fleet_alarms, fleet_webhook_destinations, fleet_webhook_outbox,
      insight_profiles, insight_runs, ota_firmware, ota_inventory, ota_rollouts, ota_targets TO %I', app);
    -- The storage sampler reads the default partition directly.
    EXECUTE format('GRANT SELECT ON telemetry_records_overflow TO %I', app);
    EXECUTE format('GRANT USAGE ON SEQUENCE telemetry_records_id_seq, command_ack_id_seq,
      command_events_id_seq, mqtt_dead_letter_outbox_id_seq TO %I', app);
  END IF;
  IF console IS NOT NULL THEN
    EXECUTE format('GRANT SELECT, INSERT, UPDATE ON console_accounts TO %I', console);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON console_roles TO %I', console);
    EXECUTE format('GRANT USAGE ON SEQUENCE console_role_revision_seq, console_audit_id_seq TO %I', console);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE(finished_at, http_status, command_id, target, changes)
      ON console_audit TO %I', console);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE(completed_at) ON console_dlq_replays TO %I', console);
  END IF;
  IF agent IS NOT NULL THEN
    EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON ops_alert_jobs TO %I', agent);
  END IF;
END $grants$;

COMMIT;
