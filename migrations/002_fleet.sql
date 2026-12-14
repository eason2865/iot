CREATE TABLE IF NOT EXISTS device_shadows (
  tenant_id text NOT NULL,
  device_id text NOT NULL,
  version bigint NOT NULL DEFAULT 0,
  desired jsonb NOT NULL DEFAULT '{}',
  reported_version bigint NOT NULL DEFAULT 0,
  reported jsonb NOT NULL DEFAULT '{}',
  PRIMARY KEY (tenant_id,device_id),
  FOREIGN KEY (tenant_id,device_id) REFERENCES devices ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS fleet_rules (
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
CREATE INDEX IF NOT EXISTS idx_fleet_rules_page ON fleet_rules(tenant_id,id) WHERE disabled_at IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_fleet_rule_active ON fleet_rules(tenant_id,product_id,model_version,metric) WHERE disabled_at IS NULL;

CREATE TABLE IF NOT EXISTS fleet_alarm_state (
  rule_id bigint NOT NULL REFERENCES fleet_rules ON DELETE CASCADE,
  tenant_id text NOT NULL,
  device_id text NOT NULL,
  since timestamptz,
  last_sample timestamptz NOT NULL,
  PRIMARY KEY (rule_id,device_id),
  FOREIGN KEY (tenant_id,device_id) REFERENCES devices ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_fleet_alarm_state_device ON fleet_alarm_state(tenant_id,device_id);

CREATE TABLE IF NOT EXISTS fleet_alarms (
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
CREATE UNIQUE INDEX IF NOT EXISTS idx_fleet_alarms_open ON fleet_alarms(rule_id,device_id) WHERE recovered_at IS NULL AND retired_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_fleet_alarms_tenant ON fleet_alarms(tenant_id,id DESC);

-- Keep pending deliveries during worker outages. Configuration can precede device registration.
CREATE TABLE IF NOT EXISTS fleet_webhook_destinations (
  tenant_id text PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS fleet_webhook_outbox (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id text NOT NULL,
  alarm_id bigint NOT NULL REFERENCES fleet_alarms ON DELETE CASCADE,
  event text NOT NULL,
  body jsonb NOT NULL,
  attempts int NOT NULL DEFAULT 0,
  available_at timestamptz NOT NULL DEFAULT now(),
  created_at timestamptz NOT NULL DEFAULT now(),
  sent_at timestamptz,
  UNIQUE (alarm_id,event)
);
ALTER TABLE fleet_webhook_outbox ADD COLUMN IF NOT EXISTS requeued_at timestamptz;
CREATE INDEX IF NOT EXISTS idx_fleet_webhook_pending ON fleet_webhook_outbox(tenant_id,available_at,id) WHERE sent_at IS NULL AND attempts < 8;

CREATE INDEX IF NOT EXISTS idx_fleet_webhook_failed ON fleet_webhook_outbox(tenant_id,id DESC) WHERE sent_at IS NULL AND attempts = 8;

-- Keep each measurement independently when devices send partial telemetry.
CREATE TABLE IF NOT EXISTS device_metric_latest (
  tenant_id text NOT NULL,
  device_id text NOT NULL,
  metric text NOT NULL,
  value double precision NOT NULL,
  received_at timestamptz NOT NULL,
  msg_id text NOT NULL,
  PRIMARY KEY (tenant_id, device_id, metric),
  FOREIGN KEY (tenant_id, device_id) REFERENCES devices ON DELETE CASCADE
);
