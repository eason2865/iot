ALTER TABLE devices ADD COLUMN IF NOT EXISTS site_id text NOT NULL DEFAULT '';
ALTER TABLE devices ADD COLUMN IF NOT EXISTS lifecycle text NOT NULL DEFAULT 'active'
  CHECK (lifecycle IN ('active','disabled','retired'));

CREATE INDEX IF NOT EXISTS idx_devices_site ON devices(tenant_id,site_id,device_id);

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

CREATE TABLE IF NOT EXISTS energy_rules (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id text NOT NULL REFERENCES tenants ON DELETE CASCADE,
  product_id text NOT NULL,
  metric text NOT NULL,
  threshold numeric NOT NULL,
  direction text NOT NULL CHECK (direction IN ('above','below')),
  duration_seconds int NOT NULL CHECK (duration_seconds BETWEEN 1 AND 86400),
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (tenant_id,product_id,metric)
);

CREATE TABLE IF NOT EXISTS energy_alarm_state (
  rule_id bigint NOT NULL REFERENCES energy_rules ON DELETE CASCADE,
  tenant_id text NOT NULL,
  device_id text NOT NULL,
  since timestamptz,
  last_sample timestamptz NOT NULL,
  PRIMARY KEY (rule_id,device_id),
  FOREIGN KEY (tenant_id,device_id) REFERENCES devices ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS energy_alarms (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id text NOT NULL,
  device_id text NOT NULL,
  rule_id bigint NOT NULL REFERENCES energy_rules ON DELETE CASCADE,
  opened_at timestamptz NOT NULL,
  observed_value numeric,
  confirmed_at timestamptz,
  confirmed_by text,
  resolution_note text,
  recovered_at timestamptz,
  FOREIGN KEY (tenant_id,device_id) REFERENCES devices ON DELETE CASCADE
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_energy_alarms_open ON energy_alarms(rule_id,device_id) WHERE recovered_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_energy_alarms_tenant ON energy_alarms(tenant_id,id DESC);

CREATE TABLE IF NOT EXISTS energy_webhook_outbox (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id text NOT NULL,
  alarm_id bigint NOT NULL REFERENCES energy_alarms ON DELETE CASCADE,
  event text NOT NULL,
  body jsonb NOT NULL,
  attempts int NOT NULL DEFAULT 0,
  available_at timestamptz NOT NULL DEFAULT now(),
  created_at timestamptz NOT NULL DEFAULT now(),
  sent_at timestamptz,
  UNIQUE (alarm_id,event)
);
CREATE INDEX IF NOT EXISTS idx_energy_webhook_pending ON energy_webhook_outbox(tenant_id,available_at,id) WHERE sent_at IS NULL AND attempts < 8;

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
