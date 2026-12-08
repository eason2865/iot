CREATE TABLE IF NOT EXISTS insight_profiles (
  tenant_id text NOT NULL,
  device_id text NOT NULL,
  metric text NOT NULL,
  revision integer NOT NULL,
  settings jsonb NOT NULL,
  PRIMARY KEY (tenant_id,device_id,metric),
  FOREIGN KEY (tenant_id,device_id) REFERENCES devices ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS insight_runs (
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
CREATE INDEX IF NOT EXISTS idx_insight_runs_recent ON insight_runs(tenant_id,device_id,metric,created_at DESC);
