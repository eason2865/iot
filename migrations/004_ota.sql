CREATE TABLE IF NOT EXISTS ota_firmware (
 tenant text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
 id text NOT NULL, product text NOT NULL, hardware text NOT NULL,
 from_version text NOT NULL, version text NOT NULL, manifest jsonb NOT NULL,
 PRIMARY KEY(tenant,id), UNIQUE(tenant,product,hardware,from_version,version)
);
CREATE TABLE IF NOT EXISTS ota_inventory (
 tenant text NOT NULL, device text NOT NULL, hardware text NOT NULL, version text NOT NULL,
 PRIMARY KEY(tenant,device), FOREIGN KEY(tenant,device) REFERENCES devices ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS ota_inventory_compatible ON ota_inventory(tenant,hardware,version,device);
CREATE TABLE IF NOT EXISTS ota_rollouts (
 tenant text NOT NULL, id text NOT NULL, firmware text NOT NULL, request_hash text NOT NULL,
 status text NOT NULL CHECK (status IN ('running','paused','cancelled','completed','completed_with_failures')),
 batch integer NOT NULL DEFAULT 1, revision integer NOT NULL DEFAULT 1,
 failure_limit integer NOT NULL, acknowledged_failures integer NOT NULL DEFAULT 0,
 timeout_minutes integer NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(tenant,id), FOREIGN KEY(tenant,firmware) REFERENCES ota_firmware(tenant,id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS ota_targets (
 tenant text NOT NULL, job text NOT NULL, device text NOT NULL, batch integer NOT NULL,
 status text NOT NULL CHECK(status IN ('queued','ready','downloading','installing','succeeded','failed','cancelled','expired')),
 detail text NOT NULL DEFAULT '', deadline timestamptz, notify_after timestamptz,
 notification_command_id text REFERENCES commands(id),
 PRIMARY KEY(tenant,job,device), FOREIGN KEY(tenant,job) REFERENCES ota_rollouts ON DELETE CASCADE,
 FOREIGN KEY(tenant,device) REFERENCES devices ON DELETE CASCADE
);
CREATE UNIQUE INDEX IF NOT EXISTS ota_notification_command ON ota_targets(notification_command_id)
 WHERE notification_command_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS ota_one_assignment ON ota_targets(tenant,device)
 WHERE status IN ('queued','ready','downloading','installing');
CREATE INDEX IF NOT EXISTS ota_target_batch ON ota_targets(tenant,job,batch);
CREATE INDEX IF NOT EXISTS ota_notify ON ota_targets(notify_after) WHERE status='ready';
CREATE INDEX IF NOT EXISTS ota_expiry ON ota_targets(deadline) WHERE status IN ('ready','downloading','installing');
CREATE INDEX IF NOT EXISTS ota_rollout_created ON ota_rollouts(tenant,created_at DESC,id DESC);
CREATE INDEX IF NOT EXISTS ota_device_history ON ota_targets(tenant,device,job);
