-- Install in a dedicated database using its owner, before enabling the webhook.
CREATE TABLE IF NOT EXISTS ops_alert_jobs (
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
CREATE INDEX IF NOT EXISTS ops_alert_jobs_recent ON ops_alert_jobs (event_at DESC, event_id DESC);
CREATE INDEX IF NOT EXISTS ops_alert_jobs_pending ON ops_alert_jobs (available_at, event_id) WHERE finished_at IS NULL;
CREATE INDEX IF NOT EXISTS ops_alert_jobs_finished ON ops_alert_jobs (finished_at) WHERE finished_at IS NOT NULL;
