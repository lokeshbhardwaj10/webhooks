ALTER TABLE deliveries
  ADD COLUMN IF NOT EXISTS created_at timestamptz NOT NULL DEFAULT now();

CREATE INDEX IF NOT EXISTS deliveries_status_created_at_idx
  ON deliveries(status, created_at DESC);
