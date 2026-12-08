CREATE TABLE users (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  email text NOT NULL UNIQUE,
  password_hash text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE tenant_memberships (
  user_id uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  role text NOT NULL DEFAULT 'owner',
  PRIMARY KEY (user_id, tenant_id)
);

ALTER TABLE tenants
  ALTER COLUMN rate_limit_per_min SET DEFAULT 600;

ALTER TABLE endpoints
  ADD COLUMN IF NOT EXISTS event_types text[] NOT NULL DEFAULT ARRAY['*']::text[];

ALTER TABLE events
  ADD COLUMN IF NOT EXISTS status text NOT NULL DEFAULT 'pending'
    CHECK (status IN ('pending', 'processing', 'delivered', 'failed'));

ALTER TABLE deliveries
  DROP CONSTRAINT IF EXISTS deliveries_status_check,
  ADD CONSTRAINT deliveries_status_check
    CHECK (status IN ('pending', 'processing', 'delivered', 'failed', 'dead'));
