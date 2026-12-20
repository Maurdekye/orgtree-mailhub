-- The private selector assignments never enter a mail envelope.
ALTER TABLE messages ADD COLUMN IF NOT EXISTS copy_envelope jsonb,
                     ADD COLUMN IF NOT EXISTS copy_targets jsonb;
-- Keep the signing seed separate from operator metadata and logs.
CREATE TABLE IF NOT EXISTS route_signing (
    hub_id text PRIMARY KEY,
    seed bytea NOT NULL CHECK (octet_length(seed) = 32)
);
