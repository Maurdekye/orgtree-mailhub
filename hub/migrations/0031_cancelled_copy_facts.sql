-- Keep the original acceptance and local cancellation outcome for exactly
-- the tombstone lifetime. No body, thread data or push selectors belong here.
ALTER TABLE cancelled_messages ADD COLUMN IF NOT EXISTS route_facts jsonb;
