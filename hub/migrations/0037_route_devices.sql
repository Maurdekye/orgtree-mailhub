-- mail hub v2.12.0, schema 37: an account's devices on this hub, so that a
-- sender can be told which ones exist while they are closed
-- (docs/multi-hub-v1.md section 2, "Closed devices"). One row per device that
-- received mail here in the last 30 days. device_id '' stands for every caller
-- that polls without one: they share the address's one queue. `nonce` is what
-- the device advertises, NULL for one that never did. No presence is kept:
-- seen_at moves at most once an hour and is never sent to anyone.
CREATE TABLE IF NOT EXISTS route_devices (
  slug      text COLLATE "C" NOT NULL REFERENCES identities(slug) ON DELETE CASCADE,
  device_id text COLLATE "C" NOT NULL,
  nonce     bytea CHECK (octet_length(nonce) = 16),
  token     text,
  added_at  timestamptz NOT NULL,
  seen_at   timestamptz NOT NULL,
  PRIMARY KEY (slug, device_id)
);
CREATE INDEX IF NOT EXISTS route_devices_seen ON route_devices(seen_at);

CREATE OR REPLACE FUNCTION forget_route_device() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  DELETE FROM route_devices WHERE slug=OLD.slug AND device_id=OLD.device_id;
  RETURN NULL;
END
$$;
DROP TRIGGER IF EXISTS forget_signed_out_route_device ON devices;
CREATE TRIGGER forget_signed_out_route_device AFTER UPDATE OF revoked_at ON devices
  FOR EACH ROW WHEN (NEW.revoked_at IS NOT NULL) EXECUTE FUNCTION forget_route_device();
DROP TRIGGER IF EXISTS forget_deleted_route_device ON devices;
CREATE TRIGGER forget_deleted_route_device AFTER DELETE ON devices
  FOR EACH ROW EXECUTE FUNCTION forget_route_device();
