-- Private proof of successful authenticated sync, valid only while the
-- exact push registration survives. No live connection is persisted.
ALTER TABLE device_push
  ADD COLUMN IF NOT EXISTS route_nonce bytea CHECK (octet_length(route_nonce) = 16),
  ADD COLUMN IF NOT EXISTS route_owner text,
  ADD COLUMN IF NOT EXISTS route_generation text,
  ADD COLUMN IF NOT EXISTS route_suspended boolean,
  ADD COLUMN IF NOT EXISTS route_synced_at timestamptz,
  ADD COLUMN IF NOT EXISTS route_token text;
CREATE INDEX IF NOT EXISTS device_push_route_expiry ON device_push(route_synced_at)
  WHERE route_synced_at IS NOT NULL;

CREATE OR REPLACE FUNCTION clear_old_route() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.route_nonce := NULL;
  NEW.route_owner := NULL;
  NEW.route_generation := NULL;
  NEW.route_suspended := NULL;
  NEW.route_synced_at := NULL;
  NEW.route_token := NULL;
  RETURN NEW;
END
$$;
DROP TRIGGER IF EXISTS reset_route_registration ON device_push;
CREATE TRIGGER reset_route_registration BEFORE UPDATE OF registration, admitted_by_token_id
  ON device_push FOR EACH ROW
  WHEN (OLD.route_nonce IS NOT NULL AND
        (NEW.registration IS DISTINCT FROM OLD.registration OR
         NEW.admitted_by_token_id IS DISTINCT FROM OLD.admitted_by_token_id))
  EXECUTE FUNCTION clear_old_route();

CREATE OR REPLACE FUNCTION clear_signed_out_route() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  UPDATE device_push SET route_nonce=NULL, route_owner=NULL, route_generation=NULL,
      route_suspended=NULL, route_synced_at=NULL, route_token=NULL
    WHERE slug=NEW.slug AND device_id=NEW.device_id AND route_nonce IS NOT NULL;
  RETURN NULL;
END
$$;
DROP TRIGGER IF EXISTS reset_signed_out_route ON devices;
CREATE TRIGGER reset_signed_out_route AFTER UPDATE OF revoked_at ON devices
  FOR EACH ROW WHEN (NEW.revoked_at IS NOT NULL) EXECUTE FUNCTION clear_signed_out_route();
