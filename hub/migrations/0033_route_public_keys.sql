-- Public history lives apart from route_signing. A reader needs only
-- USAGE on mailhub and SELECT on route_key_listing, never the base tables.
CREATE TABLE IF NOT EXISTS route_public_keys (
    hub_id text COLLATE "C" NOT NULL,
    version text COLLATE "C" NOT NULL CHECK (
        version ~ '^[1-9][0-9]{0,19}$' AND
        (length(version) < 20 OR version <= '18446744073709551615')),
    public_key bytea NOT NULL CHECK (octet_length(public_key) = 32),
    previous text COLLATE "C",
    endorsement bytea CHECK (octet_length(endorsement) = 64),
    is_current boolean NOT NULL,
    CHECK ((previous IS NULL) = (endorsement IS NULL)),
    PRIMARY KEY (hub_id, version)
);
CREATE UNIQUE INDEX IF NOT EXISTS route_one_current
    ON route_public_keys (hub_id) WHERE is_current;

CREATE OR REPLACE VIEW route_key_listing AS
    SELECT p.hub_id, p.version, p.public_key, p.previous, p.endorsement, p.is_current
    FROM route_public_keys p JOIN hub_meta m
    ON m.k = 'hub_id' AND m.v = to_jsonb(p.hub_id);
