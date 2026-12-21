-- Mail hub schema 36: immutable per-row account incarnation on identities.
-- Existing rows receive distinct lowercase RFC 4122 UUIDv4 values atomically
-- on upgrade (pg_catalog.gen_random_uuid() is volatile in PostgreSQL).
-- Deleting and re-registering an address with identical slug and secret mints
-- a distinct incarnation via the column DEFAULT.
ALTER TABLE mailhub.identities
    ADD COLUMN IF NOT EXISTS account_incarnation TEXT COLLATE "C" NOT NULL
    DEFAULT pg_catalog.gen_random_uuid()::text;

-- Reconstruct constraints, index, default, collation, NOT NULL, and trigger
-- idempotently so pre-existing account_incarnation columns are normalized and
-- validated fail-closed across every existing row.
DROP TRIGGER IF EXISTS identities_immutable_incarnation ON mailhub.identities;

ALTER TABLE mailhub.identities
    DROP CONSTRAINT IF EXISTS identities_account_incarnation_uuid4_chk,
    DROP CONSTRAINT IF EXISTS identities_account_incarnation_uidx,
    ALTER COLUMN account_incarnation DROP DEFAULT;

DROP INDEX IF EXISTS mailhub.identities_account_incarnation_uidx;

ALTER TABLE mailhub.identities
    ALTER COLUMN account_incarnation TYPE TEXT COLLATE "C",
    ALTER COLUMN account_incarnation SET DEFAULT pg_catalog.gen_random_uuid()::text,
    ALTER COLUMN account_incarnation SET NOT NULL;

CREATE UNIQUE INDEX identities_account_incarnation_uidx
    ON mailhub.identities (account_incarnation);

ALTER TABLE mailhub.identities
    ADD CONSTRAINT identities_account_incarnation_uuid4_chk
    CHECK (
        pg_catalog.octet_length(account_incarnation) = 36
        AND account_incarnation OPERATOR(pg_catalog.~) '^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$'
    );

CREATE OR REPLACE FUNCTION mailhub.guard_identities_incarnation()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
    IF NEW.account_incarnation IS DISTINCT FROM OLD.account_incarnation THEN
        RAISE EXCEPTION 'mailhub.identities.account_incarnation is immutable'
            USING ERRCODE = '23001';
    END IF;
    IF NEW.fingerprint IS DISTINCT FROM OLD.fingerprint THEN
        RAISE EXCEPTION 'mailhub.identities.fingerprint is immutable'
            USING ERRCODE = '23001';
    END IF;
    IF NEW.slug IS DISTINCT FROM OLD.slug THEN
        RAISE EXCEPTION 'mailhub.identities.slug is immutable'
            USING ERRCODE = '23001';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER identities_immutable_incarnation
    BEFORE UPDATE ON mailhub.identities
    FOR EACH ROW
    WHEN (
        NEW.account_incarnation IS DISTINCT FROM OLD.account_incarnation
        OR NEW.fingerprint IS DISTINCT FROM OLD.fingerprint
        OR NEW.slug IS DISTINCT FROM OLD.slug
    )
    EXECUTE FUNCTION mailhub.guard_identities_incarnation();
