-- Private copy-test journal. The log points at current state, never bodies.
-- A local signature distinguishes a later reuse of a swept message ID.
CREATE TABLE IF NOT EXISTS route_update_heads (
    owner text COLLATE "C" PRIMARY KEY,
    seq bigint NOT NULL CHECK(seq >= 0)
);
CREATE TABLE IF NOT EXISTS route_update_log (
    owner text COLLATE "C" REFERENCES route_update_heads(owner) ON DELETE CASCADE,
    seq bigint NOT NULL,
    id text NOT NULL,
    signature text NOT NULL,
    PRIMARY KEY(owner, seq)
);

-- Keep the original request identity apart from mutable publication state.
-- Prior to schema 34 only a sealed single-leg plan is reconstructible.
ALTER TABLE messages ADD COLUMN IF NOT EXISTS copy_plan jsonb;
UPDATE messages SET copy_plan = jsonb_build_array(copy_envelope #> '{route_facts,generation}', 1)
WHERE copy_plan IS NULL AND copy_envelope #> '{route_facts,settled}' = 'true'::jsonb;
