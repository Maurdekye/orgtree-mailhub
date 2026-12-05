-- Mail hub 2.8.0, schema 21: client kinds (feature `client_kinds`; Orgtree
-- docket hub-client-kinds-fully-symmetric-features-free-f).
--
-- Client kinds are purely informational and every kind has symmetric hub
-- features. Canonical built-in kinds become `person`, `agent`, and `agent/org`
-- (plus subtypes and arbitrary custom strings). Existing stored `chat` rows
-- become `agent`, and `org`/empty rows become `agent/org`, each moving to the
-- head of the roster change log so syncing devices receive the updated kinds.
-- `kind_at` stores the LWW timestamp (unix ms) of the last kind update.

ALTER TABLE identities ADD COLUMN IF NOT EXISTS kind_at bigint;
ALTER TABLE identities ALTER COLUMN kind SET DEFAULT 'agent/org';

ALTER TABLE threads ADD COLUMN IF NOT EXISTS lo_active_at timestamptz;
ALTER TABLE threads ADD COLUMN IF NOT EXISTS hi_active_at timestamptz;

UPDATE identities
   SET kind = CASE
       WHEN lower(kind) = 'chat' THEN 'agent'
       WHEN lower(kind) LIKE 'chat/%' THEN 'agent/' || substring(kind FROM 6)
       WHEN lower(kind) = 'org' OR kind = '' THEN 'agent/org'
       WHEN lower(kind) LIKE 'org/%' THEN 'agent/org/' || substring(kind FROM 5)
       ELSE kind
   END,
   roster_seq = nextval('roster_seq')
 WHERE lower(kind) IN ('chat', 'org')
    OR kind = ''
    OR lower(kind) LIKE 'chat/%'
    OR lower(kind) LIKE 'org/%';
