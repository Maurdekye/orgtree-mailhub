-- mail hub v2.9.0, schema 22: plain message reactions (docs/v2-additions.md,
-- "Reactions"; Orgtree docket reactions-part-1-mail-hub-2-9-0-plain-reactions-h).
--
-- Pure reaction state only: zero first-reaction columns, zero synthetic
-- messages. Clients infer first reaction and notification policy locally.

CREATE TABLE message_reactions (
  n           bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
  message_n   bigint NOT NULL REFERENCES messages (n) ON DELETE CASCADE,
  actor_slug  text COLLATE "C" NOT NULL,
  emoji       text NOT NULL,
  at          timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (message_n, actor_slug, emoji)
);
CREATE INDEX message_reactions_msg ON message_reactions (message_n);
CREATE INDEX message_reactions_n ON message_reactions (n);

-- Coalesced per-(slug, message_n) reaction change log mirroring thread_log
-- (schema 19): one row per (slug, message_n), moved to the end of
-- reaction_seq on every add or remove so rapid toggling coalesces to the
-- final snapshot. `message_id` stays in the log row so a removal to [] still
-- identifies the message.
ALTER TABLE mailbox_heads ADD COLUMN reaction_seq bigint NOT NULL DEFAULT 0;

CREATE TABLE reaction_log (
  slug        text COLLATE "C" NOT NULL,
  seq         bigint NOT NULL,
  message_n   bigint NOT NULL,
  message_id  text COLLATE "C" NOT NULL,
  owner_fp    text COLLATE "C" NOT NULL,
  PRIMARY KEY (slug, seq),
  UNIQUE (slug, message_n)
);
CREATE INDEX reaction_log_message ON reaction_log (message_n);

-- Per-device opt-in push preference for reactions (default false).
-- On webpush rows with push_reactions = true, reaction_notified_until tracks
-- the newest message_reactions.n already announced.
ALTER TABLE device_push ADD COLUMN push_reactions boolean NOT NULL DEFAULT false;
ALTER TABLE device_push ADD COLUMN reaction_notified_until bigint;
