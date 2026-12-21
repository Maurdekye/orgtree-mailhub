CREATE TABLE IF NOT EXISTS identities (
  name       TEXT PRIMARY KEY,
  uid        TEXT NOT NULL,             -- the secret: sha256(uid) is the hub fingerprint
  slug       TEXT,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS identity_hubs (
  name     TEXT NOT NULL,
  position INTEGER NOT NULL,            -- list order is meaningful (send resolution)
  address  TEXT NOT NULL,
  PRIMARY KEY (name, address)
);
CREATE TABLE IF NOT EXISTS seen_ids (
  name TEXT NOT NULL,
  hub  TEXT NOT NULL,                   -- ring is PER HUB: ids unique per hub only
  seq  INTEGER NOT NULL,                -- ring order; trimmed to the newest 200
  id   TEXT NOT NULL,
  PRIMARY KEY (name, hub, id)
);
CREATE TABLE IF NOT EXISTS shown_copies (  -- a message sent to several hubs is shown once
  name TEXT NOT NULL,
  key  TEXT NOT NULL,                   -- hash of its content, the same on every hub
  seq  INTEGER NOT NULL,                -- trimmed to the newest 5000
  PRIMARY KEY (name, key)
);
CREATE INDEX IF NOT EXISTS shown_copies_seq ON shown_copies(name, seq);
CREATE TABLE IF NOT EXISTS route_installation ( -- this listener as one device on all its hubs
  slug       TEXT PRIMARY KEY,
  nonce      BLOB NOT NULL,             -- 16 random bytes: private, never logged or copied
  generation INTEGER NOT NULL           -- raised at every registration of a listener
);
CREATE TABLE IF NOT EXISTS migrations (
  source_path TEXT PRIMARY KEY,         -- the JSON file this row accounts for
  sha256      TEXT NOT NULL,
  state       TEXT NOT NULL,            -- imported | duplicate | conflict
  migrated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS settings (
  key   TEXT PRIMARY KEY,               -- default_hub: see _bootstrap()
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS feed_ops (
  name        TEXT NOT NULL,
  hub         TEXT NOT NULL,
  action      TEXT NOT NULL,
  args_sha256 TEXT NOT NULL,            -- canonical arguments without the key
  key         TEXT NOT NULL,            -- op / Idempotency-Key, stored BEFORE sending
  state       TEXT NOT NULL,            -- pending (no answer yet) | done
  created_at  TEXT NOT NULL,            -- pruned after 7 days
  PRIMARY KEY (name, hub, key)
);
CREATE TABLE IF NOT EXISTS feed_news (       -- feeds arrive like mail (P8)
  name   TEXT NOT NULL,
  hub    TEXT NOT NULL,
  cursor TEXT NOT NULL,                 -- the poll's feed news cursor ('' = start)
  PRIMARY KEY (name, hub)
);
CREATE TABLE IF NOT EXISTS feed_subs (
  name         TEXT NOT NULL,
  hub          TEXT NOT NULL,
  feed_id      TEXT NOT NULL,
  rev          TEXT NOT NULL,           -- the subscription's state.rev (decimal)
  cursor       TEXT NOT NULL,           -- delivery cursor ('' = the subscription boundary)
  high_seq     TEXT NOT NULL,           -- highest post seq ever queued: skip at or below
  overflow     INTEGER NOT NULL DEFAULT 0, -- new posts beyond the pending cap, counted
  dirty        INTEGER NOT NULL DEFAULT 0, -- delivery still to fetch
  rebuilding   INTEGER NOT NULL DEFAULT 0, -- K40: a reset's rebuild runs; unseen digest posts drop at its end
  references_only INTEGER NOT NULL DEFAULT 0, -- 5b: only a reference releases the held posts
  held_through TEXT,                    -- 5b: the flag went off over held posts; they wait for a newer post (seq)
  display_name TEXT,                    -- set by anyone on the hub: outside text
  updated_at   TEXT NOT NULL,
  PRIMARY KEY (name, hub, feed_id)
);
CREATE TABLE IF NOT EXISTS feed_digest (
  name      TEXT NOT NULL,
  hub       TEXT NOT NULL,
  feed_id   TEXT NOT NULL,
  post_id   TEXT NOT NULL,
  seq       INTEGER NOT NULL,
  post_json TEXT NOT NULL,              -- the FeedPost as delivered, until taken
  seen      INTEGER NOT NULL DEFAULT 1, -- K40: 0 = not shown again yet by a reset's rebuild
  reference INTEGER NOT NULL DEFAULT 0, -- 5b: the post is a reference for this identity
  PRIMARY KEY (name, hub, feed_id, post_id)
);
CREATE TABLE IF NOT EXISTS hub_tokens (
  name       TEXT NOT NULL,
  address    TEXT NOT NULL,
  token      TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY (name, address)
);
