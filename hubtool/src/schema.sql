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
CREATE TABLE IF NOT EXISTS hub_tokens (
  name       TEXT NOT NULL,
  address    TEXT NOT NULL,
  token      TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY (name, address)
);
