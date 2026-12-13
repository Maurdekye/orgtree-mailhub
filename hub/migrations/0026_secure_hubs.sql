-- Schema 26: Secure hubs (optional hub access tokens, short-lived invite
-- redemption, and admission provenance on push subscriptions and identities).
-- Additive only: new tables and nullable columns; existing open hubs stay
-- unchanged until HUB_SECURE=1 or runtime.json `"secure": true` is enabled.

CREATE TABLE IF NOT EXISTS access_tokens (
    id            TEXT COLLATE "C" PRIMARY KEY,
    token_hash    BYTEA NOT NULL UNIQUE,
    token_hint    TEXT NOT NULL,
    label         TEXT NOT NULL,
    kind          TEXT NOT NULL CHECK (kind IN ('member', 'operator')),
    invite_id     TEXT COLLATE "C",
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at    TIMESTAMPTZ,
    last_used_at  TIMESTAMPTZ,
    revoked_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS access_tokens_active_idx
    ON access_tokens (revoked_at, expires_at);

CREATE TABLE IF NOT EXISTS access_invites (
    id             TEXT COLLATE "C" PRIMARY KEY,
    code_hash      BYTEA NOT NULL UNIQUE,
    label          TEXT NOT NULL,
    kind           TEXT NOT NULL CHECK (kind = 'member'),
    max_uses       INTEGER NOT NULL DEFAULT 1 CHECK (max_uses >= 1),
    uses           INTEGER NOT NULL DEFAULT 0 CHECK (uses >= 0 AND uses <= max_uses),
    token_ttl_secs BIGINT CHECK (token_ttl_secs IS NULL OR token_ttl_secs > 0),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at     TIMESTAMPTZ NOT NULL,
    revoked_at     TIMESTAMPTZ
);

ALTER TABLE device_push ADD COLUMN IF NOT EXISTS admitted_by_token_id TEXT COLLATE "C";
CREATE INDEX IF NOT EXISTS device_push_token_idx
    ON device_push (admitted_by_token_id)
    WHERE admitted_by_token_id IS NOT NULL;

ALTER TABLE identities ADD COLUMN IF NOT EXISTS created_by_token_id TEXT COLLATE "C";
