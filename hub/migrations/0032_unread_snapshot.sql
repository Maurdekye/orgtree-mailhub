-- Only unlogged changes need a second watermark. Keep it per recipient
-- so an unrelated person's retention sweep never invalidates a scan.
CREATE TABLE IF NOT EXISTS unread_epochs (
    slug text COLLATE "C" PRIMARY KEY,
    epoch bigint NOT NULL CHECK (epoch >= 0)
);
CREATE INDEX IF NOT EXISTS messages_unread_membership
    ON messages (to_slug, from_slug, thread_n, n)
    WHERE read_at IS NULL AND seen_at IS NULL AND recipient_deleted_at IS NULL;
