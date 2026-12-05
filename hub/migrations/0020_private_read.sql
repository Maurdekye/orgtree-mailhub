-- Mail hub 2.8.0, feature `private_read` (docs/v2-additions.md, "Read on your
-- own devices only"): when the addressee marked a message read for its own
-- devices only (receipt state `seen`). Never shown to the sender; a read
-- (`read_at`) is never replaced by it. The unread counts and their indexes
-- stay on `read_at IS NULL`; `seen_at IS NULL` narrows them further.
ALTER TABLE messages ADD COLUMN IF NOT EXISTS seen_at text;
