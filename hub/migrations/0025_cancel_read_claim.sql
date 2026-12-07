-- 25: atomic pre-delivery read claim and late-read audit on cancelled messages
-- (Mail hub 2.9.0, feature `cancel_send`).
--   cancelled_messages.to_slug: recipient address for the cancelled message,
--     so recipient read claims (`POST /api/receipts` with `claim: true`) can
--     distinguish `"cancelled"` from `"not_found"` without leaking foreign ids,
--     and late reads after a client-side hub outage can be recorded against
--     only the intended recipient's cancelled tombstone.
--   cancelled_messages.late_read_at: first read-receipt timestamp recorded if
--     a recipient read the message locally during a hub outage after cancel.

ALTER TABLE cancelled_messages
  ADD COLUMN IF NOT EXISTS to_slug text COLLATE "C",
  ADD COLUMN IF NOT EXISTS late_read_at text;

-- Backfill `to_slug` on pre-25 tombstones from schema-22 recipient cancel
-- entries in `mailbox_log` (which record `slug = to_slug`, `deleted_id = id`,
-- and `deleted_from = from_slug`).
UPDATE cancelled_messages cm
   SET to_slug = l.slug
  FROM (
    SELECT DISTINCT ON (deleted_id, deleted_from) deleted_id, deleted_from, slug
      FROM mailbox_log
     WHERE deleted_id IS NOT NULL AND deleted_from IS NOT NULL
     ORDER BY deleted_id, deleted_from, seq DESC
  ) l
 WHERE cm.to_slug IS NULL
   AND l.deleted_id = cm.id
   AND l.deleted_from = cm.from_slug;
