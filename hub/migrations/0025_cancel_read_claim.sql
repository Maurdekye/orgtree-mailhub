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
