-- 22: cancel sending an unread message (Mail hub 2.9.0, feature `cancel_send`).
--   messages.delivered_no_read_receipts: recipient's read-receipts-off setting
--     as it stood at delivery (`POST /api/receipts` `state: "delivered"`,
--     `read_receipts: false`); ends the cancel window at delivery without a
--     read oracle.
--   messages.polled_at: when a legacy `/api/poll` (or `/api/ack`) client first
--     pulled the message; ends the cancel window for poll-based recipients.
--   cancelled_messages: tombstones keeping cancelled message ids so sender
--     retries are idempotent and late send retries never resurrect cancelled mail.
--   mailbox_log.deleted_from / deleted_thread: optional sender/thread hints on
--     recipient cancel tombstones so lazy-history clients can decrement old_unread.
--   device_push.cancel_send / retract_pending / retract_seq: opt-in Web Push
--     retraction for browsers that support clear/silent replacement pushes.

ALTER TABLE messages
  ADD COLUMN IF NOT EXISTS delivered_no_read_receipts boolean NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS polled_at timestamptz;

CREATE TABLE IF NOT EXISTS cancelled_messages (
  id           text PRIMARY KEY,
  from_slug    text NOT NULL,
  cancelled_at timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS cancelled_messages_at ON cancelled_messages (cancelled_at);

ALTER TABLE mailbox_log
  ADD COLUMN IF NOT EXISTS deleted_from text,
  ADD COLUMN IF NOT EXISTS deleted_thread text;

ALTER TABLE device_push
  ADD COLUMN IF NOT EXISTS cancel_send boolean NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS retract_pending jsonb,
  ADD COLUMN IF NOT EXISTS retract_seq bigint NOT NULL DEFAULT 0;
