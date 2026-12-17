-- mail hub v2.11.0, schema 27: feeds (docs/v2-additions.md, "Feeds"; design
-- revision 14 and its client contract; Orgtree docket
-- implement-mail-hub-feeds-mail-hub-2-11-0-hubchat). One open board per hub,
-- named by an immutable readable slug, that everyone admitted to the hub may
-- read and post in. Nobody owns a feed.
--
-- The whole feature's schema, designed once for every piece (core;
-- subscriptions, delivery, news and push; removal, operator commands,
-- cleanup, reactions, files, name and picture). Additive only: new tables,
-- one new column on mailbox_heads and one on device_push. A hub without
-- schema 27 refuses a database that has it.
--
-- LOCK ORDER (feeds come after identities and before every log head):
--   1. identities rows (address order), only where a write takes any
--   2. the feeds row FOR UPDATE: THE FEED HEAD LOCK. Every mutation of a
--      feed's content or metadata (post, removal, reaction, name, picture,
--      operator command) and subscribe take it and hold it through commit.
--      Post seqs (head_seq) and change seqs (change_seq) are drawn under it,
--      so per feed commit order is seq order.
--   3. feed_accounts rows ((feed_n, slug) order), then that account's
--      feed_read_ranges rows
--   4. feed_files rows (id order)
--   5. feed_posts rows (seq order), then their feed_reactions
--   6. feed_ops (the retry receipt)
--   7. mailbox_heads rows LAST, address order (feed_seq, for feed_news)
-- One transaction touches at most one feed. `read` and `mark_read` take no
-- head lock: they start at step 3 and never take a feeds row after it.
--
-- `feeds.n` is an internal row number for foreign keys only. It never
-- appears on the wire: routes, links, mentions and answers name a feed by
-- its slug and the hub's id, and there is no second public id.
--
-- Addresses, slugs and ids compare bytewise (COLLATE "C"). Times are the
-- hub's clock. An account is an address AND the fingerprint of the secret it
-- was registered with (`*_fp`), as for blocks and threads: a new owner of a
-- reused address inherits no state, staged file, receipt or news entry.

-- ---------------------------------------------------------------------------
-- The feed. A retired feed keeps its row (state 'retired', no posts or
-- account state left) so its slug stays reserved forever.
CREATE TABLE feeds (
  n             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  slug          text COLLATE "C" NOT NULL UNIQUE
                CHECK (char_length(slug) BETWEEN 1 AND 64 AND slug ~ '^[a-z0-9]+(-[a-z0-9]+)*$'),
  state         text NOT NULL DEFAULT 'live' CHECK (state IN ('live', 'retired')),
  state_at      timestamptz,                     -- when it was retired, and why (operator remove or cleanup;
  state_reason  text,                            -- the full record is feed_admin_log)
  created_at    timestamptz NOT NULL,
  -- display name: NULL = shown as #slug. The latest hub stamp wins, clears
  -- included; name_at strictly increases (max(now, previous + 1 ms)).
  -- Set at creation by the creating send's `name`, otherwise by set-name.
  name          text CHECK (name IS NULL OR char_length(name) BETWEEN 1 AND 48),
  name_at       timestamptz,
  name_by       text COLLATE "C",
  name_by_fp    text COLLATE "C",
  -- H: the newest post's seq (0 for none). Posts are 1..head_seq,
  -- consecutive when assigned, never renumbered.
  head_seq      bigint NOT NULL DEFAULT 0,
  -- the newest post's time. A post takes max(now, last_post_at), so `at`
  -- never goes backwards in seq order and retention by age cuts a seq prefix.
  last_post_at  timestamptz,
  -- every post with seq <= floor_seq has expired (hub retention) and its row
  -- is deleted (see feed_removal_tree)
  floor_seq     bigint NOT NULL DEFAULT 0,
  -- withdrawn posts in all, W(head) below: the
  -- contract's "removal total"
  removed_total bigint NOT NULL DEFAULT 0,
  -- when the feed last had no live post; NULL while it has one (cleanup:
  -- 30 days empty with no subscriber)
  empty_since   timestamptz,
  -- the per-feed change log's head and its compacted floor (a delivery
  -- cursor below changes_floor is answered with reset)
  change_seq    bigint NOT NULL DEFAULT 0,
  changes_floor bigint NOT NULL DEFAULT 0,
  -- how far the after-commit worker has fanned changes out to subscribers'
  -- feed_news and push
  fanned_through bigint NOT NULL DEFAULT 0,
  CHECK (floor_seq <= head_seq),
  CHECK (fanned_through <= change_seq),
  CHECK (changes_floor <= change_seq)
);
-- list: `q` as a display-name prefix, case-insensitive (slug prefixes use
-- the unique slug index)
CREATE INDEX feeds_name ON feeds (lower(name) text_pattern_ops, slug) WHERE name IS NOT NULL AND state <> 'retired';
-- the fan-out worker's queue
CREATE INDEX feeds_unfanned ON feeds (n) WHERE change_seq > fanned_through;
-- cleanup's candidates
CREATE INDEX feeds_empty ON feeds (empty_since) WHERE empty_since IS NOT NULL AND state <> 'retired';

-- ---------------------------------------------------------------------------
-- A post, stored once. `seq` is assigned under the feed head lock, held
-- through commit, so within one feed commit order is seq order (the
-- property push tracking relies on: feed_push_marks). A removal keeps the row as a tombstone
-- with its text and files gone; removed content is never replayed. Expiry
-- deletes rows instead (feeds.floor_seq).
CREATE TABLE feed_posts (
  feed_n        bigint NOT NULL REFERENCES feeds (n),
  seq           bigint NOT NULL CHECK (seq >= 1),
  id            text COLLATE "C" NOT NULL UNIQUE,  -- hub-minted opaque post id
  from_slug     text COLLATE "C" NOT NULL,         -- the public sender
  from_fp       text COLLATE "C" NOT NULL,         -- its owner; author_ref is a domain-separated token of (from_slug, from_fp)
  at            timestamptz NOT NULL,
  -- the text. A body sent inline is kept whole here. A long body sent via
  -- `body_part` is that staged file (feed_files role 'body'): `body_part`
  -- names it, `body_bytes` is its size, and `body` holds what the read path
  -- returns for it (open point Q1). Both NULL for an inline body.
  body          text NOT NULL DEFAULT '',
  body_bytes    bigint,
  body_part     text COLLATE "C",
  -- the parent in this feed: its seq and its id (kept, so a reply still
  -- names a parent whose row expired); both NULL for no reply
  reply_to      bigint,
  reply_to_id   text COLLATE "C",
  removed_at    timestamptz,                       -- withdrawn by its author (the only removal of one post)
  PRIMARY KEY (feed_n, seq),
  CHECK ((reply_to IS NULL) = (reply_to_id IS NULL)),
  CHECK (reply_to IS NULL OR (reply_to >= 1 AND reply_to < seq))
);
-- per-author slices of one feed: own-post exclusion, blocks and lockdown
CREATE INDEX feed_posts_author ON feed_posts (feed_n, from_slug, seq);
-- an address's posts across feeds (operator commands, owner checks)
CREATE INDEX feed_posts_from ON feed_posts (from_slug, from_fp);

-- The removals index behind `more` and `newer` (contract A2, "Estimated
-- cost"): a Fenwick tree over seq per feed, one row per touched node, each
-- counting the withdrawn posts in its node's range. W(s) is the
-- sum over s's prefix path; removing post s adds 1 along its update path.
-- Capacity 2^40 seqs per feed: at most 40 rows per lookup and 41 per
-- update, each by primary key, in one statement. With e = floor_seq and the page
-- bounds lo..hi:
--   more  = (lo - 1) - e - (W(lo - 1) - W(e))       (0 when lo - 1 <= e)
--   newer = head_seq - hi - (removed_total - W(hi))
-- Rows stay when posts expire (W(e) subtracts them) and go with a retired
-- feed. A withdrawal writes it under the feed head lock.
CREATE TABLE feed_removal_tree (
  feed_n   bigint NOT NULL REFERENCES feeds (n),
  node     bigint NOT NULL CHECK (node >= 1),
  removed  bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (feed_n, node)
);

-- ---------------------------------------------------------------------------
-- A file in a feed: staged privately by one owner for one canonical slug
-- (the feed may not exist yet, so no foreign key: `feed` is the slug), then
-- bound exactly once to one post of that feed by the send that carries it,
-- as an attachment or as the long body. Never shares an id or a table with
-- direct-mail attachments. Bytes live under <HUB_DATA>/blobs/ (naming is the
-- files piece's); removal and retention delete the rows and reclaim the
-- bytes after commit.
CREATE TABLE feed_files (
  id          text COLLATE "C" PRIMARY KEY,      -- hub-minted
  owner_slug  text COLLATE "C" NOT NULL,
  owner_fp    text COLLATE "C" NOT NULL,
  feed        text COLLATE "C" NOT NULL,         -- the slug it was staged for
  name        text NOT NULL,
  mime        text,
  bytes       bigint NOT NULL CHECK (bytes >= 0),
  sha256      text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
  created_at  timestamptz NOT NULL,
  expires_at  timestamptz NOT NULL,              -- the unattached sweep (7 days)
  post_seq    bigint,                            -- NULL while staged
  role        text CHECK (role IN ('file', 'body')),
  position    smallint,                          -- order among the post's files
  CHECK ((post_seq IS NULL) = (role IS NULL)),
  CHECK (role IS NOT NULL OR position IS NULL),
  CHECK (role IS DISTINCT FROM 'file' OR position IS NOT NULL),
  CHECK (role IS DISTINCT FROM 'body' OR position IS NULL)
);
CREATE INDEX feed_files_post ON feed_files (feed, post_seq, position) WHERE post_seq IS NOT NULL;
CREATE INDEX feed_files_staged ON feed_files (expires_at) WHERE post_seq IS NULL;
CREATE INDEX feed_files_owner ON feed_files (owner_slug, owner_fp) WHERE post_seq IS NULL;

-- ---------------------------------------------------------------------------
-- Reactions to a post, with direct mail's rules and limits (the shared
-- 60-per-minute limiter stays in memory). They go with the post's removal.
CREATE TABLE feed_reactions (
  n          bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
  feed_n     bigint NOT NULL,
  post_seq   bigint NOT NULL,
  actor_slug text COLLATE "C" NOT NULL,
  actor_fp   text COLLATE "C" NOT NULL,
  emoji      text NOT NULL,
  at         timestamptz NOT NULL,
  -- the owner is in the key: a new owner of a reused address neither
  -- collides with nor removes the old owner's reactions
  PRIMARY KEY (feed_n, post_seq, actor_slug, actor_fp, emoji),
  FOREIGN KEY (feed_n, post_seq) REFERENCES feed_posts (feed_n, seq) ON DELETE CASCADE
);
CREATE INDEX feed_reactions_actor ON feed_reactions (actor_slug, actor_fp);

-- The picture: one bounded canonical PNG, or a clear (data and sha256 NULL,
-- the row and its stamp kept), validated as a thread picture is. `at`
-- strictly increases as feeds.name_at does.
CREATE TABLE feed_pictures (
  feed_n    bigint PRIMARY KEY REFERENCES feeds (n) ON DELETE CASCADE,
  revision  text COLLATE "C" NOT NULL,
  sha256    text,
  width     integer NOT NULL DEFAULT 0,
  height    integer NOT NULL DEFAULT 0,
  bytes     integer NOT NULL DEFAULT 0,
  data      bytea,
  at        timestamptz NOT NULL,
  by_slug   text COLLATE "C" NOT NULL,
  by_fp     text COLLATE "C" NOT NULL
);

-- ---------------------------------------------------------------------------
-- An account's own state in one feed: inspecting or subscribed, on its list
-- or not, and its read record. Made on the account's first read, mark,
-- subscribe, state change or send (an absent row reads as the first visit:
-- off, unlisted, zero revisions, nothing read). Private to the account,
-- except that `subscribed` feeds the subscribers list.
CREATE TABLE feed_accounts (
  feed_n          bigint NOT NULL REFERENCES feeds (n),
  slug            text COLLATE "C" NOT NULL,
  owner_fp        text COLLATE "C" NOT NULL,
  subscribed      boolean NOT NULL DEFAULT false,
  listed          boolean NOT NULL DEFAULT false,
  rev             bigint NOT NULL DEFAULT 0,       -- Feed.state.rev: subscribe, unsubscribe, listed
  start_seq       bigint,                          -- H sampled at subscribe (Feed.state.start)
  start_change    bigint,                          -- change_seq sampled in the same step: an empty delivery cursor starts here
  sub_epoch       bigint NOT NULL DEFAULT 0,       -- +1 on every off -> subscribed
  subscribed_at   timestamptz,
  -- the read record: every seq <= read_through is read, and
  -- feed_read_ranges holds the exact read runs above it. read_rev goes up
  -- with every change to it, last_inspected_at or last_seen_seq.
  read_through    bigint NOT NULL DEFAULT 0,
  read_rev        bigint NOT NULL DEFAULT 0,
  last_inspected_at timestamptz,
  last_seen_seq   bigint,                          -- Feed.state.last_seen_post; never moves back
  PRIMARY KEY (feed_n, slug),
  CHECK (subscribed = (start_seq IS NOT NULL)),
  CHECK (subscribed = (start_change IS NOT NULL)),
  CHECK (listed OR NOT subscribed)                 -- only off permits listed false
);
-- mine=true, the personal-state snapshot, and owner turnover
CREATE INDEX feed_accounts_slug ON feed_accounts (slug, feed_n);
-- the subscribers list and the fan-out
CREATE INDEX feed_accounts_subscribed ON feed_accounts (feed_n, slug) WHERE subscribed;

-- The exact read runs above read_through: disjoint, non-adjacent [lo, hi],
-- each lo > read_through + 1 (a run reaching the prefix is folded into it).
-- No constant bound; never widened over a post the account was not shown.
CREATE TABLE feed_read_ranges (
  feed_n  bigint NOT NULL,
  slug    text COLLATE "C" NOT NULL,
  lo      bigint NOT NULL,
  hi      bigint NOT NULL,
  PRIMARY KEY (feed_n, slug, lo),
  CHECK (lo <= hi),
  FOREIGN KEY (feed_n, slug) REFERENCES feed_accounts (feed_n, slug) ON DELETE CASCADE
);

-- ---------------------------------------------------------------------------
-- Retry receipts for every feed mutation (contract A1): scoped by the
-- authenticated owner (address + fingerprint) and its operation id (`op`, or
-- the Idempotency-Key of read and subscribe); one hub per database, so the
-- hub scope is implicit. `route` and `args` (sha256 of the canonical
-- arguments, file hashes included) decide between replay (same) and 409
-- (different). `receipt` is the original answer's durable part; for read,
-- subscribe and send with return_unread it also holds the selection (seqs
-- with their pre-read flags) and the page bounds, so a replay returns only
-- that selection, still visible, with fresh counts, and never marks a
-- second batch. Pruned after 30 days.
CREATE TABLE feed_ops (
  slug      text COLLATE "C" NOT NULL,
  owner_fp  text COLLATE "C" NOT NULL,
  op        text COLLATE "C" NOT NULL CHECK (op ~ '^[A-Za-z0-9_-]{1,64}$'),
  route     text NOT NULL,
  feed      text COLLATE "C" NOT NULL,           -- the slug (a create may have made it)
  args      bytea NOT NULL,
  receipt   jsonb NOT NULL,
  at        timestamptz NOT NULL,
  PRIMARY KEY (slug, owner_fp, op)
);
CREATE INDEX feed_ops_at ON feed_ops (at);

-- ---------------------------------------------------------------------------
-- The per-feed change log that delivery reads (contract A4), coalesced: one
-- row per slot, moved to the end with a new seq on every change, so it
-- stays bounded by the posts. `seq` is drawn from feeds.change_seq under
-- the feed head lock; every mutation writes its row in its own transaction.
--   post       slot of a post; `removed` turns true on withdrawal
--   reactions  a post's reactions
--   name       the display name (post_seq 0)
--   picture    the picture (post_seq 0)
-- `post_id` keeps a tombstone naming its post. `author_slug`/`author_fp`:
-- the post's author (post and reactions slots) or the setter (name,
-- picture), so the worker can skip own posts and apply visibility without
-- reading bodies. Rows below feeds.changes_floor were compacted away.
CREATE TABLE feed_changes (
  feed_n      bigint NOT NULL REFERENCES feeds (n),
  seq         bigint NOT NULL,
  slot        text NOT NULL CHECK (slot IN ('post', 'reactions', 'name', 'picture')),
  post_seq    bigint NOT NULL DEFAULT 0,
  post_id     text COLLATE "C",
  removed     boolean NOT NULL DEFAULT false,
  author_slug text COLLATE "C",
  author_fp   text COLLATE "C",
  at          timestamptz NOT NULL,
  PRIMARY KEY (feed_n, seq),
  UNIQUE (feed_n, slot, post_seq),
  CHECK ((slot IN ('post', 'reactions')) = (post_seq >= 1 AND post_id IS NOT NULL)),
  CHECK (removed = false OR slot = 'post')
);

-- Each account's feed news, behind the sync and poll hints (contract A6), as
-- thread_log is for threads: one entry per (account, feed, kind), moved to
-- the end when it changes; `seq` is drawn under the address's mailbox_heads
-- row lock (its own counter, `feed_seq`), held until commit.
--   dirty   visible content or metadata changed (subscribers only)
--   refresh visibility changed (subscribers only)
--   gone    a subscribed feed was retired
--   state   the account's own subscription, listing or read record changed
-- `owner_fp`: the owner the entry was written for; another owner of the
-- address is never given it, and registering under a new owner deletes it.
ALTER TABLE mailbox_heads ADD COLUMN feed_seq bigint NOT NULL DEFAULT 0;
CREATE TABLE feed_news (
  slug      text COLLATE "C" NOT NULL,
  seq       bigint NOT NULL,
  feed_n    bigint NOT NULL,                     -- no foreign key: a gone entry outlives the feed's state
  kind      text NOT NULL CHECK (kind IN ('dirty', 'refresh', 'gone', 'state')),
  owner_fp  text COLLATE "C" NOT NULL,
  PRIMARY KEY (slug, seq),
  UNIQUE (slug, feed_n, kind)
);

-- The operator's record (clarification P2): every removal of a feed, by
-- the operator or by the 30-day cleanup, with its reason, append-only. No
-- foreign key (it outlives every row it names) and never on the wire.
-- feeds.state_reason keeps the latest reason for a quick look.
CREATE TABLE feed_admin_log (
  n        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  at       timestamptz NOT NULL,
  action   text NOT NULL CHECK (action IN ('remove', 'cleanup')),
  feed     text COLLATE "C" NOT NULL,
  post_id  text COLLATE "C",
  reason   text NOT NULL
);

-- A device that understands feeds says so with its push registration (both
-- kinds; default false); only such devices are pushed for feed posts.
ALTER TABLE device_push ADD COLUMN feeds boolean NOT NULL DEFAULT false;

-- What each feed-aware device has announced, per feed, by post seq: every
-- eligible post of the feed with seq <= notified_seq was announced (or was
-- ineligible when the mark passed it). Seq is commit-ordered per feed, so a
-- mark per (device, feed) never skips or repeats a post; a hub-wide number
-- could (identity values are drawn at insert, not at commit). Made lazily at
-- a device's first queued post s of a feed with notified_seq = s - 1, moved
-- forward only (GREATEST) on an accepted push; deleted with the device's
-- registration, when `feeds` turns on again, and on unsubscribe (piece A2).
CREATE TABLE feed_push_marks (
  slug          text COLLATE "C" NOT NULL,
  device_id     text COLLATE "C" NOT NULL,
  feed_n        bigint NOT NULL REFERENCES feeds (n) ON DELETE CASCADE,
  notified_seq  bigint NOT NULL,
  -- the subscription epoch (feed_accounts.sub_epoch) the mark belongs to: an
  -- acknowledgement from an earlier subscription matches no row (K17)
  sub_epoch     bigint NOT NULL,
  PRIMARY KEY (slug, device_id, feed_n),
  FOREIGN KEY (slug, device_id) REFERENCES device_push (slug, device_id) ON DELETE CASCADE
);
