-- mail hub v2.11.0, schema 28: feed references (feature `feed_references`;
-- docs/v2-additions.md "Feeds"; feeds-design 5b-contract-addendum.md
-- revision 1, clarifications K56 and K57). The hub marks the posts that
-- reference a reader (a mention of its address, or a reply to its post) and
-- keeps a per-account, per-feed flag `references_only` under which it pushes
-- only for references. Additive only: columns and constraints on two tables
-- of schema 27; nothing is filled in for posts sent before it, so they are
-- never a reference.

-- the flag: false by default and never true on an account that is off.
-- Every writer of `subscribed` keeps this true: state (writes the flag's new
-- value, false when the account ends up off) and subscribe (false on every
-- off -> subscribed).
ALTER TABLE feed_accounts
  ADD COLUMN references_only boolean NOT NULL DEFAULT false,
  ADD CONSTRAINT feed_accounts_references_only_subscribed CHECK (subscribed OR NOT references_only);

-- worked out once, at send, in the transaction that writes the post
-- (feeds::reference): the addresses its delivered text mentions
-- (lowercased, distinct, in text order, at most 100) and the parent's author
-- with its owner. A withdrawal clears only the body; these stay.
ALTER TABLE feed_posts
  ADD COLUMN mentions text[] COLLATE "C" NOT NULL DEFAULT '{}',
  ADD COLUMN reply_to_slug text COLLATE "C",
  ADD COLUMN reply_to_fp text COLLATE "C",
  ADD CONSTRAINT feed_posts_reply_author CHECK ((reply_to_slug IS NULL) = (reply_to_fp IS NULL));
