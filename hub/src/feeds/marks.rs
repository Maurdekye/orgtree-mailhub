//! An account's read record in one feed (contract A4 "Mark read"; schema:
//! `feed_accounts.read_through` plus the exact runs in `feed_read_ranges`):
//! which posts it has read, and the unread counts built on that (contract
//! A2, `more_unread` and `newer_unread`).
//!
//! A post is unread for a reader when it is visible to it, live, written by
//! someone else, and neither at or below the prefix nor inside a run. Its
//! own posts are those of its address under its owner: a previous owner's
//! posts are someone else's.

use std::collections::HashMap;

use deadpool_postgres::GenericClient;

use super::admission::Account;
use super::visibility::View;
use crate::db;

/// Whether `(from, from_fp)` is `me` (address and owner).
pub fn own(me: &Account, from: &str, from_fp: &str) -> bool {
    from == me.slug && from_fp == me.fp
}

/// The caller's read flags for `posts` (seq, from, from_fp); its own posts
/// count as read.
pub async fn flags(c: &impl GenericClient, feed_n: i64, me: &Account, read_through: i64, posts: &[(i64, &str, &str)]) -> Result<HashMap<i64, bool>, tokio_postgres::Error> {
    let mut out = HashMap::new();
    let above: Vec<i64> = posts.iter().filter(|(s, from, fp)| *s > read_through && !own(me, from, fp)).map(|(s, _, _)| *s).collect();
    let mut runs: Vec<(i64, i64)> = Vec::new();
    if let (Some(lo), Some(hi)) = (above.iter().min(), above.iter().max()) {
        runs = db::query(
            c,
            "SELECT lo, hi FROM feed_read_ranges WHERE feed_n = $1 AND slug = $2 AND hi >= $3 AND lo <= $4 ORDER BY lo",
            &[&feed_n, &me.slug, lo, hi],
        )
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    }
    for (s, from, fp) in posts {
        let read = *s <= read_through || own(me, from, fp) || runs.iter().any(|(lo, hi)| lo <= s && s <= hi);
        out.insert(*s, read);
    }
    Ok(out)
}

/// The reader's visible unread incoming posts strictly older than `lo` and
/// strictly newer than `hi`, in one pass over the posts above its prefix.
pub async fn unread_outside(c: &impl GenericClient, feed_n: i64, me: &Account, view: &View, read_through: i64, lo: i64, hi: i64) -> Result<(i64, i64), tokio_postgres::Error> {
    let allow = view.allow().cloned();
    let row = db::query_one(
        c,
        &format!(
            "SELECT count(*) FILTER (WHERE p.seq < $3), count(*) FILTER (WHERE p.seq > $4)
               FROM feed_posts p
              WHERE p.feed_n = $1 AND p.seq > $2 AND (p.seq < $3 OR p.seq > $4)
                AND p.removed_at IS NULL AND (p.from_slug <> $5 OR p.from_fp <> $8) AND {}
                AND NOT EXISTS (SELECT 1 FROM feed_read_ranges r
                                 WHERE r.feed_n = p.feed_n AND r.slug = $5 AND r.lo <= p.seq AND p.seq <= r.hi)",
            View::sql("p.from_slug", 5, 6, 7)
        ),
        &[&feed_n, &read_through, &lo, &hi, &me.slug, view.hidden(), &allow, &me.fp],
    )
    .await?;
    Ok((row.get(0), row.get(1)))
}

/// What one mark asks for (contract A4 "Mark read"; K9, K13).
#[derive(Clone, Copy, Debug, Default)]
pub struct Mark<'a> {
    /// exact visible posts, by seq (a caller maps post ids first)
    pub seqs: &'a [i64],
    /// every post up to this observed seq, at or below the head
    pub through: Option<i64>,
    /// record the visit and move the last seen post
    pub inspected: bool,
}

/// The account's read record after a mark.
#[derive(Clone, Debug, Default)]
pub struct Marked {
    /// false when the record did not change (nothing new was read)
    pub changed: bool,
    pub read_rev: i64,
    pub last_inspected_at: Option<chrono::DateTime<chrono::Utc>>,
    pub last_seen_post: Option<String>,
}

/// THE writer of read marks: `read`, `send` with `return_unread`,
/// `mark_read` and `subscribe` all mark through it, in their own
/// transaction (lock step 3: it takes the caller's `feed_accounts` row,
/// creating it, then `feed_read_ranges`). Marks never regress and never
/// bridge a hole the reader could not be shown. When `changed`, the caller
/// calls `news::log_state` LAST in the transaction and `news::wake` after
/// its commit. Hand-in 2: a no-op until then.
pub async fn mark(_tx: &impl GenericClient, _feed: &super::store::FeedRow, _me: &Account, _view: &View, _m: Mark<'_>, _at: chrono::DateTime<chrono::Utc>) -> Result<Marked, tokio_postgres::Error> {
    Ok(Marked::default())
}
