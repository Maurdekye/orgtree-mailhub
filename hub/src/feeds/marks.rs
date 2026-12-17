//! An account's read record in one feed (contract A4 "Mark read"; schema:
//! `feed_accounts.read_through` plus the exact runs in `feed_read_ranges`):
//! which posts it has read, and the unread counts built on that (contract
//! A2, `more_unread` and `newer_unread`).
//!
//! A post is unread for a reader when it is visible to it, live, written by
//! someone else, and neither at or below the prefix nor inside a run.

use std::collections::HashMap;

use deadpool_postgres::GenericClient;

use super::admission::Account;
use super::visibility::View;
use crate::db;

/// The caller's read flags for `seqs` (its own posts count as read).
pub async fn flags(c: &impl GenericClient, feed_n: i64, me: &Account, read_through: i64, posts: &[(i64, &str)]) -> Result<HashMap<i64, bool>, tokio_postgres::Error> {
    let mut out = HashMap::new();
    let above: Vec<i64> = posts.iter().filter(|(s, from)| *s > read_through && *from != me.slug).map(|(s, _)| *s).collect();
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
    for (s, from) in posts {
        let read = *s <= read_through || *from == me.slug || runs.iter().any(|(lo, hi)| lo <= s && s <= hi);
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
                AND p.removed_at IS NULL AND p.from_slug <> $5 AND {}
                AND NOT EXISTS (SELECT 1 FROM feed_read_ranges r
                                 WHERE r.feed_n = p.feed_n AND r.slug = $5 AND r.lo <= p.seq AND p.seq <= r.hi)",
            View::sql("p.from_slug", 5, 6, 7)
        ),
        &[&feed_n, &read_through, &lo, &hi, &me.slug, view.hidden(), &allow],
    )
    .await?;
    Ok((row.get(0), row.get(1)))
}
