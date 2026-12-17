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
use super::store::FeedRow;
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
/// strictly newer than `hi`, in one pass over the posts above its prefix,
/// and the newest of the older ones (for `unread_cursor`).
pub async fn unread_outside(c: &impl GenericClient, feed_n: i64, me: &Account, view: &View, read_through: i64, lo: i64, hi: i64) -> Result<(i64, i64, Option<i64>), tokio_postgres::Error> {
    let allow = view.allow().cloned();
    let row = db::query_one(
        c,
        &format!(
            "SELECT count(*) FILTER (WHERE p.seq < $3), count(*) FILTER (WHERE p.seq > $4), max(p.seq) FILTER (WHERE p.seq < $3)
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
    Ok((row.get(0), row.get(1), row.get(2)))
}

/// What one mark asks for (contract A4 "Mark read"; K9, K13).
#[derive(Clone, Copy, Debug, Default)]
pub struct Mark<'a> {
    /// exact visible live posts, by seq (a caller maps post ids and checks
    /// them first; `read` passes the page it returns)
    pub seqs: &'a [i64],
    /// every post up to this observed seq, at or below the head (the caller
    /// checks the bound)
    pub through: Option<i64>,
    /// record the visit (`last_inspected_at`; K35)
    pub inspected: bool,
}

/// The account's read record after a mark.
#[derive(Clone, Debug, Default)]
pub struct Marked {
    /// false when nothing changed (no new mark, no fold, no visit)
    pub changed: bool,
    pub read_rev: i64,
    pub last_inspected_at: Option<chrono::DateTime<chrono::Utc>>,
    pub last_seen_post: Option<String>,
}

/// THE writer of read marks and of the caller's position (K35): `read`, `send` with `return_unread`,
/// `mark_read` and `subscribe` all mark through it, in their own
/// transaction (lock step 3: it takes the caller's `feed_accounts` row,
/// creating it, then that account's `feed_read_ranges`). Marks never regress
/// and never bridge a post the reader could not be shown (K13): `through`
/// marks the posts at or below it that the reader sees now, and a post its
/// blocks or lockdown hide stays a hole. Gaps that hold only removed or
/// expired numbers fold, here, on the account's next mark. When `changed`,
/// the caller calls `news::log_state` LAST in the transaction and
/// `news::wake` after its commit.
pub async fn mark(tx: &impl GenericClient, feed: &FeedRow, me: &Account, view: &View, m: Mark<'_>, at: chrono::DateTime<chrono::Utc>) -> Result<Marked, tokio_postgres::Error> {
    let acct = account_row(tx, feed.n, me).await?;
    let allow = view.allow().cloned();
    // what this call marks, as inclusive runs
    let mut add: Vec<(i64, i64)> = m.seqs.iter().filter(|s| **s > acct.read_through).map(|s| (*s, *s)).collect();
    let mut highest: Option<i64> = m.seqs.iter().copied().max();
    if let Some(t) = m.through.filter(|t| *t > acct.read_through) {
        // the live posts in (read_through, t] this reader does not see: holes
        let hidden: Vec<i64> = db::query(
            tx,
            &format!(
                "SELECT p.seq FROM feed_posts p
                  WHERE p.feed_n = $1 AND p.seq > $2 AND p.seq <= $3 AND p.seq > $4 AND p.removed_at IS NULL AND NOT {}
                  ORDER BY p.seq",
                View::sql("p.from_slug", 5, 6, 7)
            ),
            &[&feed.n, &acct.read_through, &t, &feed.floor, &me.slug, view.hidden(), &allow],
        )
        .await?
        .iter()
        .map(|r| r.get(0))
        .collect();
        add.extend(minus(acct.read_through + 1, t, &hidden));
    }
    if let Some(t) = m.through.filter(|t| highest.map_or(true, |h| *t > h)) {
        // the highest visible live post at or below t: the position (K35)
        let top: Option<i64> = db::query_one(
            tx,
            &format!(
                "SELECT max(p.seq) FROM feed_posts p
                  WHERE p.feed_n = $1 AND p.seq <= $2 AND p.seq > $3 AND p.removed_at IS NULL AND {}",
                View::sql("p.from_slug", 4, 5, 6)
            ),
            &[&feed.n, &t, &feed.floor, &me.slug, view.hidden(), &allow],
        )
        .await?
        .get(0);
        highest = highest.max(top);
    }
    // the stored runs this call can touch: those meeting the window, the
    // nearest on either side (for the gaps beside it), the first (for the
    // gap above the prefix) and any at or below the retention floor (which
    // the prefix may pass)
    let (wlo, whi) = match (add.iter().map(|r| r.0).min(), add.iter().map(|r| r.1).max()) {
        (Some(lo), Some(hi)) => (lo - 1, hi + 1),
        _ => (acct.read_through + 1, acct.read_through + 1),
    };
    let stored: Vec<(i64, i64)> = db::query(
        tx,
        "SELECT lo, hi FROM feed_read_ranges WHERE feed_n = $1 AND slug = $2 AND (
             (hi >= $3 AND lo <= $4)
          OR lo = (SELECT max(lo) FROM feed_read_ranges WHERE feed_n = $1 AND slug = $2 AND hi < $3)
          OR lo = (SELECT min(lo) FROM feed_read_ranges WHERE feed_n = $1 AND slug = $2 AND lo > $4)
          OR lo = (SELECT min(lo) FROM feed_read_ranges WHERE feed_n = $1 AND slug = $2)
          OR lo <= $5)
         ORDER BY lo",
        &[&feed.n, &me.slug, &wlo, &whi, &(feed.floor + 1)],
    )
    .await?
    .iter()
    .map(|r| (r.get(0), r.get(1)))
    .collect();
    let (mut prefix, mut runs) = union(acct.read_through, &stored, &add);
    // everything at or below the retention floor is gone for good: nothing
    // live is left there to keep a hole for
    if feed.floor > prefix {
        (prefix, runs) = union(feed.floor, &runs, &[]);
    }
    // fold the gaps that hold no live unread post (only removed or expired
    // numbers, or posts inside stored runs this call didn't load: a gap
    // between two loaded runs can span runs that weren't read)
    let gaps = gaps_of(prefix, &runs);
    if !gaps.is_empty() {
        let (glo, ghi): (Vec<i64>, Vec<i64>) = gaps.iter().copied().unzip();
        let live: Vec<bool> = db::query(
            tx,
            "SELECT EXISTS (SELECT 1 FROM feed_posts p WHERE p.feed_n = $1 AND p.seq > g.lo AND p.seq < g.hi AND p.seq > $4 AND p.removed_at IS NULL
                   AND NOT EXISTS (SELECT 1 FROM feed_read_ranges r WHERE r.feed_n = p.feed_n AND r.slug = $5 AND r.lo <= p.seq AND p.seq <= r.hi))
               FROM unnest($2::bigint[], $3::bigint[]) WITH ORDINALITY AS g(lo, hi, i) ORDER BY g.i",
            &[&feed.n, &glo, &ghi, &feed.floor, &me.slug],
        )
        .await?
        .iter()
        .map(|r| r.get(0))
        .collect();
        (prefix, runs) = fold(prefix, &runs, &live);
    }
    let marks_changed = prefix != acct.read_through || runs != stored;
    if marks_changed {
        // every stored run this call replaces: those it read, those now at or
        // below the prefix and those inside a run it writes (a fold can cover
        // runs it didn't load; P7 forbids overlapping runs)
        let old_lo: Vec<i64> = stored.iter().map(|r| r.0).collect();
        let (lo, hi): (Vec<i64>, Vec<i64>) = runs.iter().copied().unzip();
        db::execute(
            tx,
            "DELETE FROM feed_read_ranges r WHERE r.feed_n = $1 AND r.slug = $2 AND (
                 r.lo = ANY($3) OR r.hi <= $4
              OR EXISTS (SELECT 1 FROM unnest($5::bigint[], $6::bigint[]) AS u(lo, hi) WHERE r.lo >= u.lo AND r.hi <= u.hi))",
            &[&feed.n, &me.slug, &old_lo, &prefix, &lo, &hi],
        )
        .await?;
        db::execute(
            tx,
            "INSERT INTO feed_read_ranges (feed_n, slug, lo, hi) SELECT $1, $2, u.lo, u.hi FROM unnest($3::bigint[], $4::bigint[]) AS u(lo, hi)",
            &[&feed.n, &me.slug, &lo, &hi],
        )
        .await?;
    }
    // the caller's high-water position: up to the highest post this call
    // marked, never back (K35)
    let seen = acct.last_seen_seq.max(highest);
    let changed = marks_changed || m.inspected || seen != acct.last_seen_seq;
    let row = if changed {
        db::query_one(
            tx,
            "UPDATE feed_accounts a SET read_through = $3, read_rev = a.read_rev + 1,
                    last_inspected_at = CASE WHEN $4 THEN $5 ELSE a.last_inspected_at END, last_seen_seq = $6
              WHERE a.feed_n = $1 AND a.slug = $2
              RETURNING a.read_rev, a.last_inspected_at, (SELECT id FROM feed_posts p WHERE p.feed_n = a.feed_n AND p.seq = a.last_seen_seq)",
            &[&feed.n, &me.slug, &prefix, &m.inspected, &at, &seen],
        )
        .await?
    } else {
        db::query_one(
            tx,
            "SELECT a.read_rev, a.last_inspected_at, (SELECT id FROM feed_posts p WHERE p.feed_n = a.feed_n AND p.seq = a.last_seen_seq)
               FROM feed_accounts a WHERE a.feed_n = $1 AND a.slug = $2",
            &[&feed.n, &me.slug],
        )
        .await?
    };
    Ok(Marked { changed, read_rev: row.get(0), last_inspected_at: row.get(1), last_seen_post: row.get(2) })
}

/// Lock step 3 for a reader's call (`mark_read`, `read`): take the caller's
/// account row FOR UPDATE, creating it, before the receipt lookup, so a
/// second copy of the call waits and then sees the first one's receipt.
pub async fn lock_account(tx: &impl GenericClient, feed_n: i64, me: &Account) -> Result<(), tokio_postgres::Error> {
    account_row(tx, feed_n, me).await.map(|_| ())
}

/// The caller's account row in a feed, as `mark` needs it.
struct AccountRow {
    read_through: i64,
    last_seen_seq: Option<i64>,
}

/// Take the caller's account row FOR UPDATE, creating it when missing. A
/// row a previous owner of the address left is replaced (register removes
/// those already; this is the guard).
async fn account_row(tx: &impl GenericClient, feed_n: i64, me: &Account) -> Result<AccountRow, tokio_postgres::Error> {
    db::execute(tx, "DELETE FROM feed_accounts WHERE feed_n = $1 AND slug = $2 AND owner_fp <> $3", &[&feed_n, &me.slug, &me.fp]).await?;
    db::execute(
        tx,
        "INSERT INTO feed_accounts (feed_n, slug, owner_fp) VALUES ($1, $2, $3) ON CONFLICT (feed_n, slug) DO NOTHING",
        &[&feed_n, &me.slug, &me.fp],
    )
    .await?;
    // a lock, not a write: at REPEATABLE READ (`read`) FOR UPDATE on a row
    // another call changed after this snapshot fails with a serialization
    // error (40001), so the call is retried and its retry sees that receipt.
    // NOT a no-op UPDATE: a second UPDATE of a row this transaction already
    // wrote runs the foreign-key check, whose KEY SHARE on the `feeds` row
    // fails 40001 whenever anyone posted since the snapshot.
    let r = db::query_one(
        tx,
        "SELECT read_through, last_seen_seq FROM feed_accounts WHERE feed_n = $1 AND slug = $2 FOR UPDATE",
        &[&feed_n, &me.slug],
    )
    .await?;
    Ok(AccountRow { read_through: r.get(0), last_seen_seq: r.get(1) })
}

/// [lo, hi] without the sorted `holes`, as inclusive runs.
fn minus(lo: i64, hi: i64, holes: &[i64]) -> Vec<(i64, i64)> {
    let mut out = Vec::new();
    let mut from = lo;
    for h in holes.iter().copied().filter(|h| *h >= lo && *h <= hi) {
        if h > from {
            out.push((from, h - 1));
        }
        from = h + 1;
    }
    if from <= hi {
        out.push((from, hi));
    }
    out
}

/// The prefix and runs with `add` merged in: runs sorted, disjoint and not
/// adjacent, each starting above prefix + 1 (a run reaching the prefix is
/// folded into it). Only numbers marked or already read are covered.
fn union(prefix: i64, runs: &[(i64, i64)], add: &[(i64, i64)]) -> (i64, Vec<(i64, i64)>) {
    let mut all: Vec<(i64, i64)> = runs.iter().chain(add.iter()).copied().filter(|r| r.1 > prefix).map(|(lo, hi)| (lo.max(prefix + 1), hi)).collect();
    all.sort();
    let mut merged: Vec<(i64, i64)> = Vec::new();
    for (lo, hi) in all {
        match merged.last_mut() {
            Some(last) if lo <= last.1 + 1 => last.1 = last.1.max(hi),
            _ => merged.push((lo, hi)),
        }
    }
    let mut prefix = prefix;
    while let Some(first) = merged.first() {
        if first.0 > prefix + 1 {
            break;
        }
        prefix = prefix.max(first.1);
        merged.remove(0);
    }
    (prefix, merged)
}

/// The open gaps (left end, right start) above the prefix: the one between
/// the prefix and the first run, then those between runs.
fn gaps_of(prefix: i64, runs: &[(i64, i64)]) -> Vec<(i64, i64)> {
    let mut out = Vec::new();
    let mut left = prefix;
    for r in runs {
        out.push((left, r.0));
        left = r.1;
    }
    out
}

/// Fold every gap whose `live[i]` is false (it holds no live post).
fn fold(prefix: i64, runs: &[(i64, i64)], live: &[bool]) -> (i64, Vec<(i64, i64)>) {
    let mut add = Vec::new();
    for (i, (l, r)) in gaps_of(prefix, runs).into_iter().enumerate() {
        if !live.get(i).copied().unwrap_or(true) && r > l + 1 {
            add.push((l + 1, r - 1));
        }
    }
    union(prefix, runs, &add)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn union_merges_adjacent_runs_and_folds_into_the_prefix() {
        assert_eq!(union(4, &[(9, 10), (13, 14)], &[(11, 12)]), (4, vec![(9, 14)]));
        assert_eq!(union(4, &[(9, 10)], &[(5, 8)]), (10, vec![]));
        assert_eq!(union(4, &[], &[(3, 3), (6, 6)]), (4, vec![(6, 6)]));
        assert_eq!(union(0, &[], &[]), (0, vec![]));
    }

    #[test]
    fn minus_leaves_the_holes() {
        assert_eq!(minus(5, 12, &[7, 8, 12]), vec![(5, 6), (9, 11)]);
        assert_eq!(minus(5, 6, &[]), vec![(5, 6)]);
        assert_eq!(minus(5, 5, &[5]), vec![]);
    }

    #[test]
    fn fold_closes_only_gaps_without_a_live_post() {
        // gaps: (4, 9) holds a live post, (10, 13) only removed numbers
        assert_eq!(fold(4, &[(9, 10), (13, 14)], &[true, false]), (4, vec![(9, 14)]));
        // the gap above the prefix holds only removed numbers
        assert_eq!(fold(4, &[(9, 10)], &[false]), (10, vec![]));
        assert_eq!(gaps_of(4, &[(9, 10), (13, 14)]), vec![(4, 9), (10, 13)]);
    }
}
