//! The shared counts `more` and `newer` (contract A2, "Counts on post pages"
//! and "Estimated cost"; clarification K2): retained posts older or newer
//! than a page, the same for every reader. Withdrawn posts are left out,
//! expired ones are gone; posts hidden from one reader by a block or
//! lockdown are counted.
//!
//! `feed_removal_tree` is a Fenwick tree over a feed's post seqs counting
//! its withdrawn posts: W(s) = such posts with seq <= s, in one
//! statement over at most 40 primary-key rows. With e = `floor_seq` (every
//! post at or below it expired and deleted):
//!   more  = (lo - 1) - e - (W(lo - 1) - W(e))       (0 when lo - 1 <= e)
//!   newer = head - hi - (removed_total - W(hi))
//! A removal is written under the feed head lock (`add_removal`).

use deadpool_postgres::GenericClient;

use crate::db;

/// The tree's capacity: seqs 1..=2^40 per feed.
pub const CAPACITY: i64 = 1 << 40;

/// The nodes whose sum is W(s).
fn prefix_nodes(s: i64) -> Vec<i64> {
    let mut out = Vec::new();
    let mut i = s.min(CAPACITY);
    while i > 0 {
        out.push(i);
        i -= i & i.wrapping_neg();
    }
    out
}

/// The nodes a removal of `s` adds to.
fn update_nodes(s: i64) -> Vec<i64> {
    let mut out = Vec::new();
    let mut i = s;
    while i >= 1 && i <= CAPACITY {
        out.push(i);
        i += i & i.wrapping_neg();
    }
    out
}

/// W(s): withdrawn posts of `feed_n` with seq <= s.
pub async fn removed_through(c: &impl GenericClient, feed_n: i64, s: i64) -> Result<i64, tokio_postgres::Error> {
    if s <= 0 {
        return Ok(0);
    }
    let nodes = prefix_nodes(s);
    let row = db::query_one(c, "SELECT COALESCE(sum(removed), 0)::bigint FROM feed_removal_tree WHERE feed_n = $1 AND node = ANY($2)", &[&feed_n, &nodes]).await?;
    Ok(row.get(0))
}

/// Record that post `seq` of `feed_n` was withdrawn: the tree and
/// `feeds.removed_total`. The caller holds the feed head lock and has set
/// the post's tombstone; it calls this once per post.
pub async fn add_removal(tx: &impl GenericClient, feed_n: i64, seq: i64) -> Result<(), tokio_postgres::Error> {
    add_removals(tx, feed_n, seq, 1).await
}

/// `k` withdrawn posts counted at `seq`: one that was withdrawn, or the numbers left out below
/// `seq` after a restore (`crate::restored`), where no post is.
pub async fn add_removals(tx: &impl GenericClient, feed_n: i64, seq: i64, k: i64) -> Result<(), tokio_postgres::Error> {
    let nodes = update_nodes(seq);
    db::execute(
        tx,
        "INSERT INTO feed_removal_tree (feed_n, node, removed) SELECT $1, u, $3 FROM unnest($2::bigint[]) AS u
         ON CONFLICT (feed_n, node) DO UPDATE SET removed = feed_removal_tree.removed + EXCLUDED.removed",
        &[&feed_n, &nodes, &k],
    )
    .await?;
    db::execute(tx, "UPDATE feeds SET removed_total = removed_total + $2 WHERE n = $1", &[&feed_n, &k]).await?;
    Ok(())
}

/// What a feed's counts need from its row.
#[derive(Clone, Copy, Debug)]
pub struct Bounds {
    pub head: i64,
    pub floor: i64,
    pub removed_total: i64,
}

/// `more`: retained posts strictly older than `lo` (the oldest returned
/// post, or the exclusive boundary of an empty page).
pub async fn more(c: &impl GenericClient, feed_n: i64, b: Bounds, lo: i64) -> Result<i64, tokio_postgres::Error> {
    let below = lo - 1;
    if below <= b.floor {
        return Ok(0);
    }
    let w = removed_through(c, feed_n, below).await? - removed_through(c, feed_n, b.floor).await?;
    Ok((below - b.floor - w).max(0))
}

/// `newer`: retained posts strictly newer than `hi` (the newest returned
/// post, or the boundary below an empty positioned page).
pub async fn newer(c: &impl GenericClient, feed_n: i64, b: Bounds, hi: i64) -> Result<i64, tokio_postgres::Error> {
    if hi >= b.head {
        return Ok(0);
    }
    let hi = hi.max(b.floor);
    let w = b.removed_total - removed_through(c, feed_n, hi).await?;
    Ok((b.head - hi - w).max(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The tree's sums equal a plain count for every prefix.
    #[test]
    fn fenwick_paths_add_up() {
        let removed = [3i64, 4, 9, 16, 17, 31, 64];
        let mut tree = std::collections::HashMap::<i64, i64>::new();
        for &s in &removed {
            for n in update_nodes(s) {
                *tree.entry(n).or_default() += 1;
            }
        }
        for s in 0..=70 {
            let w: i64 = prefix_nodes(s).iter().map(|n| tree.get(n).copied().unwrap_or(0)).sum();
            assert_eq!(w, removed.iter().filter(|&&r| r <= s).count() as i64, "W({s})");
        }
        assert!(update_nodes(1).len() <= 41);
        assert!(prefix_nodes(CAPACITY - 1).len() <= 40);
    }
}
