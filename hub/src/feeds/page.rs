//! The read core: one page of a feed's posts for one reader, with the
//! counts and continuations of contract A2/A3 "Read". `read` (A1) and
//! `subscribe` (A2) both build their answers here, on the caller's
//! transaction, so the selection, the marks and the receipt commit together.
//! That transaction is one snapshot (contract A2): `read` runs it at
//! REPEATABLE READ, `subscribe` under the feed head lock, which every post
//! and withdrawal takes.
//!
//! Pages walk backwards: the newest eligible posts below the exclusive
//! boundary (the head when there is no cursor), oldest first inside. A page
//! ends at `limit`, or early before the next whole post would pass the
//! 256 KiB bound (a first post alone above it comes whole), or when it has
//! looked at `SCAN_BUDGET` rows without filling (a reader whose blocks hide
//! a long run): the continuation then resumes exactly where it stopped.

use deadpool_postgres::GenericClient;
use serde_json::{json, Value};

use super::admission::Account;
use super::counts;
use super::cursor::{self, ReadKind};
use super::limits::{PAGE_BYTES, SCAN_BUDGET};
use super::marks;
use super::posts::{self, PostRow};
use super::store::{AccountState, FeedRow};
use super::visibility::View;
use crate::db;

/// Test builds only (feature `test-clock`): pause a `read` of one feed
/// between its first statement and the page, so a test can commit a post in
/// between (tests/feeds_snapshot.rs).
#[cfg(feature = "test-clock")]
pub mod test_hook {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use tokio::sync::Notify;

    static ARMED: Mutex<Option<HashMap<String, (Arc<Notify>, Arc<Notify>)>>> = Mutex::new(None);

    /// The next read of `feed` signals `reached` after reading the feed row
    /// and waits for `go`.
    pub fn arm(feed: &str, reached: Arc<Notify>, go: Arc<Notify>) {
        ARMED.lock().unwrap().get_or_insert_with(HashMap::new).insert(feed.to_string(), (reached, go));
    }

    pub async fn pause(feed: &str) {
        let armed = ARMED.lock().unwrap().as_mut().and_then(|m| m.remove(feed));
        if let Some((reached, go)) = armed {
            reached.notify_one();
            go.notified().await;
        }
    }
}

/// What a page asks for.
#[derive(Clone, Copy, Debug)]
pub struct Ask {
    /// the exclusive boundary from a cursor; None for the newest page
    pub boundary: Option<i64>,
    pub limit: u32,
    /// only the reader's unread posts (hand-in 2)
    pub unread_only: bool,
}

/// One page: its posts, oldest first, and its counts.
#[derive(Debug)]
pub struct Page {
    pub rows: Vec<PostRow>,
    pub posts: Vec<Value>,
    pub more: i64,
    pub more_unread: i64,
    /// `newer` and `newer_unread`: positioned pages only
    pub newer: Option<(i64, i64)>,
    /// the exclusive boundary for `before_cursor`, when there is one
    pub before: Option<i64>,
}

/// Select a page of `feed` for `me` (state `state`, view `view`).
pub async fn select(c: &impl GenericClient, feed: &FeedRow, me: &Account, view: &View, state: &AccountState, ask: Ask) -> Result<Page, tokio_postgres::Error> {
    let top = ask.boundary.unwrap_or(feed.head + 1).min(feed.head + 1);
    let window_lo = (feed.floor + 1).max(top - SCAN_BUDGET);
    let allow = view.allow().cloned();
    let rows = db::query(
        c,
        &format!(
            "SELECT {} FROM feed_posts p
              WHERE p.feed_n = $1 AND p.seq < $2 AND p.seq >= $3 AND p.removed_at IS NULL AND {}
              ORDER BY p.seq DESC LIMIT $4",
            posts::COLS,
            View::sql("p.from_slug", 5, 6, 7)
        ),
        &[&feed.n, &top, &window_lo, &(ask.limit as i64), &me.slug, view.hidden(), &allow],
    )
    .await?;
    let rows: Vec<PostRow> = rows.iter().map(PostRow::read).collect();
    let keyed: Vec<(i64, &str, &str)> = rows.iter().map(|p| (p.seq, p.from.as_str(), p.from_fp.as_str())).collect();
    let flags = marks::flags(c, feed.n, me, state.read_through, &keyed).await?;
    let rendered = posts::render(c, feed.n, &feed.slug, &rows, view, &flags).await?;
    // newest first: keep whole posts while they fit
    let mut used = 0usize;
    let mut keep = 0usize;
    for p in &rendered {
        let size = serde_json::to_vec(p).map(|v| v.len()).unwrap_or(0) + 1;
        if keep > 0 && used + size > PAGE_BYTES {
            break;
        }
        used += size;
        keep += 1;
    }
    let mut kept_rows: Vec<PostRow> = rows.into_iter().take(keep).collect();
    let mut kept: Vec<Value> = rendered.into_iter().take(keep).collect();
    kept_rows.reverse();
    kept.reverse();
    let b = feed.bounds();
    let positioned = ask.boundary.is_some();
    let (lo, hi, exhausted) = match (kept_rows.first(), kept_rows.last()) {
        (Some(o), Some(n)) => (o.seq, n.seq, false),
        // an empty page: stopped by the scan budget, or nothing left
        _ if window_lo > feed.floor + 1 => (window_lo, top - 1, false),
        _ => (top, top - 1, true),
    };
    let more = if exhausted { 0 } else { counts::more(c, feed.n, b, lo).await? };
    let newer = if positioned { Some(counts::newer(c, feed.n, b, hi).await?) } else { None };
    let (more_unread, newer_unread) = {
        let older_from = if exhausted { 1 } else { lo };
        let newer_from = if positioned { hi } else { i64::MAX };
        marks::unread_outside(c, feed.n, me, view, state.read_through, older_from, newer_from).await?
    };
    Ok(Page {
        rows: kept_rows,
        posts: kept,
        more,
        more_unread,
        newer: newer.map(|n| (n, newer_unread)),
        before: (more > 0).then_some(lo),
    })
}

impl Page {
    /// The answer's fields: `posts`, `more`, `more_unread`, then `newer` and
    /// `newer_unread` on a positioned page and `before_cursor` when there is
    /// more behind.
    pub fn json(&self, hub_id: &str, me: &Account, feed: &str, view: &View) -> Value {
        let mut v = json!({ "posts": self.posts, "more": self.more, "more_unread": self.more_unread });
        if let Some((n, nu)) = self.newer {
            v["newer"] = json!(n);
            v["newer_unread"] = json!(nu);
        }
        if let Some(b) = self.before {
            v["before_cursor"] = json!(cursor::read_cursor(ReadKind::Before, hub_id, me, feed, view, b));
        }
        v
    }
}
