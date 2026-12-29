//! The read core: one page of a feed's posts for one reader, with the
//! counts and continuations of contract A2/A3 "Read". `read` (A1),
//! `subscribe` (A2) and `send` with `return_unread` (A1) all build their
//! answers here, on the caller's transaction, so the selection, the marks
//! and the receipt commit together. That transaction is one snapshot
//! (contract A2): `read` runs it at REPEATABLE READ, `subscribe` and `send`
//! under the feed head lock, which every post and withdrawal takes.
//!
//! Pages walk backwards: the newest eligible posts below the exclusive
//! boundary (the head when there is no cursor), oldest first inside. A page
//! ends at `limit`, or early before the next whole post would pass the
//! 256 KiB bound (a first post alone above it comes whole), or when it has
//! looked at `SCAN_BUDGET` rows without filling (a reader whose blocks hide
//! a long run): the continuation then resumes exactly where it stopped.
//!
//! A marking call keeps `Page::receipt` with its retry key; a retry answers
//! `replay`: the original selection still visible, with its pre-read flags
//! and fresh counts, and marks nothing (contract A3, clarification P5).

use std::collections::HashMap;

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
/// between its first statement and the page, so a test can commit a post or
/// a second read in between (tests/feeds_snapshot.rs).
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

    static FAILS: Mutex<Option<HashMap<String, u32>>> = Mutex::new(None);

    /// The next `n` tries of a read of `feed` fail with a serialization
    /// error (SQLSTATE 40001) raised in their transaction.
    pub fn fail(feed: &str, n: u32) {
        FAILS.lock().unwrap().get_or_insert_with(HashMap::new).insert(feed.to_string(), n);
    }

    /// Whether this try of a read of `feed` is to fail (and count it).
    pub fn take_failure(feed: &str) -> bool {
        let mut g = FAILS.lock().unwrap();
        match g.as_mut().and_then(|m| m.get_mut(feed)) {
            Some(n) if *n > 0 => {
                *n -= 1;
                true
            }
            _ => false,
        }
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
    /// only the reader's unread posts
    pub unread_only: bool,
    /// answer `newer`/`newer_unread` (a read with a cursor) and
    /// `unread_cursor` (an ordinary read); subscribe and send ask neither
    pub read_extras: bool,
}

/// Where a page stands: its bounds after the byte cut.
#[derive(Clone, Copy, Debug)]
struct Bounds {
    lo: i64,
    hi: i64,
    /// nothing eligible is left below the page
    exhausted: bool,
}

/// One page: its posts, oldest first, and its counts.
#[derive(Debug)]
pub struct Page {
    pub rows: Vec<PostRow>,
    pub posts: Vec<Value>,
    /// the pre-read flag of each returned post, by seq
    pub flags: HashMap<i64, bool>,
    pub more: i64,
    pub more_unread: i64,
    /// `newer` and `newer_unread`: positioned reads only
    pub newer: Option<(i64, i64)>,
    /// the exclusive boundary for `before_cursor`, when there is one
    pub before: Option<i64>,
    /// the exclusive boundary for `unread_cursor`, when there is one
    pub unread: Option<i64>,
    ask: Ask,
    bounds: Bounds,
}

/// The unread condition on `p`, for the reader `$me` (address) / `$fp`
/// (owner) with prefix `$rt`.
fn unread_sql(me: usize, fp: usize, rt: usize) -> String {
    format!(
        "p.seq > ${rt} AND (p.from_slug <> ${me} OR p.from_fp <> ${fp})
         AND NOT EXISTS (SELECT 1 FROM feed_read_ranges r WHERE r.feed_n = p.feed_n AND r.slug = ${me} AND r.lo <= p.seq AND p.seq <= r.hi)"
    )
}

/// Select a page of `feed` for `me` (state `state`, view `view`). It marks
/// nothing; the caller marks `rows` (`marks::mark`).
pub async fn select(c: &impl GenericClient, feed: &FeedRow, me: &Account, view: &View, state: &AccountState, ask: Ask) -> Result<Page, tokio_postgres::Error> {
    let top = ask.boundary.unwrap_or(feed.head + 1).min(feed.head + 1);
    // an unread page needs nothing at or below the read prefix
    let floor = if ask.unread_only { feed.floor.max(state.read_through) } else { feed.floor };
    // the scan budget counts posts, not numbers: some are left out after a restore (`crate::restored`),
    // and a page that ended among those would neither show the older posts nor count them right
    let mut window_lo = floor + 1;
    if top - SCAN_BUDGET > window_lo {
        let last = db::query_opt(
            c,
            &format!("SELECT seq FROM feed_posts WHERE feed_n = $1 AND seq < $2 AND seq > $3 ORDER BY seq DESC OFFSET {} LIMIT 1", SCAN_BUDGET - 1),
            &[&feed.n, &top, &floor],
        )
        .await?;
        window_lo = last.map_or(window_lo, |r| r.get(0));
    }
    let allow = view.allow().cloned();
    let limit = ask.limit as i64;
    let rows = if ask.unread_only {
        db::query(
            c,
            &format!(
                "SELECT {} FROM feed_posts p
                  WHERE p.feed_n = $1 AND p.seq < $2 AND p.seq >= $3 AND p.removed_at IS NULL AND {} AND {}
                  ORDER BY p.seq DESC LIMIT $4",
                posts::COLS,
                View::sql("p.from_slug", 5, 6, 7),
                unread_sql(5, 8, 9)
            ),
            &[&feed.n, &top, &window_lo, &limit, &me.slug, view.hidden(), &allow, &me.fp, &state.read_through],
        )
        .await?
    } else {
        db::query(
            c,
            &format!(
                "SELECT {} FROM feed_posts p
                  WHERE p.feed_n = $1 AND p.seq < $2 AND p.seq >= $3 AND p.removed_at IS NULL AND {}
                  ORDER BY p.seq DESC LIMIT $4",
                posts::COLS,
                View::sql("p.from_slug", 5, 6, 7)
            ),
            &[&feed.n, &top, &window_lo, &limit, &me.slug, view.hidden(), &allow],
        )
        .await?
    };
    let rows: Vec<PostRow> = rows.iter().map(PostRow::read).collect();
    let keyed: Vec<(i64, &str, &str)> = rows.iter().map(|p| (p.seq, p.from.as_str(), p.from_fp.as_str())).collect();
    let flags = marks::flags(c, feed.n, me, state.read_through, &keyed).await?;
    let rendered = posts::render(c, feed.n, &feed.slug, &rows, view, me, &flags).await?;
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
    let flags: HashMap<i64, bool> = kept_rows.iter().map(|r| (r.seq, flags.get(&r.seq).copied().unwrap_or(false))).collect();
    let bounds = match (kept_rows.first(), kept_rows.last()) {
        (Some(o), Some(n)) => Bounds { lo: o.seq, hi: n.seq, exhausted: false },
        // an empty page: stopped by the scan budget, or nothing left
        _ if window_lo > floor + 1 => Bounds { lo: window_lo, hi: top - 1, exhausted: false },
        _ => Bounds { lo: top, hi: top - 1, exhausted: true },
    };
    finish(c, feed, me, view, state, ask, bounds, kept_rows, kept, flags).await
}

/// The counts and continuations of a page with these bounds, as of now.
#[allow(clippy::too_many_arguments)]
async fn finish(
    c: &impl GenericClient,
    feed: &FeedRow,
    me: &Account,
    view: &View,
    state: &AccountState,
    ask: Ask,
    bounds: Bounds,
    rows: Vec<PostRow>,
    posts: Vec<Value>,
    flags: HashMap<i64, bool>,
) -> Result<Page, tokio_postgres::Error> {
    let b = feed.bounds();
    let Bounds { lo, hi, exhausted } = bounds;
    let positioned = ask.read_extras && ask.boundary.is_some();
    let more = if exhausted { 0 } else { counts::more(c, feed.n, b, lo).await? };
    let newer = if positioned { Some(counts::newer(c, feed.n, b, hi).await?) } else { None };
    let older_from = if exhausted { 1 } else { lo };
    let newer_from = if positioned { hi } else { i64::MAX };
    let (more_unread, newer_unread, newest_older_unread) = marks::unread_outside(c, feed.n, me, view, state.read_through, older_from, newer_from).await?;
    // the unread shortcut (contract A3 "Skip to older unread posts"): only on
    // an ordinary read, when the nearest older visible post is already read
    let unread = if ask.read_extras && !ask.unread_only && more_unread > 0 {
        let allow = view.allow().cloned();
        let nearest: Option<i64> = db::query_one(
            c,
            &format!(
                "SELECT max(p.seq) FROM feed_posts p WHERE p.feed_n = $1 AND p.seq < $2 AND p.seq > $3 AND p.removed_at IS NULL AND {}",
                View::sql("p.from_slug", 4, 5, 6)
            ),
            &[&feed.n, &lo, &feed.floor, &me.slug, view.hidden(), &allow],
        )
        .await?
        .get(0);
        match newest_older_unread {
            Some(u) if nearest != Some(u) => Some(u + 1),
            _ => None,
        }
    } else {
        None
    };
    let before = (more > 0 || (ask.unread_only && more_unread > 0)).then_some(lo);
    Ok(Page { rows, posts, flags, more, more_unread, newer: newer.map(|n| (n, newer_unread)), before, unread, ask, bounds })
}

impl Page {
    /// The answer's fields: `posts`, `more`, `more_unread`, then `newer` and
    /// `newer_unread` on a positioned read, `before_cursor` and
    /// `unread_cursor` when there are.
    pub fn json(&self, hub_id: &str, me: &Account, feed: &str, view: &View) -> Value {
        let mut v = json!({ "posts": self.posts, "more": self.more, "more_unread": self.more_unread });
        if let Some((n, nu)) = self.newer {
            v["newer"] = json!(n);
            v["newer_unread"] = json!(nu);
        }
        if let Some(b) = self.before {
            v["before_cursor"] = json!(cursor::read_cursor(ReadKind::Before, hub_id, me, feed, view, b));
        }
        if let Some(u) = self.unread {
            v["unread_cursor"] = json!(cursor::read_cursor(ReadKind::Unread, hub_id, me, feed, view, u));
        }
        v
    }

    /// The seqs of the returned posts, oldest first (what the caller marks).
    pub fn seqs(&self) -> Vec<i64> {
        self.rows.iter().map(|r| r.seq).collect()
    }

    /// What a retry needs to answer this page again: the selection, its
    /// pre-read flags and its bounds. Internal: kept in `feed_ops.receipt`,
    /// never on the wire as such.
    pub fn receipt(&self) -> Value {
        let seqs = self.seqs();
        let read: Vec<bool> = seqs.iter().map(|s| self.flags.get(s).copied().unwrap_or(false)).collect();
        json!({
            "seqs": seqs,
            "read": read,
            "lo": self.bounds.lo,
            "hi": self.bounds.hi,
            "exhausted": self.bounds.exhausted,
            "boundary": self.ask.boundary,
            "limit": self.ask.limit,
            "unread_only": self.ask.unread_only,
            "read_extras": self.ask.read_extras,
        })
    }
}

/// A retry's answer: the original selection still visible, with its
/// pre-read flags and fresh counts through the original bounds. It marks
/// nothing. None when `receipt` is not a page receipt.
pub async fn replay(c: &impl GenericClient, feed: &FeedRow, me: &Account, view: &View, state: &AccountState, receipt: &Value) -> Result<Option<Page>, tokio_postgres::Error> {
    let num = |k: &str| receipt.get(k).and_then(Value::as_i64);
    let (Some(seqs), Some(read), Some(lo), Some(hi), Some(exhausted), Some(limit), Some(unread_only), Some(read_extras)) = (
        receipt.get("seqs").and_then(Value::as_array),
        receipt.get("read").and_then(Value::as_array),
        num("lo"),
        num("hi"),
        receipt.get("exhausted").and_then(Value::as_bool),
        num("limit"),
        receipt.get("unread_only").and_then(Value::as_bool),
        receipt.get("read_extras").and_then(Value::as_bool),
    ) else {
        return Ok(None);
    };
    let seqs: Vec<i64> = seqs.iter().filter_map(Value::as_i64).collect();
    let flags: HashMap<i64, bool> = seqs.iter().zip(read.iter()).map(|(s, r)| (*s, r.as_bool().unwrap_or(false))).collect();
    let allow = view.allow().cloned();
    let rows = db::query(
        c,
        &format!(
            "SELECT {} FROM feed_posts p
              WHERE p.feed_n = $1 AND p.seq = ANY($2) AND p.seq > $3 AND p.removed_at IS NULL AND {}
              ORDER BY p.seq",
            posts::COLS,
            View::sql("p.from_slug", 4, 5, 6)
        ),
        &[&feed.n, &seqs, &feed.floor, &me.slug, view.hidden(), &allow],
    )
    .await?;
    let rows: Vec<PostRow> = rows.iter().map(PostRow::read).collect();
    let rendered = posts::render(c, feed.n, &feed.slug, &rows, view, me, &flags).await?;
    let flags: HashMap<i64, bool> = rows.iter().map(|r| (r.seq, flags.get(&r.seq).copied().unwrap_or(false))).collect();
    let ask = Ask { boundary: num("boundary"), limit: limit as u32, unread_only, read_extras };
    finish(c, feed, me, view, state, ask, Bounds { lo, hi, exhausted }, rows, rendered, flags).await.map(Some)
}
