//! `POST /api/feeds/subscribe`: a read that also subscribes (contract A4
//! "Subscribe"; A8; K16). Piece A2.
//!
//! Beyond the selector only `unread_only` (true by default) and `limit` (0
//! to the hub's `max_feed_history`, 32 by default or the cap when lower);
//! anything else is 422, and so is a missing `Idempotency-Key`.
//!
//! Under the feed head lock, atomically: subscribe and list (a fresh
//! subscription samples the boundary H = the head and the change position,
//! and starts a new epoch; subscribing again changes nothing), then select
//! the page as `read` does (A1's read core), mark exactly the returned posts
//! and keep the receipt. Past posts are quiet. The answer never has `newer`,
//! `newer_unread` or `unread_cursor`. Limit 0 returns no posts and marks
//! nothing; everything through H counts as older. A retry with the same key
//! replays the original selection (still visible, with its pre-read flags
//! and fresh counts) and subscribes nothing again.

use std::collections::HashMap;
use std::sync::Arc;

use deadpool_postgres::GenericClient;
use serde_json::{json, Value};

use crate::api::{ok, ApiResult, Hub, Req};
use crate::clock;
use crate::db;
use crate::feeds::admission::{self, Account};
use crate::feeds::cursor::{self, ReadKind};
use crate::feeds::error::FeedError;
use crate::feeds::page::{self, Ask};
use crate::feeds::posts::{self, PostRow};
use crate::feeds::store::{self, FeedRow};
use crate::feeds::visibility::View;
use crate::feeds::{counts, limits, marks, news, ops};

const FIELDS: &[&str] = &["feed_id", "unread_only", "limit"];
const ROUTE: &str = "subscribe";

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn subscribe(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let (me, body) = admission::admit_post(hub, req).await?;
    if let Some(k) = body.keys().find(|k| !FIELDS.contains(&k.as_str())) {
        return Err(FeedError::invalid(format!("subscribe takes only feed_id, unread_only and limit, not {k} (continue with read)")).into());
    }
    let key = ops::idempotency_key(&req.headers)?;
    let slug = match body.get("feed_id") {
        Some(Value::String(s)) if store::valid_slug(s) => s.clone(),
        _ => return Err(FeedError::invalid(store::SLUG_RULE).into()),
    };
    let Ok(cap) = limits::max_feed_history(&hub.cfg) else {
        return Err(FeedError::unavailable("the hub's max_feed_history setting is invalid").into());
    };
    let limit = match body.get("limit") {
        None | Some(Value::Null) => limits::default_limit(cap),
        Some(Value::Number(n)) if !n.is_f64() => match n.as_u64() {
            Some(l) if l <= cap as u64 => l as u32,
            _ => return Err(FeedError::invalid(format!("limit must be a whole number from 0 to {cap}")).into()),
        },
        Some(_) => return Err(FeedError::invalid(format!("limit must be a whole number from 0 to {cap}")).into()),
    };
    let unread_only = match body.get("unread_only") {
        None | Some(Value::Null) => true,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(FeedError::invalid("unread_only must be true or false").into()),
    };
    let args = ops::digest(ROUTE, &json!([slug, unread_only, limit]));
    let view = View::of(hub, &me.slug);

    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    let feed = store::live(&tx, &slug, true).await?;
    if let Some(receipt) = ops::prior(&tx, &me, &key, ROUTE, &args).await? {
        let state = store::account_state(&tx, feed.n, &me).await?;
        let answer = replay(&tx, hub, &me, &feed, &view, &state, &receipt).await?;
        drop(tx);
        admission::seen(hub, &me).await?;
        return ok(answer);
    }
    let changed = start(&tx, &feed, &me).await?;
    let state = store::account_state(&tx, feed.n, &me).await?;
    let mut marked = false;
    let (answer, receipt) = if limit == 0 {
        // live delivery only: everything through H counts as older
        let lo = state.start_seq.unwrap_or(feed.head) + 1;
        let answer = older(&tx, hub, &me, &feed, &view, &state, lo, Vec::new()).await?;
        (answer, json!({ "seqs": [], "read": [], "lo": lo }))
    } else {
        let p = page::select(&tx, &feed, &me, &view, &state, Ask { boundary: None, limit, unread_only }).await?;
        let seqs: Vec<i64> = p.rows.iter().map(|r| r.seq).collect();
        let read: Vec<bool> = p.posts.iter().map(|v| v["read"] == json!(true)).collect();
        let lo = seqs.first().copied().unwrap_or(state.start_seq.unwrap_or(feed.head) + 1);
        // marks: exactly the returned posts, through the one writer of read
        // marks (feed_accounts, then feed_read_ranges), before the receipt
        let m = marks::mark(&tx, &feed, &me, &view, marks::Mark { seqs: &seqs, through: None, inspected: true }, clock::now()).await?;
        marked = m.changed;
        (p.json(&hub.hub_id, &me, &feed.slug, &view), json!({ "seqs": seqs, "read": read, "lo": lo }))
    };
    ops::keep(&tx, &me, &key, ROUTE, &feed.slug, &args, &receipt, clock::now()).await?;
    if changed || marked {
        news::log_state(&tx, &me.slug, &me.fp, feed.n).await?;
    }
    tx.commit().await?;
    if changed || marked {
        news::wake(hub, [me.slug.as_str()]);
    }
    admission::seen(hub, &me).await?;
    ok(answer)
}

/// Subscribe `me` to `feed` (whose head lock the caller holds): a fresh
/// subscription samples H and the change position, lists the feed, moves
/// `rev` and starts a new epoch. Already subscribed: nothing changes. True
/// when the state changed.
async fn start(tx: &impl GenericClient, feed: &FeedRow, me: &Account) -> Result<bool, tokio_postgres::Error> {
    let row = db::query_opt(tx, "SELECT subscribed FROM feed_accounts WHERE feed_n = $1 AND slug = $2 AND owner_fp = $3 FOR UPDATE", &[&feed.n, &me.slug, &me.fp]).await?;
    if row.is_some_and(|r| r.get::<_, bool>(0)) {
        return Ok(false);
    }
    db::execute(
        tx,
        "INSERT INTO feed_accounts (feed_n, slug, owner_fp, subscribed, listed, rev, start_seq, start_change, sub_epoch, subscribed_at)
         VALUES ($1, $2, $3, true, true, 1, $4, $5, 1, $6)
         ON CONFLICT (feed_n, slug) DO UPDATE SET subscribed = true, listed = true, rev = feed_accounts.rev + 1,
           start_seq = $4, start_change = $5, sub_epoch = feed_accounts.sub_epoch + 1, subscribed_at = $6",
        &[&feed.n, &me.slug, &me.fp, &feed.head, &feed.change_seq, &clock::now()],
    )
    .await?;
    Ok(true)
}

/// The answer's counts and continuation below `lo` (the oldest returned
/// post, or H + 1 for an empty page), around `posts`.
#[allow(clippy::too_many_arguments)]
async fn older(c: &impl GenericClient, hub: &Hub, me: &Account, feed: &FeedRow, view: &View, state: &store::AccountState, lo: i64, posts: Vec<Value>) -> Result<Value, tokio_postgres::Error> {
    let more = counts::more(c, feed.n, feed.bounds(), lo).await?;
    let (more_unread, _) = marks::unread_outside(c, feed.n, me, view, state.read_through, lo, i64::MAX).await?;
    let mut v = json!({ "posts": posts, "more": more, "more_unread": more_unread });
    if more > 0 {
        v["before_cursor"] = json!(cursor::read_cursor(ReadKind::Before, &hub.hub_id, me, &feed.slug, view, lo));
    }
    Ok(v)
}

/// A retry: the original selection, still visible, with its pre-read flags,
/// and fresh counts.
async fn replay(c: &impl GenericClient, hub: &Hub, me: &Account, feed: &FeedRow, view: &View, state: &store::AccountState, receipt: &Value) -> Result<Value, tokio_postgres::Error> {
    let seqs: Vec<i64> = receipt["seqs"].as_array().map(|a| a.iter().filter_map(Value::as_i64).collect()).unwrap_or_default();
    let read: Vec<bool> = receipt["read"].as_array().map(|a| a.iter().map(|b| b == &json!(true)).collect()).unwrap_or_default();
    let lo = receipt["lo"].as_i64().unwrap_or(feed.head + 1);
    let flags: HashMap<i64, bool> = seqs.iter().copied().zip(read).collect();
    let rows = if seqs.is_empty() {
        Vec::new()
    } else {
        db::query(
            c,
            &format!("SELECT {} FROM feed_posts p WHERE p.feed_n = $1 AND p.seq = ANY($2) AND p.removed_at IS NULL ORDER BY p.seq", posts::COLS),
            &[&feed.n, &seqs],
        )
        .await?
    };
    let rows: Vec<PostRow> = rows.iter().map(PostRow::read).filter(|p| view.sees(&p.from)).collect();
    let rendered = posts::render(c, feed.n, &feed.slug, &rows, view, &flags).await?;
    older(c, hub, me, feed, view, state, lo, rendered).await
}
