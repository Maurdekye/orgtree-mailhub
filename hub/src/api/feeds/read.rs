//! `POST /api/feeds/read`: a page of posts, marked read (contract A3
//! "Read"; A8; clarifications K16, K35, P5). Beyond the selector, only
//! `cursor`, `unread_only` and `limit` (1 to the hub's `max_feed_history`,
//! 32 by default or the cap when lower); anything else is 422. The
//! `Idempotency-Key` header is required (K16). Piece A1.
//!
//! One REPEATABLE READ transaction is the answer's snapshot (contract A2).
//! It reads the feed and the caller's state, takes the caller's account row
//! FOR UPDATE (lock step 3; a row an overlapping call of the same account
//! changed since the snapshot fails with a serialization error), looks the
//! key up, selects,
//! marks exactly the returned posts (`marks::mark`, which also moves the
//! position, K35), keeps the receipt and logs the `state` hint last. A
//! serialization failure retries the whole transaction a bounded number of
//! times (then 503 `feed_unavailable`, the same key may be sent again); a
//! retry of a call that committed meanwhile finds its receipt and replays it
//! (the original selection still visible, its pre-read flags, fresh counts,
//! no second batch).

use std::sync::Arc;

use serde_json::{json, Value};
use tokio_postgres::error::SqlState;

use crate::api::{ok, ApiError, ApiResult, Hub, Req};
use crate::clock;
use crate::feeds::admission::{self, Account};
use crate::feeds::cursor;
use crate::feeds::error::{Conflict, FeedError};
use crate::feeds::limits;
use crate::feeds::marks::{self, Mark};
use crate::feeds::news;
use crate::feeds::ops;
use crate::feeds::page::{self, Ask};
use crate::feeds::store;
use crate::feeds::visibility::View;

const ROUTE: &str = "read";
const FIELDS: &[&str] = &["feed_id", "cursor", "unread_only", "limit"];
/// How often an overlapping read of one account is tried in all.
const ATTEMPTS: u32 = 5;

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn read(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let (me, body) = admission::admit_post(hub, req).await?;
    if let Some(k) = body.keys().find(|k| !FIELDS.contains(&k.as_str())) {
        return Err(FeedError::invalid(format!("read takes only feed_id, cursor, unread_only and limit, not {k}")).into());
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
            Some(l) if l >= 1 && l <= cap as u64 => l as u32,
            _ => return Err(FeedError::invalid(format!("limit must be a whole number from 1 to {cap}")).into()),
        },
        Some(_) => return Err(FeedError::invalid(format!("limit must be a whole number from 1 to {cap}")).into()),
    };
    let unread_only = match body.get("unread_only") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(FeedError::invalid("unread_only must be true or false").into()),
    };
    let raw_cursor = match body.get("cursor") {
        None | Some(Value::Null) => None,
        Some(Value::String(c)) => Some(c.clone()),
        Some(_) => return Err(FeedError::invalid("malformed cursor").into()),
    };
    let view = View::of(hub, &me.slug);
    let boundary = match &raw_cursor {
        None => None,
        Some(c) => Some(cursor::read_boundary(c, &hub.hub_id, &me, &slug, &view)?.1),
    };
    let args = ops::digest(ROUTE, &json!([slug, raw_cursor, unread_only, limit]));
    let ask = Ask { boundary, limit, unread_only, read_extras: true };
    let mut tries = 0;
    let (answer, logged) = loop {
        tries += 1;
        match attempt(hub, &me, &view, &slug, &key, &args, ask).await {
            Err(e) if serialization_failure(&e) => {
                if tries < ATTEMPTS {
                    continue;
                }
                // the request is fine and can be sent again with its key
                return Err(FeedError::unavailable("the feed is busy; send the read again with the same Idempotency-Key").into());
            }
            other => break other?,
        }
    };
    if logged {
        news::wake(hub, [me.slug.as_str()]);
    }
    admission::seen(hub, &me).await?;
    ok(answer)
}

/// One try of the whole transaction: the answer, and whether it logged a
/// `state` hint (so the caller wakes the address after the commit).
async fn attempt(hub: &Arc<Hub>, me: &Account, view: &View, slug: &str, key: &str, args: &[u8], ask: Ask) -> Result<(Value, bool), ApiError> {
    let mut c = hub.db.get().await?;
    let tx = c.build_transaction().isolation_level(tokio_postgres::IsolationLevel::RepeatableRead).start().await?;
    let (feed, _) = store::live_with_state(&tx, slug, me).await?;
    #[cfg(feature = "test-clock")]
    page::test_hook::pause(&feed.slug).await;
    #[cfg(feature = "test-clock")]
    if page::test_hook::take_failure(&feed.slug) {
        crate::db::execute(&tx, "DO $$ BEGIN RAISE EXCEPTION 'test collision' USING ERRCODE = '40001'; END $$", &[]).await?;
    }
    // lock step 3, then the receipt
    marks::lock_account(&tx, feed.n, me).await?;
    let state = store::account_state(&tx, feed.n, me).await?;
    if let Some(receipt) = ops::prior(&tx, me, key, ROUTE, args).await? {
        let Some(p) = page::replay(&tx, &feed, me, view, &state, &receipt).await? else {
            return Err(FeedError::conflict(Conflict::Operation, "this Idempotency-Key was already used for a different request").into());
        };
        let answer = p.json(&hub.hub_id, me, &feed.slug, view);
        tx.commit().await?;
        return Ok((answer, false));
    }
    let p = page::select(&tx, &feed, me, view, &state, ask).await?;
    let seqs = p.seqs();
    let marked = marks::mark(&tx, &feed, me, view, Mark { seqs: &seqs, through: None, inspected: false }, clock::now()).await?;
    let answer = p.json(&hub.hub_id, me, &feed.slug, view);
    // the same key kept for another feed at the same moment: 409 operation
    if !ops::keep_raw(&tx, me, key, ROUTE, &feed.slug, args, &p.receipt(), clock::now()).await? {
        return Err(FeedError::conflict(Conflict::Operation, "this Idempotency-Key was already used for a different request").into());
    }
    // lock step 7, last
    if marked.changed {
        news::log_state(&tx, &me.slug, &me.fp, feed.n).await?;
    }
    tx.commit().await?;
    Ok((answer, marked.changed))
}

/// A REPEATABLE READ conflict with an overlapping call (SQLSTATE 40001).
fn serialization_failure(e: &ApiError) -> bool {
    match e {
        ApiError::Internal(a) => a.downcast_ref::<tokio_postgres::Error>().and_then(|e| e.code()) == Some(&SqlState::T_R_SERIALIZATION_FAILURE),
        _ => false,
    }
}
