//! `POST /api/feeds/read`: a page of posts (contract A3 "Read"; A8). Beyond
//! the selector, only `cursor`, `unread_only` and `limit` (1 to the hub's
//! `max_feed_history`, 32 by default or the cap when lower); anything else
//! is 422. The `Idempotency-Key` header is required (clarification K16).
//! Piece A1.

use std::sync::Arc;

use serde_json::Value;

use crate::api::{ok, ApiResult, Hub, Req};
use crate::feeds::admission;
use crate::feeds::cursor;
use crate::feeds::error::FeedError;
use crate::feeds::limits;
use crate::feeds::ops;
use crate::feeds::page::{self, Ask};
use crate::feeds::store;
use crate::feeds::visibility::View;

const FIELDS: &[&str] = &["feed_id", "cursor", "unread_only", "limit"];

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn read(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let (me, body) = admission::admit_post(hub, req).await?;
    if let Some(k) = body.keys().find(|k| !FIELDS.contains(&k.as_str())) {
        return Err(FeedError::invalid(format!("read takes only feed_id, cursor, unread_only and limit, not {k}")).into());
    }
    let _key = ops::idempotency_key(&req.headers)?;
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
    if unread_only {
        return Err(FeedError::not_implemented("unread_only", "A1 hand-in 2").into());
    }
    let view = View::of(hub, &me.slug);
    let boundary = match &raw_cursor {
        None => None,
        Some(c) => Some(cursor::read_boundary(c, &hub.hub_id, &me, &slug, &view)?.1),
    };
    let mut c = hub.db.get().await?;
    // contract A2: one answer is one snapshot, so the head, the page, its
    // flags and every count agree (a post committing meanwhile is in none)
    let tx = c.build_transaction().isolation_level(tokio_postgres::IsolationLevel::RepeatableRead).read_only(true).start().await?;
    let (feed, state) = store::live_with_state(&tx, &slug, &me).await?;
    #[cfg(feature = "test-clock")]
    page::test_hook::pause(&feed.slug).await;
    let p = page::select(&tx, &feed, &me, &view, &state, Ask { boundary, limit, unread_only }).await?;
    let answer = p.json(&hub.hub_id, &me, &feed.slug, &view);
    tx.commit().await?;
    drop(c);
    admission::seen(hub, &me).await?;
    ok(answer)
}
