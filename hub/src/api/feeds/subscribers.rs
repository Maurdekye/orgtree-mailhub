//! `GET /api/feeds/subscribers`: who subscribes to a feed, as the caller
//! sees it (contract A3 "List subscribers"). Piece A2.
//!
//! Query: the selector, `feed_id`, optional `limit` (1 to 100, 50 by
//! default) and `cursor`. Each subscribed address once, with the same
//! public owner reference as its posts (`{"from", "author_ref"}`), ordered by
//! address; the caller's blocks and lockdown apply before counting and
//! paging, and `count` is what this caller sees. Inspectors never appear;
//! zero-history subscriptions do. No side effects.

use std::sync::Arc;

use serde_json::{json, Map, Value};

use super::delivery::{decode, encode, scope};
use crate::api::{ok, ApiResult, Hub, Req};
use crate::db;
use crate::feeds::admission;
use crate::feeds::error::FeedError;
use crate::feeds::limits::{LIST_DEFAULT, LIST_MAX};
use crate::feeds::posts;
use crate::feeds::store;
use crate::feeds::visibility::View;

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn subscribers(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let me = admission::admit_query(hub, req).await?;
    let slug = match req.query("feed_id") {
        Some(s) if store::valid_slug(s) => s.to_string(),
        _ => return Err(FeedError::invalid(store::SLUG_RULE).into()),
    };
    let limit = match req.query("limit") {
        None => LIST_DEFAULT,
        Some(l) => match l.parse::<i64>() {
            Ok(n) if (1..=LIST_MAX).contains(&n) && l.bytes().all(|b| b.is_ascii_digit()) => n,
            _ => return Err(FeedError::invalid(format!("limit must be a whole number from 1 to {LIST_MAX}")).into()),
        },
    };
    let view = View::of(hub, &me.slug);
    let after = match req.query("cursor") {
        None => String::new(),
        Some(raw) => {
            let (_, m) = decode(raw, &['S'], &hub.hub_id, &me)?;
            let (Some(f), Some(s), Some(k)) = (m.get("f").and_then(Value::as_str), m.get("s").and_then(Value::as_str), m.get("k").and_then(Value::as_str)) else {
                return Err(FeedError::invalid("malformed cursor").into());
            };
            if f != slug || s != view.scope() {
                return Err(scope().into());
            }
            k.to_string()
        }
    };
    let c = hub.db.get().await?;
    let feed = store::live(&c, &slug, false).await?;
    let filter = View::sql("a.slug", 2, 3, 4);
    let count: i64 = db::query_one(
        &c,
        &format!("SELECT count(*) FROM feed_accounts a WHERE a.feed_n = $1 AND a.subscribed AND {filter}"),
        &[&feed.n, &me.slug, view.hidden(), &view.allow()],
    )
    .await?
    .get(0);
    let rows = db::query(
        &c,
        &format!(
            "SELECT a.slug, a.owner_fp FROM feed_accounts a
              WHERE a.feed_n = $1 AND a.subscribed AND {filter} AND a.slug > $5
              ORDER BY a.slug LIMIT $6"
        ),
        &[&feed.n, &me.slug, view.hidden(), &view.allow(), &after, &(limit + 1)],
    )
    .await?;
    drop(c);
    let more = rows.len() as i64 > limit;
    let page = &rows[..rows.len().min(limit as usize)];
    let items: Vec<Value> = page
        .iter()
        .map(|r| {
            let (from, fp): (String, String) = (r.get(0), r.get(1));
            json!({ "from": from, "author_ref": posts::author_ref(&from, &fp) })
        })
        .collect();
    let next = match (more, page.last()) {
        (true, Some(last)) => {
            let mut m = Map::new();
            m.insert("f".into(), json!(slug));
            m.insert("s".into(), json!(view.scope()));
            m.insert("k".into(), json!(last.get::<_, String>(0)));
            Some(encode('S', &hub.hub_id, &me, m))
        }
        _ => None,
    };
    admission::seen(hub, &me).await?;
    ok(json!({ "items": items, "count": count, "next": next }))
}
