//! `GET /api/feeds/read_state`: the account's exact read marks, the prefix
//! plus pages of read runs, for a second device (clarification P7). Query:
//! the common selector, `feed_id`, optional `after` (a continuation) and
//! `limit` counting runs (1 to 100, 50 by default). It returns no posts,
//! marks nothing, changes no list entry and creates no hints. Every page is
//! one snapshot and repeats the same `read_rev`; when the marks changed
//! since the first page the next one is 409 `revision` with the current
//! `read_rev`. Piece A1, hand-in 2.

use std::sync::Arc;

use serde_json::{json, Value};

use crate::api::{ok, ApiResult, Hub, Req};
use crate::db;
use crate::feeds::admission;
use crate::feeds::cursor;
use crate::feeds::error::{Conflict, FeedError};
use crate::feeds::store;
use crate::feeds::visibility::View;

/// Runs per page.
const DEFAULT_RUNS: i64 = 50;
const MAX_RUNS: i64 = 100;

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn read_state(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let me = admission::admit_query(hub, req).await?;
    let slug = match req.query("feed_id") {
        Some(s) if store::valid_slug(s) => s.to_string(),
        _ => return Err(FeedError::invalid(store::SLUG_RULE).into()),
    };
    let limit = match req.query("limit") {
        None => DEFAULT_RUNS,
        Some(raw) => match raw.parse::<i64>() {
            Ok(l) if (1..=MAX_RUNS).contains(&l) => l,
            _ => return Err(FeedError::invalid(format!("limit must be a whole number from 1 to {MAX_RUNS}")).into()),
        },
    };
    let after = req.query("after").map(str::to_string);
    let view = View::of(hub, &me.slug);
    // the continuation's revision and the end of its last run
    let resume = match &after {
        Some(raw) => Some(cursor::read_state_after(raw, &hub.hub_id, &me, &slug, &view)?),
        None => None,
    };
    let mut c = hub.db.get().await?;
    // P7: each page is read consistently
    let tx = c.build_transaction().isolation_level(tokio_postgres::IsolationLevel::RepeatableRead).read_only(true).start().await?;
    let (feed, state) = store::live_with_state(&tx, &slug, &me).await?;
    if let Some((rev, _)) = resume {
        if rev != state.read_rev {
            let mut e = FeedError::conflict(Conflict::Revision, "the read marks changed since the first page: start again without after");
            e.extra.insert("read_rev".into(), json!(state.read_rev.to_string()));
            return Err(e.into());
        }
    }
    let from = resume.map(|(_, hi)| hi).unwrap_or(state.read_through);
    // one more than the page, to know whether there is a next one
    let rows = db::query(
        &tx,
        "SELECT r.lo, r.hi FROM feed_read_ranges r JOIN feed_accounts a ON a.feed_n = r.feed_n AND a.slug = r.slug
          WHERE r.feed_n = $1 AND r.slug = $2 AND a.owner_fp = $3 AND r.lo > $4
          ORDER BY r.lo LIMIT $5",
        &[&feed.n, &me.slug, &me.fp, &from, &(limit + 1)],
    )
    .await?;
    tx.commit().await?;
    drop(c);
    let mut runs: Vec<(i64, i64)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    let next = if runs.len() as i64 > limit {
        runs.truncate(limit as usize);
        let last = runs.last().map(|r| r.1).unwrap_or(from);
        Value::String(cursor::read_state_cursor(&hub.hub_id, &me, &feed.slug, &view, state.read_rev, last))
    } else {
        Value::Null
    };
    let runs: Vec<Value> = runs.iter().map(|(lo, hi)| json!([lo.to_string(), hi.to_string()])).collect();
    admission::seen(hub, &me).await?;
    let mut r = ok(json!({
        "read_rev": state.read_rev.to_string(),
        "read_through": state.read_through.to_string(),
        "runs": runs,
        "next": next,
    }))?;
    // P7: "HTTP 200, private, no-store"
    r.headers_mut().insert(http::header::CACHE_CONTROL, http::HeaderValue::from_static("private, no-store"));
    Ok(r)
}
