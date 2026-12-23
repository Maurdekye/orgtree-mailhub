//! `GET /api/feeds`: browse or find mine (contract A3 "List";
//! clarifications K8, K12, K15). Query `q` (a case-insensitive prefix of the
//! slug or of the display name), `mine` (`true`: listed or subscribed only),
//! `limit` (1 to 100, 50 by default) and `cursor`. Current feeds only, by
//! slug. A display name the reader filters is neither shown nor matched.
//! Piece A1.

use std::sync::Arc;

use serde_json::{json, Value};

use crate::api::{ok, ApiResult, Hub, Req};
use crate::db;
use crate::feeds::admission::{self, Account};
use crate::feeds::error::FeedError;
use crate::feeds::limits::{LIST_DEFAULT, LIST_MAX};
use crate::feeds::store::{self, AccountState, FeedRow};
use crate::feeds::visibility::View;
use crate::feeds::cursor;

/// `q` as asked: trimmed; None when empty. At most 64 characters, one line.
fn q_of(req: &Req) -> Result<Option<String>, FeedError> {
    let Some(raw) = req.query("q") else { return Ok(None) };
    if raw.chars().any(char::is_control) || raw.chars().count() > 64 {
        return Err(FeedError::invalid("q must be one line of at most 64 characters"));
    }
    let t = raw.trim();
    Ok((!t.is_empty()).then(|| t.to_string()))
}

/// A query boolean: the literals `true` and `false` (clarification K8).
fn flag(req: &Req, name: &str) -> Result<bool, FeedError> {
    match req.query(name) {
        None | Some("false") => Ok(false),
        Some("true") => Ok(true),
        Some(_) => Err(FeedError::invalid(format!("{name} must be true or false"))),
    }
}

fn limit_of(req: &Req) -> Result<i64, FeedError> {
    match req.query("limit") {
        None => Ok(LIST_DEFAULT),
        Some(v) => match v.parse::<i64>() {
            Ok(n) if (1..=LIST_MAX).contains(&n) => Ok(n),
            _ => Err(FeedError::invalid(format!("limit must be a whole number from 1 to {LIST_MAX}"))),
        },
    }
}

/// `q` for LIKE: backslash, percent and underscore taken literally.
fn like_prefix(q: &str) -> String {
    let mut s = String::with_capacity(q.len() + 1);
    for c in q.chars() {
        if matches!(c, '\\' | '%' | '_') {
            s.push('\\');
        }
        s.push(c);
    }
    s.push('%');
    s
}

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn list(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let me: Account = admission::admit_query(hub, req).await?;
    let q = q_of(req)?;
    let mine = flag(req, "mine")?;
    let limit = limit_of(req)?;
    let view = View::of(hub, &me.slug);
    let after = match req.query("cursor") {
        None => String::new(),
        Some(c) => cursor::list_after(c, &hub.hub_id, &me, q.as_deref(), mine, &view)?,
    };
    let like = q.as_deref().map(like_prefix);
    let allow = view.allow().cloned();
    let c = hub.db.get().await?;
    let rows = db::query(
        &c,
        &format!(
            "SELECT {cols}, {state} FROM {from} {join}
              WHERE f.state <> 'retired' AND f.slug > $4
                AND ($5::text IS NULL OR f.slug LIKE lower($5) OR (lower(f.name) LIKE lower($5) AND {seen}))
                AND (NOT $6 OR a.listed OR a.subscribed)
              ORDER BY f.slug LIMIT $7",
            cols = store::COLS,
            state = store::STATE_COLS,
            from = store::FROM,
            join = store::state_join(1, 2),
            seen = View::sql("f.name_by", 1, 3, 8),
        ),
        &[&me.slug, &me.fp, view.hidden(), &after, &like, &mine, &(limit + 1), &allow],
    )
    .await?;
    let more = rows.len() as i64 > limit;
    let mut items: Vec<Value> = Vec::new();
    let mut last = String::new();
    for r in rows.iter().take(limit as usize) {
        let f = FeedRow::read(r);
        let st = AccountState::read(r);
        last = f.slug.clone();
        items.push(store::feed_json(&f, &st, &view));
    }
    let next = more.then(|| cursor::list_cursor(&hub.hub_id, &me, q.as_deref(), mine, &view, &last));
    drop(c);
    admission::seen(hub, &me).await?;
    ok(json!({ "items": items, "next": next }))
}
