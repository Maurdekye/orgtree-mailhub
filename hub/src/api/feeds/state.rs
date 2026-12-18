//! `POST /api/feeds/state`: unsubscribe, or manage the list entry (contract
//! A4 "Unsubscribe or manage listing"; K7). Piece A2.
//!
//! `{"feed_id", "op", "if_rev", "mode"?: "off", "listed"?: bool}`: `mode:
//! "off"` unsubscribes, `listed` alone changes the list entry; only off
//! permits `listed: false`; subscribing here is refused (that is
//! `subscribe`). A stale `if_rev` is 409 `revision` with the current `rev`.
//! Answer `{"feed_id", "mode", "listed", "rev", "duplicate"}`; a retry of
//! the same `op` answers as the first did with `duplicate: true`.
//!
//! Unsubscribing keeps the read marks, drops the content hints queued for
//! the old subscription and its push marks (so pending feed alerts stop);
//! a later subscription starts a fresh boundary and epoch. The `rev` moves
//! only when the state really changes.

use std::sync::Arc;

use serde_json::{json, Value};

use crate::api::{ok, ApiResult, Hub, Req};
use crate::clock;
use crate::db;
use crate::feeds::error::{Conflict, FeedError};
use crate::feeds::{admission, news, ops, store};

const FIELDS: &[&str] = &["feed_id", "op", "if_rev", "mode", "listed"];
const ROUTE: &str = "state";

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn set_state(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let (me, body) = admission::admit_post(hub, req).await?;
    if let Some(k) = body.keys().find(|k| !FIELDS.contains(&k.as_str())) {
        return Err(FeedError::invalid(format!("state takes only feed_id, op, if_rev, mode and listed, not {k}")).into());
    }
    let op = ops::op_of(&body)?;
    let slug = match body.get("feed_id") {
        Some(Value::String(s)) if store::valid_slug(s) => s.clone(),
        _ => return Err(FeedError::invalid(store::SLUG_RULE).into()),
    };
    let if_rev = match body.get("if_rev") {
        Some(Value::String(r)) if !r.is_empty() && r.len() <= 18 && r.bytes().all(|b| b.is_ascii_digit()) => r.parse::<i64>().map_err(|_| FeedError::invalid("if_rev must be a decimal string"))?,
        _ => return Err(FeedError::invalid("if_rev is required (a decimal string, Feed.state.rev)").into()),
    };
    let off = match body.get("mode") {
        None | Some(Value::Null) => false,
        Some(Value::String(m)) if m == "off" => true,
        Some(Value::String(m)) if m == "subscribe" => return Err(FeedError::invalid("subscribe with POST /api/feeds/subscribe; state only turns it off").into()),
        Some(_) => return Err(FeedError::invalid("mode must be \"off\"").into()),
    };
    let listed = match body.get("listed") {
        None | Some(Value::Null) => None,
        Some(Value::Bool(b)) => Some(*b),
        Some(_) => return Err(FeedError::invalid("listed must be true or false").into()),
    };
    if !off && listed.is_none() {
        return Err(FeedError::invalid("give mode \"off\", listed, or both").into());
    }
    let args = args(&slug, if_rev, off, listed, None);

    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    let feed = store::live(&tx, &slug, true).await?;
    if let Some(mut receipt) = ops::prior(&tx, &me, &op, ROUTE, &args).await? {
        drop(tx);
        receipt["duplicate"] = json!(true);
        return ok(receipt);
    }
    let row = db::query_opt(
        &tx,
        "SELECT subscribed, listed, rev FROM feed_accounts WHERE feed_n = $1 AND slug = $2 AND owner_fp = $3 FOR UPDATE",
        &[&feed.n, &me.slug, &me.fp],
    )
    .await?;
    let (subscribed, was_listed, rev) = row.map(|r| (r.get::<_, bool>(0), r.get::<_, bool>(1), r.get::<_, i64>(2))).unwrap_or((false, false, 0));
    if if_rev != rev {
        return Err(FeedError::conflict(Conflict::Revision, "the feed state changed: read it again (resolve)").with("rev", json!(rev.to_string())).into());
    }
    let now_subscribed = subscribed && !off;
    let now_listed = listed.unwrap_or(was_listed);
    if now_subscribed && !now_listed {
        return Err(FeedError::invalid("only mode off permits listed false: unsubscribe in the same call").into());
    }
    let changed = now_subscribed != subscribed || now_listed != was_listed;
    let new_rev = if changed { rev + 1 } else { rev };
    if changed {
        db::execute(
            &tx,
            "INSERT INTO feed_accounts (feed_n, slug, owner_fp, subscribed, listed, rev, start_seq, start_change)
             VALUES ($1, $2, $3, false, $4, $5, NULL, NULL)
             ON CONFLICT (feed_n, slug) DO UPDATE SET subscribed = $6, listed = $4, rev = $5,
               start_seq = CASE WHEN $6 THEN feed_accounts.start_seq END,
               start_change = CASE WHEN $6 THEN feed_accounts.start_change END,
               subscribed_at = CASE WHEN $6 THEN feed_accounts.subscribed_at END",
            &[&feed.n, &me.slug, &me.fp, &now_listed, &new_rev, &now_subscribed],
        )
        .await?;
    }
    let receipt = json!({ "feed_id": feed.slug, "mode": if now_subscribed { "subscribe" } else { "off" }, "listed": now_listed, "rev": new_rev.to_string() });
    ops::keep(&tx, &me, &op, ROUTE, &feed.slug, &args, &receipt, clock::now()).await?;
    if subscribed && !now_subscribed {
        // pending alerts of the old subscription stop (K17)
        db::execute(&tx, "DELETE FROM feed_push_marks WHERE slug = $1 AND feed_n = $2", &[&me.slug, &feed.n]).await?;
        news::drop_content(&tx, &me.slug, feed.n).await?;
    }
    if changed {
        news::log_state(&tx, &me.slug, &me.fp, feed.n).await?;
    }
    tx.commit().await?;
    if changed {
        news::wake(hub, [me.slug.as_str()]);
    }
    admission::seen(hub, &me).await?;
    let mut answer = receipt;
    answer["duplicate"] = json!(false);
    ok(answer)
}

/// The retry digest of a `state` call.
fn args(slug: &str, if_rev: i64, off: bool, listed: Option<bool>, _references_only: Option<bool>) -> Vec<u8> {
    ops::digest(ROUTE, &json!([slug, if_rev.to_string(), off, listed]))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A call made before 5b and retried after it keeps its digest, so an
    /// honest retry is never 409 `operation`; the new input counts only
    /// when given.
    #[test]
    fn a_call_without_references_only_keeps_its_retry_digest() {
        assert_eq!(args("build", 5, true, Some(false), None), ops::digest(ROUTE, &json!(["build", "5", true, false])));
        assert_eq!(args("build", 5, false, None, None), ops::digest(ROUTE, &json!(["build", "5", false, null])));
        assert_ne!(args("build", 5, false, None, Some(true)), args("build", 5, false, None, None));
        assert_ne!(args("build", 5, false, None, Some(true)), args("build", 5, false, None, Some(false)));
    }
}
