//! `POST /api/feeds/reactions`: add or remove one emoji reaction on a feed
//! post (contract A5 "Reaction", design 4.6). Piece A3.
//!
//! Every admitted reader of a post it can see may react. A repeated add or
//! an absent remove is a no-op (`changed: false`). Limits are direct mail's
//! (`crate::feeds::reactions`), the 60-per-minute limiter is the hub's one
//! shared limiter, and its 429 keeps direct mail's answer. Counts and actors
//! in the answer follow the caller's view. A change writes the post's
//! `reactions` slot in the change log; it notifies nobody.
//!
//! Lock order: the feeds row (head lock) -> feed_reactions -> feed_ops.

use std::sync::Arc;
use std::time::Instant;

use serde_json::{json, Map, Value};

use crate::api::{ok, ApiError, ApiResult, Hub, Req};
use crate::feeds::changes::{self, Change, Slot};
use crate::feeds::error::FeedError;
use crate::feeds::reactions::{for_post, MAX_PER_ACTOR, MAX_PER_POST};
use crate::feeds::visibility::View;
use crate::feeds::{admission, ops, store};
use crate::{clock, db};

const ROUTE: &str = "reactions";

fn text_field(body: &Map<String, Value>, key: &str, max: usize) -> Result<String, FeedError> {
    match body.get(key) {
        Some(Value::String(s)) if !s.is_empty() && s.len() <= max && !s.contains('\0') => Ok(s.clone()),
        Some(Value::String(_)) => Err(FeedError::invalid(format!("{key} is not valid"))),
        None | Some(Value::Null) => Err(FeedError::invalid(format!("{key} is required"))),
        Some(_) => Err(FeedError::invalid(format!("{key} must be a string"))),
    }
}

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn react(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let (me, body) = admission::admit_post(hub, req).await?;
    let op = ops::op_of(&body)?;
    let feed_id = text_field(&body, "feed_id", 64)?;
    if !store::valid_slug(&feed_id) {
        return Err(FeedError::invalid("feed_id is not a feed id").into());
    }
    let post_id = text_field(&body, "post_id", 128)?;
    let add = match body.get("action") {
        Some(Value::String(a)) if a == "add" => true,
        Some(Value::String(a)) if a == "remove" => false,
        _ => return Err(FeedError::invalid("action must be \"add\" or \"remove\"").into()),
    };
    let emoji = match body.get("emoji") {
        Some(Value::String(raw)) => crate::reactions::canonical_emoji(raw).map_err(FeedError::invalid)?,
        _ => return Err(FeedError::invalid("emoji must be a single valid Unicode emoji").into()),
    };
    // the hub's one shared limiter (direct mail's reactions count too)
    if let Err(retry_after) = hub.reactions_rate.check_and_record(&me.slug, Instant::now()) {
        return Err(ApiError::Retry(json!({ "detail": "too many reactions; slow down", "retry_after": retry_after }), retry_after));
    }
    let args = ops::digest(ROUTE, &json!([feed_id, post_id, if add { "add" } else { "remove" }, emoji]));
    let view = View::of(hub, &me.slug);

    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    let feed = store::live(&tx, &feed_id, true).await?;
    let post = db::query_opt(
        &tx,
        "SELECT seq, from_slug, from_fp FROM feed_posts WHERE feed_n = $1 AND id = $2 AND removed_at IS NULL",
        &[&feed.n, &post_id],
    )
    .await
    .map_err(store::internal)?
    .map(|r| (r.get::<_, i64>(0), r.get::<_, String>(1), r.get::<_, String>(2)))
    .filter(|(_, author, _)| view.sees(author));
    if let Some(mut receipt) = ops::prior(&tx, &me, &op, ROUTE, &args).await? {
        // mutable data re-filtered for the caller now, or left out (K10)
        if let Some((seq, _, _)) = &post {
            receipt["reactions"] = json!(for_post(&tx, feed.n, *seq, &view).await.map_err(store::internal)?);
        }
        receipt["duplicate"] = json!(true);
        drop(tx);
        drop(c);
        admission::seen(hub, &me).await?;
        return ok(receipt);
    }
    let Some((seq, author, author_fp)) = post else {
        return Err(FeedError::not_found("no such post").into());
    };
    let now = clock::now();
    let changed = if add {
        let have = db::query_one(
            &tx,
            "SELECT count(*) FILTER (WHERE actor_slug = $3 AND actor_fp = $4)::bigint,
                    count(DISTINCT emoji)::bigint,
                    COALESCE(bool_or(emoji = $5), false),
                    COALESCE(bool_or(actor_slug = $3 AND actor_fp = $4 AND emoji = $5), false)
               FROM feed_reactions WHERE feed_n = $1 AND post_seq = $2",
            &[&feed.n, &seq, &me.slug, &me.fp, &emoji],
        )
        .await
        .map_err(store::internal)?;
        let (mine, distinct, emoji_there, already): (i64, i64, bool, bool) = (have.get(0), have.get(1), have.get(2), have.get(3));
        if already {
            false
        } else {
            if mine >= MAX_PER_ACTOR || (!emoji_there && distinct >= MAX_PER_POST) {
                return Err(FeedError::invalid("reaction limit reached")
                    .with("max_reactions", json!(MAX_PER_POST))
                    .with("max_per_actor", json!(MAX_PER_ACTOR))
                    .into());
            }
            db::execute(
                &tx,
                "INSERT INTO feed_reactions (feed_n, post_seq, actor_slug, actor_fp, emoji, at) VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT DO NOTHING",
                &[&feed.n, &seq, &me.slug, &me.fp, &emoji, &now],
            )
            .await
            .map_err(store::internal)?
                == 1
        }
    } else {
        db::execute(
            &tx,
            "DELETE FROM feed_reactions WHERE feed_n = $1 AND post_seq = $2 AND actor_slug = $3 AND actor_fp = $4 AND emoji = $5",
            &[&feed.n, &seq, &me.slug, &me.fp, &emoji],
        )
        .await
        .map_err(store::internal)?
            == 1
    };
    if changed {
        changes::record(
            &tx,
            feed.n,
            Change { slot: Slot::Reactions, post: Some((seq, &post_id)), removed: false, author: Some((&author, &author_fp)) },
            now,
        )
        .await
        .map_err(store::internal)?;
    }
    let receipt = json!({ "post_id": post_id, "changed": changed });
    ops::keep(&tx, &me, &op, ROUTE, &feed.slug, &args, &receipt, now).await?;
    let reactions = for_post(&tx, feed.n, seq, &view).await.map_err(store::internal)?;
    tx.commit().await?;
    if changed {
        crate::feeds::viewers::changed(hub, feed.n);
    }
    drop(c);
    admission::seen(hub, &me).await?;
    let mut answer = receipt;
    answer["reactions"] = json!(reactions);
    answer["duplicate"] = json!(false);
    ok(answer)
}
