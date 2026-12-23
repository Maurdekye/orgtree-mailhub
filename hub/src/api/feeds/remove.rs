//! `POST /api/feeds/remove`: an author withdraws a post (contract A5
//! "Withdraw"). Piece A3.
//!
//! Only the authenticated author under the original ownership (address AND
//! fingerprint) may withdraw, at any time, read or not. In one transaction
//! under the feed head lock: the post becomes a tombstone (no text, no
//! files, no reactions), the removal tree and `removed_total` count it, the
//! change log gets the post's slot with `removed`, and the retry receipt is
//! kept. The bytes of its files are unlinked after commit. Anything else is
//! 404, as if the post did not exist. Nobody else can remove a post (user
//! ruling: no operator hide); a whole feed goes only by the operator's
//! `feed remove` or the empty-feed cleanup.
//!
//! Lock order: the feeds row (head lock) -> feed_files -> feed_posts (+
//! feed_reactions) -> feed_ops. The post is read without a row lock first:
//! under the head lock no other writer can change it.

use std::sync::Arc;

use serde_json::{json, Map, Value};

use crate::api::{ok, ApiResult, Hub, Req};
use crate::feeds::changes::{self, Change, Slot};
use crate::feeds::error::FeedError;
use crate::feeds::{admission, counts, files, ops, store};
use crate::{clock, db};

const ROUTE: &str = "remove";

fn text_field(body: &Map<String, Value>, key: &str, max: usize) -> Result<String, FeedError> {
    match body.get(key) {
        Some(Value::String(s)) if !s.is_empty() && s.len() <= max && !s.contains('\0') => Ok(s.clone()),
        Some(Value::String(_)) => Err(FeedError::invalid(format!("{key} is not valid"))),
        None | Some(Value::Null) => Err(FeedError::invalid(format!("{key} is required"))),
        Some(_) => Err(FeedError::invalid(format!("{key} must be a string"))),
    }
}

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn remove(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let (me, body) = admission::admit_post(hub, req).await?;
    let op = ops::op_of(&body)?;
    let feed_id = text_field(&body, "feed_id", 64)?;
    if !store::valid_slug(&feed_id) {
        return Err(FeedError::invalid("feed_id is not a feed id").into());
    }
    let post_id = text_field(&body, "post_id", 128)?;
    let args = ops::digest(ROUTE, &json!([feed_id, post_id]));

    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    let feed = store::live(&tx, &feed_id, true).await?;
    if let Some(receipt) = ops::prior(&tx, &me, &op, ROUTE, &args).await? {
        drop(tx);
        drop(c);
        admission::seen(hub, &me).await?;
        return ok(with_duplicate(receipt, true));
    }
    let gone = || -> ApiResult { Err(FeedError::not_found("no such post").into()) };
    let Some(row) = db::query_opt(
        &tx,
        "SELECT seq, from_slug, from_fp, removed_at IS NOT NULL FROM feed_posts WHERE feed_n = $1 AND id = $2",
        &[&feed.n, &post_id],
    )
    .await
    .map_err(store::internal)?
    else {
        return gone();
    };
    let seq: i64 = row.get(0);
    let author: String = row.get(1);
    let author_fp: String = row.get(2);
    let removed: bool = row.get(3);
    // someone else's post, the old owner's of a reused address, or already
    // withdrawn: not found, for this caller
    if removed || author != me.slug || !crate::auth::ct_eq(author_fp.as_bytes(), me.fp.as_bytes()) {
        return gone();
    }
    let now = clock::now();
    let reclaimed = files::reclaim_post(&tx, &feed.slug, seq).await.map_err(store::internal)?;
    db::execute(
        &tx,
        "UPDATE feed_posts SET removed_at = $3, body = '', body_bytes = NULL, body_part = NULL WHERE feed_n = $1 AND seq = $2",
        &[&feed.n, &seq, &now],
    )
    .await
    .map_err(store::internal)?;
    db::execute(&tx, "DELETE FROM feed_reactions WHERE feed_n = $1 AND post_seq = $2", &[&feed.n, &seq])
        .await
        .map_err(store::internal)?;
    counts::add_removal(&tx, feed.n, seq).await.map_err(store::internal)?;
    // the last live post gone: the feed is empty from now (30-day cleanup)
    let live = feed.head - feed.floor - ((feed.removed_total + 1) - counts::removed_through(&tx, feed.n, feed.floor).await.map_err(store::internal)?);
    if live <= 0 {
        db::execute(&tx, "UPDATE feeds SET empty_since = $2 WHERE n = $1 AND empty_since IS NULL", &[&feed.n, &now])
            .await
            .map_err(store::internal)?;
    }
    changes::record(
        &tx,
        feed.n,
        Change { slot: Slot::Post, post: Some((seq, &post_id)), removed: true, author: Some((&author, &author_fp)) },
        now,
    )
    .await
    .map_err(store::internal)?;
    let receipt = json!({ "feed_id": feed.slug, "post_id": post_id, "removed": true });
    ops::keep(&tx, &me, &op, ROUTE, &feed.slug, &args, &receipt, now).await?;
    tx.commit().await?;
    files::unlink(&hub.cfg.blob_dir(), &reclaimed).await;
    crate::feeds::viewers::changed(hub, feed.n);
    drop(c);
    admission::seen(hub, &me).await?;
    ok(with_duplicate(receipt, false))
}

fn with_duplicate(mut receipt: Value, duplicate: bool) -> Value {
    receipt["duplicate"] = json!(duplicate);
    receipt
}
