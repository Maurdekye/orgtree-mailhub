//! `GET /api/feeds/body`: the whole text of a feed post (clarification P1).
//! Piece A3.
//!
//! A text over 64 KiB comes in `FeedPost.body` as its first 20,000
//! characters with `body_bytes`; this route serves it whole, from its body
//! file (role `body`), as `text/plain; charset=utf-8`. A shorter text is
//! served from the post row, so a client never needs to know which. Same
//! rules as a file download: the caller's own credentials on every request,
//! a live post it can see, nosniff and private no-store, one optional byte
//! range. It marks nothing read.

use std::sync::Arc;

use http::header;
use sha2::{Digest, Sha256};

use crate::api::{ApiResult, Hub, Req};
use crate::feeds::error::FeedError;
use crate::feeds::files::{self, Served};
use crate::feeds::visibility::View;
use crate::feeds::{admission, store};
use crate::wire::latin1;
use crate::db;

const TEXT: &str = "text/plain; charset=utf-8";

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn body(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let me = admission::admit_query(hub, req).await?;
    let feed_id = match req.query("feed_id") {
        Some(s) if store::valid_slug(s) => s.to_string(),
        Some(_) => return Err(FeedError::invalid("feed_id is not a feed id").into()),
        None => return Err(FeedError::invalid("feed_id is required").into()),
    };
    let post_id = match req.query("post_id") {
        Some(p) if !p.is_empty() && p.len() <= 128 => p.to_string(),
        _ => return Err(FeedError::invalid("post_id is required").into()),
    };
    let range = req.headers.get(header::RANGE).map(|v| latin1(v.as_bytes()));
    let view = View::of(hub, &me.slug);
    let c = hub.db.get().await?;
    let feed = store::live(&c, &feed_id, false).await?;
    let row = db::query_opt(
        &c,
        "SELECT p.from_slug, p.body, p.body_part, f.sha256 FROM feed_posts p
           LEFT JOIN feed_files f ON f.id = p.body_part AND f.feed = $3 AND f.role = 'body'
          WHERE p.feed_n = $1 AND p.id = $2 AND p.removed_at IS NULL",
        &[&feed.n, &post_id, &feed.slug],
    )
    .await
    .map_err(store::internal)?;
    drop(c);
    let Some(row) = row.filter(|r| view.sees(&r.get::<_, String>(0))) else {
        return Err(FeedError::not_found("no such post").into());
    };
    let resp = match row.get::<_, Option<String>>(2) {
        None => {
            let text: String = row.get(1);
            let sha = hex::encode(Sha256::digest(text.as_bytes()));
            files::serve_bytes(text.into_bytes(), range.as_deref(), &Served { ctype: TEXT, name: None, sha256: &sha })?
        }
        Some(part) => {
            let Some(sha) = row.get::<_, Option<String>>(3) else { return Err(FeedError::gone("the text's file is gone").into()) };
            let Some(path) = files::blob(&hub.cfg.blob_dir(), &part) else { return Err(FeedError::gone("the text's file is gone").into()) };
            files::serve_blob(&path, range.as_deref(), &Served { ctype: TEXT, name: None, sha256: &sha }).await?
        }
    };
    admission::seen(hub, &me).await?;
    Ok(resp)
}
