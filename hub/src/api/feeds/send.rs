//! `POST /api/feeds/send`: post or reply (contract A3 "Send";
//! clarification P1). Piece A1.
//!
//! One transaction: the feed is found (or, on a confirmed first post,
//! created) and its head row locked; the retry key is looked up under that
//! lock; the reply's parent checked; the staged files and the long body
//! bound (piece A3's helpers); the total size checked against
//! `max_message_bytes`; the post stored with the next seq; its change and
//! the receipt recorded. A refusal leaves nothing behind, no empty feed
//! either. Simultaneous first posts join one feed; a retired slug is never
//! created again. Sending never subscribes.

use std::sync::Arc;

use http::StatusCode;
use serde_json::{json, Map, Value};

use crate::api::{ok, ApiResult, Hub, Req};
use crate::blobs;
use crate::clock;
use crate::db;
use crate::feeds::admission;
use crate::feeds::changes::{self, Change, Slot};
use crate::feeds::error::FeedError;
use crate::feeds::files::{self, INLINE_BODY_MAX};
use crate::feeds::ops;
use crate::feeds::store;
use crate::feeds::visibility::View;

/// The ordinary maximum of attached files per message.
pub const MAX_FILES: usize = 10;

const ROUTE: &str = "send";

/// A send as asked.
struct Ask {
    feed: String,
    op: String,
    body: String,
    body_part: Option<String>,
    files: Vec<String>,
    reply_to: Option<String>,
    create: bool,
    name: Option<String>,
    return_unread: bool,
}

fn opt_str(body: &Map<String, Value>, key: &str) -> Result<Option<String>, FeedError> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(FeedError::invalid(format!("{key} must be a string"))),
    }
}

fn opt_bool(body: &Map<String, Value>, key: &str) -> Result<bool, FeedError> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(false),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(FeedError::invalid(format!("{key} must be true or false"))),
    }
}

fn parse(body: &Map<String, Value>) -> Result<Ask, FeedError> {
    let feed = match body.get("feed_id") {
        Some(Value::String(s)) if store::valid_slug(s) => s.clone(),
        _ => return Err(FeedError::invalid(store::SLUG_RULE)),
    };
    let op = ops::op_of(body)?;
    let text = opt_str(body, "body")?.unwrap_or_default();
    if text.contains('\0') {
        return Err(FeedError::invalid("body must be UTF-8 text without NUL"));
    }
    let body_part = opt_str(body, "body_part")?;
    let files = match body.get("files") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(a)) => {
            let mut out = Vec::new();
            for f in a {
                match f {
                    Value::String(s) if !s.is_empty() && !out.contains(s) => out.push(s.clone()),
                    _ => return Err(FeedError::invalid("files must be distinct file ids")),
                }
            }
            out
        }
        Some(_) => return Err(FeedError::invalid("files must be an array of file ids")),
    };
    if files.len() > MAX_FILES {
        return Err(FeedError::invalid(format!("a post carries at most {MAX_FILES} files")));
    }
    if body_part.is_some() && !text.is_empty() {
        return Err(FeedError::invalid("send body or body_part, not both"));
    }
    if text.is_empty() && body_part.is_none() && files.is_empty() {
        return Err(FeedError::invalid("a post needs a body or at least one file"));
    }
    let reply_to = opt_str(body, "reply_to")?;
    let create = opt_bool(body, "create_if_missing")?;
    let name = match opt_str(body, "name")? {
        None => None,
        Some(n) => Some(store::valid_name(&n).map_err(FeedError::invalid)?),
    };
    if name.is_some() && !create {
        return Err(FeedError::invalid("name is the initial name of a feed a first post creates: it needs create_if_missing"));
    }
    let return_unread = opt_bool(body, "return_unread")?;
    Ok(Ask { feed, op, body: text, body_part, files, reply_to, create, name, return_unread })
}

/// The canonical arguments a retry must repeat.
fn canonical(a: &Ask) -> Value {
    json!([a.feed, a.body, a.body_part, a.files, a.reply_to, a.create, a.name, a.return_unread])
}

fn too_large(limit: u64) -> FeedError {
    FeedError::new(StatusCode::PAYLOAD_TOO_LARGE, format!("the post is larger than this hub's limit of {limit} bytes for one message"))
        .with("max_message_bytes", json!(limit))
}

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn send(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let (me, body) = admission::admit_post(hub, req).await?;
    let ask = parse(&body)?;
    let Ok(limit) = blobs::attachment_limit(&hub.cfg) else {
        return Err(FeedError::unavailable("the hub's message size limit is misconfigured").into());
    };
    if ask.body.len() as u64 > limit {
        return Err(too_large(limit).into());
    }
    let args = ops::digest(ROUTE, &canonical(&ask));
    let mut c = hub.db.get().await?;
    // a long body is read (body_part) or written (a long inline text) before
    // the transaction, so no lock is held over a large file
    let part = match &ask.body_part {
        Some(id) => Some(files::read_body_part(&c, &hub.cfg.blob_dir(), &me.slug, &me.fp, &ask.feed, id).await?),
        None => None,
    };
    if part.as_ref().is_some_and(|p| p.bytes as u64 > limit) {
        return Err(too_large(limit).into());
    }
    let mut staged = if ask.body.len() > INLINE_BODY_MAX { Some(files::store_body(&hub.cfg.blob_dir(), &ask.body).await?) } else { None };
    let view = View::of(hub, &me.slug);
    let tx = c.transaction().await?;
    let now = clock::now();
    let (feed, created) = if ask.create {
        store::create_or_lock(&tx, &ask.feed, ask.name.as_deref(), &me, now).await?
    } else {
        (store::live(&tx, &ask.feed, true).await?, false)
    };
    // the same request again: its first answer
    if let Some(mut receipt) = ops::prior(&tx, &me, &ask.op, ROUTE, &args).await? {
        drop(tx);
        receipt["duplicate"] = json!(true);
        admission::seen(hub, &me).await?;
        return ok(receipt);
    }
    // a reply names one visible live post of this feed
    let (reply_seq, reply_id) = match &ask.reply_to {
        None => (None, None),
        Some(id) => {
            let row = db::query_opt(&tx, "SELECT seq, from_slug FROM feed_posts WHERE feed_n = $1 AND id = $2 AND removed_at IS NULL", &[&feed.n, id]).await?;
            match row {
                Some(r) if view.sees(&r.get::<_, String>(1)) => (Some(r.get::<_, i64>(0)), Some(id.clone())),
                _ => return Err(FeedError::not_found("reply_to names no post of this feed you can see").into()),
            }
        }
    };
    let seq = feed.head + 1;
    let at = feed.last_post_at.map_or(now, |last| last.max(now));
    // lock step 4: the files (piece A3)
    let bound = files::bind(&tx, &me.slug, &me.fp, &feed.slug, seq, &ask.files).await?;
    let long = match (&part, staged.as_mut()) {
        (Some(p), _) => Some(p.bind(&tx, &me.slug, &me.fp, &feed.slug, seq).await?),
        (None, Some(s)) => Some(s.insert(&tx, &me.slug, &me.fp, &feed.slug, seq).await?),
        (None, None) => None,
    };
    let text_bytes = long.as_ref().map_or(ask.body.len() as i64, |l| l.bytes);
    let total = text_bytes + bound.iter().map(|f| f.bytes).sum::<i64>();
    if total as u64 > limit {
        return Err(too_large(limit).into());
    }
    let (row_body, body_bytes, body_part) = match &long {
        Some(l) => (l.preview.clone(), Some(l.bytes), Some(l.id.clone())),
        None => (ask.body.clone(), None, None),
    };
    let post_id = format!("p{}", uuid::Uuid::new_v4().simple());
    db::execute(
        &tx,
        "INSERT INTO feed_posts (feed_n, seq, id, from_slug, from_fp, at, body, body_bytes, body_part, reply_to, reply_to_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
        &[&feed.n, &seq, &post_id, &me.slug, &me.fp, &at, &row_body, &body_bytes, &body_part, &reply_seq, &reply_id],
    )
    .await?;
    db::execute(&tx, "UPDATE feeds SET head_seq = $2, last_post_at = $3, empty_since = NULL WHERE n = $1", &[&feed.n, &seq, &at]).await?;
    changes::record(&tx, feed.n, Change { slot: Slot::Post, post: Some((seq, post_id.as_str())), removed: false, author: Some((me.slug.as_str(), me.fp.as_str())) }, at).await?;
    let receipt = json!({
        "feed_id": feed.slug,
        "post_id": post_id,
        "seq": seq.to_string(),
        "at": clock::iso(at),
        "created": created,
        "duplicate": false,
    });
    ops::keep(&tx, &me, &ask.op, ROUTE, &feed.slug, &args, &receipt, now).await?;
    tx.commit().await?;
    if let Some(s) = staged {
        s.keep();
    }
    hub.feed_fanout.notify_one();
    drop(c);
    admission::seen(hub, &me).await?;
    ok(receipt)
}
