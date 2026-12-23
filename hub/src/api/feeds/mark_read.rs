//! `POST /api/feeds/mark_read`: mark exact posts or through a post
//! (contract A4 "Mark read"; clarifications K9, K13, K35, K46). Beyond the
//! selector: `op` (required), and at least one of `ids` (1 to 100 post ids;
//! those the caller can't see are skipped, K46), `through` (a decimal seq
//! string, 1 to the head) and
//! `inspected: true`. `ids` and `through` together are a union. It takes no
//! feed head lock: lock step 3 (the caller's account row) first, then the
//! receipt. Works in every mode. Piece A1, hand-in 2.

use std::sync::Arc;

use serde_json::{json, Map, Value};

use crate::api::{ok, ApiResult, Hub, Req};
use crate::clock;
use crate::db;
use crate::feeds::admission;
use crate::feeds::error::FeedError;
use crate::feeds::marks::{self, Mark};
use crate::feeds::news;
use crate::feeds::ops;
use crate::feeds::store;
use crate::feeds::visibility::View;

const ROUTE: &str = "mark_read";
const FIELDS: &[&str] = &["feed_id", "op", "ids", "through", "inspected"];
const MAX_IDS: usize = 100;

struct Ask {
    feed: String,
    op: String,
    /// sorted, without repeats
    ids: Vec<String>,
    through: Option<i64>,
    inspected: bool,
}

fn parse(body: &Map<String, Value>) -> Result<Ask, FeedError> {
    if let Some(k) = body.keys().find(|k| !FIELDS.contains(&k.as_str())) {
        return Err(FeedError::invalid(format!("mark_read takes only feed_id, op, ids, through and inspected, not {k}")));
    }
    let feed = match body.get("feed_id") {
        Some(Value::String(s)) if store::valid_slug(s) => s.clone(),
        _ => return Err(FeedError::invalid(store::SLUG_RULE)),
    };
    let op = ops::op_of(body)?;
    let ids = match body.get("ids") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(a)) if (1..=MAX_IDS).contains(&a.len()) => {
            let mut ids = Vec::with_capacity(a.len());
            for v in a {
                match v {
                    Value::String(s) if !s.is_empty() && s.len() <= 64 => ids.push(s.clone()),
                    _ => return Err(FeedError::invalid("ids must be post ids")),
                }
            }
            ids.sort();
            ids.dedup();
            ids
        }
        Some(_) => return Err(FeedError::invalid(format!("ids must be a list of 1 to {MAX_IDS} post ids"))),
    };
    let through = match body.get("through") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if !s.is_empty() && s.len() <= 19 && s.bytes().all(|b| b.is_ascii_digit()) => match s.parse::<i64>() {
            Ok(t) if t >= 1 => Some(t),
            _ => return Err(FeedError::invalid("through must be a post's seq, as a decimal string")),
        },
        Some(_) => return Err(FeedError::invalid("through must be a post's seq, as a decimal string")),
    };
    let inspected = match body.get("inspected") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(FeedError::invalid("inspected must be true or false")),
    };
    // K9: at least one of the three
    if ids.is_empty() && through.is_none() && !inspected {
        return Err(FeedError::invalid("give ids, through or inspected: true"));
    }
    Ok(Ask { feed, op, ids, through, inspected })
}

fn canonical(a: &Ask) -> Value {
    json!([a.feed, a.ids, a.through, a.inspected])
}

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn mark_read(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let (me, body) = admission::admit_post(hub, req).await?;
    let ask = parse(&body)?;
    let args = ops::digest(ROUTE, &canonical(&ask));
    let view = View::of(hub, &me.slug);
    let allow = view.allow().cloned();
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    let now = clock::now();
    // no head lock: the feed row is read, not taken
    let feed = store::live(&tx, &ask.feed, false).await?;
    // lock step 3, then the receipt: a second copy of this call waits here
    // and then sees the first one's receipt
    marks::lock_account(&tx, feed.n, &me).await?;
    if let Some(mut receipt) = ops::prior(&tx, &me, &ask.op, ROUTE, &args).await? {
        drop(tx);
        receipt["duplicate"] = json!(true);
        drop(c);
        admission::seen(hub, &me).await?;
        return ok(receipt);
    }
    if ask.through.is_some_and(|t| t > feed.head) {
        return Err(FeedError::invalid("through names a post after the feed's newest").into());
    }
    // the ids: the live posts of this feed the caller sees; the others are
    // skipped (K46)
    let seqs: Vec<i64> = if ask.ids.is_empty() {
        Vec::new()
    } else {
        let rows = db::query(
            &tx,
            &format!(
                "SELECT p.seq FROM feed_posts p
                  WHERE p.feed_n = $1 AND p.id = ANY($2) AND p.seq > $3 AND p.removed_at IS NULL AND {}",
                View::sql("p.from_slug", 4, 5, 6)
            ),
            &[&feed.n, &ask.ids, &feed.floor, &me.slug, view.hidden(), &allow],
        )
        .await?;
        // K46: 404 only when ids alone could mark nothing
        if rows.is_empty() && ask.through.is_none() && !ask.inspected {
            return Err(FeedError::not_found("ids names no post of this feed you can see").into());
        }
        rows.iter().map(|r| r.get(0)).collect()
    };
    let marked = marks::mark(&tx, &feed, &me, &view, Mark { seqs: &seqs, through: ask.through, inspected: ask.inspected }, now).await?;
    let receipt = json!({
        "feed_id": feed.slug,
        "read_rev": marked.read_rev.to_string(),
        "last_inspected_at": marked.last_inspected_at.map(clock::iso),
        "last_seen_post": marked.last_seen_post,
        "duplicate": false,
    });
    ops::keep(&tx, &me, &ask.op, ROUTE, &feed.slug, &args, &receipt, now).await?;
    // lock step 7, last: the account's own `state` hint
    if marked.changed {
        news::log_state(&tx, &me.slug, &me.fp, feed.n).await?;
    }
    tx.commit().await?;
    drop(c);
    if marked.changed {
        news::wake(hub, [me.slug.as_str()]);
    }
    admission::seen(hub, &me).await?;
    ok(receipt)
}
