//! `POST /api/feeds/name`: set or clear a feed's display name (contract A3
//! "Name", design 4.1). Piece A3.
//!
//! Anyone who can post may set a trimmed single-line name of 1 to 48
//! Unicode scalar values without control or bidi override characters
//! (`store::valid_name`), or clear it with `null` (the feed then shows as
//! `#slug`). Names need not be unique. Under the feed head lock the hub
//! stamps the change with the greater of its clock and the previous stamp
//! plus 1 ms (`next_stamp`): the most recent stamp wins, clears included,
//! and a client clock is never read. A replay answers its original receipt
//! and changes nothing, so it can't replace newer data. The change writes
//! the `name` slot; a reader who filters the setter sees the name masked
//! (K15, in `store::feed_json`).

use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use serde_json::{json, Map, Value};

use crate::api::{ok, ApiResult, Hub, Req};
use crate::feeds::changes::{self, Change, Slot};
use crate::feeds::error::FeedError;
use crate::feeds::{admission, ops, store};
use crate::{clock, db};

const ROUTE: &str = "name";

/// The stamp of an accepted name or picture change: the hub's clock, or the
/// previous stamp plus one millisecond when the clock has not passed it.
/// Strictly increasing per field.
pub fn next_stamp(prev: Option<DateTime<Utc>>) -> DateTime<Utc> {
    let now = clock::now();
    match prev {
        Some(p) if p + Duration::milliseconds(1) > now => p + Duration::milliseconds(1),
        _ => now,
    }
}

pub(crate) fn feed_field(body: &Map<String, Value>) -> Result<String, FeedError> {
    match body.get("feed_id") {
        Some(Value::String(s)) if store::valid_slug(s) => Ok(s.clone()),
        Some(Value::String(_)) => Err(FeedError::invalid("feed_id is not a feed id")),
        None | Some(Value::Null) => Err(FeedError::invalid("feed_id is required")),
        Some(_) => Err(FeedError::invalid("feed_id must be a string")),
    }
}

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn set_name(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let (me, body) = admission::admit_post(hub, req).await?;
    let op = ops::op_of(&body)?;
    let feed_id = feed_field(&body)?;
    let name: Option<String> = match body.get("name") {
        Some(Value::Null) => None,
        Some(Value::String(s)) => Some(store::valid_name(s).map_err(FeedError::invalid)?),
        None => return Err(FeedError::invalid("name is required (null clears it)").into()),
        Some(_) => return Err(FeedError::invalid("name must be a string or null").into()),
    };
    let args = ops::digest(ROUTE, &json!([feed_id, name]));

    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    let feed = store::live(&tx, &feed_id, true).await?;
    if let Some(mut receipt) = ops::prior(&tx, &me, &op, ROUTE, &args).await? {
        receipt["duplicate"] = json!(true);
        drop(tx);
        drop(c);
        admission::seen(hub, &me).await?;
        return ok(receipt);
    }
    let at = next_stamp(feed.name_at);
    db::execute(
        &tx,
        "UPDATE feeds SET name = $2, name_at = $3, name_by = $4, name_by_fp = $5 WHERE n = $1",
        &[&feed.n, &name, &at, &me.slug, &me.fp],
    )
    .await
    .map_err(store::internal)?;
    changes::record(&tx, feed.n, Change { slot: Slot::Name, post: None, removed: false, author: Some((&me.slug, &me.fp)) }, at)
        .await
        .map_err(store::internal)?;
    let receipt = json!({ "feed_id": feed.slug, "name": name, "by": me.slug, "at": clock::iso(at) });
    ops::keep(&tx, &me, &op, ROUTE, &feed.slug, &args, &receipt, at).await?;
    tx.commit().await?;
    crate::feeds::viewers::changed(hub, feed.n);
    drop(c);
    admission::seen(hub, &me).await?;
    let mut answer = receipt;
    answer["duplicate"] = json!(false);
    ok(answer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stamps_strictly_increase() {
        let a = next_stamp(None);
        let b = next_stamp(Some(a));
        assert!(b > a);
        let future = clock::now() + Duration::seconds(5);
        assert_eq!(next_stamp(Some(future)), future + Duration::milliseconds(1));
    }
}
