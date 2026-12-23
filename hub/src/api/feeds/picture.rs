//! `GET` and `POST /api/feeds/picture` (contract A5, design 4.5). Piece A3.
//!
//! One picture per feed, stored like a thread's: a bounded static PNG
//! (square, at most 512 by 512, at most 262,144 bytes; the existing
//! validator `api::pictures::validate`), or a clear. Anyone who can post may
//! set or clear it. The client sends only the image; the hub builds the
//! record: its revision (`<20-digit counter>-<32 hex>`, the counter one
//! above the previous one) and its stamp (`name::next_stamp`, strictly
//! increasing). The latest stamp wins, clears included. A clear keeps its
//! row, revision and stamp. A reader who filters the setter gets the data,
//! hash and byline masked, with the revision and stamp kept so a stale
//! cache can still be invalidated. Never trace image bytes.
//!
//! Lock order: the feeds row (head lock) -> feed_pictures -> feed_ops.

use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::name::{feed_field, next_stamp};
use crate::api::pictures::{self, MAX_BYTES};
use crate::api::{ok, ApiResult, Hub, Req};
use crate::feeds::changes::{self, Change, Slot};
use crate::feeds::error::FeedError;
use crate::feeds::visibility::View;
use crate::feeds::{admission, ops, store};
use crate::{clock, db};

const ROUTE: &str = "picture";

fn too_large() -> FeedError {
    FeedError::new(http::StatusCode::PAYLOAD_TOO_LARGE, format!("the picture is larger than {MAX_BYTES} bytes")).with("max_bytes", json!(MAX_BYTES))
}

/// The IHDR width and height of a PNG, if it starts like one.
fn png_size(b: &[u8]) -> Option<(u32, u32)> {
    if b.len() < 24 || !b.starts_with(b"\x89PNG\r\n\x1a\n") || &b[12..16] != b"IHDR" {
        return None;
    }
    Some((u32::from_be_bytes(b[16..20].try_into().ok()?), u32::from_be_bytes(b[20..24].try_into().ok()?)))
}

/// The counter part of a revision (0 for none).
fn counter(rev: Option<&str>) -> u64 {
    rev.and_then(|r| r.get(..20)).and_then(|n| n.parse().ok()).unwrap_or(0)
}

#[tracing::instrument(level = "debug", skip_all)]
pub async fn get(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let me = admission::admit_query(hub, req).await?;
    let feed_id = match req.query("feed_id") {
        Some(s) if store::valid_slug(s) => s.to_string(),
        Some(_) => return Err(FeedError::invalid("feed_id is not a feed id").into()),
        None => return Err(FeedError::invalid("feed_id is required").into()),
    };
    let view = View::of(hub, &me.slug);
    let c = hub.db.get().await?;
    let feed = store::live(&c, &feed_id, false).await?;
    let row = db::query_opt(&c, "SELECT revision, sha256, width, height, bytes, data, at, by_slug FROM feed_pictures WHERE feed_n = $1", &[&feed.n])
        .await
        .map_err(store::internal)?;
    drop(c);
    let out = match row {
        None => json!({ "revision": null, "by": null, "at": null, "sha256": null, "width": 0, "height": 0, "bytes": "0", "data": null }),
        Some(r) => {
            let revision: String = r.get(0);
            let at: DateTime<Utc> = r.get(6);
            let by: String = r.get(7);
            if view.sees(&by) {
                let data: Option<Vec<u8>> = r.get(5);
                json!({
                    "revision": revision,
                    "by": by,
                    "at": clock::iso(at),
                    "sha256": r.get::<_, Option<String>>(1),
                    "width": r.get::<_, i32>(2),
                    "height": r.get::<_, i32>(3),
                    "bytes": r.get::<_, i32>(4).to_string(),
                    "data": data.map(|d| B64.encode(d)),
                })
            } else {
                json!({ "revision": revision, "by": null, "at": clock::iso(at), "sha256": null, "width": 0, "height": 0, "bytes": "0", "data": null })
            }
        }
    };
    admission::seen(hub, &me).await?;
    ok(out)
}

#[tracing::instrument(level = "debug", skip_all)]
pub async fn set(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let (me, body) = admission::admit_post(hub, req).await?;
    let op = ops::op_of(&body)?;
    let feed_id = feed_field(&body)?;
    // the image, checked by the existing validator before any lock
    let image: Option<(Vec<u8>, Value)> = match body.get("data") {
        Some(Value::Null) => None,
        Some(Value::String(data)) => {
            if data.len() > (MAX_BYTES + 2) / 3 * 4 {
                return Err(too_large().into());
            }
            let bytes = B64.decode(data).map_err(|_| FeedError::invalid("data must be a standard base64 PNG"))?;
            if bytes.len() > MAX_BYTES {
                return Err(too_large().into());
            }
            let Some((w, h)) = png_size(&bytes) else {
                return Err(FeedError::invalid("invalid picture; use a bounded static normalized PNG").into());
            };
            let candidate = json!({
                "revision": format!("{:020}-{}", 1, "0".repeat(32)),
                "sha256": hex::encode(Sha256::digest(&bytes)),
                "width": w,
                "height": h,
                "bytes": bytes.len(),
                "data": data,
            });
            let checked = pictures::validate(&candidate).map_err(|_| FeedError::invalid("invalid picture; use a bounded static normalized PNG"))?;
            Some((bytes, checked))
        }
        None => return Err(FeedError::invalid("data is required (null clears the picture)").into()),
        Some(_) => return Err(FeedError::invalid("data must be a base64 string or null").into()),
    };
    let sha = image.as_ref().map(|(_, v)| v["sha256"].as_str().unwrap_or_default().to_string());
    let args = ops::digest(ROUTE, &json!([feed_id, sha]));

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
    let prev = db::query_opt(&tx, "SELECT revision, at FROM feed_pictures WHERE feed_n = $1 FOR UPDATE", &[&feed.n])
        .await
        .map_err(store::internal)?
        .map(|r| (r.get::<_, String>(0), r.get::<_, DateTime<Utc>>(1)));
    let at = next_stamp(prev.as_ref().map(|p| p.1).max(feed.picture_at));
    let tail = match &sha {
        Some(s) => s[..32].to_string(),
        None => uuid::Uuid::new_v4().simple().to_string(),
    };
    let revision = format!("{:020}-{tail}", counter(prev.as_ref().map(|p| p.0.as_str())) + 1);
    let (data, width, height, bytes): (Option<Vec<u8>>, i32, i32, i32) = match image {
        Some((b, v)) => (Some(b), v["width"].as_i64().unwrap_or(0) as i32, v["height"].as_i64().unwrap_or(0) as i32, v["bytes"].as_i64().unwrap_or(0) as i32),
        None => (None, 0, 0, 0),
    };
    db::execute(
        &tx,
        "INSERT INTO feed_pictures (feed_n, revision, sha256, width, height, bytes, data, at, by_slug, by_fp)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
         ON CONFLICT (feed_n) DO UPDATE SET revision = excluded.revision, sha256 = excluded.sha256, width = excluded.width,
           height = excluded.height, bytes = excluded.bytes, data = excluded.data, at = excluded.at,
           by_slug = excluded.by_slug, by_fp = excluded.by_fp",
        &[&feed.n, &revision, &sha, &width, &height, &bytes, &data, &at, &me.slug, &me.fp],
    )
    .await
    .map_err(store::internal)?;
    changes::record(&tx, feed.n, Change { slot: Slot::Picture, post: None, removed: false, author: Some((&me.slug, &me.fp)) }, at)
        .await
        .map_err(store::internal)?;
    let receipt = json!({ "feed_id": feed.slug, "revision": revision, "at": clock::iso(at), "by": me.slug });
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
    fn revisions_count_up_and_validate() {
        assert_eq!(counter(None), 0);
        assert_eq!(counter(Some("00000000000000000041-0123456789abcdef0123456789abcdef")), 41);
        let r = format!("{:020}-{}", counter(None) + 1, "a".repeat(32));
        assert!(pictures::valid_revision(&r), "{r}");
        assert_eq!(png_size(b"GIF89a"), None);
    }
}
