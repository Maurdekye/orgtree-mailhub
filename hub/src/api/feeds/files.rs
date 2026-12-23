//! `POST /api/feeds/files` (upload) and `GET /api/feeds/files/{id}`
//! (download) (contract A5, design 4.5). Piece A3.
//!
//! Upload: the raw bytes of one file for one feed (`feed_id`, or a slug that
//! doesn't exist yet with `create_if_missing=true`, which creates nothing),
//! streamed to disk under the hub's normal attachment limit (read once per
//! upload), with the declared length and SHA-256 checked against what
//! arrived. It is staged privately for its uploader (address and
//! fingerprint) and that canonical slug, for seven days, until a send binds
//! it (`feeds::files::bind`). The retry key is `op`: the same key with the
//! same arguments (the digest among them) answers the first receipt, with
//! other arguments 409.
//!
//! Download: everyone admitted to the hub, with its own credentials on every
//! request, can fetch a file of a live post it can see, named by the post
//! and the feed it belongs to. Staged, removed, filtered or misnamed files
//! are 404. Always a download (octet-stream, attachment disposition,
//! nosniff, private no-store), never content the hub would display; one
//! optional byte range.

use std::sync::Arc;

use futures::StreamExt;
use http::{header, StatusCode};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::api::{ok, ApiError, ApiResult, Hub, Req};
use crate::blobs::{self, UploadFiles};
use crate::feeds::error::FeedError;
use crate::feeds::files::{self, FeedFile, Served};
use crate::feeds::visibility::View;
use crate::feeds::{admission, ops, store};
use crate::wire::{latin1, pg_text, py_basename, py_int, py_prefix};
use crate::{clock, db};

const ROUTE: &str = "upload";

fn query_slug(req: &Req) -> Result<String, FeedError> {
    match req.query("feed_id") {
        Some(s) if store::valid_slug(s) => Ok(s.to_string()),
        Some(_) => Err(FeedError::invalid("feed_id is not a feed id")),
        None => Err(FeedError::invalid("feed_id is required")),
    }
}

/// A query boolean: the literals `true` and `false` only (K8).
fn query_bool(req: &Req, key: &str) -> Result<bool, FeedError> {
    match req.query(key) {
        None | Some("false") => Ok(false),
        Some("true") => Ok(true),
        Some(_) => Err(FeedError::invalid(format!("{key} must be true or false"))),
    }
}

/// A MIME type as a client declares it: printable ASCII, no spaces at the
/// ends, at most 255 characters. Kept for the file list only: every
/// download is served as octet-stream whatever it says.
/// The type of an upload that names none (clarification K39).
const OCTET_STREAM: &str = "application/octet-stream";

fn valid_mime(m: &str) -> bool {
    !m.is_empty() && m.len() <= 255 && m.trim() == m && m.bytes().all(|b| (0x20..0x7f).contains(&b)) && m.contains('/')
}

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn upload(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let me = admission::admit_query(hub, req).await?;
    let feed_id = query_slug(req)?;
    let op = match req.query("op") {
        Some(o) if ops::valid_key(o) => o.to_string(),
        Some(_) => return Err(FeedError::invalid("op must be 1 to 64 letters, digits, hyphens or underscores").into()),
        None => return Err(FeedError::invalid("op is required").into()),
    };
    let declared_bytes: u64 = match req.query("bytes").map(|b| (b, b.parse::<u64>())) {
        Some((b, Ok(n))) if b.bytes().all(|c| c.is_ascii_digit()) => n,
        Some(_) => return Err(FeedError::invalid("bytes must be the file's size as a decimal string").into()),
        None => return Err(FeedError::invalid("bytes is required").into()),
    };
    let declared_sha = match req.query("sha256") {
        Some(s) if s.len() == 64 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) => s.to_string(),
        Some(_) => return Err(FeedError::invalid("sha256 must be 64 lowercase hex digits").into()),
        None => return Err(FeedError::invalid("sha256 is required").into()),
    };
    let mime = match req.query("mime") {
        None => None,
        Some(m) if valid_mime(m) => Some(m.to_string()),
        Some(_) => return Err(FeedError::invalid("mime is not a valid media type").into()),
    };
    let create = query_bool(req, "create_if_missing")?;
    let raw_name = req.query("name").unwrap_or("file").to_string();
    if raw_name.contains('\0') {
        return Err(FeedError::invalid("name contains a NUL character").into());
    }
    let declared = py_prefix(py_basename(&raw_name), 255);
    let name = pg_text(if declared.trim().is_empty() { "file".to_string() } else { declared.to_string() });
    let args = ops::digest(ROUTE, &json!([feed_id, name, declared_bytes.to_string(), declared_sha, mime, create]));
    // K39: no named type is octet-stream, so FeedFile.mime is always present
    let mime = Some(mime.unwrap_or_else(|| OCTET_STREAM.to_string()));

    // the feed: retired is 410; absent is 404 unless staged for a first post
    {
        let c = hub.db.get().await?;
        match store::find(&c, &feed_id, false).await.map_err(store::internal)? {
            Some(f) if f.retired => return Err(FeedError::gone("this feed was removed; its id stays reserved").into()),
            Some(_) => {}
            None if create => {}
            None => return Err(FeedError::not_found("no such feed (create_if_missing=true stages for a first post)").into()),
        }
        if let Some(receipt) = ops::prior(&c, &me, &op, ROUTE, &args).await? {
            drop(c);
            admission::seen(hub, &me).await?;
            return ok(duplicate(receipt, true));
        }
    }

    // the hub's normal attachment limit, read once for this upload
    let Ok(limit) = blobs::attachment_limit(&hub.cfg) else {
        return Err(FeedError::unavailable("attachment limit configuration is invalid").into());
    };
    let too_large = || -> ApiError { FeedError::new(StatusCode::PAYLOAD_TOO_LARGE, format!("the file exceeds the hub's limit of {limit} bytes")).with("max_message_bytes", json!(limit)).into() };
    if declared_bytes > limit {
        return Err(too_large());
    }
    if let Some(len) = req.headers.get(header::CONTENT_LENGTH) {
        match py_int(&latin1(len.as_bytes())) {
            Some(n) if n >= 0 && n > limit as i128 => return Err(too_large()),
            Some(n) if n >= 0 => {}
            _ => return Err(FeedError::malformed("invalid Content-Length").into()),
        }
    }
    let dir = hub.cfg.blob_dir();
    tokio::fs::create_dir_all(&dir).await?;
    let id = files::new_id();
    let mut guard = UploadFiles { partial: dir.join(format!("{id}.part")), final_path: dir.join(&id), committed: false };
    let mut out = tokio::fs::OpenOptions::new().write(true).create_new(true).open(&guard.partial).await?;
    let mut size: u64 = 0;
    let mut hash = Sha256::new();
    let mut stream = std::mem::take(&mut req.body).into_data_stream();
    while let Some(chunk) = stream.next().await {
        // a client that hangs up mid-upload: the guard removes the partial
        let chunk = chunk.map_err(|e| FeedError::malformed(format!("upload interrupted: {e}")))?;
        size += chunk.len() as u64;
        if size > limit {
            return Err(too_large());
        }
        hash.update(&chunk);
        out.write_all(&chunk).await?;
    }
    out.flush().await?;
    drop(out);
    if size != declared_bytes {
        return Err(FeedError::invalid(format!("{size} bytes arrived, {declared_bytes} were declared")).into());
    }
    if hex::encode(hash.finalize()) != declared_sha {
        return Err(FeedError::invalid("the bytes do not match sha256").into());
    }
    tokio::fs::rename(&guard.partial, &guard.final_path).await?;

    let now = clock::now();
    let expires = now + chrono::Duration::days(files::UNBOUND_DAYS);
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    // a concurrent first try of the same operation may have finished meanwhile
    if let Some(receipt) = ops::prior(&tx, &me, &op, ROUTE, &args).await? {
        drop(tx);
        drop(c);
        admission::seen(hub, &me).await?;
        return ok(duplicate(receipt, true));
    }
    db::execute(
        &tx,
        "INSERT INTO feed_files (id, owner_slug, owner_fp, feed, name, mime, bytes, sha256, created_at, expires_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
        &[&id, &me.slug, &me.fp, &feed_id, &name, &mime, &(size as i64), &declared_sha, &now, &expires],
    )
    .await
    .map_err(store::internal)?;
    let file = FeedFile { id: id.clone(), name, bytes: size as i64, mime, sha256: declared_sha };
    let receipt = json!({ "file": file.json(), "expires_at": clock::iso(expires) });
    if let Err(taken) = ops::keep(&tx, &me, &op, ROUTE, &feed_id, &args, &receipt, now).await {
        // No feed lock is held here, so an identical try of the same op can
        // pass both lookups above and keep first. Ours rolls back (and the
        // guard removes our bytes); the same request answers that receipt.
        drop(tx);
        drop(c);
        let c = hub.db.get().await?;
        if let Some(receipt) = ops::prior(&c, &me, &op, ROUTE, &args).await? {
            drop(c);
            admission::seen(hub, &me).await?;
            return ok(duplicate(receipt, true));
        }
        return Err(taken.into());
    }
    tx.commit().await?;
    guard.committed = true;
    drop(c);
    admission::seen(hub, &me).await?;
    ok(duplicate(receipt, false))
}

fn duplicate(mut receipt: serde_json::Value, d: bool) -> serde_json::Value {
    receipt["duplicate"] = json!(d);
    receipt
}

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn download(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let me = admission::admit_query(hub, req).await?;
    let id = super::file_id(req);
    let feed_id = query_slug(req)?;
    let post_id = match req.query("post_id") {
        Some(p) if !p.is_empty() && p.len() <= 128 => p.to_string(),
        _ => return Err(FeedError::invalid("post_id is required").into()),
    };
    let range = req.headers.get(header::RANGE).map(|v| latin1(v.as_bytes()));
    let view = View::of(hub, &me.slug);
    let not_found = || -> ApiResult { Err(FeedError::not_found("no such file").into()) };
    if !files::valid_id(&id) {
        return not_found();
    }
    let c = hub.db.get().await?;
    let feed = store::live(&c, &feed_id, false).await?;
    let row = db::query_opt(
        &c,
        "SELECT f.name, f.sha256, p.from_slug FROM feed_files f
           JOIN feed_posts p ON p.feed_n = $1 AND p.seq = f.post_seq
          WHERE f.id = $2 AND f.feed = $3 AND f.role = 'file' AND p.id = $4 AND p.removed_at IS NULL",
        &[&feed.n, &id, &feed.slug, &post_id],
    )
    .await
    .map_err(store::internal)?;
    drop(c);
    let Some(row) = row else { return not_found() };
    let (name, sha, author): (String, String, String) = (row.get(0), row.get(1), row.get(2));
    if !view.sees(&author) {
        return not_found();
    }
    let Some(path) = files::blob(&hub.cfg.blob_dir(), &id) else { return Err(FeedError::gone("the file's bytes are gone").into()) };
    let resp = files::serve_blob(&path, range.as_deref(), &Served { ctype: "application/octet-stream", name: Some(&name), sha256: &sha }).await?;
    admission::seen(hub, &me).await?;
    Ok(resp)
}
