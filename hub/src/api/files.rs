//! Attachments: a streamed upload owned by its uploader, bound to one
//! message by a send, downloadable by the uploader and by that message's
//! recipient, who may each also take a copy of their own to send on. The bytes never sit in memory whole: an upload goes to disk
//! chunk by chunk, a download streams from the file.

use std::sync::Arc;

use axum::body::Body;
use futures::StreamExt;
use http::{header, HeaderValue, Response, StatusCode};
use serde_json::json;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};

use super::mail::{authed_callers, mark_seen};
use crate::auth::Caller;
use sha2::{Digest, Sha256};

use super::{ok, refuse, ApiError, ApiResult, Hub, Req};
use crate::blobs::{self, UploadFiles};
use crate::clock;
use crate::db;
use crate::wire::{latin1, pg_text, py_basename, py_int, py_prefix, py_strip};

pub(super) fn token(caller: &Caller) -> String {
    super::pictures::owner_token(&caller.slug, &caller.fingerprint)
}

// Take the short identity lock only after streaming. Re-registration
// during an upload must not transfer the staged file to another owner.
pub(super) async fn check_owner(c: &impl deadpool_postgres::GenericClient, slug: &str, expected: Option<&str>) -> ApiResult<()> {
    if let Some(expected) = expected {
        let row = db::query_opt(c, "SELECT fingerprint FROM identities WHERE slug=$1 FOR SHARE", &[&slug]).await?;
        if !row.is_some_and(|r| super::pictures::owner_token(slug, r.get(0)) == expected) {
            return refuse(StatusCode::FORBIDDEN, "upload owner changed");
        }
    }
    Ok(())
}

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn upload(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let name = req.query_str("name", "file");
    let callers = authed_callers(hub, req).await?;
    if callers.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let owner = callers[0].slug.clone();
    let proof = hub.copies_on().then(|| token(&callers[0]));
    let tainted = name.contains('\0');
    let mut hash = proof.as_ref().map(|_| Sha256::new());
    // the limit is read ONCE per upload: a change applies to later uploads
    let Ok(limit) = blobs::attachment_limit(&hub.cfg) else {
        return refuse(StatusCode::SERVICE_UNAVAILABLE, "attachment limit configuration is invalid");
    };
    let too_large = format!("attachment exceeds hub limit of {limit} bytes");
    if let Some(len) = req.headers.get(header::CONTENT_LENGTH) {
        match py_int(&latin1(len.as_bytes())) {
            Some(declared) if declared >= 0 => {
                if declared > limit as i128 {
                    return refuse(StatusCode::PAYLOAD_TOO_LARGE, too_large);
                }
            }
            _ => return refuse(StatusCode::BAD_REQUEST, "invalid Content-Length"),
        }
    }
    let dir = hub.cfg.blob_dir();
    tokio::fs::create_dir_all(&dir).await?;
    let aid = uuid::Uuid::new_v4().simple().to_string();
    let mut files = UploadFiles { partial: dir.join(format!("{aid}.part")), final_path: dir.join(&aid), committed: false };
    let mut out = tokio::fs::OpenOptions::new().write(true).create_new(true).open(&files.partial).await?;
    let mut size: u64 = 0;
    let mut stream = std::mem::take(&mut req.body).into_data_stream();
    while let Some(chunk) = stream.next().await {
        // a client that hangs up mid-upload: the guard removes the partial
        let chunk = chunk.map_err(|e| ApiError::Http(StatusCode::BAD_REQUEST, format!("upload interrupted: {e}")))?;
        size = size.checked_add(chunk.len() as u64).ok_or_else(|| ApiError::Http(StatusCode::PAYLOAD_TOO_LARGE, too_large.clone()))?;
        if let Some(h) = &mut hash { h.update(&chunk); }
        if size > limit {
            return refuse(StatusCode::PAYLOAD_TOO_LARGE, too_large);
        }
        out.write_all(&chunk).await?;
    }
    out.flush().await?;
    drop(out);
    tokio::fs::rename(&files.partial, &files.final_path).await?;
    let declared = py_prefix(py_basename(&name), 255);
    let name = pg_text(if declared.is_empty() { "file".to_string() } else { declared.to_string() });
    let observed = hash.map(|h| hex::encode(h.finalize()));
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    check_owner(&tx, &owner, proof.as_deref()).await?;
    db::execute(
        &tx,
        "INSERT INTO attachments (id, owner_slug, name, bytes, created_at, upload_owner, verified_sha256, name_tainted)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        &[&aid, &owner, &name, &(size as i64), &clock::now(), &proof, &observed, &tainted],
    ).await?;
    tx.commit().await?;
    files.committed = true;
    mark_seen(hub, &c, std::slice::from_ref(&owner)).await?;
    if let Some(hash) = observed {
        return ok(json!({"id":aid, "name":name, "bytes":size, "sha256":hash}));
    }
    ok(json!({ "id": aid, "bytes": size }))
}

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn download(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let aid = req.path.strip_prefix("/api/attachments/").unwrap_or("").to_string();
    let callers = authed_callers(hub, req).await?;
    if callers.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let c = hub.db.get().await?;
    let file = readable(hub, &c, &callers, &aid).await?;
    drop(c);
    let Some(path) = blobs::blob_path(&hub.cfg.blob_dir(), &aid) else { return refuse(StatusCode::GONE, "blob expired") };
    serve_file(RangeAsk::of(req), &path, Some(&file.name), "application/octet-stream").await
}

/// An attachment the caller may read, and as which of its addresses.
struct Readable {
    name: String,
    reader: String,
    target: Option<String>,
    expected: Option<String>,
    bytes: i64,
    tainted: bool,
}

/// Who may read an attachment: its owner, or the recipient of the message it
/// is bound to. The ONE rule, for a download and for a copy alike
/// (`attachment-copy`): 404 for an unknown id, 403 for anyone else.
async fn readable(hub: &Hub, c: &impl deadpool_postgres::GenericClient, callers: &[Caller], aid: &str) -> ApiResult<Readable> {
    let row = if aid.contains('\0') {
        None
    } else {
        db::query_opt(c, "SELECT owner_slug, name, message_id, upload_owner, recipient_owner, verified_sha256, bytes, name_tainted FROM attachments WHERE id = $1", &[&aid]).await?
    };
    let Some(row) = row else { return refuse(StatusCode::NOT_FOUND, "no such attachment") };
    let owner: String = row.get(0);
    let name: String = row.get(1);
    let message: Option<String> = row.get(2);
    let protected = row.get::<_, Option<String>>(3).is_some();
    let access = |slug: &str, slot: usize| {
        let required = row.get::<_, Option<String>>(slot);
        let caller = callers.iter().find(|a| a.slug == slug && (!protected || Some(token(a)) == required))?;
        Some(Readable {
            name: name.clone(), reader: slug.to_owned(), expected: row.get(5), bytes: row.get(6),
            target: hub.copies_on().then(|| token(caller)),
            tainted: !protected || row.get(7),
        })
    };
    if let Some(file) = access(&owner, 3) { return Ok(file); }
    if let Some(mid) = message.filter(|m| !m.is_empty()) {
        if let Some(m) = db::query_opt(c, "SELECT to_slug FROM messages WHERE id = $1", &[&mid]).await? {
            let to: String = m.get(0);
            if let Some(file) = access(&to, 4) { return Ok(file); }
        }
    }
    refuse(StatusCode::FORBIDDEN, "not yours")
}

/// `POST /api/attachments/copy` (feature `attachment-copy`, v2.6.1): whoever
/// may download `from` gets a new attachment of their own with the same name
/// and bytes, bound to no message, to send on like an upload. Forwarding a
/// file then needs no bytes on the forwarder's device. The new file is a hard
/// link to the stored one (a blob is never rewritten), or a copy where the
/// file system refuses a link.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn copy(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let body = req.json_object_strict_max(4096).await?;
    let callers = authed_callers(hub, req).await?;
    if callers.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let Some(from) = body.get("from").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) else {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, "from: an attachment id");
    };
    let mut c = hub.db.get().await?;
    let file = readable(hub, &c, &callers, from).await?;
    let dir = hub.cfg.blob_dir();
    let Some(source) = blobs::blob_path(&dir, from) else { return refuse(StatusCode::GONE, "blob expired") };
    let aid = uuid::Uuid::new_v4().simple().to_string();
    // the guard removes what this call wrote unless the row came to exist
    let mut files = UploadFiles { partial: dir.join(format!("{aid}.part")), final_path: dir.join(&aid), committed: false };
    if tokio::fs::hard_link(&source, &files.final_path).await.is_err() {
        match tokio::fs::copy(&source, &files.partial).await {
            Ok(_) => tokio::fs::rename(&files.partial, &files.final_path).await?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return refuse(StatusCode::GONE, "blob expired"),
            Err(e) => return Err(e.into()),
        }
    }
    let size = tokio::fs::metadata(&files.final_path).await?.len();
    let observed = if file.target.is_some() {
        let hash = super::transfers::sha256_file(&files.final_path).await?;
        if Some(size) != u64::try_from(file.bytes).ok() || file.expected.as_ref().is_some_and(|v| v != &hash) {
            return refuse(StatusCode::GONE, "attachment changed");
        }
        Some(hash)
    } else { None };
    let tx = c.transaction().await?;
    check_owner(&tx, &file.reader, file.target.as_deref()).await?;
    let source = readable(hub, &tx, &callers, from).await?;
    if source.reader != file.reader || source.target != file.target {
        return refuse(StatusCode::FORBIDDEN, "source authorization changed");
    }
    db::execute(
        &tx,
        "INSERT INTO attachments (id, owner_slug, name, bytes, created_at, upload_owner, verified_sha256, name_tainted)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        &[&aid, &file.reader, &file.name, &(size as i64), &clock::now(), &file.target, &observed, &file.tainted],
    ).await?;
    tx.commit().await?;
    files.committed = true;
    mark_seen(hub, &c, std::slice::from_ref(&file.reader)).await?;
    let mut response = json!({ "id": aid, "bytes": size, "name": file.name });
    if let Some(hash) = observed { response["sha256"] = json!(hash); }
    ok(response)
}

/// The request's Range and If-Range, read before the response is built (the
/// request itself is not held across the file's reads).
struct RangeAsk {
    range: Option<String>,
    if_range: Option<String>,
}

impl RangeAsk {
    fn of(req: &Req) -> RangeAsk {
        RangeAsk {
            range: req.headers.get(header::RANGE).map(|v| latin1(v.as_bytes())),
            if_range: req.headers.get(header::IF_RANGE).map(|v| latin1(v.as_bytes())),
        }
    }
}

/// G6: `GET /api/messages/{id}/body[?slug=]` — a message's whole body, for
/// its sender or recipient while their copy exists: from the row, or
/// streamed from its file (with ranges, so a long one can be resumed).
#[tracing::instrument(level = "debug", skip(hub, req), ret(level = "debug"), err(level = "debug", Debug))]
pub async fn message_body(hub: &Arc<Hub>, req: &mut Req, id: &str) -> ApiResult {
    let who = super::mail::caller_with_owner(hub, req).await?;
    let me = who.slug.clone();
    let ranges = RangeAsk::of(req);
    let c = hub.db.get().await?;
    let row = if id.contains('\0') {
        None
    } else {
        db::query_opt(
            &c,
            "SELECT m.body, m.body_part, m.from_slug, m.copy_envelope, a.id, a.upload_owner, a.recipient_owner,
                    (m.copy_plan IS NOT NULL OR m.copy_targets IS NOT NULL), m.thread_n, m.thread_id, m.attachments
               FROM messages m LEFT JOIN attachments a ON a.id=m.body_part
              WHERE m.id=$1 AND ((m.from_slug=$2 AND m.sender_deleted_at IS NULL)
                               OR (m.to_slug=$2 AND m.recipient_deleted_at IS NULL))",
            &[&id, &me],
        )
        .await?
    };
    let Some(row) = row else { return refuse(StatusCode::NOT_FOUND, "no such message") };
    let sent = row.get::<_, &str>(2) == me;
    if let Some(env) = row.get::<_, Option<serde_json::Value>>(3) {
        #[cfg(feature = "receiver-read")]
        let allowed = super::retention::local(&env["route_facts"], hub, id).is_some_and(|f|
            f[if sent { "from_owner" } else { "to_owner" }] == token(&who)
            && super::retention::matches_envelope(&env, f, row.get(8), row.get(9), &row.get(10)));
        #[cfg(not(feature = "receiver-read"))]
        let allowed = super::retention::owns(&env["route_facts"], hub, id, &me, &who.fingerprint, sent);
        if !allowed {
            return refuse(StatusCode::FORBIDDEN, "not yours");
        }
    } else if cfg!(feature = "receiver-read") && row.get::<_, bool>(7) {
        return refuse(StatusCode::FORBIDDEN, "not yours");
    }
    // A committed sweep may still have disk work to do. Preserve the
    // expired-body response even while a reclaimed file is on disk.
    if row.get::<_, Option<&str>>(1).is_some() {
        if row.get::<_, Option<&str>>(4).is_none() {
            return refuse(StatusCode::GONE, "blob expired");
        }
        if row.get::<_, Option<&str>>(5).is_some()
            && row.get::<_, Option<String>>(if sent { 5 } else { 6 }) != Some(token(&who)) {
            return refuse(StatusCode::FORBIDDEN, "not yours");
        }
    }
    mark_seen(hub, &c, std::slice::from_ref(&me)).await?;
    drop(c);
    const TEXT: &str = "text/plain; charset=utf-8";
    match row.get::<_, Option<String>>(1) {
        None => {
            let mut r = Response::new(Body::from(row.get::<_, String>(0)));
            r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static(TEXT));
            Ok(r)
        }
        Some(part) => {
            let Some(path) = blobs::blob_path(&hub.cfg.blob_dir(), &part) else { return refuse(StatusCode::GONE, "blob expired") };
            serve_file(ranges, &path, None, TEXT).await
        }
    }
}

/// A file as Starlette's FileResponse served it: ETag, Last-Modified,
/// Accept-Ranges, and Range (one range, several as multipart/byteranges,
/// 400/416 refusals), streamed, never read whole.
async fn serve_file(ranges: RangeAsk, path: &std::path::Path, name: Option<&str>, ctype: &'static str) -> ApiResult {
    let meta = match tokio::fs::metadata(path).await {
        Ok(m) if m.is_file() => m,
        _ => return refuse(StatusCode::GONE, "blob expired"),
    };
    let size = meta.len();
    let mut file = match tokio::fs::File::open(&path).await {
        Ok(f) => f,
        Err(_) => return refuse(StatusCode::GONE, "blob expired"),
    };
    let modified: Option<chrono::DateTime<chrono::Utc>> = meta.modified().ok().map(Into::into);
    let etag = {
        use sha2::Digest;
        let stamp = modified.map(|m| m.timestamp_nanos_opt().unwrap_or(0)).unwrap_or(0);
        format!("\"{}\"", &hex::encode(sha2::Sha256::digest(format!("{stamp}-{size}")))[..32])
    };
    let mut resp = Response::new(Body::empty());
    let h = resp.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(ctype));
    if let Some(Ok(v)) = name.map(|n| HeaderValue::from_str(&crate::wire::content_disposition(n))) {
        h.insert(header::CONTENT_DISPOSITION, v);
    }
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    if let Some(m) = modified {
        if let Ok(v) = HeaderValue::from_str(&m.format("%a, %d %b %Y %H:%M:%S GMT").to_string()) {
            h.insert(header::LAST_MODIFIED, v);
        }
    }
    if let Ok(v) = HeaderValue::from_str(&etag) {
        h.insert(header::ETAG, v);
    }
    let RangeAsk { range, if_range } = ranges;
    let last_modified = resp.headers().get(header::LAST_MODIFIED).map(|v| latin1(v.as_bytes()));
    let use_range = match (&range, &if_range) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(_), Some(ir)) => Some(ir) == last_modified.as_ref() || *ir == etag,
    };
    let ranges = match range.filter(|_| use_range) {
        None => None,
        Some(r) => match parse_ranges(&r, size) {
            Ok(r) => Some(r),
            Err(RangeError::Malformed(text)) => return Ok(super::plain(StatusCode::BAD_REQUEST, text)),
            Err(RangeError::NotSatisfiable) => {
                let mut r = super::plain(StatusCode::RANGE_NOT_SATISFIABLE, "");
                if let Ok(v) = HeaderValue::from_str(&format!("bytes */{size}")) {
                    r.headers_mut().insert(header::CONTENT_RANGE, v);
                }
                r.headers_mut().insert(header::CONTENT_LENGTH, HeaderValue::from(0u64));
                return Ok(r);
            }
        },
    };
    match ranges.as_deref() {
        None => {
            resp.headers_mut().insert(header::CONTENT_LENGTH, HeaderValue::from(size));
            *resp.body_mut() = Body::from_stream(tokio_util::io::ReaderStream::with_capacity(file, CHUNK));
        }
        Some([(start, end)]) => {
            *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
            if let Ok(v) = HeaderValue::from_str(&format!("bytes {start}-{}/{size}", end - 1)) {
                resp.headers_mut().insert(header::CONTENT_RANGE, v);
            }
            resp.headers_mut().insert(header::CONTENT_LENGTH, HeaderValue::from(end - start));
            file.seek(std::io::SeekFrom::Start(*start)).await?;
            let part = tokio::io::AsyncReadExt::take(file, end - start);
            *resp.body_mut() = Body::from_stream(tokio_util::io::ReaderStream::with_capacity(part, CHUNK));
        }
        Some(many) => {
            // Starlette draws 13 random bytes as hex for the boundary
            let boundary = uuid::Uuid::new_v4().simple().to_string()[..26].to_string();
            let fixed = 49 + boundary.len() as u64 + ctype.len() as u64 + size.to_string().len() as u64;
            let length: u64 = many
                .iter()
                .map(|(s, e)| s.to_string().len() as u64 + (e - 1).to_string().len() as u64 + fixed + (e - s))
                .sum::<u64>()
                + 4
                + boundary.len() as u64;
            *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
            if let Ok(v) = HeaderValue::from_str(&format!("multipart/byteranges; boundary={boundary}")) {
                resp.headers_mut().insert(header::CONTENT_TYPE, v);
            }
            resp.headers_mut().insert(header::CONTENT_LENGTH, HeaderValue::from(length));
            *resp.body_mut() = Body::from_stream(multipart(file, many.to_vec(), boundary, ctype, size));
        }
    }
    Ok(resp)
}

const CHUNK: usize = 64 * 1024;

enum RangeError {
    Malformed(&'static str),
    NotSatisfiable,
}

/// Starlette's `FileResponse._parse_range_header` (what v1's downloads
/// answered): half-open byte ranges, merged when several overlap.
fn parse_ranges(header: &str, size: u64) -> Result<Vec<(u64, u64)>, RangeError> {
    let Some((units, spec)) = header.split_once('=') else { return Err(RangeError::Malformed("Malformed range header.")) };
    if py_strip(units).to_lowercase() != "bytes" {
        return Err(RangeError::Malformed("Only support bytes range"));
    }
    let size_i = size as i128;
    let mut ranges: Vec<(i128, i128)> = Vec::new();
    for part in spec.split(',') {
        let part = py_strip(part);
        if part.is_empty() || part == "-" {
            continue;
        }
        let Some((s, e)) = part.split_once('-') else { continue };
        let (s, e) = (py_strip(s), py_strip(e));
        let start = if !s.is_empty() {
            match py_int(s) {
                Some(v) => v,
                None => continue,
            }
        } else {
            match py_int(e) {
                Some(v) => size_i - v,
                None => continue,
            }
        };
        let end = if !s.is_empty() && !e.is_empty() {
            match py_int(e) {
                Some(v) if v < size_i => v + 1,
                Some(_) => size_i,
                None => continue,
            }
        } else {
            size_i
        };
        ranges.push((start, end));
    }
    if ranges.is_empty() {
        return Err(RangeError::Malformed("Range header: range must be requested"));
    }
    if ranges.iter().any(|(s, _)| !(0 <= *s && *s < size_i)) {
        return Err(RangeError::NotSatisfiable);
    }
    if ranges.iter().any(|(s, e)| s > e) {
        return Err(RangeError::Malformed("Range header: start must be less than end"));
    }
    let mut ranges: Vec<(u64, u64)> = ranges.into_iter().map(|(s, e)| (s as u64, e as u64)).collect();
    if ranges.len() == 1 {
        return Ok(ranges);
    }
    ranges.sort();
    let mut merged: Vec<(u64, u64)> = vec![ranges[0]];
    for (s, e) in ranges.into_iter().skip(1) {
        let last = merged.last_mut().expect("at least one range");
        if s <= last.1 {
            last.1 = last.1.max(e);
        } else {
            merged.push((s, e));
        }
    }
    Ok(merged)
}

/// The multipart/byteranges body Starlette writes for several ranges, read
/// from the file a chunk at a time.
fn multipart(
    file: tokio::fs::File,
    ranges: Vec<(u64, u64)>,
    boundary: String,
    ctype: &'static str,
    size: u64,
) -> impl futures::Stream<Item = std::io::Result<bytes::Bytes>> + Send {
    struct State {
        file: tokio::fs::File,
        ranges: Vec<(u64, u64)>,
        i: usize,
        pos: u64,
        in_body: bool,
        done: bool,
    }
    let start = State { file, ranges, i: 0, pos: 0, in_body: false, done: false };
    futures::stream::unfold(start, move |mut st| {
        let boundary = boundary.clone();
        async move {
            use tokio::io::AsyncReadExt;
            if st.done {
                return None;
            }
            if st.i == st.ranges.len() {
                st.done = true;
                return Some((Ok(bytes::Bytes::from(format!("--{boundary}--"))), st));
            }
            let (s, e) = st.ranges[st.i];
            if !st.in_body {
                if let Err(err) = st.file.seek(std::io::SeekFrom::Start(s)).await {
                    st.done = true;
                    return Some((Err(err), st));
                }
                st.pos = s;
                st.in_body = true;
                let head = format!("--{boundary}\r\nContent-Type: {ctype}\r\nContent-Range: bytes {s}-{}/{size}\r\n\r\n", e - 1);
                return Some((Ok(bytes::Bytes::from(head)), st));
            }
            if st.pos < e {
                let mut buf = vec![0u8; ((e - st.pos) as usize).min(CHUNK)];
                return match st.file.read(&mut buf).await {
                    Ok(0) => {
                        st.done = true;
                        Some((Err(std::io::ErrorKind::UnexpectedEof.into()), st))
                    }
                    Ok(n) => {
                        buf.truncate(n);
                        st.pos += n as u64;
                        Some((Ok(bytes::Bytes::from(buf)), st))
                    }
                    Err(err) => {
                        st.done = true;
                        Some((Err(err), st))
                    }
                };
            }
            st.i += 1;
            st.in_body = false;
            Some((Ok(bytes::Bytes::from_static(b"\r\n")), st))
        }
    })
}
