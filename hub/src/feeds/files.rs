//! Files in feeds: staged uploads, binding at send, long bodies, the file
//! list of a post (`feed_files`; contract A5, clarification P1). Piece A3.
//!
//! A feed file is a separate kind of upload (design 4.5): staged privately
//! for one owner (address and fingerprint) and one canonical slug, bound
//! exactly once to one post of that feed, then readable by everyone admitted
//! to the hub for as long as its post lives. It never shares a table or an
//! id with a direct-mail attachment (ids are `f` + 32 hex; direct mail's are
//! 32 hex), so neither can be named in the other's place.
//!
//! The bytes live at `<HUB_DATA>/blobs/<id>` (`blobs::blob_path`). A blob is
//! never rewritten: what was checked once stays true. Rows go first, inside
//! the transaction; bytes are unlinked after its commit (`unlink`).
//!
//! The send (piece A1) calls these at lock step 4 (`feed_files` rows, id
//! order), under the feed head lock, and checks the total size against
//! `max_message_bytes` with the sizes they return. Reading a body part
//! (`read_body_part`) and writing an inline long text (`store_body`) happen
//! BEFORE that transaction, so no lock is held while a large file is read
//! or written.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use deadpool_postgres::GenericClient;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::error::{Conflict, FeedError};
use crate::blobs::{self, UploadFiles};
use crate::{clock, db};

/// Texts longer than this are stored as a body file (clarification P1).
pub const INLINE_BODY_MAX: usize = 64 * 1024;

/// A long text's preview in the post row: its first 20,000 characters, as
/// direct mail keeps (`api::mail::BODY_MAX`).
pub const BODY_PREVIEW_CHARS: usize = crate::api::mail::BODY_MAX;

/// An upload no send bound is kept this long (as direct mail's).
pub const UNBOUND_DAYS: i64 = crate::sweep::UNBOUND_UPLOAD_DAYS;

/// A new feed file id: `f` and 32 lowercase hex digits.
pub fn new_id() -> String {
    format!("f{}", uuid::Uuid::new_v4().simple())
}

/// Is `id` shaped like a feed file id? (Anything else names no feed file.)
pub fn valid_id(id: &str) -> bool {
    id.len() == 33 && id.starts_with('f') && id[1..].bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

/// Where a feed file's bytes are.
pub fn blob(dir: &Path, id: &str) -> Option<PathBuf> {
    blobs::blob_path(dir, id)
}

/// Unlink the bytes of files whose rows a committed transaction deleted.
/// Missing files are fine (a crash between commit and unlink leaves an
/// orphan blob, never a row without bytes that answers 200).
pub async fn unlink(dir: &Path, ids: &[String]) {
    for id in ids {
        if let Some(p) = blob(dir, id) {
            let _ = tokio::fs::remove_file(p).await;
        }
    }
}

/// A bound attachment, as a post lists it (`FeedFile`).
#[derive(Clone, Debug)]
pub struct FeedFile {
    pub id: String,
    pub name: String,
    pub bytes: i64,
    pub mime: Option<String>,
    pub sha256: String,
}

impl FeedFile {
    /// The wire object: sizes as decimal strings, `mime` only when known.
    pub fn json(&self) -> Value {
        let mut v = json!({ "id": self.id, "name": self.name, "bytes": self.bytes.to_string(), "sha256": self.sha256 });
        if let Some(m) = &self.mime {
            v["mime"] = json!(m);
        }
        v
    }
}

/// A long body bound to a post: its preview (the first 20,000 characters),
/// its whole size in bytes, and the body file's id.
#[derive(Clone, Debug)]
pub struct LongBody {
    pub preview: String,
    pub bytes: i64,
    pub id: String,
}

/// What a send may do with a staged row.
struct Staged {
    owner_slug: String,
    owner_fp: String,
    feed: String,
    post_seq: Option<i64>,
    expires_at: DateTime<Utc>,
    name: String,
    mime: Option<String>,
    bytes: i64,
    sha256: String,
}

const STAGED_COLS: &str = "id, owner_slug, owner_fp, feed, post_seq, expires_at, name, mime, bytes, sha256";

fn staged_of(r: &tokio_postgres::Row) -> (String, Staged) {
    (
        r.get(0),
        Staged {
            owner_slug: r.get(1),
            owner_fp: r.get(2),
            feed: r.get(3),
            post_seq: r.get(4),
            expires_at: r.get(5),
            name: r.get(6),
            mime: r.get(7),
            bytes: r.get(8),
            sha256: r.get(9),
        },
    )
}

/// The rules for using a staged upload on post `post_seq` of `slug`, by its
/// owner only: someone else's, another feed's, a consumed or a swept one is
/// 409 `upload`; one whose week ran out is 410; one already bound to this
/// same post (as a file and as the body, or twice) is 422.
fn check(row: Option<&Staged>, id: &str, owner: &str, fp: &str, slug: &str, post_seq: i64, now: DateTime<Utc>) -> Result<(), FeedError> {
    let mismatch = || FeedError::conflict(Conflict::Upload, format!("{id} is not an upload of yours for this feed"));
    let Some(s) = row else { return Err(mismatch()) };
    if s.owner_slug != owner || s.owner_fp != fp || s.feed != slug {
        return Err(mismatch());
    }
    match s.post_seq {
        Some(seq) if seq == post_seq => {
            return Err(FeedError::invalid(format!("{id} is named twice in one post (as a file and as the body, or twice)")));
        }
        Some(_) => return Err(FeedError::conflict(Conflict::Upload, format!("{id} is already attached to a post"))),
        None => {}
    }
    if s.expires_at <= now {
        return Err(FeedError::gone(format!("{id} was not posted within {UNBOUND_DAYS} days and has expired")));
    }
    Ok(())
}

/// Bind the staged uploads `ids` to post `post_seq` of `slug`, as its
/// attachments in that order. A no-files call is always fine. Locks the
/// rows in id order (lock step 4).
pub async fn bind(tx: &impl GenericClient, owner: &str, fp: &str, slug: &str, post_seq: i64, ids: &[String]) -> Result<Vec<FeedFile>, FeedError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut seen = std::collections::HashSet::new();
    if let Some(dup) = ids.iter().find(|i| !seen.insert(i.as_str())) {
        return Err(FeedError::invalid(format!("{dup} is named twice in one post")));
    }
    let lookup: Vec<&String> = ids.iter().filter(|i| valid_id(i)).collect();
    let rows = db::query(tx, &format!("SELECT {STAGED_COLS} FROM feed_files WHERE id = ANY($1) ORDER BY id FOR UPDATE"), &[&lookup])
        .await
        .map_err(internal)?;
    let found: HashMap<String, Staged> = rows.iter().map(staged_of).collect();
    let now = clock::now();
    for id in ids {
        check(found.get(id), id, owner, fp, slug, post_seq, now)?;
    }
    let positions: Vec<i16> = (0..ids.len() as i16).collect();
    db::execute(
        tx,
        "UPDATE feed_files f SET post_seq = $2, role = 'file', position = u.pos
           FROM unnest($1::text[], $3::smallint[]) AS u(id, pos) WHERE f.id = u.id",
        &[&ids, &post_seq, &positions],
    )
    .await
    .map_err(internal)?;
    Ok(ids
        .iter()
        .map(|id| {
            let s = &found[id];
            FeedFile { id: id.clone(), name: s.name.clone(), bytes: s.bytes, mime: s.mime.clone(), sha256: s.sha256.clone() }
        })
        .collect())
}

/// A staged upload named as a post's body (`body_part`), read through once
/// before the send's transaction: UTF-8 without NUL, its preview and size.
#[derive(Clone, Debug)]
pub struct BodyPart {
    pub id: String,
    pub bytes: i64,
    pub preview: String,
}

/// Check the upload `id` as the body of a post to `slug` by `owner`:
/// staged, the caller's, for this feed, not expired, UTF-8 text without NUL
/// (422). Takes no lock; `BodyPart::bind` checks the row again under one.
pub async fn read_body_part(c: &impl GenericClient, dir: &Path, owner: &str, fp: &str, slug: &str, id: &str) -> Result<BodyPart, FeedError> {
    let row = if valid_id(id) {
        db::query_opt(c, &format!("SELECT {STAGED_COLS} FROM feed_files WHERE id = $1"), &[&id]).await.map_err(internal)?
    } else {
        None
    };
    let staged = row.as_ref().map(staged_of);
    // post_seq 0 never names a post, so "named twice" cannot fire here
    check(staged.as_ref().map(|(_, s)| s), id, owner, fp, slug, 0, clock::now())?;
    let Some(path) = blob(dir, id) else { return Err(FeedError::conflict(Conflict::Upload, format!("{id} is not an upload of yours for this feed"))) };
    let file = tokio::fs::File::open(&path).await.map_err(|_| FeedError::gone(format!("{id}: its bytes are gone")))?;
    let preview = match crate::wire::read_text_preview(file, BODY_PREVIEW_CHARS).await.map_err(|e| internal_io(e))? {
        crate::wire::TextCheck::Text(p) => p,
        crate::wire::TextCheck::NotUtf8 => return Err(FeedError::invalid("body_part is not UTF-8 text")),
        crate::wire::TextCheck::Nul => return Err(FeedError::invalid("body_part contains a NUL character")),
    };
    let bytes = staged.map(|(_, s)| s.bytes).unwrap_or(0);
    Ok(BodyPart { id: id.to_string(), bytes, preview })
}

impl BodyPart {
    /// Bind it as the long body of post `post_seq`, inside the send's
    /// transaction (lock step 4): the row is checked again under its lock.
    pub async fn bind(&self, tx: &impl GenericClient, owner: &str, fp: &str, slug: &str, post_seq: i64) -> Result<LongBody, FeedError> {
        let row = db::query_opt(tx, &format!("SELECT {STAGED_COLS} FROM feed_files WHERE id = $1 FOR UPDATE"), &[&self.id])
            .await
            .map_err(internal)?;
        let staged = row.as_ref().map(staged_of);
        check(staged.as_ref().map(|(_, s)| s), &self.id, owner, fp, slug, post_seq, clock::now())?;
        db::execute(tx, "UPDATE feed_files SET post_seq = $2, role = 'body', position = NULL WHERE id = $1", &[&self.id, &post_seq])
            .await
            .map_err(internal)?;
        Ok(LongBody { preview: self.preview.clone(), bytes: self.bytes, id: self.id.clone() })
    }
}

/// An inline text over `INLINE_BODY_MAX`, written to its blob before the
/// send's transaction (removed again unless the send commits).
pub struct StagedBody {
    pub bytes: i64,
    pub id: String,
    pub preview: String,
    sha256: String,
    files: UploadFiles,
}

/// Write an inline text over `INLINE_BODY_MAX` to its blob. The guard in
/// the returned value removes the file unless `keep` is called after the
/// send's commit.
pub async fn store_body(dir: &Path, text: &str) -> Result<StagedBody, FeedError> {
    tokio::fs::create_dir_all(dir).await.map_err(internal_io)?;
    let id = new_id();
    let files = UploadFiles { partial: dir.join(format!("{id}.part")), final_path: dir.join(&id), committed: false };
    tokio::fs::write(&files.partial, text.as_bytes()).await.map_err(internal_io)?;
    tokio::fs::rename(&files.partial, &files.final_path).await.map_err(internal_io)?;
    Ok(StagedBody {
        bytes: text.len() as i64,
        preview: crate::wire::py_prefix(text, BODY_PREVIEW_CHARS).to_string(),
        sha256: hex::encode(Sha256::digest(text.as_bytes())),
        id,
        files,
    })
}

impl std::fmt::Debug for StagedBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StagedBody").field("id", &self.id).field("bytes", &self.bytes).finish_non_exhaustive()
    }
}

impl StagedBody {
    /// The body file's row, inside the send's transaction.
    pub async fn insert(&mut self, tx: &impl GenericClient, owner: &str, fp: &str, slug: &str, post_seq: i64) -> Result<LongBody, FeedError> {
        let now = clock::now();
        db::execute(
            tx,
            "INSERT INTO feed_files (id, owner_slug, owner_fp, feed, name, mime, bytes, sha256, created_at, expires_at, post_seq, role, position)
             VALUES ($1, $2, $3, $4, 'body.txt', 'text/plain; charset=utf-8', $5, $6, $7, $7, $8, 'body', NULL)",
            &[&self.id, &owner, &fp, &slug, &self.bytes, &self.sha256, &now, &post_seq],
        )
        .await
        .map_err(internal)?;
        Ok(LongBody { preview: self.preview.clone(), bytes: self.bytes, id: self.id.clone() })
    }

    /// The send committed: keep the blob.
    pub fn keep(mut self) {
        self.files.committed = true;
    }
}

/// The attachments (role `file`, position order) of the posts `seqs` of
/// feed `feed_n`, as `FeedFile` JSON, in one query. Posts without files are
/// absent from the map. A body file is never listed.
pub async fn for_posts(c: &impl GenericClient, feed_n: i64, seqs: &[i64]) -> Result<HashMap<i64, Vec<Value>>, tokio_postgres::Error> {
    let mut out: HashMap<i64, Vec<Value>> = HashMap::new();
    if seqs.is_empty() {
        return Ok(out);
    }
    let rows = db::query(
        c,
        "SELECT f.post_seq, f.id, f.name, f.bytes, f.mime, f.sha256 FROM feed_files f
          WHERE f.feed = (SELECT slug FROM feeds WHERE n = $1) AND f.post_seq = ANY($2) AND f.role = 'file'
          ORDER BY f.post_seq, f.position",
        &[&feed_n, &seqs],
    )
    .await?;
    for r in rows {
        let f = FeedFile { id: r.get(1), name: r.get(2), bytes: r.get(3), mime: r.get(4), sha256: r.get(5) };
        out.entry(r.get(0)).or_default().push(f.json());
    }
    Ok(out)
}

/// Delete every file of post `seq` of `slug` (attachments and the body),
/// inside a removal's transaction; the caller unlinks the returned ids after
/// commit.
pub async fn reclaim_post(tx: &impl GenericClient, slug: &str, seq: i64) -> Result<Vec<String>, tokio_postgres::Error> {
    let rows = db::query(tx, "DELETE FROM feed_files WHERE feed = $1 AND post_seq = $2 RETURNING id", &[&slug, &seq]).await?;
    Ok(rows.iter().map(|r| r.get(0)).collect())
}

/// Registering `slug` under the owner `fp`: delete a previous owner's
/// staged uploads in the registering transaction and return their ids, so
/// the caller unlinks the bytes after commit. Bound files stay: they belong
/// to their posts.
pub async fn owner_changed(tx: &impl GenericClient, slug: &str, fp: &str) -> Result<Vec<String>, tokio_postgres::Error> {
    let rows = db::query(
        tx,
        "DELETE FROM feed_files WHERE owner_slug = $1 AND owner_fp IS DISTINCT FROM $2 AND post_seq IS NULL RETURNING id",
        &[&slug, &fp],
    )
    .await?;
    Ok(rows.iter().map(|r| r.get(0)).collect())
}

// ------------------------------------------------------------------ serving

/// A single byte range of a `size`-byte body: `bytes=a-`, `bytes=a-b` or
/// `bytes=-n`. Several ranges, another unit, a malformed or an
/// unsatisfiable range are all 416 (contract A5: one optional range).
fn one_range(header: &str, size: u64) -> Result<(u64, u64), ()> {
    let spec = header.trim().strip_prefix("bytes=").ok_or(())?.trim();
    if spec.contains(',') {
        return Err(());
    }
    let (a, b) = spec.split_once('-').ok_or(())?;
    let (a, b) = (a.trim(), b.trim());
    let num = |s: &str| -> Result<u64, ()> {
        if s.is_empty() || !s.bytes().all(|c| c.is_ascii_digit()) {
            return Err(());
        }
        s.parse().map_err(|_| ())
    };
    let (start, end) = if a.is_empty() {
        let n = num(b)?;
        if n == 0 {
            return Err(());
        }
        (size.saturating_sub(n), size)
    } else {
        let start = num(a)?;
        let end = if b.is_empty() { size } else { num(b)?.saturating_add(1).min(size) };
        (start, end)
    };
    if start >= size || start >= end {
        return Err(());
    }
    Ok((start, end))
}

/// What a feed download answers with besides its bytes.
pub struct Served<'a> {
    pub ctype: &'static str,
    /// the download's file name (an attachment disposition), if any
    pub name: Option<&'a str>,
    pub sha256: &'a str,
}

fn headers(resp: &mut http::Response<axum::body::Body>, s: &Served, size: u64, len: u64) {
    use http::{header, HeaderValue};
    let h = resp.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(s.ctype));
    if let Some(Ok(v)) = s.name.map(|n| HeaderValue::from_str(&crate::wire::content_disposition(n))) {
        h.insert(header::CONTENT_DISPOSITION, v);
    }
    h.insert("x-content-type-options", HeaderValue::from_static("nosniff"));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    h.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
    h.insert("x-feed-file-size", HeaderValue::from(size));
    if let Ok(v) = HeaderValue::from_str(s.sha256) {
        h.insert("x-feed-file-sha256", v);
    }
}

fn range_refused(size: u64) -> FeedError {
    FeedError::new(http::StatusCode::RANGE_NOT_SATISFIABLE, format!("give one byte range within the {size} bytes")).with("bytes", json!(size.to_string()))
}

/// Stream the blob at `path` (200, or 206 for one range), never read whole.
/// A missing blob is 410.
pub async fn serve_blob(path: &Path, range: Option<&str>, s: &Served<'_>) -> Result<http::Response<axum::body::Body>, FeedError> {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    let gone = || FeedError::gone("the file's bytes are gone");
    let meta = match tokio::fs::metadata(path).await {
        Ok(m) if m.is_file() => m,
        _ => return Err(gone()),
    };
    let size = meta.len();
    let mut file = tokio::fs::File::open(path).await.map_err(|_| gone())?;
    let mut resp = http::Response::new(axum::body::Body::empty());
    match range {
        None => {
            headers(&mut resp, s, size, size);
            *resp.body_mut() = axum::body::Body::from_stream(tokio_util::io::ReaderStream::with_capacity(file, CHUNK));
        }
        Some(r) => {
            let (start, end) = one_range(r, size).map_err(|_| range_refused(size))?;
            *resp.status_mut() = http::StatusCode::PARTIAL_CONTENT;
            headers(&mut resp, s, size, end - start);
            if let Ok(v) = http::HeaderValue::from_str(&format!("bytes {start}-{}/{size}", end - 1)) {
                resp.headers_mut().insert(http::header::CONTENT_RANGE, v);
            }
            file.seek(std::io::SeekFrom::Start(start)).await.map_err(internal_io)?;
            let part = file.take(end - start);
            *resp.body_mut() = axum::body::Body::from_stream(tokio_util::io::ReaderStream::with_capacity(part, CHUNK));
        }
    }
    Ok(resp)
}

/// The same answer for bytes held in memory (a post's inline text).
pub fn serve_bytes(bytes: Vec<u8>, range: Option<&str>, s: &Served<'_>) -> Result<http::Response<axum::body::Body>, FeedError> {
    let size = bytes.len() as u64;
    let mut resp = http::Response::new(axum::body::Body::empty());
    match range {
        None => {
            headers(&mut resp, s, size, size);
            *resp.body_mut() = axum::body::Body::from(bytes);
        }
        Some(r) => {
            let (start, end) = one_range(r, size).map_err(|_| range_refused(size))?;
            *resp.status_mut() = http::StatusCode::PARTIAL_CONTENT;
            headers(&mut resp, s, size, end - start);
            if let Ok(v) = http::HeaderValue::from_str(&format!("bytes {start}-{}/{size}", end - 1)) {
                resp.headers_mut().insert(http::header::CONTENT_RANGE, v);
            }
            *resp.body_mut() = axum::body::Body::from(bytes[start as usize..end as usize].to_vec());
        }
    }
    Ok(resp)
}

const CHUNK: usize = 64 * 1024;

fn internal(e: tokio_postgres::Error) -> FeedError {
    tracing::warn!(error = %e, "feed files: database error");
    FeedError::unavailable("the hub's database refused the request; try again")
}

fn internal_io(e: std::io::Error) -> FeedError {
    tracing::warn!(error = %e, "feed files: storage error");
    FeedError::unavailable("the hub could not store the file; try again")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_their_own_kind() {
        let id = new_id();
        assert!(valid_id(&id), "{id}");
        assert!(!valid_id(&uuid::Uuid::new_v4().simple().to_string()), "a direct-mail id is not a feed file id");
        assert!(!valid_id("f../../etc"));
        assert!(!valid_id(&format!("F{}", &id[1..])));
        assert_eq!(blob(Path::new("/b"), &id).unwrap(), Path::new("/b").join(&id));
    }

    #[test]
    fn one_range_only() {
        assert_eq!(one_range("bytes=512-", 1040), Ok((512, 1040)));
        assert_eq!(one_range("bytes=0-9", 1040), Ok((0, 10)));
        assert_eq!(one_range("bytes=1000-5000", 1040), Ok((1000, 1040)));
        assert_eq!(one_range("bytes=-40", 1040), Ok((1000, 1040)));
        for bad in ["bytes=5000-", "bytes=0-1,5-6", "items=0-1", "bytes=a-", "bytes=-0", "bytes=9-3", "bytes=1040-"] {
            assert_eq!(one_range(bad, 1040), Err(()), "{bad}");
        }
    }
}
