//! Files in feeds: staged uploads, binding at send, long bodies, the file
//! list of a post (`feed_files`; contract A5, clarification P1). Piece A3.
//!
//! The send (piece A1) calls these at lock step 4 (`feed_files` rows), under
//! the feed head lock, and checks the total size against
//! `max_message_bytes` with the sizes they return.

use std::collections::HashMap;
use std::path::Path;

use deadpool_postgres::GenericClient;
use serde_json::Value;

use super::error::FeedError;

/// Texts longer than this are stored as a body file (clarification P1).
pub const INLINE_BODY_MAX: usize = 64 * 1024;

/// A bound attachment, as a post lists it (`FeedFile`).
#[derive(Clone, Debug)]
pub struct FeedFile {
    pub id: String,
    pub name: String,
    pub bytes: i64,
    pub mime: Option<String>,
    pub sha256: String,
}

/// A long body bound to a post: its preview (the first 20,000 characters),
/// its whole size in bytes, and the body file's id.
#[derive(Clone, Debug)]
pub struct LongBody {
    pub preview: String,
    pub bytes: i64,
    pub id: String,
}

/// An inline text over `INLINE_BODY_MAX`, written to its blob before the
/// send's transaction (removed again unless the send commits).
#[derive(Debug)]
pub struct StagedBody {
    pub bytes: i64,
}

/// Bind the staged uploads `ids` to post `post_seq` of `slug`, as its
/// attachments in that order. A no-files call is always fine.
pub async fn bind(_tx: &impl GenericClient, _owner: &str, _fp: &str, _slug: &str, _post_seq: i64, ids: &[String]) -> Result<Vec<FeedFile>, FeedError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    Err(FeedError::not_implemented("files in feed posts", "A3"))
}

/// A staged upload named as a post's `body_part`, read through once before
/// the send's transaction (UTF-8 without NUL) so no lock is held while a
/// large file is read. Blobs are never rewritten, so it stays valid.
#[derive(Clone, Debug)]
pub struct BodyPart {
    pub id: String,
    pub bytes: i64,
    pub preview: String,
}

/// Look up and read the staged upload `id` as a long body (no lock held).
pub async fn read_body_part(_c: &impl GenericClient, _dir: &Path, _owner: &str, _fp: &str, _slug: &str, _id: &str) -> Result<BodyPart, FeedError> {
    Err(FeedError::not_implemented("body_part", "A3"))
}

impl BodyPart {
    /// Inside the send's transaction (lock step 4): recheck the row under
    /// FOR UPDATE and bind it as the long body of post `post_seq`.
    pub async fn bind(&self, _tx: &impl GenericClient, _owner: &str, _fp: &str, _slug: &str, _post_seq: i64) -> Result<LongBody, FeedError> {
        Err(FeedError::not_implemented("body_part", "A3"))
    }
}

/// Write an inline text over `INLINE_BODY_MAX` to its blob.
pub async fn store_body(_dir: &Path, _text: &str) -> Result<StagedBody, FeedError> {
    Err(FeedError::not_implemented("feed posts over 64 KiB", "A3"))
}

impl StagedBody {
    /// The body file's row, inside the send's transaction.
    pub async fn insert(&mut self, _tx: &impl GenericClient, _owner: &str, _fp: &str, _slug: &str, _post_seq: i64) -> Result<LongBody, FeedError> {
        Err(FeedError::not_implemented("feed posts over 64 KiB", "A3"))
    }

    /// The send committed: keep the blob.
    pub fn keep(self) {}
}

/// The attachments (role `file`, position order) of the posts `seqs` of
/// feed `feed_n`, as `FeedFile` JSON, in one query. Posts without files are
/// absent from the map.
pub async fn for_posts(_c: &impl GenericClient, _feed_n: i64, _seqs: &[i64]) -> Result<HashMap<i64, Vec<Value>>, tokio_postgres::Error> {
    Ok(HashMap::new())
}

/// Registering `slug` under the owner `fp`: delete a previous owner's
/// staged uploads in the registering transaction and return their ids, so
/// the caller unlinks the bytes after commit.
pub async fn owner_changed(_tx: &impl GenericClient, _slug: &str, _fp: &str) -> Result<Vec<String>, tokio_postgres::Error> {
    Ok(Vec::new())
}
