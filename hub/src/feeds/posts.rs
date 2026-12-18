//! The `FeedPost` object (contract A2; clarifications P1, P5): one shape for
//! every answer that carries posts (read, subscribe, send with unread posts,
//! delivery). Files and reactions come from their pieces' batched lookups,
//! one query each per page (no N+1).

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use deadpool_postgres::GenericClient;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::admission::Account;
use super::visibility::View;
use crate::clock;

/// The `feed_posts p` columns `PostRow::read` takes.
pub const COLS: &str = "p.seq, p.id, p.from_slug, p.from_fp, p.at, p.body, p.body_bytes, p.reply_to_id, p.mentions, p.reply_to_slug, p.reply_to_fp";

/// One live post as stored.
#[derive(Clone, Debug)]
pub struct PostRow {
    pub seq: i64,
    pub id: String,
    pub from: String,
    pub from_fp: String,
    pub at: DateTime<Utc>,
    /// the whole text, or the first 20,000 characters of a long one
    pub body: String,
    /// a long text's whole size in bytes (its preview is `body`)
    pub body_bytes: Option<i64>,
    pub reply_to: Option<String>,
    /// the addresses it mentions, as kept at send (5b, `reference`)
    pub mentions: Vec<String>,
    /// the parent's author and owner, as kept at send (5b)
    pub reply_author: Option<(String, String)>,
}

impl PostRow {
    pub fn read(r: &tokio_postgres::Row) -> PostRow {
        PostRow {
            seq: r.get(0),
            id: r.get(1),
            from: r.get(2),
            from_fp: r.get(3),
            at: r.get(4),
            body: r.get(5),
            body_bytes: r.get(6),
            reply_to: r.get(7),
            mentions: r.get(8),
            reply_author: match (r.get::<_, Option<String>>(9), r.get::<_, Option<String>>(10)) {
                (Some(s), Some(f)) => Some((s, f)),
                _ => None,
            },
        }
    }
}

/// The public owner reference beside a sender's address (`author_ref`):
/// tells two owners of one reused address apart without exposing the
/// fingerprint. Domain-separated from the picture owner token.
pub fn author_ref(slug: &str, fp: &str) -> String {
    hex::encode(&Sha256::digest(format!("orgtree-feed-author-v1\0{slug}\0{fp}"))[..16])
}

/// One post's JSON with its files, reactions, the caller's `read` flag and
/// whether it is a reference for the caller (`reference: true`, left out
/// otherwise; 5b).
pub fn post_json(feed: &str, p: &PostRow, files: Option<&Vec<Value>>, reactions: Option<&Vec<Value>>, read: bool, reference: bool) -> Value {
    let mut v = json!({
        "id": p.id,
        "feed_id": feed,
        "seq": p.seq.to_string(),
        "from": p.from,
        "author_ref": author_ref(&p.from, &p.from_fp),
        "at": clock::iso(p.at),
        "body": p.body,
        "reply_to": p.reply_to,
        "files": files.cloned().unwrap_or_default(),
        "reactions": reactions.cloned().unwrap_or_default(),
        "read": read,
    });
    if let Some(b) = p.body_bytes {
        v["body_bytes"] = json!(b.to_string());
    }
    if reference {
        v["reference"] = json!(true);
    }
    v
}

/// The JSON of `posts` (in their order) for `view`, the reader `me`, with
/// `read` taken from `read_flags` (a seq absent there is unread) and
/// `reference` from `feeds::reference::is_reference`.
pub async fn render(c: &impl GenericClient, feed_n: i64, feed: &str, posts: &[PostRow], view: &View, me: &Account, read_flags: &HashMap<i64, bool>) -> Result<Vec<Value>, tokio_postgres::Error> {
    if posts.is_empty() {
        return Ok(Vec::new());
    }
    let seqs: Vec<i64> = posts.iter().map(|p| p.seq).collect();
    let files = super::files::for_posts(c, feed_n, &seqs).await?;
    let reactions = super::reactions::for_posts(c, feed_n, &seqs, view).await?;
    Ok(posts
        .iter()
        .map(|p| post_json(feed, p, files.get(&p.seq), reactions.get(&p.seq), read_flags.get(&p.seq).copied().unwrap_or(false), super::reference::is_reference(p, me)))
        .collect())
}
