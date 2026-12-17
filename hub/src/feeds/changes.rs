//! The per-feed change log (`feed_changes`; contract A4 "Delivery"): every
//! mutation of a feed calls `record` in its own transaction, under the feed
//! head lock, so change seqs follow commit order. The log is coalesced: one
//! row per slot, moved to the end with a new seq on every change. Piece A2
//! reads it (delivery, fan-out); after the commit, the caller wakes the
//! fan-out worker (`hub.feed_fanout.notify_one()`). These helpers take a
//! plain transaction and never need the hub, so the operator's commands can
//! call them too.

use chrono::{DateTime, Utc};
use deadpool_postgres::GenericClient;

use crate::db;

/// What changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Slot {
    /// a post, or its withdrawal (`removed`)
    Post,
    /// a post's reactions
    Reactions,
    /// the display name
    Name,
    /// the picture
    Picture,
}

impl Slot {
    pub fn as_str(self) -> &'static str {
        match self {
            Slot::Post => "post",
            Slot::Reactions => "reactions",
            Slot::Name => "name",
            Slot::Picture => "picture",
        }
    }
}

/// One change. `post` is (seq, id) for the post and reactions slots;
/// `author` is the post's author (post, reactions) or the setter (name,
/// picture), as (address, owner fingerprint).
#[derive(Clone, Copy, Debug)]
pub struct Change<'a> {
    pub slot: Slot,
    pub post: Option<(i64, &'a str)>,
    pub removed: bool,
    pub author: Option<(&'a str, &'a str)>,
}

/// Record `ch` for feed `feed_n` at hub time `at`; returns its change seq.
/// The caller holds the feed head lock.
pub async fn record(tx: &impl GenericClient, feed_n: i64, ch: Change<'_>, at: DateTime<Utc>) -> Result<i64, tokio_postgres::Error> {
    let seq: i64 = db::query_one(tx, "UPDATE feeds SET change_seq = change_seq + 1 WHERE n = $1 RETURNING change_seq", &[&feed_n]).await?.get(0);
    let (post_seq, post_id) = match ch.post {
        Some((s, id)) => (s, Some(id)),
        None => (0, None),
    };
    let (author, author_fp) = match ch.author {
        Some((a, f)) => (Some(a), Some(f)),
        None => (None, None),
    };
    db::execute(
        tx,
        "INSERT INTO feed_changes (feed_n, seq, slot, post_seq, post_id, removed, author_slug, author_fp, at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
         ON CONFLICT (feed_n, slot, post_seq) DO UPDATE SET seq = EXCLUDED.seq, post_id = EXCLUDED.post_id,
           removed = EXCLUDED.removed, author_slug = EXCLUDED.author_slug, author_fp = EXCLUDED.author_fp, at = EXCLUDED.at",
        &[&feed_n, &seq, &ch.slot.as_str(), &post_seq, &post_id, &ch.removed, &author, &author_fp, &at],
    )
    .await?;
    Ok(seq)
}
