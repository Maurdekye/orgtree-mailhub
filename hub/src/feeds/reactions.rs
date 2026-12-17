//! Reactions to feed posts (`feed_reactions`; contract A5 "Reaction",
//! design 4.6, clarifications P4 and P5). Piece A3.
//!
//! Direct mail's rules and limits only: the canonical emoji validator
//! (`crate::reactions::canonical_emoji`), 10 per actor and 20 distinct per
//! post, and the hub's one shared limiter of 60 writes per actor per minute
//! (`hub.reactions_rate`, the same as direct mail's reactions). An actor is
//! an address and its owner fingerprint, so a new owner of a reused address
//! inherits no reaction. A reaction is a change to the feed, never a post:
//! it notifies, pushes and wakes nobody.
//!
//! Every answer follows the reader's view: a reaction by someone the reader
//! filters (a block either way, or the reader's lockdown) is neither counted
//! nor named for that reader.

use std::collections::HashMap;

use deadpool_postgres::GenericClient;
use serde_json::{json, Value};

use super::visibility::View;
use crate::db;

pub use crate::reactions::{MAX_PER_ACTOR, MAX_PER_MESSAGE as MAX_PER_POST};

/// The reactions of the posts `seqs` of feed `feed_n` as `view` sees them
/// (`[{"emoji", "count", "actors"}]`, emoji in the order they were first
/// given, actors by address), in one query. Posts without visible reactions
/// are absent from the map.
pub async fn for_posts(c: &impl GenericClient, feed_n: i64, seqs: &[i64], view: &View) -> Result<HashMap<i64, Vec<Value>>, tokio_postgres::Error> {
    let mut out: HashMap<i64, Vec<Value>> = HashMap::new();
    if seqs.is_empty() {
        return Ok(out);
    }
    let me = view.me.clone();
    let hidden = view.hidden().clone();
    let allow = view.allow().cloned();
    let filter = View::sql("actor_slug", 3, 4, 5);
    let rows = db::query(
        c,
        &format!(
            "SELECT post_seq, emoji, count(*)::bigint, array_agg(DISTINCT actor_slug ORDER BY actor_slug), min(n) AS first
               FROM feed_reactions
              WHERE feed_n = $1 AND post_seq = ANY($2) AND {filter}
              GROUP BY post_seq, emoji
              ORDER BY post_seq, first"
        ),
        &[&feed_n, &seqs, &me, &hidden, &allow],
    )
    .await?;
    for r in rows {
        let actors: Vec<String> = r.get(3);
        out.entry(r.get(0)).or_default().push(json!({ "emoji": r.get::<_, String>(1), "count": r.get::<_, i64>(2), "actors": actors }));
    }
    Ok(out)
}

/// One post's reactions as `view` sees them (the reaction answer, and the
/// `reactions` change in delivery, P4).
pub async fn for_post(c: &impl GenericClient, feed_n: i64, seq: i64, view: &View) -> Result<Vec<Value>, tokio_postgres::Error> {
    Ok(for_posts(c, feed_n, &[seq], view).await?.remove(&seq).unwrap_or_default())
}
