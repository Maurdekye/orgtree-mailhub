//! Reactions to feed posts (`feed_reactions`; contract A5 "Reaction").
//! Piece A3.

use std::collections::HashMap;

use deadpool_postgres::GenericClient;
use serde_json::Value;

use super::visibility::View;

/// The reactions of the posts `seqs` of feed `feed_n` as `view` sees them
/// (`[{"emoji", "count", "actors"}]`), in one query. Posts without visible
/// reactions are absent from the map. Empty until piece A3 lands.
pub async fn for_posts(_c: &impl GenericClient, _feed_n: i64, _seqs: &[i64], _view: &View) -> Result<HashMap<i64, Vec<Value>>, tokio_postgres::Error> {
    Ok(HashMap::new())
}
