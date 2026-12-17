//! `POST /api/feeds/reactions`: add or remove a reaction (contract A5 "Reaction"). Piece A3.

use std::sync::Arc;

use crate::api::{ApiResult, Hub, Req};
use crate::feeds::error::FeedError;

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn react(_hub: &Arc<Hub>, _req: &mut Req) -> ApiResult {
    Err(FeedError::not_implemented("feed reactions", "A3").into())
}
