//! `POST /api/feeds/remove`: an author withdraws a post (contract A5 "Withdraw"). Piece A3.

use std::sync::Arc;

use crate::api::{ApiResult, Hub, Req};
use crate::feeds::error::FeedError;

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn remove(_hub: &Arc<Hub>, _req: &mut Req) -> ApiResult {
    Err(FeedError::not_implemented("feed remove", "A3").into())
}
