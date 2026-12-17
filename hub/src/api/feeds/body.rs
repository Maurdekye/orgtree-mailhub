//! `GET /api/feeds/body`: the whole text of a long post (clarification P1). Piece A3.

use std::sync::Arc;

use crate::api::{ApiResult, Hub, Req};
use crate::feeds::error::FeedError;

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn body(_hub: &Arc<Hub>, _req: &mut Req) -> ApiResult {
    Err(FeedError::not_implemented("feed body", "A3").into())
}
