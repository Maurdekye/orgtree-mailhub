//! `POST /api/feeds/mark_read`: mark exact posts or through a post (contract A4 "Mark read"). Piece A1, hand-in 2.

use std::sync::Arc;

use crate::api::{ApiResult, Hub, Req};
use crate::feeds::error::FeedError;

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn mark_read(_hub: &Arc<Hub>, _req: &mut Req) -> ApiResult {
    Err(FeedError::not_implemented("feed mark_read", "A1").into())
}
