//! `POST /api/feeds/subscribe`: a read that also subscribes (contract A4 "Subscribe"). Piece A2.

use std::sync::Arc;

use crate::api::{ApiResult, Hub, Req};
use crate::feeds::error::FeedError;

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn subscribe(_hub: &Arc<Hub>, _req: &mut Req) -> ApiResult {
    Err(FeedError::not_implemented("feed subscribe", "A2").into())
}
