//! `POST /api/feeds/read`: a page of posts, marked read (contract A3 "Read"). Piece A1.

use std::sync::Arc;

use crate::api::{ApiResult, Hub, Req};
use crate::feeds::error::FeedError;

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn read(_hub: &Arc<Hub>, _req: &mut Req) -> ApiResult {
    Err(FeedError::not_implemented("feed read", "A1").into())
}
