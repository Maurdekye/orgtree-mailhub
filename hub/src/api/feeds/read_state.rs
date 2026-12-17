//! `GET /api/feeds/read_state`: the account's exact read marks, the prefix
//! plus pages of read runs, for a second device (clarification P7). Piece
//! A1, hand-in 2.

use std::sync::Arc;

use crate::api::{ApiResult, Hub, Req};
use crate::feeds::error::FeedError;

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn read_state(_hub: &Arc<Hub>, _req: &mut Req) -> ApiResult {
    Err(FeedError::not_implemented("feed read_state", "A1").into())
}
