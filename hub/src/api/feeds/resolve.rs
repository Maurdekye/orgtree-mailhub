//! `GET /api/feeds/resolve`: one feed, its head H and its change position,
//! sampled with the caller's state in one statement (contract A3
//! "Resolve"). Never creates, subscribes, marks or moves anything. 404
//! missing, 410 retired, 422 bad selector. Piece A1.

use std::sync::Arc;

use serde_json::json;

use crate::api::{ok, ApiResult, Hub, Req};
use crate::clock;
use crate::feeds::admission;
use crate::feeds::cursor;
use crate::feeds::error::FeedError;
use crate::feeds::store;
use crate::feeds::visibility::View;

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn resolve(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let me = admission::admit_query(hub, req).await?;
    let slug = match req.query("feed_id") {
        Some(s) if store::valid_slug(s) => s.to_string(),
        _ => return Err(FeedError::invalid(store::SLUG_RULE).into()),
    };
    let c = hub.db.get().await?;
    let (feed, state) = store::live_with_state(&c, &slug, &me).await?;
    let view = View::of(hub, &me.slug);
    let body = json!({
        "feed": store::feed_json(&feed, &state, &view),
        "head": feed.head.to_string(),
        "changes": cursor::changes_cursor(&hub.hub_id, &me, &feed.slug, state.sub_epoch, feed.change_seq),
        "now": clock::now_iso(),
    });
    drop(c);
    admission::seen(hub, &me).await?;
    ok(body)
}
