//! Each account's feed news, behind the sync and poll hints (contract A6;
//! `feed_news`, `mailbox_heads.feed_seq`). Piece A2.

use deadpool_postgres::GenericClient;

use crate::api::Hub;

/// After the commit of anything that logged news: wake these addresses'
/// parked sync and poll (`presence.wake`). A no-op until piece A2 lands.
pub fn wake<'a>(_hub: &Hub, _slugs: impl IntoIterator<Item = &'a str>) {}

/// Inside `feeds::owner_changed`: the previous owner's `feed_news` goes.
pub async fn owner_changed(_tx: &impl GenericClient, _slug: &str, _fp: &str) -> Result<(), tokio_postgres::Error> {
    Ok(())
}

/// The account's own state in `feed_n` changed (subscription, listing or
/// read record): its private `state` hint. Called LAST in the writing
/// transaction (it takes the address's `mailbox_heads` row). A no-op until
/// piece A2 lands.
pub async fn log_state(_tx: &impl GenericClient, _slug: &str, _fp: &str, _feed_n: i64) -> Result<(), tokio_postgres::Error> {
    Ok(())
}
