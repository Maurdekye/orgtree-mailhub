//! Each account's feed news, behind the sync and poll hints (contract A6;
//! `feed_news`, `mailbox_heads.feed_seq`). Piece A2.

use deadpool_postgres::GenericClient;

/// The account's own state in `feed_n` changed (subscription, listing or
/// read record): its private `state` hint. Called LAST in the writing
/// transaction (it takes the address's `mailbox_heads` row). A no-op until
/// piece A2 lands.
pub async fn log_state(_tx: &impl GenericClient, _slug: &str, _fp: &str, _feed_n: i64) -> Result<(), tokio_postgres::Error> {
    Ok(())
}
