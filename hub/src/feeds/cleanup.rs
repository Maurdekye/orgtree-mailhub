//! Retention of feed posts and files, the unattached-upload sweep, and the
//! 30-day cleanup of empty feeds nobody subscribes to. Piece A3.

use crate::api::Hub;

/// One pass, from the hub's hourly sweep (`sweep::run_once`). A no-op until
/// piece A3 lands.
pub async fn run_once(_hub: &Hub) -> anyhow::Result<()> {
    Ok(())
}
