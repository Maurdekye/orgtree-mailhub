//! The operator's feed commands, `orgtree-mailhub feed ...` (clarification
//! P2). Piece A3.

use std::sync::Arc;

use crate::config::Config;
use crate::db::Db;
use crate::api::Hub;

/// The secure-to-open warning: warns once when the hub runs open after it
/// last ran secure. Spawned by `server::serve`.
pub async fn watch_admission(_hub: Arc<Hub>) {}

/// The open-admission check behind `watch_admission` (stub until A3's
/// implementation).
pub async fn check_admission(_hub: &Hub) -> anyhow::Result<()> {
    anyhow::bail!("the open-admission check is not implemented yet (feeds piece A3)")
}

pub async fn cli(_db: &Db, _cfg: &Config, _args: &[String]) -> anyhow::Result<()> {
    anyhow::bail!("orgtree-mailhub feed is not implemented yet (feeds piece A3)")
}
