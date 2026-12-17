//! The operator's feed commands, `orgtree-mailhub feed ...` (clarification
//! P2). Piece A3.

use crate::config::Config;
use crate::db::Db;

pub async fn cli(_db: &Db, _cfg: &Config, _args: &[String]) -> anyhow::Result<()> {
    anyhow::bail!("orgtree-mailhub feed is not implemented yet (feeds piece A3)")
}
