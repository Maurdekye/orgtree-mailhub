//! Feeds (feature `feeds`, v2.11.0, schema 27; docs/v2-additions.md
//! "Feeds"; design revision 14 and its client contract; Orgtree docket
//! implement-mail-hub-feeds-mail-hub-2-11-0-hubchat): one open board per
//! hub, named by an immutable readable slug, that everyone admitted to the
//! hub can read and post in. Nobody owns a feed.
//!
//! The rules every feed operation shares live here; the routes are in
//! `api::feeds`, one file per operation group. Who owns which file:
//! - A1 core: `admission`, `error`, `limits`, `visibility`, `reference` (and the shared
//!   helpers beside them), the read core, read marks
//! - A2 subscriptions, delivery, news and push: `news`, `fanout`
//! - A3 extras: `files`, `reactions`, `cleanup`, `admin`
//!
//! LOCK ORDER (hub/migrations/0027_feeds.sql, AGENTS.md): identities rows
//! (address order) -> the feeds row FOR UPDATE (the feed head lock) ->
//! feed_accounts (+ feed_read_ranges) -> feed_files -> feed_posts (+
//! feed_reactions) -> feed_ops -> mailbox_heads LAST. One feed per
//! transaction; `read` and `mark_read` take no head lock.

pub mod admin;
pub mod admission;
pub mod changes;
pub mod cleanup;
pub mod counts;
pub mod cursor;
pub mod error;
pub mod fanout;
pub mod files;
pub mod limits;
pub mod marks;
pub mod news;
pub mod ops;
pub mod page;
pub mod posts;
pub mod reactions;
pub mod reference;
pub mod store;
pub mod view;
pub mod viewers;
pub mod visibility;

use deadpool_postgres::GenericClient;

use crate::api::Hub;
use crate::db;

/// Registering `slug` under the owner `fp` (inside the registering
/// transaction, beside `threads::owner_changed`): a previous owner's feed
/// state goes, read records included; its posts and reactions stay (they are
/// public and carry their own owner token). Returns the ids of staged files
/// whose bytes the caller unlinks after commit.
pub async fn owner_changed(tx: &impl GenericClient, slug: &str, fp: &str) -> Result<Vec<String>, tokio_postgres::Error> {
    db::execute(tx, "DELETE FROM feed_accounts WHERE slug = $1 AND owner_fp IS DISTINCT FROM $2", &[&slug, &fp]).await?;
    let gone = files::owner_changed(tx, slug, fp).await?;
    news::owner_changed(tx, slug, fp).await?;
    Ok(gone)
}

/// The feed part of the hub's hourly sweep: receipts past their 30 days,
/// then piece A3's retention and cleanup.
pub async fn sweep(hub: &Hub) -> anyhow::Result<()> {
    {
        let c = hub.db.get().await?;
        ops::prune(&c, crate::clock::now()).await?;
    }
    cleanup::run_once(hub).await
}
