//! Retention of feed posts and files, the unattached-upload sweep, the
//! 30-day cleanup of empty feeds nobody subscribes to, old retry receipts,
//! and the one way a feed is removed (`retire`). Piece A3.
//!
//! - Retention (`HUB_RETENTION_DAYS`, as direct mail): posts older than the
//!   cutoff go with their reactions and files. Post times never go
//!   backwards in seq order, so expiry cuts a seq prefix: `feeds.floor_seq`
//!   moves up and the rows at or below it are deleted. With no retention
//!   period posts are kept for good (user ruling: indefinitely).
//! - Unattached uploads go seven days after staging, as direct mail's.
//! - A feed whose posts are all gone (withdrawn or expired:
//!   `feeds.empty_since`) and that nobody subscribes to is removed after 30
//!   days, never one that still holds a post. Its slug stays reserved.
//! - Retry receipts (`feed_ops`) are kept 30 days (contract A1).
//!
//! Every feed is changed in its own short transaction under its head lock,
//! taken `SKIP LOCKED` so the sweep never waits behind a send; a feed busy
//! now is done next hour. Bytes are unlinked after each commit.

use chrono::{DateTime, Duration, Utc};
use deadpool_postgres::GenericClient;
use serde_json::json;

use super::{counts, files};
use crate::api::Hub;
use crate::{clock, db};

const BATCH: i64 = 1000;

/// An empty feed nobody subscribes to is removed after this many days.
pub const EMPTY_DAYS: i64 = 30;

/// Retry receipts are kept this long (contract A1: 30 days for 7 of retry).
pub const RECEIPT_DAYS: i64 = 30;

/// The record's reason for the empty-feed cleanup (clarification P2).
pub const CLEANUP_REASON: &str = "empty";

/// What retiring a feed left for after its commit.
#[derive(Debug, Default)]
pub struct Retired {
    /// file ids whose bytes to unlink
    pub files: Vec<String>,
    /// addresses whose parked syncs to wake (their `gone` or `state` news)
    pub wake: Vec<String>,
    pub posts: i64,
}

/// Remove feed `n` (`slug`) for good, inside a transaction that holds its
/// head lock: every post, file, reaction, change, the picture and every
/// account's state go; the row stays as `retired` so the slug is reserved
/// forever (resolve and every route answer 410, a first post can't bring it
/// back). The reason goes on the append-only record. `news::retire` comes
/// LAST: it deletes the accounts and writes `gone`/`state` news under the
/// address heads.
pub async fn retire(tx: &impl GenericClient, n: i64, slug: &str, action: &str, reason: &str, now: DateTime<Utc>) -> Result<Retired, tokio_postgres::Error> {
    let files = db::query(tx, "DELETE FROM feed_files WHERE feed = $1 RETURNING id", &[&slug]).await?;
    let files: Vec<String> = files.iter().map(|r| r.get(0)).collect();
    db::execute(tx, "DELETE FROM feed_reactions WHERE feed_n = $1", &[&n]).await?;
    let posts = db::execute(tx, "DELETE FROM feed_posts WHERE feed_n = $1", &[&n]).await? as i64;
    db::execute(tx, "DELETE FROM feed_removal_tree WHERE feed_n = $1", &[&n]).await?;
    db::execute(tx, "DELETE FROM feed_changes WHERE feed_n = $1", &[&n]).await?;
    db::execute(tx, "DELETE FROM feed_pictures WHERE feed_n = $1", &[&n]).await?;
    db::execute(
        tx,
        "UPDATE feeds SET state = 'retired', state_at = $2, state_reason = $3, name = NULL, name_by = NULL, name_by_fp = NULL,
                empty_since = NULL
          WHERE n = $1",
        &[&n, &now, &reason],
    )
    .await?;
    db::execute(tx, "INSERT INTO feed_admin_log (at, action, feed, reason) VALUES ($1, $2, $3, $4)", &[&now, &action, &slug, &reason]).await?;
    let wake = super::news::retire(tx, n).await?;
    Ok(Retired { files, wake, posts })
}

/// The live posts of a feed: assigned, minus expired, minus withdrawn.
pub async fn live_posts(c: &impl GenericClient, n: i64, head: i64, floor: i64, removed_total: i64) -> Result<i64, tokio_postgres::Error> {
    Ok(head - floor - (removed_total - counts::removed_through(c, n, floor).await?))
}

/// One pass, from the hub's hourly sweep (`sweep::run_once`).
pub async fn run_once(hub: &Hub) -> anyhow::Result<()> {
    let dir = hub.cfg.blob_dir();
    let now = clock::now();
    if let Some(days) = hub.cfg.retention_days {
        let cut = now - Duration::try_days(days).ok_or_else(|| anyhow::anyhow!("retention of {days} days is out of range"))?;
        expire_posts(hub, &dir, cut, now).await?;
    }
    sweep_staged(hub, &dir, now).await?;
    remove_empty(hub, &dir, now - Duration::days(EMPTY_DAYS), now).await?;
    prune_receipts(hub, now - Duration::days(RECEIPT_DAYS)).await?;
    Ok(())
}

/// Retention: per feed whose oldest retained post is older than `cut`.
async fn expire_posts(hub: &Hub, dir: &std::path::Path, cut: DateTime<Utc>, now: DateTime<Utc>) -> anyhow::Result<()> {
    let c = hub.db.get().await?;
    let due: Vec<i64> = db::query(
        &c,
        &format!(
            "SELECT f.n FROM feeds f JOIN feed_posts p ON p.feed_n = f.n AND p.seq =
                    (SELECT min(q.seq) FROM feed_posts q WHERE q.feed_n = f.n AND q.seq > f.floor_seq)
              WHERE f.state = 'live' AND p.at < $1 ORDER BY f.n LIMIT {BATCH}"
        ),
        &[&cut],
    )
    .await?
    .iter()
    .map(|r| r.get(0))
    .collect();
    drop(c);
    for n in due {
        loop {
            let mut c = hub.db.get().await?;
            let tx = c.transaction().await?;
            let Some(f) = db::query_opt(
                &tx,
                "SELECT slug, head_seq, floor_seq, removed_total FROM feeds WHERE n = $1 AND state = 'live' FOR UPDATE SKIP LOCKED",
                &[&n],
            )
            .await?
            else {
                break;
            };
            let (slug, head, floor, removed_total): (String, i64, i64, i64) = (f.get(0), f.get(1), f.get(2), f.get(3));
            // the expired prefix, a bounded step at a time
            let upto: Option<i64> = db::query_one(
                &tx,
                // from the oldest one kept: numbers were left out after a restore (`crate::restored`)
                "SELECT max(seq) FROM feed_posts WHERE feed_n = $1 AND seq > $2 AND at < $4
                    AND seq < $3 + (SELECT min(seq) FROM feed_posts WHERE feed_n = $1 AND seq > $2)",
                &[&n, &floor, &BATCH, &cut],
            )
            .await?
            .get(0);
            let Some(upto) = upto else { break };
            let ids: Vec<String> = db::query(
                &tx,
                "DELETE FROM feed_files WHERE feed = $1 AND post_seq > $2 AND post_seq <= $3 RETURNING id",
                &[&slug, &floor, &upto],
            )
            .await?
            .iter()
            .map(|r| r.get(0))
            .collect();
            db::execute(&tx, "DELETE FROM feed_posts WHERE feed_n = $1 AND seq > $2 AND seq <= $3", &[&n, &floor, &upto]).await?;
            // their change slots too, so the log stays bounded by the
            // retained posts (not a compaction: changes_floor stays)
            db::execute(
                &tx,
                "DELETE FROM feed_changes WHERE feed_n = $1 AND slot IN ('post', 'reactions') AND post_seq <= $2",
                &[&n, &upto],
            )
            .await?;
            db::execute(&tx, "UPDATE feeds SET floor_seq = $2 WHERE n = $1", &[&n, &upto]).await?;
            if live_posts(&tx, n, head, upto, removed_total).await? <= 0 {
                db::execute(&tx, "UPDATE feeds SET empty_since = $2 WHERE n = $1 AND empty_since IS NULL", &[&n, &now]).await?;
            }
            tx.commit().await?;
            files::unlink(dir, &ids).await;
        }
    }
    Ok(())
}

/// Uploads no send bound within their week.
async fn sweep_staged(hub: &Hub, dir: &std::path::Path, now: DateTime<Utc>) -> anyhow::Result<()> {
    loop {
        let c = hub.db.get().await?;
        let ids: Vec<String> = db::query(
            &c,
            &format!(
                "DELETE FROM feed_files WHERE id IN
                   (SELECT id FROM feed_files WHERE post_seq IS NULL AND expires_at < $1 ORDER BY expires_at LIMIT {BATCH} FOR UPDATE SKIP LOCKED)
                 RETURNING id"
            ),
            &[&now],
        )
        .await?
        .iter()
        .map(|r| r.get(0))
        .collect();
        drop(c);
        files::unlink(dir, &ids).await;
        if (ids.len() as i64) < BATCH {
            return Ok(());
        }
    }
}

/// Empty feeds nobody subscribes to, empty since before `cut`.
async fn remove_empty(hub: &Hub, dir: &std::path::Path, cut: DateTime<Utc>, now: DateTime<Utc>) -> anyhow::Result<()> {
    let c = hub.db.get().await?;
    let due: Vec<i64> = db::query(
        &c,
        &format!(
            "SELECT f.n FROM feeds f WHERE f.state = 'live' AND f.empty_since < $1
                AND NOT EXISTS (SELECT 1 FROM feed_accounts a WHERE a.feed_n = f.n AND a.subscribed)
              ORDER BY f.empty_since LIMIT {BATCH}"
        ),
        &[&cut],
    )
    .await?
    .iter()
    .map(|r| r.get(0))
    .collect();
    drop(c);
    for n in due {
        let mut c = hub.db.get().await?;
        let tx = c.transaction().await?;
        // checked again under the head lock: a post or a subscription since
        // the scan (both take that lock) keeps the feed
        let Some(f) = db::query_opt(
            &tx,
            "SELECT slug, head_seq, floor_seq, removed_total, empty_since FROM feeds WHERE n = $1 AND state = 'live' FOR UPDATE SKIP LOCKED",
            &[&n],
        )
        .await?
        else {
            continue;
        };
        let (slug, head, floor, removed_total, empty_since): (String, i64, i64, i64, Option<DateTime<Utc>>) = (f.get(0), f.get(1), f.get(2), f.get(3), f.get(4));
        let subscribed = db::query_opt(&tx, "SELECT 1 FROM feed_accounts WHERE feed_n = $1 AND subscribed LIMIT 1", &[&n]).await?.is_some();
        if subscribed || !empty_since.is_some_and(|e| e < cut) || live_posts(&tx, n, head, floor, removed_total).await? > 0 {
            continue;
        }
        let gone = retire(&tx, n, &slug, "cleanup", CLEANUP_REASON, now).await?;
        tx.commit().await?;
        files::unlink(dir, &gone.files).await;
        hub.presence.wake(gone.wake.iter().map(String::as_str));
        crate::feeds::viewers::changed(hub, n);
        crate::log::line(&json!({ "ts": clock::iso(now), "feed_removed": slug, "reason": CLEANUP_REASON }));
    }
    Ok(())
}

async fn prune_receipts(hub: &Hub, cut: DateTime<Utc>) -> anyhow::Result<()> {
    loop {
        let c = hub.db.get().await?;
        let n = db::execute(
            &c,
            &format!("DELETE FROM feed_ops WHERE ctid IN (SELECT ctid FROM feed_ops WHERE at < $1 ORDER BY at LIMIT {BATCH})"),
            &[&cut],
        )
        .await?;
        if (n as i64) < BATCH {
            return Ok(());
        }
    }
}
