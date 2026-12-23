//! Retention: at startup and then hourly. Mail and files are kept until
//! their owners delete them (G4) unless `HUB_RETENTION_DAYS` is set; then,
//! messages and attachments older than that go. Uploads never bound to a message go after a week
//! either way. An address stays on the roster until it unregisters or the
//! operator removes it (G9) unless `HUB_ORG_RETENTION_DAYS` is set; then,
//! as v1, roster rows silent longer than that go — except an address still
//! holding queued mail, so a delivery is never stranded. Work happens in bounded batches, each its own short
//! transaction.
//!
//! v2.7.0: a thread's record goes when it is closed, neither side holds any
//! mail in it, and it has stayed closed for the retention period, or for 30
//! days when none is set (`crate::threads::sweep`), after the mail's own
//! pass, so mail that aged out this hour no longer keeps its thread.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use chrono::Utc;
use serde_json::json;

use crate::api::{sync, Hub};
use crate::blobs::blob_path;
use crate::clock;
use crate::db;

const BATCH: i64 = 1000;
pub const INTERVAL: Duration = Duration::from_secs(3600);

#[derive(Debug)]
pub struct Swept {
    pub messages: u64,
    pub attachments: u64,
    pub pruned: Vec<String>,
    /// closed, empty threads removed (v2.7.0)
    pub threads: u64,
}

fn cutoff(days: i64) -> Result<chrono::DateTime<Utc>> {
    let span = chrono::Duration::try_days(days).ok_or_else(|| anyhow!("retention of {days} days is out of range"))?;
    Utc::now().checked_sub_signed(span).ok_or_else(|| anyhow!("retention of {days} days is out of range"))
}

/// Uploads that no send ever bound are kept this long at most.
pub const UNBOUND_UPLOAD_DAYS: i64 = 7;

/// Claim only eligible rows, skipping active binds. The single statement
/// commits the deletion and its unlink work together before touching disk.
async fn sweep_files(c: &impl deadpool_postgres::GenericClient, cond: &str, cut: chrono::DateTime<Utc>) -> Result<u64> {
    let mut swept = 0;
    loop {
        let count = db::execute(c, &format!(
            "WITH candidates AS (SELECT id FROM attachments WHERE {cond}
                ORDER BY created_at,id LIMIT {BATCH} FOR UPDATE SKIP LOCKED),
             gone AS (DELETE FROM attachments WHERE id IN (SELECT id FROM candidates) AND {cond} RETURNING id)
             INSERT INTO reclaimed_blobs SELECT id FROM gone"
        ), &[&cut]).await?;
        swept += count;
        if count < BATCH as u64 { return Ok(swept); }
    }
}

async fn unlink_reclaimed(c: &impl deadpool_postgres::GenericClient, dir: &std::path::Path) -> Result<()> {
    let mut after = String::new();
    loop {
        let rows = db::query(c, &format!("SELECT id FROM reclaimed_blobs WHERE id>$1 ORDER BY id LIMIT {BATCH}"), &[&after]).await?;
        if rows.is_empty() { return Ok(()); }
        let mut done = Vec::new();
        for row in rows {
            after = row.get(0);
            if let Some(p) = blob_path(dir, &after) {
                match tokio::fs::remove_file(p).await {
                    Ok(()) => (),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                    Err(_) => continue, // retry this ID on the next sweep
                }
            }
            done.push(after.clone());
        }
        db::execute(c, "DELETE FROM reclaimed_blobs WHERE id=ANY($1)", &[&done]).await?;
    }
}

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "warn"))]
pub async fn run_once(hub: &Hub) -> Result<Swept> {
    #[cfg(debug_assertions)]
    return db::one_request(Box::pin(sweep_all(hub))).await;
    #[cfg(not(debug_assertions))]
    sweep_all(hub).await
}

async fn sweep_all(hub: &Hub) -> Result<Swept> {
    hub.tokens.sweep_rate_limiter();
    let dir = hub.cfg.blob_dir();
    crate::api::transfers::sweep(hub).await?;
    let c = hub.db.get().await?;
    hub.routes.prune();
    crate::receiver_routes::forget_old(&c).await?;
    db::execute(&c, "UPDATE device_push SET route_nonce=NULL, route_owner=NULL, route_generation=NULL,
        route_suspended=NULL, route_synced_at=NULL, route_token=NULL
        WHERE route_synced_at <= now()-interval '24 hours'", &[]).await?;
    let mut attachments = sweep_files(&c, "message_id IS NULL AND created_at < $1", cutoff(UNBOUND_UPLOAD_DAYS)?).await?;
    let mut messages = 0u64;
    if let Some(days) = hub.cfg.retention_days {
        let cut = cutoff(days)?;
        attachments += sweep_files(&c, "created_at < $1", cut).await?;
        loop {
            // their change-log entries go with them (a device that has a
            // swept message keeps its copy; one that has not never hears of it)
            let n: i64 = db::query_one(
                &c,
                &format!(
                    "WITH gone AS (
                        DELETE FROM messages WHERE n IN
                          (SELECT n FROM messages WHERE received_at < $1 ORDER BY received_at, n LIMIT {BATCH})
                        RETURNING n, to_slug),
                     epochs AS (
                        INSERT INTO unread_epochs (slug,epoch)
                        SELECT DISTINCT to_slug, 1 FROM gone ORDER BY to_slug
                        ON CONFLICT (slug) DO UPDATE SET epoch = unread_epochs.epoch + 1),
                     logs AS (DELETE FROM mailbox_log WHERE message_n IN (SELECT n FROM gone) AND deleted_id IS NULL),
                     rlogs AS (DELETE FROM reaction_log WHERE message_n IN (SELECT n FROM gone))
                     SELECT count(*) FROM gone"
                ),
                &[&cut],
            )
            .await?
            .get(0);
            messages += n as u64;
            if n < BATCH {
                break;
            }
        }
        loop {
            let n = db::execute(
                &c,
                &format!(
                    "DELETE FROM cancelled_messages WHERE id IN
                       (SELECT id FROM cancelled_messages WHERE cancelled_at < $1 ORDER BY cancelled_at LIMIT {BATCH})"
                ),
                &[&cut],
            )
            .await?;
            if (n as i64) < BATCH {
                break;
            }
        }
    }
    drop(c);
    // v2.7.0: closed threads without mail that stayed closed long enough
    let threads = crate::threads::sweep(hub, cutoff(hub.cfg.retention_days.unwrap_or(crate::threads::CLOSED_DAYS_WITHOUT_RETENTION))?).await?;
    // v2.11.0: feed retention, staged feed uploads, empty feeds, old receipts
    {
        let c = hub.db.get().await?;
        unlink_reclaimed(&c, &dir).await?;
    }
    crate::feeds::sweep(hub).await?;
    let Some(org_days) = hub.cfg.org_retention_days else {
        return Ok(Swept { messages, attachments, pruned: Vec::new(), threads });
    };
    let org_cut = cutoff(org_days)?;
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    sync::roster_lock(&tx).await?;
    // rows a concurrent send holds are skipped this hour, never raced
    let rows = db::query(
        &tx,
        "SELECT slug FROM identities i WHERE COALESCE(last_seen, registered_at) < $1
            AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.state = 'queued' AND m.to_slug = i.slug)
          ORDER BY slug FOR UPDATE SKIP LOCKED",
        &[&org_cut],
    )
    .await?;
    let idle: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
    let pruned = sync::leave(&tx, &idle).await?;
    tx.commit().await?;
    hub.routes.offline(&pruned);
    for s in &pruned {
        hub.presence.forget(s);
        hub.blocks.forget(s);
        hub.lockdown.forget(s);
    }
    if !pruned.is_empty() {
        hub.presence.roster_changed();
    }
    Ok(Swept { messages, attachments, pruned, threads })
}

/// One pass and its stdout line (v1 printed only when something went).
pub async fn pass(hub: &Hub) {
    match run_once(hub).await {
        Ok(s) => {
            if s.messages > 0 || !s.pruned.is_empty() || s.threads > 0 {
                let mut v = json!({ "ts": clock::now_iso(), "sweep": s.messages });
                if !s.pruned.is_empty() {
                    v["orgs_pruned"] = json!(s.pruned);
                }
                if s.threads > 0 {
                    v["threads_removed"] = json!(s.threads);
                }
                crate::log::line(&v);
            }
        }
        Err(e) => {
            tracing::warn!(error = %format!("{e:#}"), "retention sweep failed");
            crate::log::line(&json!({ "ts": clock::now_iso(), "sweep_error": format!("{e:#}") }));
        }
    }
}

pub async fn sweep_loop(hub: Arc<Hub>) {
    loop {
        pass(&hub).await;
        tokio::select! {
            _ = tokio::time::sleep(INTERVAL) => {}
            _ = hub.shutdown.cancelled() => return,
        }
    }
}
