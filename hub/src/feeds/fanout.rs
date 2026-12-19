//! The after-commit worker that spreads a feed's changes to its
//! subscribers' news and push (`feeds.fanned_through`). Piece A2.
//!
//! Every mutation that records a change wakes it after its commit with
//! `hub.feed_fanout.notify_one()`; writes from another process (the
//! operator's `orgtree-mailhub feed remove`) send `pg_notify('mailhub_feeds',
//! ...)`, which it LISTENs for; it also runs at start and every few seconds,
//! so a missed wake only delays.
//!
//! One pass per feed, in one transaction, in the lock order (the feed head
//! lock first, then the subscribers' rows, then push rows, then
//! `mailbox_heads` LAST): read the changes after `fanned_through`, give every
//! subscriber that sees one of them `dirty` (its own posts too, K6), queue a
//! push to its feed-aware devices for new visible incoming posts above its
//! boundary, and move `fanned_through`. Nothing is pushed for backlog, own
//! posts, reactions, withdrawals, names or pictures (A6).
//!
//! Push: a Web Push device gets a `feed_push_marks` row at its first queued
//! post s of a feed (notified_seq = s - 1, the subscription's epoch); the
//! push worker words the notification and rechecks everything at dispatch.
//! A UnifiedPush wake is content-free and coalesced with the mail ones, so it
//! is only queued while the reader is not in Do not disturb.
//!
//! 5b: a subscriber with `references_only` is pushed only for posts that
//! reference it (`reference::sql`, the one SQL form of the test), here and
//! in the push worker's check before the send. "Own" is the same address AND
//! the same owner (K57 point 7). When the flag goes off, `raise_marks_to_head`
//! keeps a post from before the change from ever being announced.

use std::sync::{Arc, Weak};
use std::time::Duration;

use deadpool_postgres::GenericClient;
use tokio_postgres::{AsyncMessage, NoTls};
use tokio_util::sync::CancellationToken;

use super::admission::Account;
use super::news::{self, Entry, Kind};
use super::reference;
use super::visibility::View;
use crate::api::Hub;
use crate::config::Config;
use crate::db::{self, Db};
use crate::clock;

/// The channel another process notifies after a feed write.
pub const CHANNEL: &str = "mailhub_feeds";

/// Changes one pass of one feed reads at most.
const BATCH: i64 = 500;

/// Feeds one sweep takes at once.
const FEEDS_AT_ONCE: i64 = 64;

/// How often the worker looks without being woken.
const SWEEP_EVERY: Duration = Duration::from_secs(5);

/// Start the worker for `hub` (from `server::prepare`, beside the token
/// watcher). It holds only a `Weak<Hub>` and stops when the hub is dropped
/// or shuts down.
pub fn spawn(hub: &Arc<Hub>) {
    let weak = Arc::downgrade(hub);
    let stop = hub._watch_stop.0.clone();
    let shutdown = hub.shutdown.clone();
    let notify = hub.feed_fanout.clone();
    let cfg = hub.cfg.clone();
    let viewers = hub.feed_viewers.clone();
    tokio::spawn(worker(weak, cfg, notify, viewers, stop, shutdown));
}

async fn worker(weak: Weak<Hub>, cfg: Config, notify: Arc<tokio::sync::Notify>, viewers: Arc<super::viewers::Viewers>, stop: CancellationToken, shutdown: CancellationToken) {
    let (ntx, mut nrx) = tokio::sync::mpsc::unbounded_channel::<Option<i64>>();
    let listen = tokio::spawn(listen(cfg, ntx, stop.clone(), shutdown.clone()));
    // feeds another process named in its notification (a retirement by the
    // operator's command: its `gone` news needs this process's wake)
    let mut retired: Vec<i64> = Vec::new();
    loop {
        if stop.is_cancelled() || shutdown.is_cancelled() {
            break;
        }
        match weak.upgrade() {
            Some(hub) => {
                if !retired.is_empty() && wake_retired(&hub, &retired).await.is_err() {
                    tracing::warn!("feed fan-out could not wake the subscribers of a retired feed");
                }
                retired.clear();
                if pass(&hub).await.is_err() {
                    // never formatted: a database error may carry row data
                    tracing::warn!("feed fan-out pass failed; it runs again shortly");
                }
            }
            None => break,
        }
        tokio::select! {
            _ = notify.notified() => {}
            Some(named) = nrx.recv() => {
                view_wake(&viewers, named);
                retired.extend(named);
            }
            _ = tokio::time::sleep(SWEEP_EVERY) => {}
            _ = stop.cancelled() => break,
            _ = shutdown.cancelled() => break,
        }
        while let Ok(named) = nrx.try_recv() {
            view_wake(&viewers, named);
            retired.extend(named);
        }
        retired.sort_unstable();
        retired.dedup();
        retired.truncate(1024);
    }
    listen.abort();
}

/// Another process's notification (the operator's command) reaches the
/// requests viewing its feed (feed_view, V4); one that names no feed (the
/// LISTEN's own start) wakes every viewer, which only costs them a check.
fn view_wake(viewers: &super::viewers::Viewers, named: Option<i64>) {
    match named {
        Some(n) => viewers.wake(n),
        None => viewers.wake_all(),
    }
}

/// Wake the addresses holding `gone` or `state` news of these feeds, when
/// they are retired.
async fn wake_retired(hub: &Arc<Hub>, ns: &[i64]) -> anyhow::Result<()> {
    let c = hub.db.get().await?;
    let slugs: Vec<String> = db::query(
        &c,
        "SELECT DISTINCT n.slug FROM feed_news n JOIN feeds f ON f.n = n.feed_n
          WHERE n.feed_n = ANY($1) AND f.state = 'retired' AND n.kind IN ('gone', 'state')",
        &[&ns],
    )
    .await?
    .iter()
    .map(|r| r.get(0))
    .collect();
    news::wake(hub, slugs.iter().map(String::as_str));
    Ok(())
}

/// `LISTEN mailhub_feeds` on a dedicated connection, reconnecting; each
/// notification wakes the worker.
async fn listen(cfg: Config, ntx: tokio::sync::mpsc::UnboundedSender<Option<i64>>, stop: CancellationToken, shutdown: CancellationToken) {
    loop {
        if stop.is_cancelled() || shutdown.is_cancelled() {
            return;
        }
        let Ok(pg) = Db::config_for(&cfg) else { return };
        if let Ok((client, mut conn)) = pg.connect(NoTls).await {
            let tx = ntx.clone();
            let (s1, s2) = (stop.clone(), shutdown.clone());
            let pump = tokio::spawn(async move {
                let mut stream = futures::stream::poll_fn(|cx| conn.poll_message(cx));
                loop {
                    tokio::select! {
                        _ = s1.cancelled() => break,
                        _ = s2.cancelled() => break,
                        msg = futures::StreamExt::next(&mut stream) => match msg {
                            Some(Ok(AsyncMessage::Notification(note))) => {
                                // the payload names the feed (its n), or nothing
                                let _ = tx.send(note.payload().parse::<i64>().ok());
                            }
                            Some(Ok(_)) => {}
                            Some(Err(_)) | None => break,
                        }
                    }
                }
            });
            if client.batch_execute(&format!("LISTEN {CHANNEL}")).await.is_ok() {
                // a write that notified before the LISTEN is found by this
                // wake's sweep
                let _ = ntx.send(None);
            }
            let _ = pump.await;
            drop(client);
        }
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(Duration::from_secs(2)) => {}
        }
    }
}

/// Fan out every feed with unfanned changes, a bounded number of rounds.
pub async fn pass(hub: &Arc<Hub>) -> anyhow::Result<()> {
    for _ in 0..16 {
        let ns: Vec<i64> = {
            let c = hub.db.get().await?;
            db::query(&c, &format!("SELECT n FROM feeds WHERE change_seq > fanned_through ORDER BY n LIMIT {FEEDS_AT_ONCE}"), &[])
                .await?
                .iter()
                .map(|r| r.get(0))
                .collect()
        };
        if ns.is_empty() {
            return Ok(());
        }
        for n in ns {
            fan_feed(hub, n).await?;
        }
    }
    Ok(())
}

/// One subscriber as the fan-out sees it.
struct Sub {
    slug: String,
    fp: String,
    start: i64,
    epoch: i64,
    references_only: bool,
}

/// One change as the fan-out sees it.
struct Change {
    slot: String,
    post_seq: i64,
    removed: bool,
    author: Option<String>,
    author_fp: Option<String>,
}

/// One pass of feed `n`: news and push for its changes after
/// `fanned_through`, at most `BATCH` of them.
async fn fan_feed(hub: &Arc<Hub>, n: i64) -> anyhow::Result<()> {
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    // the feed head lock: no change is recorded while this pass runs
    let Some(f) = db::query_opt(&tx, "SELECT state, fanned_through, change_seq FROM feeds WHERE n = $1 FOR UPDATE", &[&n]).await? else {
        return Ok(());
    };
    let (state, from, head): (String, i64, i64) = (f.get(0), f.get(1), f.get(2));
    if from >= head {
        return Ok(());
    }
    if state == "retired" {
        // its subscribers had `gone` when it was retired (news::retire)
        db::execute(&tx, "UPDATE feeds SET fanned_through = change_seq WHERE n = $1", &[&n]).await?;
        tx.commit().await?;
        return Ok(());
    }
    let rows = db::query(
        &tx,
        &format!(
            "SELECT seq, slot, post_seq, removed, author_slug, author_fp FROM feed_changes
              WHERE feed_n = $1 AND seq > $2 AND seq <= $3 ORDER BY seq LIMIT {BATCH}"
        ),
        &[&n, &from, &head],
    )
    .await?;
    let through: i64 = if (rows.len() as i64) < BATCH { head } else { rows.last().map(|r| r.get(0)).unwrap_or(head) };
    let changes: Vec<Change> = rows
        .iter()
        .map(|r| Change { slot: r.get(1), post_seq: r.get(2), removed: r.get(3), author: r.get(4), author_fp: r.get(5) })
        .collect();
    db::execute(&tx, "UPDATE feeds SET fanned_through = $2 WHERE n = $1", &[&n, &through]).await?;
    let subs: Vec<Sub> = if changes.is_empty() {
        Vec::new()
    } else {
        // held to commit: an unsubscribe waits for this pass, and then drops
        // what it wrote (news::drop_content)
        db::query(
            &tx,
            "SELECT slug, owner_fp, start_seq, sub_epoch, references_only FROM feed_accounts
              WHERE feed_n = $1 AND subscribed ORDER BY slug FOR SHARE",
            &[&n],
        )
        .await?
        .iter()
        .map(|r| Sub { slug: r.get(0), fp: r.get(1), start: r.get(2), epoch: r.get(3), references_only: r.get(4) })
        .collect()
    };
    // 5b: which of this batch's posts reference which references-only
    // subscriber, by the one SQL form of the test (one query per pass)
    let new_posts: Vec<i64> = changes.iter().filter(|ch| ch.slot == "post" && !ch.removed).map(|ch| ch.post_seq).collect();
    let referenced: std::collections::HashSet<(String, i64)> = if new_posts.is_empty() || !subs.iter().any(|s| s.references_only) {
        Default::default()
    } else {
        db::query(
            &tx,
            &format!(
                "SELECT a.slug, p.seq FROM feed_accounts a JOIN feed_posts p ON p.feed_n = a.feed_n AND p.seq = ANY($2)
                  WHERE a.feed_n = $1 AND a.subscribed AND a.references_only AND {}",
                reference::sql("p", "a.slug", "a.owner_fp")
            ),
            &[&n, &new_posts],
        )
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect()
    };
    let mut entries = Vec::new();
    // subscriber -> (first eligible post, its epoch)
    let mut push: Vec<(String, i64, i64)> = Vec::new();
    for s in &subs {
        let view = View::of(hub, &s.slug);
        let sees = |ch: &Change| match ch.slot.as_str() {
            "post" | "reactions" => ch.author.as_deref().is_none_or(|a| view.sees(a)),
            _ => true,
        };
        if changes.iter().any(sees) {
            entries.push(Entry { slug: s.slug.clone(), fp: s.fp.clone(), feed_n: n, kind: Kind::Dirty });
        }
        let first = changes
            .iter()
            .filter(|ch| ch.slot == "post" && !ch.removed && ch.post_seq > s.start)
            // not its own (address AND owner, K57 point 7), the author visible
            .filter(|ch| ch.author.as_deref().is_some_and(|a| !(a == s.slug && ch.author_fp.as_deref() == Some(s.fp.as_str())) && view.sees(a)))
            .filter(|ch| !s.references_only || referenced.contains(&(s.slug.clone(), ch.post_seq)))
            .map(|ch| ch.post_seq)
            .min();
        if let Some(first) = first {
            push.push((s.slug.clone(), first, s.epoch));
        }
    }
    if !push.is_empty() {
        queue_push(&tx, n, &push).await?;
    }
    let woken: Vec<String> = entries.iter().map(|e| e.slug.clone()).collect();
    news::log(&tx, entries).await?;
    tx.commit().await?;
    news::wake(hub, woken.iter().map(String::as_str));
    Ok(())
}

/// Queue the feed part of a push for these subscribers' feed-aware devices
/// (`(address, first eligible post seq, subscription epoch)`), before the
/// heads. A Web Push device gets its mark for this feed when it has none
/// (or one of an earlier subscription); a UnifiedPush device is woken only
/// while its reader is not in Do not disturb.
async fn queue_push(tx: &impl GenericClient, feed_n: i64, push: &[(String, i64, i64)]) -> Result<(), tokio_postgres::Error> {
    let slugs: Vec<&str> = push.iter().map(|p| p.0.as_str()).collect();
    let firsts: Vec<i64> = push.iter().map(|p| p.1 - 1).collect();
    let epochs: Vec<i64> = push.iter().map(|p| p.2).collect();
    db::execute(
        tx,
        "UPDATE device_push p SET pending = pending + 1,
           next_attempt = COALESCE(next_attempt, GREATEST($2::timestamptz, last_sent + interval '5 seconds')),
           attempts = CASE WHEN next_attempt IS NULL THEN 0 ELSE attempts END
          WHERE p.feeds AND p.slug = ANY($1::text[])
            AND (p.kind = 'webpush' OR NOT EXISTS (SELECT 1 FROM identities i WHERE i.slug = p.slug AND i.status = 'dnd'))",
        &[&slugs, &clock::now()],
    )
    .await?;
    db::execute(
        tx,
        "INSERT INTO feed_push_marks (slug, device_id, feed_n, notified_seq, sub_epoch)
         SELECT p.slug, p.device_id, $1, u.mark, u.epoch
           FROM unnest($2::text[], $3::bigint[], $4::bigint[]) AS u(slug, mark, epoch)
           JOIN device_push p ON p.slug = u.slug AND p.feeds AND p.kind = 'webpush'
         ON CONFLICT (slug, device_id, feed_n) DO UPDATE
           SET notified_seq = EXCLUDED.notified_seq, sub_epoch = EXCLUDED.sub_epoch
           WHERE feed_push_marks.sub_epoch <> EXCLUDED.sub_epoch",
        &[&feed_n, &slugs, &firsts, &epochs],
    )
    .await?;
    Ok(())
}

/// The flag `references_only` went from on to off (5b, addendum section 5),
/// inside `state`'s transaction, which holds the feed head lock (so
/// `head_seq` is exact): every Web Push device of `me` registered for feeds
/// gets its mark of `feed_n` raised to `head_seq` under the current
/// subscription epoch `sub_epoch`, or inserted there when it has none (a
/// mark is first made at fan-out, and a post committed just before the
/// change may not have fanned out yet). So nothing at or below the head of
/// the moment of the change is ever announced; a mark of an earlier epoch is
/// replaced. Takes no `device_push` row lock: after `feed_accounts`, only
/// `feed_push_marks`, as the fan-out writes it.
pub async fn raise_marks_to_head(tx: &impl GenericClient, me: &Account, feed_n: i64, head_seq: i64, sub_epoch: i64) -> Result<(), tokio_postgres::Error> {
    db::execute(
        tx,
        "INSERT INTO feed_push_marks (slug, device_id, feed_n, notified_seq, sub_epoch)
         SELECT p.slug, p.device_id, $2, $3, $4 FROM device_push p
          WHERE p.slug = $1 AND p.feeds AND p.kind = 'webpush'
         ON CONFLICT (slug, device_id, feed_n) DO UPDATE
           SET notified_seq = CASE WHEN feed_push_marks.sub_epoch = EXCLUDED.sub_epoch
                                   THEN GREATEST(feed_push_marks.notified_seq, EXCLUDED.notified_seq)
                                   ELSE EXCLUDED.notified_seq END,
               sub_epoch = EXCLUDED.sub_epoch",
        &[&me.slug, &feed_n, &head_seq, &sub_epoch],
    )
    .await?;
    Ok(())
}
