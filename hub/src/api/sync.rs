//! G1: every device of an address gets everything. `POST /api/sync` is a
//! long poll, like `/api/poll`, that hands one device every change since
//! that device's own cursor: the messages the address received and sent
//! (with their receipts as they change), the roster's joins, edits and
//! leaves, and who is online. `GET /api/devices` lists the devices. v1's
//! queue (`/api/poll` + `/api/ack`) keeps working beside it, unchanged.
//!
//! Each address has a change log (`mailbox_log`): one entry per message,
//! moved to the end when the message changes, so a sync returns each
//! message once, as it is now. Sequence numbers are drawn under the
//! address's `mailbox_heads` row lock until commit, so a cursor can never
//! pass a change that commits late. The roster's changes are ordered the
//! same way under `db::ROSTER_LOCK`.

use std::collections::{BTreeMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::{Duration, Instant};

use deadpool_postgres::GenericClient;
use http::StatusCode;
use serde_json::{json, Value};

use super::mail::{authed, authed_callers, envelope_v2, mark_seen, one_address, put_seen, put_thread_for, roster_json, thread_name, valid_slug, ENVELOPE_COLS, POLL_CEILING, SHOWN_ACTIVE, SHOWN_SEEN};
use super::{ok, refuse, ApiResult, Hub, Req};
use crate::clock;
use crate::db;
use crate::presence::{Sets, Status, Woke, PRESENCE_WINDOW};
use crate::wire::{pg_text, py_strip};

/// Message changes one sync answer carries at most; `more` says to sync
/// again at once.
pub const SYNC_BATCH: usize = 500;
/// Roster changes one sync answer carries at most.
pub const ROSTER_BATCH: usize = 500;
pub const DEVICE_ID_MAX: usize = 64;
pub const DEVICE_NAME_MAX: usize = 64;
/// Devices kept per address; a new one beyond this replaces the one seen
/// longest ago.
pub const DEVICES_MAX: i64 = 100;

/// Acquire the `mailbox_heads` row locks for the union of `slugs` in sorted
/// slug order before writing to both `thread_log` and `mailbox_log` in the same
/// transaction, preventing AB-BA deadlocks when the two logs touch different
/// subsets of addresses.
#[tracing::instrument(level = "debug", skip(tx), err(level = "debug", Debug))]
pub async fn lock_heads(tx: &impl GenericClient, mut slugs: Vec<String>) -> Result<(), tokio_postgres::Error> {
    slugs.sort();
    slugs.dedup();
    for slug in &slugs {
        db::execute(
            tx,
            "INSERT INTO mailbox_heads (slug, seq, thread_seq, reaction_seq) VALUES ($1, 0, 0, 0)
             ON CONFLICT (slug) DO UPDATE SET seq = mailbox_heads.seq",
            &[slug],
        )
        .await?;
    }
    Ok(())
}

/// Append these messages to these addresses' change logs, moving an entry
/// that is already there to the end. Call it LAST in a transaction: it
/// holds the addresses' head rows, taken in slug order, until commit.
#[tracing::instrument(level = "debug", skip(tx), err(level = "debug", Debug))]
pub async fn log_changes(tx: &impl GenericClient, mut entries: Vec<(String, i64)>) -> Result<(), tokio_postgres::Error> {
    entries.sort();
    entries.dedup();
    let mut rest = entries.as_slice();
    while let Some((slug, _)) = rest.first() {
        let k = rest.iter().take_while(|e| &e.0 == slug).count();
        let ns: Vec<i64> = rest[..k].iter().map(|e| e.1).collect();
        db::execute(
            tx,
            "WITH head AS (
                INSERT INTO mailbox_heads (slug, seq) VALUES ($1, $3)
                ON CONFLICT (slug) DO UPDATE SET seq = mailbox_heads.seq + EXCLUDED.seq
                RETURNING seq)
             INSERT INTO mailbox_log (slug, seq, message_n)
             SELECT $1, (SELECT seq FROM head) - $3 + u.ord, u.n FROM unnest($2::bigint[]) WITH ORDINALITY AS u(n, ord)
             ON CONFLICT (slug, message_n) DO UPDATE SET seq = EXCLUDED.seq",
            &[slug, &ns, &(k as i64)],
        )
        .await?;
        rest = &rest[k..];
    }
    Ok(())
}

/// This address deleted its copies of these messages (`(n, id)`): their
/// entries in its change log move to the end as tombstones that keep the
/// id, so its devices learn of it even after the rows are gone. Call it
/// LAST in the transaction, as `log_changes`.
#[tracing::instrument(level = "debug", skip(tx, gone), fields(count = gone.len()), err(level = "debug", Debug))]
pub async fn log_deletions(tx: &impl GenericClient, slug: &str, gone: &[(i64, String)]) -> Result<(), tokio_postgres::Error> {
    if gone.is_empty() {
        return Ok(());
    }
    let ns: Vec<i64> = gone.iter().map(|g| g.0).collect();
    let ids: Vec<&str> = gone.iter().map(|g| g.1.as_str()).collect();
    db::execute(
        tx,
        "WITH head AS (
            INSERT INTO mailbox_heads (slug, seq) VALUES ($1, $4)
            ON CONFLICT (slug) DO UPDATE SET seq = mailbox_heads.seq + EXCLUDED.seq
            RETURNING seq)
         INSERT INTO mailbox_log (slug, seq, message_n, deleted_id)
         SELECT $1, (SELECT seq FROM head) - $4 + u.ord, u.n, u.id
           FROM unnest($2::bigint[], $3::text[]) WITH ORDINALITY AS u(n, id, ord)
         ON CONFLICT (slug, message_n) DO UPDATE SET seq = EXCLUDED.seq, deleted_id = EXCLUDED.deleted_id",
        &[&slug, &ns, &ids, &(gone.len() as i64)],
    )
    .await?;
    Ok(())
}

/// A sender cancelled an unread message (v2.9.0, `cancel_send`): write deletion
/// tombstones to the sender's change log (plain, identical to self-delete) and,
/// when `notify_recipient` is true and `to_slug != from_slug`, to the recipient's
/// change log (carrying `deleted_from` and optional `deleted_thread` so lazy-history
/// clients can decrement `old_unread`). Call LAST in the transaction: locks
/// `mailbox_heads` in sorted slug order.
#[tracing::instrument(level = "debug", skip(tx), err(level = "debug", Debug))]
pub async fn log_cancel_deletions(
    tx: &impl GenericClient,
    from_slug: &str,
    to_slug: &str,
    n: i64,
    id: &str,
    notify_recipient: bool,
    thread_name: Option<&str>,
) -> Result<(), tokio_postgres::Error> {
    let mut heads = vec![from_slug.to_string()];
    if notify_recipient && to_slug != from_slug {
        heads.push(to_slug.to_string());
    }
    lock_heads(tx, heads).await?;
    let from_gone = [(n, id.to_string())];
    log_deletions(tx, from_slug, &from_gone).await?;
    if notify_recipient && to_slug != from_slug {
        db::execute(
            tx,
            "WITH head AS (
                INSERT INTO mailbox_heads (slug, seq) VALUES ($1, 1)
                ON CONFLICT (slug) DO UPDATE SET seq = mailbox_heads.seq + 1
                RETURNING seq)
             INSERT INTO mailbox_log (slug, seq, message_n, deleted_id, deleted_from, deleted_thread)
             VALUES ($1, (SELECT seq FROM head), $2, $3, $4, $5)
             ON CONFLICT (slug, message_n) DO UPDATE
               SET seq = EXCLUDED.seq, deleted_id = EXCLUDED.deleted_id,
                   deleted_from = EXCLUDED.deleted_from, deleted_thread = EXCLUDED.deleted_thread",
            &[&to_slug, &n, &id, &from_slug, &thread_name],
        )
        .await?;
    }
    Ok(())
}

/// The roster is about to change: order this transaction's change after
/// every earlier one (see `db::ROSTER_LOCK`).
pub async fn roster_lock(tx: &impl GenericClient) -> Result<(), tokio_postgres::Error> {
    db::execute(tx, "SELECT pg_advisory_xact_lock($1)", &[&db::ROSTER_LOCK]).await?;
    Ok(())
}

/// These addresses leave the roster (unregister, or the idle prune): their
/// rows and devices go and a tombstone tells syncing directories. Their mail
/// and change logs stay, as v1 kept their mail. Call under `roster_lock`.
pub async fn leave(tx: &impl GenericClient, slugs: &[String]) -> Result<Vec<String>, tokio_postgres::Error> {
    // Remove image bytes, but keep compact removal tombstones tied to the full
    // identity fingerprint. A stale device must not resurrect a removed image
    // by unregistering and registering again (nor inherit another identity).
    db::execute(tx, "DELETE FROM hub_meta p USING identities i WHERE i.slug=ANY($1)
        AND p.k='profile_picture:' || i.slug || ':' || i.fingerprint AND p.v->>'data' IS NOT NULL", &[&slugs]).await?;
    let rows = db::query(tx, "DELETE FROM identities WHERE slug = ANY($1) RETURNING slug", &[&slugs]).await?;
    let mut gone: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
    gone.sort();
    if !gone.is_empty() {
        db::execute(
            tx,
            "INSERT INTO roster_gone (seq, slug, at) SELECT nextval('roster_seq'), s, $2 FROM unnest($1::text[]) AS s",
            &[&gone, &clock::now()],
        )
        .await?;
        db::execute(tx, "DELETE FROM devices WHERE slug = ANY($1)", &[&gone]).await?;
    }
    Ok(gone)
}

/// The operator removes these addresses from the roster (the CLI's
/// `remove-address`): as an unregister, under the roster lock. Returns the
/// ones that were registered.
pub async fn remove_addresses(db: &db::Db, slugs: &[String]) -> anyhow::Result<Vec<String>> {
    let mut c = db.get().await?;
    let tx = c.transaction().await?;
    roster_lock(&tx).await?;
    let gone = leave(&tx, slugs).await?;
    tx.commit().await?;
    Ok(gone)
}

/// A sync position: the address's change log, the roster, and the online
/// set the device was last told (`<mail>-<roster>-<16 hex>`; opaque to
/// clients). A device that started from now (lazy history) also carries
/// where it started (`-<base>`): it was never sent what lies at or below.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Cursor {
    mail: i64,
    roster: i64,
    online: Option<u64>,
    base: Option<i64>,
}

#[cfg(feature = "receiver-read")]
pub(super) fn membership_head(cursor: &Value) -> ApiResult<i64> {
    Cursor::parse(Some(cursor)).map(|c| c.mail)
}

impl Cursor {
    fn parse(v: Option<&Value>) -> ApiResult<Cursor> {
        let bad = || refuse(StatusCode::UNPROCESSABLE_ENTITY, "cursor is not a sync cursor from this hub");
        let s = match v {
            None | Some(Value::Null) => return Ok(Cursor::default()),
            Some(Value::String(s)) if s.is_empty() => return Ok(Cursor::default()),
            Some(Value::String(s)) => s,
            Some(_) => return bad(),
        };
        let parts: Vec<&str> = s.split('-').collect();
        let (m, r, p, b) = match parts.as_slice() {
            [m, r, p] => (m, r, p, None),
            [m, r, p, b] => (m, r, p, Some(b)),
            _ => return bad(),
        };
        let num = |x: &str| x.bytes().all(|b| b.is_ascii_digit()).then(|| x.parse::<i64>().ok()).flatten();
        let base = match b.map(|b| num(b)) {
            None => None,
            Some(Some(b)) => Some(b),
            Some(None) => return bad(),
        };
        match (num(m), num(r), (p.len() == 16).then(|| u64::from_str_radix(p, 16).ok()).flatten()) {
            (Some(mail), Some(roster), Some(online)) if base.is_none_or(|b| b <= mail) => Ok(Cursor { mail, roster, online: Some(online), base }),
            _ => bad(),
        }
    }

    fn render(&self, online: u64) -> String {
        match self.base {
            Some(base) => format!("{}-{}-{online:016x}-{base}", self.mail, self.roster),
            None => format!("{}-{}-{online:016x}", self.mail, self.roster),
        }
    }

    /// A device's first position when it starts from now: the address's
    /// change log as it stands (`head`), the whole roster still to come.
    fn now(head: i64) -> Cursor {
        Cursor { mail: head, roster: 0, online: None, base: Some(head) }
    }
}

/// The print of the presence a device was told: the set online and, of it,
/// the sets busy and Do not disturb (v2.3.0), so a change in any is news;
/// and the status its own address chose (v2.3.0), so a choice made on one
/// of its devices is news to the others. v2.6.0: and the set active now.
/// v2.8.0: and per-thread `thread_active` for callers that asked for threads.
fn presence_print(
    sets: &Sets,
    status: Status,
    me: &str,
    blocks: &crate::blocks::Blocks,
    lockdown: &crate::lockdown::Lockdowns,
    thread_active: &BTreeMap<String, Vec<String>>,
) -> u64 {
    // v2.6.0: the sets as this address may see them (an address in lockdown
    // that does not list it shows it none of its presence)
    let sets = &seen_sets(sets, me, lockdown);
    let mut h = std::collections::hash_map::DefaultHasher::new();
    (&sets.online, &sets.busy, &sets.dnd, status.as_str()).hash(&mut h);
    // v2.6.0: the lockdowns as this address sees them, left out while there
    // is none (as 2.5 printed)
    let locked = lockdown.view(std::slice::from_ref(&me.to_string()));
    if !locked.is_empty() {
        ("locked", serde_json::to_string(&locked).unwrap_or_default()).hash(&mut h);
    }
    // v2.6.0: whom it blocks and who blocks it, left out while both are
    // empty (an address that never blocked prints as 2.5 did)
    let (mine, by) = (blocks.of(me), blocks.by(me));
    if !mine.is_empty() || !by.is_empty() {
        ("blocks", &*mine, &*by).hash(&mut h);
    }
    // left out while empty, so a hub with nobody else active prints as 2.5
    // did; the asker's own use is no news to its devices
    let others = others_active(sets, me);
    if !others.is_empty() {
        others.hash(&mut h);
    }
    // v2.8.0: per-thread active peers, left out while empty (or when caller
    // did not ask for threads) so existing prints stay unchanged
    if !thread_active.is_empty() {
        ("thread_active", thread_active).hash(&mut h);
    }
    h.finish()
}

/// The sets without the addresses in lockdown that do not list `me`
/// (v2.6.0; `crate::lockdown`).
fn seen_sets(sets: &Sets, me: &str, lockdown: &crate::lockdown::Lockdowns) -> Sets {
    if !lockdown.any() {
        return sets.clone();
    }
    let v = [me.to_string()];
    Sets {
        online: lockdown.filter_set(&sets.online, &v),
        busy: lockdown.filter_set(&sets.busy, &v),
        dnd: lockdown.filter_set(&sets.dnd, &v),
        active: lockdown.filter_set(&sets.active, &v),
    }
}

/// The addresses active now but the asker's own (v2.6.0).
fn others_active<'a>(sets: &'a Sets, me: &str) -> Vec<&'a String> {
    sets.active.iter().filter(|s| s.as_str() != me).collect()
}

/// The sets an answer carries beside each other: `online`, `busy`, `dnd`
/// and (v2.6.0) `active_now` (not `active`: that is the asker's own
/// devices in use), never the asker itself. When `asked_threads` is true
/// (v2.8.0), also carries `thread_active` (`{peer: [thread, ...]}`).
fn put_sets(
    out: &mut Value,
    sets: Sets,
    me: &str,
    blocks: &crate::blocks::Blocks,
    lockdown: &crate::lockdown::Lockdowns,
    asked_threads: bool,
    thread_active: &BTreeMap<String, Vec<String>>,
) {
    let sets = seen_sets(&sets, me, lockdown);
    // v2.6.0: every address in lockdown, "open" when it lists this one,
    // else "closed"; its own lockdown, when it has one
    out["locked"] = Value::Object(lockdown.view(std::slice::from_ref(&me.to_string())));
    if let Some(l) = lockdown.of(me) {
        out["lockdown"] = crate::lockdown::own(Some(&l));
    }
    // v2.6.0: whom this address blocks (oldest first), and who blocks it
    // (user 2026-11-24 19:06Z: the blocked party is told at once); never
    // anyone else's
    out["blocks"] = json!(*blocks.of(me));
    out["blocked_by"] = json!(*blocks.by(me));
    out["online"] = json!(sets.online);
    // v2.3.0: those of them that are busy, always with `online`, and
    // those that show Do not disturb (a part of busy while online)
    out["busy"] = json!(sets.busy);
    out["dnd"] = json!(sets.dnd);
    // v2.6.0: those of them active now (a device in use, or declared active)
    out["active_now"] = json!(others_active(&sets, me));
    if asked_threads {
        out["thread_active"] = json!(thread_active);
    }
}

/// `device_id`: 1-64 printable ASCII characters, no spaces (client-made).
fn device_id(v: Option<&Value>) -> ApiResult<String> {
    match v {
        Some(Value::String(s)) if (1..=DEVICE_ID_MAX).contains(&s.len()) && s.bytes().all(|b| (0x21..=0x7e).contains(&b)) => {
            Ok(s.clone())
        }
        None | Some(Value::Null) => refuse(StatusCode::UNPROCESSABLE_ENTITY, "device_id is required"),
        Some(_) => refuse(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("device_id must be 1 to {DEVICE_ID_MAX} printable ASCII characters without spaces"),
        ),
    }
}

/// `device_name`: optional, up to 64 characters; absent keeps the stored one.
fn device_name(v: Option<&Value>) -> ApiResult<Option<String>> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            let s = pg_text(py_strip(s).to_string());
            if s.chars().count() > DEVICE_NAME_MAX {
                return refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("device_name is longer than {DEVICE_NAME_MAX} characters"));
            }
            Ok(Some(s))
        }
        Some(_) => refuse(StatusCode::UNPROCESSABLE_ENTITY, "device_name must be a string"),
    }
}

/// A device is seen at each sync; a new one beyond `DEVICES_MAX` replaces
/// the address's device seen longest ago.
#[tracing::instrument(level = "debug", skip(c, name), err(level = "debug", Debug))]
async fn seen_device(c: &impl GenericClient, slug: &str, device: &str, name: Option<&str>) -> Result<(), tokio_postgres::Error> {
    let now = clock::now();
    let row = db::query_one(
        c,
        "INSERT INTO devices (slug, device_id, name, created_at, last_seen) VALUES ($1, $2, COALESCE($3, ''), $4, $4)
         ON CONFLICT (slug, device_id) DO UPDATE SET last_seen = EXCLUDED.last_seen, name = COALESCE($3, devices.name)
         RETURNING xmax = 0",
        &[&slug, &device, &name, &now],
    )
    .await?;
    if row.get::<_, bool>(0) {
        // never the device that just arrived
        db::execute(
            c,
            "DELETE FROM devices WHERE slug = $1 AND public_key IS NULL AND device_id IN
               (SELECT device_id FROM devices WHERE slug = $1 AND device_id <> $2
                 ORDER BY last_seen DESC, created_at DESC, device_id DESC OFFSET $3)",
            &[&slug, &device, &(DEVICES_MAX - 1)],
        )
        .await?;
    }
    Ok(())
}

/// How long one "active" lasts: a device in use renews it (about once a
/// minute), so one that crashes or sleeps stops counting on its own.
pub const ACTIVE_FOR: Duration = Duration::from_secs(90);

/// The address's other devices in use now (never the asking one, never a
/// signed-out one).
#[tracing::instrument(level = "debug", skip(c), err(level = "debug", Debug))]
async fn active_others(c: &impl GenericClient, slug: &str, device: &str) -> Result<Vec<String>, tokio_postgres::Error> {
    let rows = db::query(
        c,
        "SELECT device_id FROM devices
          WHERE slug = $1 AND device_id <> $2 AND active_until > $3 AND revoked_at IS NULL
          ORDER BY device_id LIMIT $4",
        &[&slug, &device, &clock::now(), &DEVICES_MAX],
    )
    .await?;
    Ok(rows.iter().map(|r| r.get(0)).collect())
}

/// Was this device signed out (G5)?
async fn signed_out(c: &impl GenericClient, slug: &str, device: &str) -> Result<bool, tokio_postgres::Error> {
    Ok(db::query_opt(c, "SELECT 1 FROM devices WHERE slug = $1 AND device_id = $2 AND revoked_at IS NOT NULL", &[&slug, &device])
        .await?
        .is_some())
}

/// Custody, as an ack: the device's cursor says it holds everything up to
/// there, so mail to the address still queued below it is handed over
/// (and the senders' v1 polls are owed a "fetched" receipt). A device that
/// started from now holds nothing at or below its start (`base`), so mail
/// queued there stays in v1's queue. A message another writer holds right
/// now is left for the next sync, never waited for, so this can never
/// deadlock with a receipt or an ack.
#[cfg(not(feature = "receiver-read"))]
#[tracing::instrument(level = "debug", skip(c), err(level = "debug", Debug))]
async fn take_custody(c: &impl GenericClient, slug: &str, upto: i64, base: i64) -> Result<Vec<String>, tokio_postgres::Error> {
    if upto <= base {
        return Ok(Vec::new());
    }
    let rows = db::query(
        c,
        "WITH due AS (
            SELECT m.n FROM messages m
             WHERE m.to_slug = $1 AND m.state = 'queued'
               AND $2 <= COALESCE((SELECT seq FROM mailbox_heads WHERE slug = $1), 0)
               AND EXISTS (SELECT 1 FROM mailbox_log l WHERE l.slug = $1 AND l.message_n = m.n AND l.seq <= $2 AND l.seq > $4)
             ORDER BY m.n FOR UPDATE SKIP LOCKED)
         UPDATE messages m SET state = 'fetched', fetched_at = $3, receipts_pushed = false
           FROM due WHERE m.n = due.n AND m.state = 'queued'
         RETURNING m.from_slug",
        &[&slug, &upto, &clock::now(), &base],
    )
    .await?;
    Ok(rows.iter().map(|r| r.get(0)).collect())
}

struct Batch {
    changes: Vec<Value>,
    roster: Vec<Value>,
    removed: Vec<String>,
    /// the position after this batch
    to: Cursor,
    more: bool,
    reset: bool,
    /// the address's identity key version (G5): a change means fetch the
    /// new key (`GET /api/identity`)
    key_version: i32,
    /// the thread news after the caller's thread cursor (v2.7.0), for a
    /// caller that asked
    threads: Option<crate::threads::News>,
    /// the reaction news after the caller's reaction cursor (v2.9.0), for a
    /// caller that asked
    reactions: Option<crate::reactions::News>,
    /// the feed news after the caller's feed news cursor (v2.11.0), for a
    /// caller that asked
    feeds: Option<crate::feeds::news::News>,
    /// `feed_view`: the entries of the feeds the caller has open
    /// (`feeds_view`) that have something to say; empty for none
    view: Vec<Value>,
}

impl Batch {
    fn news(&self) -> bool {
        !self.changes.is_empty()
            || !self.roster.is_empty()
            || !self.removed.is_empty()
            || self.reset
            || self.more
            || self.threads.as_ref().is_some_and(|t| t.any())
            || self.reactions.as_ref().is_some_and(|r| r.any())
            || self.feeds.as_ref().is_some_and(|f| f.any())
            || !self.view.is_empty()
    }
}

/// Everything after `cur` (a bounded batch of it), and for a caller that
/// asked (`threads_after`, `reactions_after`) the thread and reaction news
/// after those cursors, verified against the owner fingerprint established at
/// authentication.
// `view` is never logged: who has which feed open stays unknown (feed_view, V4)
#[tracing::instrument(level = "debug", skip(hub, viewer_fp, view))]
#[allow(clippy::too_many_arguments)]
async fn sync_check(
    hub: &Hub,
    slug: &str,
    viewer_fp: &str,
    cur: Cursor,
    threads_after: Option<i64>,
    reactions_after: Option<i64>,
    feeds_after: Option<&crate::feeds::news::Cursor>,
    view: Option<&crate::feeds::view::Named>,
    client_kinds: bool,
) -> ApiResult<Batch> {
    let c = hub.db.get().await?;
    if !super::mail::owner_matches(&c, slug, viewer_fp).await? {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let heads = db::query_one(
        &c,
        "SELECT COALESCE((SELECT seq FROM mailbox_heads WHERE slug = $1), 0),
                (SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM roster_seq),
                COALESCE((SELECT key_version FROM identities WHERE slug = $1), 0)",
        &[&slug],
    )
    .await?;
    let (mail_head, roster_head, key_version): (i64, i64, i32) = (heads.get(0), heads.get(1), heads.get(2));
    // a cursor beyond what this hub has written comes from another history
    // (a restored database, a re-created store): start the device over, from
    // now again if that is how it started
    let reset = cur.mail > mail_head || cur.roster > roster_head;
    let from = match (reset, cur.base) {
        (false, _) => cur,
        (true, Some(_)) => Cursor::now(mail_head),
        (true, None) => Cursor::default(),
    };

    // v2.7.0: `thread` in the envelope, for a caller that asked
    let thread_col = if threads_after.is_some() { format!(", {}", thread_name("m")) } else { String::new() };
    let rows = db::query(
        &c,
        &format!(
            "SELECT l.seq AS log_seq, l.deleted_id, l.deleted_from, l.deleted_thread, m.sender_deleted_at, m.recipient_deleted_at, {ENVELOPE_COLS}, {}{thread_col}
               FROM mailbox_log l LEFT JOIN messages m ON m.n = l.message_n
              WHERE l.slug = $1 AND l.seq > $2 ORDER BY l.seq LIMIT {}",
            crate::translate::columns("m"),
            SYNC_BATCH + 1
        ),
        &[&slug, &from.mail],
    )
    .await?;
    let more_mail = rows.len() > SYNC_BATCH;
    let mut to = from;
    let mut changes = Vec::new();
    for r in rows.iter().take(SYNC_BATCH) {
        to.mail = r.get("log_seq");
        // G4 / v2.9.0: this address deleted its copy, or the sender cancelled it
        if let Some(id) = r.get::<_, Option<String>>("deleted_id") {
            let mut ev = serde_json::Map::new();
            ev.insert("type".into(), json!("deleted"));
            ev.insert("id".into(), json!(id));
            if let Some(df) = r.get::<_, Option<String>>("deleted_from") {
                ev.insert("from".into(), json!(df));
            }
            if threads_after.is_some() {
                if let Some(dt) = r.get::<_, Option<String>>("deleted_thread") {
                    ev.insert("thread".into(), json!(dt));
                }
            }
            changes.push(Value::Object(ev));
            continue;
        }
        // a message the retention sweep took between the two reads
        if r.get::<_, Option<i64>>("n").is_none() {
            continue;
        }
        let mine_gone = (r.get::<_, String>("from_slug") == slug && r.get::<_, Option<chrono::DateTime<chrono::Utc>>>("sender_deleted_at").is_some())
            || (r.get::<_, String>("to_slug") == slug && r.get::<_, Option<chrono::DateTime<chrono::Utc>>>("recipient_deleted_at").is_some());
        if mine_gone {
            changes.push(json!({ "type": "deleted", "id": r.get::<_, String>("id") }));
            continue;
        }
        let mut m = envelope_v2(r);
        if !put_thread_for(&mut m, r, hub, slug, viewer_fp).on_page()? {
            continue;
        }
        m.insert("delivered_at".into(), json!(r.get::<_, Option<String>>("delivered_at")));
        m.insert("read_at".into(), json!(r.get::<_, Option<String>>("read_at")));
        // v2.8.0: read on its reader's own devices only, for its reader only
        put_seen(&mut m, r, slug);
        // v2.4.0: its translation, for its reader only
        if r.get::<_, String>("to_slug") == slug {
            if let Some(t) = crate::translate::envelope_translation(r) {
                m.insert("translation".into(), t);
            }
        }
        changes.push(json!({ "type": "message", "message": m }));
    }

    let rows = db::query(
        &c,
        &format!(
            "SELECT seq, gone, slug, org_name, username, blurb, last_seen, kind, picture, fingerprint, language, active_at, name_at, about_at, kind_at FROM (
                SELECT roster_seq AS seq, false AS gone, slug, org_name, username, blurb, {SHOWN_SEEN} AS last_seen, kind,
                    (SELECT v - 'data' FROM hub_meta WHERE k='profile_picture:' || identities.slug || ':' || identities.fingerprint) AS picture, fingerprint, language,
                    {SHOWN_ACTIVE} AS active_at, name_at, about_at, kind_at
                  FROM identities WHERE roster_seq > $1
                UNION ALL
                SELECT seq, true, slug, '', '', '', NULL::timestamptz, '', NULL::jsonb, '', NULL::text, NULL::timestamptz, NULL::bigint, NULL::bigint, NULL::bigint FROM roster_gone WHERE seq > $1
             ) x ORDER BY seq LIMIT {}",
            ROSTER_BATCH + 1
        ),
        &[&from.roster],
    )
    .await?;
    let more_roster = rows.len() > ROSTER_BATCH;
    // the last word on each address wins (a leave, then a join again)
    let mut order: Vec<String> = Vec::new();
    let mut last: std::collections::HashMap<String, Option<Value>> = std::collections::HashMap::new();
    for r in rows.iter().take(ROSTER_BATCH) {
        to.roster = r.get(0);
        let slug: String = r.get(2);
        let entry = if r.get::<_, bool>(1) {
            None
        } else {
            Some(super::mail::with_times(roster_json(hub, &slug, r.get(3), r.get(4), r.get(5), r.get(6), r.get(7), r.get(8), r.get(9), r.get(10), r.get(11), client_kinds), r.get(12), r.get(13), r.get(14)))
        };
        if last.insert(slug.clone(), entry).is_none() {
            order.push(slug);
        }
    }
    let mut roster = Vec::new();
    let mut removed = Vec::new();
    for slug in order {
        match last.remove(&slug).flatten() {
            Some(entry) => roster.push(entry),
            None => removed.push(slug),
        }
    }
    // v2.7.0 / v2.9.0: the mail is read first and the thread & reaction news
    // after it, so the news of a message's thread or reactions is in this
    // answer or was in an earlier one
    let threads = match threads_after {
        Some(after) => Some(crate::threads::news(hub, &c, slug, viewer_fp, after).await?),
        None => None,
    };
    let reactions = match reactions_after {
        Some(after) => Some(crate::reactions::news(&c, slug, viewer_fp, after).await?),
        None => None,
    };
    // v2.11.0: and the feed news last, for a caller that asked
    let feeds = match feeds_after {
        Some(after) => Some(crate::feeds::news::news(&c, slug, viewer_fp, after).await?),
        None => None,
    };
    // feed_view: and the open feeds' positions, by position (V2)
    let view = match view {
        Some(named) => {
            let me = crate::feeds::admission::Account { slug: slug.to_string(), fp: viewer_fp.to_string() };
            crate::feeds::view::check(&c, &hub.hub_id, &me, named).await?
        }
        None => Vec::new(),
    };
    Ok(Batch { changes, roster, removed, to, more: more_mail || more_roster, reset, key_version, threads, reactions, feeds, view })
}

#[tracing::instrument(level = "debug", skip_all)]
async fn sync_answer(hub: &Hub, slug: &str, viewer_fp: &str, device: &str, cur: Cursor, b: Batch, start_now: bool, typing: Option<u64>) -> ApiResult<Value> {
    let c = hub.db.get().await?;
    if !super::mail::owner_matches(&c, slug, viewer_fp).await? {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    mark_seen(hub, &c, std::slice::from_ref(&slug.to_string())).await?;
    let sets = hub.presence.now_sets();
    let status = hub.presence.status(slug);
    let asked = b.threads.is_some();
    let thread_active = if asked {
        let cand = hub.presence.thread_active_entries_for(slug, viewer_fp, &hub.lockdown);
        crate::threads::filter_live_for_viewer(&c, slug, viewer_fp, cand).await?
    } else {
        BTreeMap::new()
    };
    let print = presence_print(&sets, status, slug, &hub.blocks, &hub.lockdown, &thread_active);
    // in every answer, read now: a device deciding whether to notify about
    // the mail in this answer sees who is in use as of this answer
    let active = active_others(&c, slug, device).await?;
    // v2.4.0: the language this address reads in, told only to them
    let (language, language_at): (Option<String>, Option<i64>) =
        db::query_opt(&c, "SELECT language, language_at FROM identities WHERE slug = $1", &[&slug]).await?.map(|r| (r.get(0), r.get(1))).unwrap_or_default();
    let mut b = b;
    hub.lockdown.mask_all(&mut b.roster, std::slice::from_ref(&slug.to_string()));
    let mut out = json!({
        "name": hub.cfg.hub_name,
        "version": crate::VERSION,
        "cursor": b.to.render(print),
        "changes": b.changes,
        "roster": b.roster,
        "roster_removed": b.removed,
        "more": b.more,
        "identity_key_version": b.key_version,
        "active": active,
        // v2.3.0 / v2.8.0: the status the address chose (`POST /api/status`), in every answer
        "status": status.as_str(),
        // v2.4.0: the language they read in (`POST /api/profile`), or null
        "language": language,
        // v2.6.1: when it was set (unix milliseconds, or null for not known)
        "language_at": language_at,
        // the hub's clock in unix milliseconds, as in /healthz
        "now": clock::now().timestamp_millis(),
    });
    if b.reset || cur.online != Some(print) {
        put_sets(&mut out, sets, slug, &hub.blocks, &hub.lockdown, asked, &thread_active);
    }
    if b.reset {
        out["reset"] = json!(true);
    }
    if start_now {
        out["start"] = json!("now");
    }
    // v2.7.0 / v2.9.0: the thread & reaction news it asked for
    if let Some(news) = &b.threads {
        out["threads"] = news.json();
    }
    if let Some(news) = &b.reactions {
        out["reactions"] = news.json();
    }
    // v2.11.0: the feed news it asked for
    if let Some(news) = &b.feeds {
        out["feeds"] = news.json();
    }
    // feed_view: only when a named feed has something to say
    if !b.view.is_empty() {
        out["feeds_view"] = Value::Array(std::mem::take(&mut b.view));
    }
    if let Some(seen) = typing {
        typing_rows(hub, slug, seen, &mut out, asked);
    }
    Ok(out)
}

/// The heartbeats an answer relays (typing): the senders of the fresh ones
/// the sync was not told yet, and the mark it sends back as `typing`.
/// v2.7.0: a caller that asked for thread news (`threads`) is told the
/// thread each heartbeat is for; anyone else gets one row per sender, as
/// before.
fn typing_rows(hub: &Hub, slug: &str, seen: u64, out: &mut Value, threads: bool) {
    let (from, mark) = hub.typing.relay_threads(slug, seen, Instant::now());
    let rows: Vec<Value> = if threads {
        from.iter()
            .map(|(f, t)| match t {
                Some(t) => json!({ "from": f, "thread": t }),
                None => json!({ "from": f }),
            })
            .collect()
    } else {
        // sorted by sender, so one sender's rows are neighbours
        let mut senders: Vec<&String> = from.iter().map(|(f, _)| f).collect();
        senders.dedup();
        senders.into_iter().map(|f| json!({ "from": f })).collect()
    };
    out["typing"] = json!(rows);
    out["typing_seq"] = json!(mark);
}

/// The answer to a parked sync of a device in use when all that came for
/// it is a heartbeat (typing), built from memory without the database:
/// nothing else moved, so the cursor is the one it sent and there are no
/// changes. `typing_only` says so; `active` is left out (no message here
/// needs it). v2.7.0: for a caller that asked for thread news
/// (`threads_after`: the cursor it sent), `threads` says nothing changed.
fn typing_answer(
    hub: &Hub,
    slug: &str,
    viewer_fp: &str,
    cur: Cursor,
    key_version: i32,
    seen: u64,
    threads_after: Option<i64>,
    reactions_after: Option<i64>,
    feeds_after: Option<&crate::feeds::news::Cursor>,
) -> ApiResult<Value> {
    let sets = hub.presence.now_sets();
    let status = hub.presence.status(slug);
    let asked = threads_after.is_some();
    let thread_active = if asked { hub.presence.thread_active_for(slug, viewer_fp, &hub.lockdown) } else { BTreeMap::new() };
    let mut out = json!({
        "name": hub.cfg.hub_name,
        "version": crate::VERSION,
        "cursor": cur.render(cur.online.unwrap_or_else(|| presence_print(&sets, status, slug, &hub.blocks, &hub.lockdown, &thread_active))),
        "changes": [],
        "roster": [],
        "roster_removed": [],
        "more": false,
        "identity_key_version": key_version,
        "now": clock::now().timestamp_millis(),
        "status": status.as_str(),
        "typing_only": true,
    });
    if cur.online.is_none() {
        put_sets(&mut out, sets, slug, &hub.blocks, &hub.lockdown, asked, &thread_active);
    }
    if let Some(after) = threads_after {
        out["threads"] = json!({ "cursor": after.to_string(), "changes": [], "more": false });
    }
    if let Some(after) = reactions_after {
        out["reactions"] = json!({ "cursor": after.to_string(), "changes": [], "more": false });
    }
    if let Some(after) = feeds_after {
        out["feeds"] = crate::feeds::news::News::unchanged(after);
    }
    typing_rows(hub, slug, seen, &mut out, asked);
    Ok(out)
}

/// `typing`: absent or false; true for a device that wants the heartbeats
/// of whoever writes to its address; or the `typing_seq` of its last
/// answer, so it is told each heartbeat once (and a device in use at once).
fn parse_typing(hub: &Hub, v: Option<&Value>) -> ApiResult<Option<u64>> {
    match v {
        None | Some(Value::Null) | Some(Value::Bool(false)) => Ok(None),
        Some(Value::Bool(true)) => Ok(Some(0)),
        Some(Value::Number(n)) if n.as_u64().is_some() => Ok(n.as_u64().map(|m| hub.typing.seen(m))),
        _ => refuse(StatusCode::UNPROCESSABLE_ENTITY, "typing must be true or the typing_seq of your last answer"),
    }
}

/// `start`: absent, or `"now"` on a device's first sync (lazy history:
/// none of the address's mail so far, only what happens from now on).
fn parse_start(v: Option<&Value>, cur: Cursor) -> ApiResult<bool> {
    match v {
        None | Some(Value::Null) => Ok(false),
        Some(Value::String(s)) if s == "now" => {
            if cur != Cursor::default() {
                return refuse(StatusCode::UNPROCESSABLE_ENTITY, "start is only for a device's first sync (send no cursor)");
            }
            Ok(true)
        }
        Some(_) => refuse(StatusCode::UNPROCESSABLE_ENTITY, "start must be \"now\""),
    }
}

/// `POST /api/sync {device_id, device_name?, cursor?, start?, wait?, slug?,
/// threads?}` (`threads`, v2.7.0: the caller's thread cursor, `""` for
/// none yet; a caller that sends it gets thread news).
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn sync(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let wait_query = req.query_float("wait", 25.0)?;
    let body = req.json_object_strict().await?;
    let guard = Some(hub.tokens.guard(req.hub_token.as_ref()));
    sync_core(hub, crate::auth::pairs(req.auth_header()), wait_query, body, guard).await
}

/// `POST /api/sync` without its HTTP shell: the credentials, the `wait`
/// the query gave (the default for a body without one) and the body, answered
/// as the route answers (the stream calls this too, v2.5.0).
pub(crate) async fn sync_core(
    hub: &Arc<Hub>,
    pairs: Vec<crate::auth::Pair>,
    wait_query: f64,
    body: serde_json::Map<String, Value>,
    guard: Option<crate::tokens::TokenGuard>,
) -> ApiResult {
    let callers = super::mail::authed_callers_of(hub, pairs).await?;
    if callers.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let slugs: Vec<String> = callers.iter().map(|c| c.slug.clone()).collect();
    let slug = one_address(&slugs, body.get("slug"))?;
    let device = device_id(body.get("device_id"))?;
    // G5: a device that signs its calls syncs as itself
    let signer = callers.iter().find(|c| c.slug == slug && c.device.is_some()).and_then(|c| c.device.clone());
    if signer.as_ref().is_some_and(|s| s != &device) && !callers.iter().any(|c| c.slug == slug && c.device.is_none()) {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, "device_id must be the signing device's own");
    }
    let name = device_name(body.get("device_name"))?;
    let mut cur = Cursor::parse(body.get("cursor"))?;
    let start_now = parse_start(body.get("start"), cur)?;
    let typing = parse_typing(hub, body.get("typing"))?;
    // v2.7.0 / v2.9.0: thread & reaction news, for a caller that asks
    let threads_after = match body.get("threads") {
        None | Some(Value::Null) => None,
        Some(v) => Some(crate::threads::parse_cursor(v)?),
    };
    let mut reactions_after = match body.get("reactions") {
        None | Some(Value::Null) => None,
        Some(v) => Some(crate::reactions::parse_cursor(v)?),
    };
    // v2.11.0: feed news, for a caller that asks (`""` starts with the
    // snapshot of its personal state)
    let feeds_after = match body.get("feeds") {
        None | Some(Value::Null) => None,
        Some(v) => Some(crate::feeds::news::parse_cursor(v)?),
    };
    // feed_view: the feeds the caller has open (absent, null or {}: none)
    let feeds_view = match crate::feeds::view::parse(body.get("feeds_view")) {
        Ok(v) => v,
        Err(detail) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, detail),
    };
    let client_kinds = super::mail::parse_client_kinds(body.get("client_kinds"))?;
    let wait = match body.get("wait") {
        None | Some(Value::Null) => wait_query,
        Some(Value::Number(n)) => n.as_f64().unwrap_or(0.0),
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "wait must be a number of seconds"),
    };
    let wait = if wait.is_nan() { 0.0 } else { wait.clamp(0.0, POLL_CEILING) };
    let Some(viewer_fp) = callers.iter().find(|c| c.slug == slug).map(|c| c.fingerprint.clone()) else {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    };
    #[cfg(feature = "receiver-read")]
    let updates = super::route_news::Request::sync(hub, &slug, &viewer_fp, &device, body.get("route_updates"))?;
    // feed_view: this request's viewer entries, made before its first check
    // (a change after it wakes the request) and dropped with the request's
    // future, however it ends
    let mut watch: Option<crate::feeds::viewers::Watch> = None;
    {
        let c = hub.db.get().await?;
        #[cfg(feature = "receiver-read")]
        let mut c = c;
        if !super::mail::owner_matches(&c, &slug, &viewer_fp).await? {
            return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
        }
        if signed_out(&c, &slug, &device).await? {
            return refuse(StatusCode::UNAUTHORIZED, "this device was signed out");
        }
        seen_device(&c, &slug, &device, name.as_deref()).await?;
        mark_seen(hub, &c, std::slice::from_ref(&slug)).await?;
        if start_now {
            // a change that commits after this read is numbered above it
            // (heads are drawn under the row lock), so it still comes
            let head = db::query_one(
                &c,
                "SELECT COALESCE((SELECT seq FROM mailbox_heads WHERE slug = $1), 0),
                        COALESCE((SELECT reaction_seq FROM mailbox_heads WHERE slug = $1), 0)",
                &[&slug],
            )
            .await?;
            cur = Cursor::now(head.get(0));
            if reactions_after == Some(0) {
                reactions_after = Some(head.get(1));
            }
        }
        #[cfg(feature = "receiver-read")]
        let senders = {
            super::retention::claim(hub, &mut c, &callers,
                super::retention::Claim::Sync(&slug, cur.mail, cur.base.unwrap_or(0)))
                .await?.into_iter().map(|r| r.get::<_, String>(0)).collect::<Vec<_>>()
        };
        #[cfg(not(feature = "receiver-read"))]
        let senders = take_custody(&c, &slug, cur.mail, cur.base.unwrap_or(0)).await?;
        hub.presence.wake(senders.iter().map(String::as_str));
        if let Some(named) = &feeds_view {
            watch = Some(hub.feed_viewers.watch(&crate::feeds::view::keys(&c, named).await?));
        }
    };
    let mut exchange = crate::receiver_routes::Exchange::new(hub, false);
    exchange.add(&slug, &viewer_fp, Some(&device), guard.as_ref(), &body);
    let deadline = Instant::now() + Duration::from_secs_f64(exchange.wait(wait));
    let parked = hub.presence.park(std::slice::from_ref(&slug));
    let answer = async {
        let mut stop = false;
        loop {
            if let Some(g) = &guard {
                g.check_now(hub).map_err(crate::tokens::TokenRefusal::into_api_error)?;
            }
            // Re-verify owner before taking a presence slot so an unregistered
            // or turned-over sync exits with 401 and never recreates a slot.
            {
                let c = hub.db.get().await?;
                if !super::mail::owner_matches(&c, &slug, &viewer_fp).await? {
                    return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
                }
            }
            let slot = hub.presence.slot_of(&slug);
            let mut listener = hub.presence.sync_listener(&slot);
            #[cfg(feature = "receiver-read")]
            let route_ready = updates.ready(hub).await?;
            #[cfg(not(feature = "receiver-read"))]
            let route_ready = false;
            // v2.6.0: soft roster changes so far (read before the check)
            let soft = hub.presence.soft_roster();
            let batch = sync_check(hub, &slug, &viewer_fp, cur, threads_after, reactions_after, feeds_after.as_ref(), feeds_view.as_ref(), client_kinds).await?;
            let in_use = {
                let c = hub.db.get().await?;
                // signed out while parked: refused from now on
                if signed_out(&c, &slug, &device).await? {
                    return refuse(StatusCode::UNAUTHORIZED, "this device was signed out");
                }
                device_in_use(&c, &slug, &device).await?
            };
            // v2.0.2: a device in use hears at once when the set online
            // changed; the rest learn it with their next answer (a phone in
            // a pocket is not woken for it)
            // (v2.3.0: or the set busy, or Do not disturb, or the status its
            // address chose)
            // (v2.6.0: or a roster row marked with no wake of its own, a
            // last active time: `soft_roster_changed`)
            let online_news = || {
                in_use
                    && (hub.presence.soft_roster() != soft
                        || cur.online.is_some_and(|p| {
                            let ta = if threads_after.is_some() {
                                hub.presence.thread_active_for(&slug, &viewer_fp, &hub.lockdown)
                            } else {
                                BTreeMap::new()
                            };
                            p != presence_print(&hub.presence.now_sets(), hub.presence.status(&slug), &slug, &hub.blocks, &hub.lockdown, &ta)
                        }))
            };
            // a heartbeat for a device in use that asked for them (typing,
            // 2026-10-13): a fresh one it was not told yet
            let typing_news = || in_use && typing.is_some_and(|seen| hub.typing.news(&slug, seen, Instant::now()));
            if batch.news() || start_now || stop || online_news() || Instant::now() >= deadline || route_ready || exchange.news().await {
                if let Some(g) = &guard {
                    g.check_now(hub).map_err(crate::tokens::TokenRefusal::into_api_error)?;
                }
                return sync_answer(hub, &slug, &viewer_fp, &device, cur, batch, start_now, typing).await;
            }
            // nothing but a heartbeat: answered from memory unless the slot retired
            if let (false, true, Some(seen)) = (slot.is_retired(), typing_news(), typing) {
                if let Some(g) = &guard {
                    g.check_now(hub).map_err(crate::tokens::TokenRefusal::into_api_error)?;
                }
                return typing_answer(hub, &slug, &viewer_fp, cur, batch.key_version, seen, threads_after, reactions_after, feeds_after.as_ref());
            }
            loop {
                let woke = tokio::select! {
                    (code, detail) = async {
                        match &guard {
                            Some(g) => g.terminated(hub).await,
                            None => std::future::pending().await,
                        }
                    } => {
                        return Err(super::ApiError::Body(
                            StatusCode::FORBIDDEN,
                            json!({ "detail": detail, "code": code }),
                        ));
                    }
                    w = listener.wait() => w,
                    _ = exchange.changed() => Woke::Changed,
                    // feed_view: a named feed changed (checked by position)
                    _ = async {
                        match &watch {
                            Some(w) => w.notify.notified().await,
                            None => std::future::pending().await,
                        }
                    } => Woke::Changed,
                    _ = tokio::time::sleep_until(deadline.into()) => Woke::Changed,
                    _ = hub.shutdown.cancelled() => {
                        stop = true;
                        Woke::Changed
                    }
                };
                // a presence wake needs no database check unless it answers;
                // then the batch is read again, for the roster entries the
                // presence tick marked (their last_seen as it stands, v2.0.3)
                if slot.is_retired() || woke == Woke::Changed || online_news() {
                    break;
                }
                if let (true, Some(seen)) = (typing_news(), typing) {
                    if let Some(g) = &guard {
                        g.check_now(hub).map_err(crate::tokens::TokenRefusal::into_api_error)?;
                    }
                    return typing_answer(hub, &slug, &viewer_fp, cur, batch.key_version, seen, threads_after, reactions_after, feeds_after.as_ref());
                }
            }
        }
    }
    .await;
    parked.finish();
    let mut out = answer?;
    #[cfg(feature = "receiver-read")]
    updates.finish(hub, &mut out).await?;
    if cfg!(feature = "route-test") {
        exchange.finish(&mut out).await;
    }
    if cfg!(any(feature = "route-test", feature = "receiver-read")) {
        if let Some(g) = &guard {
            g.check_now(hub).map_err(crate::tokens::TokenRefusal::into_api_error)?;
        }
    }
    ok(out)
}

/// The device says it is in use (`POST /api/devices/active`) and that has
/// not lapsed.
async fn device_in_use(c: &impl GenericClient, slug: &str, device: &str) -> ApiResult<bool> {
    let row = db::query_opt(c, "SELECT active_until FROM devices WHERE slug = $1 AND device_id = $2", &[&slug, &device]).await?;
    let until: Option<chrono::DateTime<chrono::Utc>> = row.and_then(|r| r.get(0));
    Ok(until.is_some_and(|u| u > clock::now()))
}

/// Every second: when the set of addresses online changed (a window or a
/// grace ran out, an address came or went), wake the parked syncs; a device
/// in use answers with the new `online` (v2.0.2). An address that left the
/// set has its roster entry marked changed first (v2.0.3), so that answer
/// and every device's next one carry its `last_seen` as it stands: its last
/// call, not its last roster change. It also drops the typing heartbeats
/// past keeping (typing, 2026-10-13); that wakes nobody. v2.3.0: a change in
/// the set busy or Do not disturb wakes them the same way (an org says it, a
/// person's hour runs out, a device comes into use). v2.6.0: and the set
/// active now (`active_now`); an address that left it has its `active_at` set to now when it
/// was a person (a device lease ran out, or they went Invisible) or it went
/// offline (an org mid-turn), and its roster entry marked changed, so
/// devices learn when it was last active. An org whose turn ended said its
/// own `active_at` (`presence`).
pub async fn presence_loop(hub: Arc<Hub>) {
    let mut last = hub.presence.now_sets_with_sources();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = hub.presence.check_presence() => {}
            _ = hub.shutdown.cancelled() => return,
        }
        hub.typing.sweep(Instant::now());
        let now = hub.presence.now_sets_with_sources();
        // an address seen offline while it declared itself active, even
        // between two looks (`now_sets` notes it whoever called it); going
        // Invisible is stamped synchronously inside `POST /api/status`
        let mut dropped = hub.presence.take_gone_active();
        // one already back online has said, or will say, its own time
        dropped.retain(|s| now.sets.online.binary_search(s).is_err());
        // per-thread active drops: offline while visible and declaring thread
        // active, or device thread lease ended while visible
        let mut dropped_threads = hub.presence.take_gone_thread_active();
        dropped_threads.retain(|(rep, _)| now.sets.online.binary_search(rep).is_err());
        let mut ended_threads: Vec<(String, crate::presence::LiveThread)> = last
            .dev_thread_active
            .iter()
            .filter(|e| now.dev_thread_active.binary_search(e).is_err())
            .cloned()
            .collect();
        ended_threads.extend(dropped_threads);
        ended_threads.sort_unstable();
        ended_threads.dedup();

        // One-shot snapshots captured when a visible active address switched to
        // Invisible (`POST /api/status`): stamped once on this next tick so
        // `active_at` matches normal offline timing (no exact millisecond tie
        // with `status_since`) and stays frozen across later disconnects.
        let mut inv_ended = hub.presence.take_invisible_active();
        inv_ended.sort_unstable();
        inv_ended.dedup();
        let mut inv_threads = hub.presence.take_invisible_threads();
        inv_threads.sort_unstable();
        inv_threads.dedup();

        if now != last || !dropped.is_empty() || !ended_threads.is_empty() || !inv_ended.is_empty() || !inv_threads.is_empty() {
            let gone: Vec<String> = last.sets.online.iter().filter(|s| now.sets.online.binary_search(s).is_err()).cloned().collect();
            let idle_all: Vec<String> = last.sets.active.iter().filter(|s| now.sets.active.binary_search(s).is_err()).cloned().collect();
            // behavioral: only addresses whose active came from a device lease
            // (`last.device_active`) or that went offline while visible and
            // declared-active (`dropped`) get `active_at = now`. An explicit
            // `POST /api/presence {active: false, active_at}` keeps the time
            // it declared.
            let mut ended: Vec<String> = last.device_active.iter().filter(|s| now.device_active.binary_search(s).is_err()).cloned().collect();
            ended.extend(dropped.iter().cloned());
            ended.sort_unstable();
            ended.dedup();
            if !ended.is_empty() {
                if let Err(e) = active_ended(&hub, &ended).await {
                    tracing::warn!(error = %format!("{e:#}"), "could not keep when addresses were last active");
                }
            }
            if !inv_ended.is_empty() {
                if let Err(e) = active_ended_invisible(&hub, &inv_ended).await {
                    tracing::warn!(error = %format!("{e:#}"), "could not keep when newly-invisible addresses were last active");
                }
            }
            if !ended_threads.is_empty() {
                if let Err(e) = thread_active_ended(&hub, &ended_threads, false).await {
                    tracing::warn!(error = %format!("{e:#}"), "could not keep when threads were last active");
                }
            }
            if !inv_threads.is_empty() {
                if let Err(e) = thread_active_ended(&hub, &inv_threads, true).await {
                    tracing::warn!(error = %format!("{e:#}"), "could not keep when newly-invisible threads were last active");
                }
            }
            let mut touch = gone;
            touch.extend(idle_all);
            touch.extend(dropped);
            touch.extend(inv_ended);
            touch.sort_unstable();
            touch.dedup();
            if !touch.is_empty() {
                if let Err(e) = touch_roster(&hub, &touch).await {
                    tracing::warn!(error = %format!("{e:#}"), "could not mark the roster entries of addresses that went offline or idle");
                }
            }
            last = now;
            hub.presence.online_changed();
        }
    }
}

/// Stamp monotonic `active_at = now` on threads whose active lease or declared
/// turn ended via timeout, going offline while visible (`allow_invisible=false`),
/// or one-shot visible-to-Invisible transition (`allow_invisible=true`).
async fn thread_active_ended(
    hub: &Hub,
    ended: &[(String, crate::presence::LiveThread)],
    allow_invisible: bool,
) -> anyhow::Result<()> {
    let mut by_actor: BTreeMap<&str, Vec<(crate::presence::LiveThread, chrono::DateTime<chrono::Utc>)>> = BTreeMap::new();
    let now = clock::now();
    for (actor, lt) in ended {
        by_actor.entry(actor.as_str()).or_default().push((lt.clone(), now));
    }
    let mut c = hub.db.get().await?;
    let mut logged: Vec<String> = Vec::new();
    for (actor, items) in by_actor {
        logged.extend(crate::threads::touch_active_by_id(&mut c, actor, &items, allow_invisible).await?);
    }
    if !logged.is_empty() {
        logged.sort_unstable();
        logged.dedup();
        hub.presence.wake(logged.iter().map(String::as_str));
    }
    Ok(())
}

/// These addresses stopped being active now (v2.6.0; behavior-based for all
/// kinds since v2.8.0 `client_kinds`): device lease ran out or went offline
/// while visible and declaring `active: true`. Refuses to move `active_at`
/// while `status = 'invisible'`.
async fn active_ended(hub: &Hub, ended: &[String]) -> anyhow::Result<()> {
    let c = hub.db.get().await?;
    db::execute(
        &c,
        "UPDATE identities SET active_at = $2
          WHERE slug = ANY($1) AND status <> 'invisible' AND (active_at IS NULL OR active_at < $2)",
        &[&ended, &clock::now()],
    )
    .await?;
    Ok(())
}

/// One-shot `active_at` stamp on the tick after a visible active address
/// switched to Invisible: avoids an exact-millisecond tie with `status_since`
/// (which would distinguish Invisible from going offline) and runs once only.
async fn active_ended_invisible(hub: &Hub, ended: &[String]) -> anyhow::Result<()> {
    let c = hub.db.get().await?;
    db::execute(
        &c,
        "UPDATE identities
            SET active_at = GREATEST($2, COALESCE(status_since + interval '1 millisecond', $2))
          WHERE slug = ANY($1)
            AND status = 'invisible'
            AND (active_at IS NULL OR active_at < GREATEST($2, COALESCE(status_since + interval '1 millisecond', $2)))",
        &[&ended, &clock::now()],
    )
    .await?;
    Ok(())
}

/// Move these addresses' roster entries to the head of the roster's change
/// log (no wake-up of their own), so syncs send them again as they stand.
async fn touch_roster(hub: &Hub, slugs: &[String]) -> anyhow::Result<()> {
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    roster_lock(&tx).await?;
    db::execute(&tx, "UPDATE identities SET roster_seq = nextval('roster_seq') WHERE slug = ANY($1)", &[&slugs]).await?;
    tx.commit().await?;
    Ok(())
}

/// `GET /api/devices[?slug=]`: the devices the address syncs from.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn devices(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let asked = req.query("slug").map(|s| Value::String(s.to_string()));
    let slugs = authed(hub, req).await?;
    if slugs.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let slug = one_address(&slugs, asked.as_ref())?;
    let c = hub.db.get().await?;
    mark_seen(hub, &c, std::slice::from_ref(&slug)).await?;
    let rows = db::query(
        &c,
        "SELECT device_id, name, created_at, last_seen, public_key, revoked_at, active_until FROM devices WHERE slug = $1
          ORDER BY created_at, device_id LIMIT $2",
        &[&slug, &DEVICES_MAX],
    )
    .await?;
    let now = clock::now();
    let window = chrono::Duration::from_std(PRESENCE_WINDOW).unwrap_or_default();
    let devices: Vec<Value> = rows
        .iter()
        .map(|r| {
            let seen: chrono::DateTime<chrono::Utc> = r.get(3);
            let revoked: Option<chrono::DateTime<chrono::Utc>> = r.get(5);
            // the time it lapses while it is in use, null otherwise
            let active_until = r.get::<_, Option<chrono::DateTime<chrono::Utc>>>(6).filter(|u| *u > now && revoked.is_none());
            json!({
                "device_id": r.get::<_, String>(0),
                "name": r.get::<_, String>(1),
                "created_at": clock::iso(r.get(2)),
                "last_seen": clock::iso(seen),
                "online": now - seen < window && revoked.is_none(),
                "active": active_until.is_some(),
                "active_until": active_until.map(clock::iso),
                "public_key": r.get::<_, Option<String>>(4),
                "signed_out_at": revoked.map(clock::iso),
            })
        })
        .collect();
    ok(json!({ "slug": slug, "devices": devices }))
}

/// `POST /api/devices/active {device_id, active, thread?, slug?}`: this device
/// is the one in use (`true`, for `ACTIVE_FOR` from now, renewed by sending it
/// again) or no longer (`false`, at once). Optional `thread` (`{with, thread}`
/// or null, v2.8.0) reports the thread currently open in foreground for
/// per-thread "active now" / "last seen". The same credentials, device rules
/// and refusals as sync, and the device is seen as at a sync (made on first
/// sight).
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn active(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let body = req.json_object_strict().await?;
    let callers = authed_callers(hub, req).await?;
    if callers.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let slugs: Vec<String> = callers.iter().map(|c| c.slug.clone()).collect();
    let slug = one_address(&slugs, body.get("slug"))?;
    let device = device_id(body.get("device_id"))?;
    let signer = callers.iter().find(|c| c.slug == slug && c.device.is_some()).and_then(|c| c.device.clone());
    if signer.as_ref().is_some_and(|s| s != &device) && !callers.iter().any(|c| c.slug == slug && c.device.is_none()) {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, "device_id must be the signing device's own");
    }
    let on = match body.get("active") {
        Some(Value::Bool(b)) => *b,
        None | Some(Value::Null) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "active is required: true or false"),
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "active must be true or false"),
    };
    let thread = match body.get("thread") {
        None | Some(Value::Null) => None,
        Some(Value::Object(o)) => {
            let w = match o.get("with") {
                Some(Value::String(s)) if valid_slug(s) => s.clone(),
                _ => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "thread.with must be an address on this hub"),
            };
            let t = match o.get("thread") {
                Some(Value::String(s)) if crate::threads::valid_name(s) => s.clone(),
                _ => return refuse(StatusCode::UNPROCESSABLE_ENTITY, crate::threads::NAME_RULE),
            };
            let thread_ref = match o.get("thread_ref") {
                None | Some(Value::Null) => None,
                Some(Value::String(r)) => Some(r.clone()),
                Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "thread_ref must be the thread's id (a string)"),
            };
            Some((w, t, thread_ref))
        }
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "thread must be an object with with and thread"),
    };
    let Some(actor_fp) = callers.iter().find(|c| c.slug == slug).map(|c| c.fingerprint.clone()) else {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    };
    let mut c = hub.db.get().await?;
    if !super::mail::owner_matches(&c, &slug, &actor_fp).await? {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    if signed_out(&c, &slug, &device).await? {
        return refuse(StatusCode::UNAUTHORIZED, "this device was signed out");
    }
    seen_device(&c, &slug, &device, None).await?;
    mark_seen(hub, &c, std::slice::from_ref(&slug)).await?;
    // v2.6.0: a `false` from a device that was not in use is no visit
    let was_in_use = device_in_use(&c, &slug, &device).await?;
    let now = clock::now();
    let until = on.then(|| now + chrono::Duration::from_std(ACTIVE_FOR).unwrap_or_default());
    // v2.3.0: a device put down keeps when it stopped (in the past, so not
    // in use for anyone who asks): when its user was last in front, which
    // a restart reads back (`seed_presence`)
    db::execute(&c, "UPDATE devices SET active_until = $3 WHERE slug = $1 AND device_id = $2", &[&slug, &device, &until.unwrap_or(now)]).await?;
    hub.presence.in_use_until(&slug, &device, if on { ACTIVE_FOR.as_millis() as i64 } else { 0 });
    // v2.6.0 / v2.8.0: in use now, or stopped now: last active for any kind
    // (held while Invisible)
    if on || was_in_use {
        db::execute(&c, "UPDATE identities SET active_at = $2 WHERE slug = $1 AND status <> 'invisible' AND (active_at IS NULL OR active_at < $2)", &[&slug, &now]).await?;
    }
    // v2.8.0: per-thread active lease & monotonic `active_at`, bound to exact
    // thread ID (and optional `thread_ref` generation) and authenticated owner
    // so address turnover or recreated thread names drop delayed reports.
    // When a supplied `thread_ref` does not match the current live thread ID,
    // leave the device's existing thread lease and timestamps completely
    // untouched (no lease clear, no arrival-time stamp).
    let mut stale_thread_ref = false;
    let resolved_thread = match &thread {
        Some((w, t, thread_ref)) if w != &slug => {
            let row = crate::threads::find(&c, &slug, w, t, false)
                .await?
                .filter(|row| row.fp_of(&slug) == actor_fp);
            if let Some(r) = thread_ref.as_deref() {
                match row {
                    Some(row) if crate::threads::id_of(row.n) == r => on.then(|| crate::presence::LiveThread {
                        n: row.n,
                        with: w.clone(),
                        thread: t.clone(),
                        reporter_fp: actor_fp.clone(),
                        peer_fp: row.peer_fp(&slug).to_string(),
                    }),
                    _ => {
                        stale_thread_ref = true;
                        None
                    }
                }
            } else if on {
                row.map(|row| crate::presence::LiveThread {
                    n: row.n,
                    with: w.clone(),
                    thread: t.clone(),
                    reporter_fp: actor_fp.clone(),
                    peer_fp: row.peer_fp(&slug).to_string(),
                })
            } else {
                None
            }
        }
        _ => None,
    };
    if !stale_thread_ref {
        let (prev_thread, thread_changed) = hub.presence.set_device_thread(
            &slug,
            &device,
            resolved_thread.clone(),
            if on && resolved_thread.is_some() { ACTIVE_FOR.as_millis() as i64 } else { 0 },
        );
        let mut touch_threads: Vec<(crate::presence::LiveThread, chrono::DateTime<chrono::Utc>)> = Vec::new();
        if on {
            if let Some(lt) = &resolved_thread {
                touch_threads.push((lt.clone(), now));
            }
            if let Some(prev) = &prev_thread {
                if Some(prev) != resolved_thread.as_ref() {
                    touch_threads.push((prev.clone(), now));
                }
            }
        } else if let Some(prev) = &prev_thread {
            touch_threads.push((prev.clone(), now));
        }
        if !touch_threads.is_empty() {
            let logged = crate::threads::touch_active_by_id(&mut c, &slug, &touch_threads, false).await?;
            if !logged.is_empty() {
                hub.presence.wake(logged.iter().map(String::as_str));
            }
        }
        if thread_changed {
            hub.presence.online_changed();
        }
    }
    // its parked sync, if any, reads again whether it is in use: in use, it
    // answers for a change in the set online it was not woken for (v2.0.2);
    // no longer in use, it stops being woken for them (v2.0.3)
    hub.presence.wake_sync([slug.as_str()]);
    ok(json!({ "slug": slug, "device_id": device, "active": on, "active_until": until.map(clock::iso) }))
}

/// The most thread entries one `POST /api/presence {thread_active}` report may carry.
const THREAD_ACTIVE_MAX: usize = 2000;

/// Parse `thread_active` from `POST /api/presence`:
/// - omitted -> `Ok(None)` (keep previous declared thread active set)
/// - `null` -> `Ok(Some(None))` (clear declared thread active set)
/// - `{<with>: {<thread>: {active: bool, active_at?: RFC3339|null, thread_ref?: string|null}}}` -> `Ok(Some(Some((active_set, times, all_refs, total))))`
fn parse_thread_active(
    v: Option<&Value>,
    skew: chrono::Duration,
) -> ApiResult<
    Option<
        Option<(
            HashSet<(String, String, Option<String>)>,
            Vec<(String, String, Option<String>, chrono::DateTime<chrono::Utc>)>,
            Vec<(String, String, String)>,
            usize,
        )>,
    >,
> {
    let Some(v) = v else { return Ok(None) };
    if v.is_null() {
        return Ok(Some(None));
    }
    let Some(by_peer) = v.as_object() else {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, "thread_active must be an object or null");
    };
    let mut active_set = HashSet::new();
    let mut times = Vec::new();
    let mut all_refs = Vec::new();
    let mut total = 0usize;
    let now = clock::now();
    for (with, per_thread) in by_peer {
        if !valid_slug(with) {
            return refuse(StatusCode::UNPROCESSABLE_ENTITY, "thread_active keys must be addresses on this hub");
        }
        let Some(map) = per_thread.as_object() else {
            return refuse(StatusCode::UNPROCESSABLE_ENTITY, "thread_active peer entries must be objects");
        };
        for (thread, entry) in map {
            total += 1;
            if total > THREAD_ACTIVE_MAX {
                return refuse(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    format!("thread_active holds at most {THREAD_ACTIVE_MAX} threads"),
                );
            }
            if !crate::threads::valid_name(thread) {
                return refuse(StatusCode::UNPROCESSABLE_ENTITY, crate::threads::NAME_RULE);
            }
            let Some(obj) = entry.as_object() else {
                return refuse(StatusCode::UNPROCESSABLE_ENTITY, "thread_active entry must be an object");
            };
            let on = match obj.get("active") {
                Some(Value::Bool(b)) => *b,
                _ => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "thread_active entry requires active: true or false"),
            };
            let thread_ref = match obj.get("thread_ref") {
                None | Some(Value::Null) => None,
                Some(Value::String(r)) => Some(r.clone()),
                Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "thread_ref must be the thread's id (a string)"),
            };
            if let Some(r) = &thread_ref {
                all_refs.push((with.clone(), thread.clone(), r.clone()));
            }
            if on {
                active_set.insert((with.clone(), thread.clone(), thread_ref.clone()));
            }
            match obj.get("active_at") {
                None | Some(Value::Null) => {}
                Some(Value::String(s)) => match clock::parse(s) {
                    Some(t) => times.push((with.clone(), thread.clone(), thread_ref, (t + skew).min(now))),
                    None => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "thread_active active_at must be a time (RFC 3339) or null"),
                },
                Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "thread_active active_at must be a time (RFC 3339) or null"),
            }
        }
    }
    Ok(Some(Some((active_set, times, all_refs, total))))
}

/// `POST /api/presence {busy, dnd?, active?, active_at?, thread_active?, now?, slug?}` (v2.3.0 / v2.6.0 / v2.8.0):
/// Symmetric across all client kinds. Legacy `thread_status` is silently ignored.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn presence(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let body = req.json_object_strict().await?;
    let callers = authed_callers(hub, req).await?;
    if callers.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let slugs: Vec<String> = callers.iter().map(|c| c.slug.clone()).collect();
    let slug = one_address(&slugs, body.get("slug"))?;
    let Some(actor_fp) = callers.iter().find(|c| c.slug == slug).map(|c| c.fingerprint.clone()) else {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    };
    let busy = match body.get("busy") {
        Some(Value::Bool(b)) => *b,
        None | Some(Value::Null) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "busy is required: true or false"),
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "busy must be true or false"),
    };
    let dnd = match body.get("dnd") {
        Some(Value::Bool(b)) => *b,
        None | Some(Value::Null) => false,
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "dnd must be true or false"),
    };
    // v2.6.0: whether it is active now (false when left out), and when it
    // was last active (left out or null: as stored)
    let active = match body.get("active") {
        Some(Value::Bool(b)) => *b,
        None | Some(Value::Null) => false,
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "active must be true or false"),
    };
    // the sender's clock now, beside its `active_at`: the hub moves the time
    // by the difference to its own clock (an engine on another machine).
    // Within `SKEW_IGNORED` the difference is the request's own latency, not
    // a clock apart: the time is stored as sent, so saying it again changes
    // nothing (no row bump, no wake)
    let skew = match body.get("now") {
        None | Some(Value::Null) => chrono::Duration::zero(),
        Some(Value::String(t)) => match clock::parse(t) {
            Some(t) => {
                let d = clock::now() - t;
                if d.abs() > SKEW_IGNORED { d } else { chrono::Duration::zero() }
            }
            None => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "now must be a time (RFC 3339)"),
        },
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "now must be a time (RFC 3339)"),
    };
    let active_at = match body.get("active_at") {
        None => None,
        Some(Value::Null) => Some(None),
        // on the hub's clock, and never later than its now
        Some(Value::String(t)) => match clock::parse(t) {
            Some(t) => Some(Some((t + skew).min(clock::now()))),
            None => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "active_at must be a time (RFC 3339) or null"),
        },
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "active_at must be a time (RFC 3339) or null"),
    };
    // v2.8.0: per-thread `active` + `active_at` (last seen only); legacy
    // `thread_status` is silently ignored so older clients do not error.
    let thread_active = parse_thread_active(body.get("thread_active"), skew)?;
    let mut c = hub.db.get().await?;
    // An address whose registration went or changed owner between the
    // credential check and here is nobody's: it says nothing, and is not
    // marked seen (that would make a presence slot for an address no one
    // holds; review 2026-12-04).
    if !super::mail::owner_matches(&c, &slug, &actor_fp).await? {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    mark_seen(hub, &c, std::slice::from_ref(&slug)).await?;
    if let Some(at) = active_at {
        // a later time sends its roster row again, and wakes the syncs for
        // it. `active_at` never goes back (@coordinator-opus 2026-11-24
        // 13:47Z) and stays held while Invisible.
        let tx = c.transaction().await?;
        roster_lock(&tx).await?;
        let moved = db::execute(
            &tx,
            "UPDATE identities SET active_at = $2, roster_seq = nextval('roster_seq')
              WHERE slug = $1 AND status <> 'invisible' AND $2::timestamptz IS NOT NULL AND (active_at IS NULL OR active_at < $2)",
            &[&slug, &at],
        )
        .await?;
        tx.commit().await?;
        // devices in use hear it at once; the rest with their next answer
        if moved > 0 {
            hub.presence.soft_roster_changed();
        }
    }
    hub.presence.declare_busy(&slug, busy);
    hub.presence.declare_dnd(&slug, dnd);
    hub.presence.declare_active(&slug, active);
    let mut out = json!({ "slug": slug, "busy": busy, "dnd": dnd });
    // the v2.6.0 fields are answered only to a caller that sent them (symmetric for all kinds since v2.8.0)
    if body.contains_key("active") {
        out["active"] = json!(active);
    }
    if let Some(at) = active_at {
        out["active_at"] = json!(at.map(clock::iso));
    }
    match thread_active {
        None => {}
        Some(None) => {
            if hub.presence.declare_thread_active(&slug, HashSet::new()) {
                hub.presence.online_changed();
            }
            out["thread_active"] = Value::Null;
        }
        Some(Some((active_set, times, all_refs, total))) => {
            if !times.is_empty() {
                let logged = crate::threads::touch_active_many(&mut c, &slug, &actor_fp, &times, false).await?;
                if !logged.is_empty() {
                    hub.presence.wake(logged.iter().map(String::as_str));
                }
            }
            let resolved = crate::threads::resolve_live(&c, &slug, &actor_fp, &active_set).await?;
            let stale_pairs = crate::threads::stale_thread_refs(&c, &slug, &actor_fp, &all_refs).await?;
            let active_count = resolved.len();
            if hub.presence.declare_thread_active_preserving_stale(&slug, resolved, &stale_pairs) {
                hub.presence.online_changed();
            }
            out["thread_active"] = json!({ "active": active_count, "threads": total });
        }
    }
    ok(out)
}

/// `POST /api/offline` (feature `offline`): graceful shutdown presence signal,
/// symmetric across all client kinds. Accepts one or many `<slug>:<secret>`
/// pairs in `X-Org-Auth` (with optional `{"slug": "..."}` or `{"slugs": [...]}`
/// body filter; empty body or `{}` applies to every authenticated address).
/// Clears the presence window and hang-up grace so contacts learn the address
/// is offline immediately once no parked poll/sync remains, while stamping
/// `identities.last_seen` for non-Invisible addresses.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn offline(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let raw = super::read_limited(std::mem::take(&mut req.body), 64 * 1024).await?;
    let body: serde_json::Map<String, Value> = if raw.iter().all(|b| b.is_ascii_whitespace()) {
        serde_json::Map::new()
    } else {
        match serde_json::from_slice::<Value>(&raw) {
            Ok(Value::Object(o)) => o,
            _ => return refuse(StatusCode::BAD_REQUEST, "the request body must be a JSON object"),
        }
    };
    let callers = authed_callers(hub, req).await?;
    if callers.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let mut owner_fps: std::collections::HashMap<String, String> = std::collections::HashMap::with_capacity(callers.len());
    let mut authed_slugs: Vec<String> = Vec::with_capacity(callers.len());
    for caller in callers {
        if owner_fps.insert(caller.slug.clone(), caller.fingerprint).is_none() {
            authed_slugs.push(caller.slug);
        }
    }
    let has_slug = body.get("slug").is_some_and(|v| !v.is_null());
    let has_slugs = body.get("slugs").is_some_and(|v| !v.is_null());
    if has_slug && has_slugs {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, "pass either slug or slugs, not both");
    }
    let mut target: Vec<String> = if has_slug {
        match body.get("slug") {
            Some(Value::String(s)) => {
                if !owner_fps.contains_key(s) {
                    return refuse(StatusCode::UNAUTHORIZED, "no valid credentials for that address");
                }
                vec![s.clone()]
            }
            _ => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "slug must be a string"),
        }
    } else if has_slugs {
        match body.get("slugs") {
            Some(Value::Array(arr)) => {
                let mut out = Vec::with_capacity(arr.len());
                for v in arr {
                    let Some(s) = v.as_str() else {
                        return refuse(StatusCode::UNPROCESSABLE_ENTITY, "slugs must be an array of strings");
                    };
                    if !owner_fps.contains_key(s) {
                        return refuse(StatusCode::UNAUTHORIZED, "no valid credentials for that address");
                    }
                    out.push(s.to_string());
                }
                out
            }
            _ => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "slugs must be an array of strings"),
        }
    } else {
        authed_slugs
    };
    target.sort();
    target.dedup();
    if target.is_empty() {
        return ok(json!({ "offline": [] }));
    }
    let c = hub.db.get().await?;
    let live = super::mail::still_owned(&c, &target, &owner_fps).await?;
    target.retain(|s| live.contains(s.as_str()));
    if target.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let now = clock::now();
    db::execute(
        &c,
        "UPDATE identities SET last_seen = $1 WHERE slug = ANY($2) AND status <> 'invisible'",
        &[&now, &target],
    )
    .await?;
    hub.presence.mark_offline(&target);
    if cfg!(feature = "route-test") {
        hub.routes.offline(&target);
    }
    ok(json!({ "offline": target }))
}

/// How far apart an org's clock (`POST /api/presence {now}`) and the hub's
/// may be before the hub corrects its `active_at` (v2.6.0; @coordinator-opus
/// 2026-11-24 13:16Z): less is the request's latency.
pub const SKEW_IGNORED: chrono::Duration = chrono::Duration::seconds(2);

/// `POST /api/status {status, slug?}` (v2.3.0; all client kinds since v2.8.0
/// `client_kinds`): any registered address chooses how it shows: `auto` (the
/// hub's rules: online, and busy an hour after its last device in use if it
/// reports device activity), `online` (whatever those say), `busy` or `dnd`
/// (Do not disturb, a part of busy), or `invisible` (schema 12: offline to
/// everyone else, its roster rows' `last_seen` held in `identities.status_since`
/// and its contact/thread `active_at` stamped once at the visible-to-invisible
/// transition and frozen while Invisible). Kept in `identities.status` until
/// changed again, across restarts and offline periods; shows only while online
/// (offline wins, user 2026-10-31 09:03Z, "Offline for both"). Every sync
/// answer of the address says it (`status`), and its parked syncs are woken for
/// it (in the cursor's print). The credentials and `slug` of a poll; no device.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn status(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let body = req.json_object_strict().await?;
    let slugs = authed(hub, req).await?;
    if slugs.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let slug = one_address(&slugs, body.get("slug"))?;
    let status = match body.get("status") {
        Some(Value::String(s)) => Status::parse(s),
        None | Some(Value::Null) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "status is required: auto, online, busy, dnd or invisible"),
        Some(_) => None,
    };
    let Some(status) = status else {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, "status must be auto, online, busy, dnd or invisible");
    };
    let mut c = hub.db.get().await?;
    let now = clock::now();
    // Invisible holds `last_seen` (`status_since`) at this moment, and any
    // shown contact/thread activity is snapshotted once so `presence_loop`'s
    // next tick stamps `active_at` (matching normal offline timing without an
    // exact-millisecond tie to `status_since`) and leaves it frozen while
    // Invisible even across later disconnects.
    let tx = c.transaction().await?;
    let Some(row) = db::query_opt(&tx, "SELECT status FROM identities WHERE slug = $1 FOR UPDATE", &[&slug]).await? else {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    };
    let prev_status: String = row.get(0);
    let going_invisible = prev_status != "invisible" && status == Status::Invisible;
    let (was_shown_active, shown_threads) = if going_invisible {
        hub.presence.shown_active_snapshot(&slug)
    } else {
        (false, Vec::new())
    };
    db::execute(
        &tx,
        "UPDATE identities SET status = $2,
                status_since = CASE WHEN $2 <> 'invisible' THEN NULL WHEN status = 'invisible' THEN status_since ELSE $3 END
          WHERE slug = $1",
        &[&slug, &status.as_str(), &now],
    )
    .await?;
    tx.commit().await?;
    mark_seen(hub, &c, std::slice::from_ref(&slug)).await?;
    hub.presence.set_status(&slug, status);
    hub.routes.signal();
    if going_invisible {
        hub.presence.note_invisible_transition(&slug, was_shown_active, shown_threads);
    }
    // their parked syncs read it again: one in use answers with it at once
    // (it is in the cursor's print); a change in the sets everyone sees
    // wakes theirs with the presence loop's next look, as any other does
    hub.presence.wake_sync([slug.as_str()]);
    ok(json!({ "slug": slug, "status": status.as_str() }))
}

/// At start (v2.3.0; all kinds since v2.8.0 `client_kinds`): each registered
/// address's chosen status (kept until it chooses again) and until when each
/// of its devices was last in use (`devices.active_until`, which keeps when a
/// device stopped), so chosen status and device-idle busy hold across a
/// restart.
pub async fn seed_presence(hub: &Hub) -> anyhow::Result<()> {
    let c = hub.db.get().await?;
    for r in db::query(&c, "SELECT slug, status FROM identities", &[]).await? {
        let slug: String = r.get(0);
        if let Some(status) = Status::parse(r.get::<_, &str>(1)) {
            hub.presence.set_status(&slug, status);
        }
    }
    let now = clock::now();
    for r in db::query(&c, "SELECT slug, device_id, active_until FROM devices WHERE active_until IS NOT NULL", &[]).await? {
        let until: chrono::DateTime<chrono::Utc> = r.get(2);
        hub.presence.in_use_until(&r.get::<_, String>(0), &r.get::<_, String>(1), (until - now).num_milliseconds());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursors() {
        assert_eq!(Cursor::parse(None).ok(), Some(Cursor::default()));
        assert_eq!(Cursor::parse(Some(&json!(""))).ok(), Some(Cursor::default()));
        let c = Cursor { mail: 12, roster: 3, online: Some(0xabc), base: None };
        assert_eq!(c.render(0xabc), "12-3-0000000000000abc");
        assert_eq!(Cursor::parse(Some(&json!("12-3-0000000000000abc"))).ok(), Some(c));
        // a device that started from now carries its start
        let lazy = Cursor { base: Some(7), ..c };
        assert_eq!(lazy.render(0xabc), "12-3-0000000000000abc-7");
        assert_eq!(Cursor::parse(Some(&json!("12-3-0000000000000abc-7"))).ok(), Some(lazy));
        assert_eq!(Cursor::now(9), Cursor { mail: 9, roster: 0, online: None, base: Some(9) });
        for bad in [
            json!("12-3"),
            json!("x-3-0000000000000abc"),
            json!("-1-3-0000000000000abc"),
            json!("1-3-abc"),
            json!("+1-3-0000000000000abc"),
            json!(5),
            json!("12-3-0000000000000abc-13"),
            json!("12-3-0000000000000abc-x"),
            json!("12-3-0000000000000abc-"),
            json!("12-3-0000000000000abc-1-2"),
        ] {
            assert!(Cursor::parse(Some(&bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn starting_from_now() {
        assert_eq!(parse_start(None, Cursor::default()).ok(), Some(false));
        assert_eq!(parse_start(Some(&Value::Null), Cursor::default()).ok(), Some(false));
        assert_eq!(parse_start(Some(&json!("now")), Cursor::default()).ok(), Some(true));
        let held = Cursor { mail: 1, roster: 1, online: Some(0), base: None };
        assert!(parse_start(Some(&json!("now")), held).is_err(), "start with a cursor");
        for bad in [json!("then"), json!(""), json!(true), json!(0)] {
            assert!(parse_start(Some(&bad), Cursor::default()).is_err(), "{bad}");
        }
    }

    #[test]
    fn device_ids() {
        assert!(device_id(Some(&json!("pixel-8_a.b:c/d+e=f"))).is_ok());
        assert!(device_id(Some(&json!("d".repeat(64)))).is_ok());
        for bad in [json!(""), json!("d".repeat(65)), json!("has space"), json!("tab\t"), json!("é"), json!(5)] {
            assert!(device_id(Some(&bad)).is_err(), "{bad}");
        }
    }
}
