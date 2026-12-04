//! Threads (feature `threads`, v2.7.0, schema 19; docs/v2-additions.md,
//! "Threads"; Orgtree docket implement-threads-mail-hub-2-7-0-hubchat-1-6-0-o,
//! user 2026-12-03, approved committee plan v6): several conversations at
//! once between the same two addresses. A thread is a named side
//! conversation of one pair on one hub; mail in no thread is the main
//! conversation, exactly as all mail was before.
//!
//! This module holds what the routes share: the name's grammar, the row and
//! its wire shape, the per-address log of thread changes (ordered like
//! `mailbox_log`, under the same head row lock), the removals (a new owner
//! of an address, and closed empty threads the sweep takes), and a mirror in
//! memory of the OPEN threads of each address. The database is the truth for
//! every decision; the mirror serves only what must not touch the database:
//! the `thread_status` a viewer is told and its part of the sync print.
//!
//! A thread belongs to its two owners, each an address and the fingerprint
//! of its secret, as a block does (`crate::blocks`).

use std::sync::Arc;

use deadpool_postgres::GenericClient;
use http::StatusCode;
use serde_json::{json, Value};

use crate::api::{ApiError, ApiResult, Hub};
use crate::clock;
use crate::db;

/// The longest thread name.
pub const NAME_MAX: usize = 64;
/// What a refusal of a malformed name says (the grammar, in words).
pub const NAME_RULE: &str = "thread must be 1 to 64 characters: lowercase letters and digits in groups joined by single hyphens";
/// Threads kept per pair of addresses, open and closed together, unless the
/// operator raises it (`HUB_THREADS_PER_PAIR`).
pub const DEFAULT_PER_PAIR: i64 = 500;
/// New threads one address may make per rolling minute.
pub const NEW_PER_MINUTE: i64 = 30;
/// Thread changes one sync or poll answer carries at most.
pub const NEWS_BATCH: usize = 500;
pub const LIST_DEFAULT: i64 = 100;
pub const LIST_MAX: i64 = 500;
/// The longest operation id of a create.
pub const OP_MAX: usize = 64;
/// How long a closed thread with no mail is kept when the hub has no
/// retention period (`HUB_RETENTION_DAYS`).
pub const CLOSED_DAYS_WITHOUT_RETENTION: i64 = 30;
/// Threads one pass of the sweep removes per step.
const SWEEP_BATCH: i64 = 1000;

/// `^[a-z0-9]+(-[a-z0-9]+)*$`, 1 to 64 characters: lowercase letters and
/// digits in groups joined by single hyphens.
pub fn valid_name(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && b.len() <= NAME_MAX
        && b[0] != b'-'
        && b[b.len() - 1] != b'-'
        && b.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
        && !s.contains("--")
}

/// The pair in bytewise order: `(lo, hi)`.
pub fn pair<'a>(a: &'a str, b: &'a str) -> (&'a str, &'a str) {
    if a <= b {
        (a, b)
    } else {
        (b, a)
    }
}

/// The columns of a thread row, in the order `Row::read` takes them.
pub const COLS: &str = "t.n, t.lo, t.hi, t.lo_fp, t.hi_fp, t.thread, t.state, t.rev, t.created_by, t.created_at, t.state_by, t.state_at, t.op";
const N_COLS: usize = 13;

/// One thread, as stored.
#[derive(Clone, Debug)]
pub struct Row {
    pub n: i64,
    pub lo: String,
    pub hi: String,
    lo_fp: String,
    hi_fp: String,
    pub thread: String,
    pub open: bool,
    pub rev: i64,
    pub created_by: String,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub state_by: String,
    pub state_at: chrono::DateTime<chrono::Utc>,
    pub op: Option<String>,
}

impl Row {
    /// A row selected with `COLS` starting at column `at`.
    pub fn read(r: &tokio_postgres::Row, at: usize) -> Row {
        Row {
            n: r.get(at),
            lo: r.get(at + 1),
            hi: r.get(at + 2),
            lo_fp: r.get(at + 3),
            hi_fp: r.get(at + 4),
            thread: r.get(at + 5),
            open: r.get::<_, String>(at + 6) == "open",
            rev: r.get(at + 7),
            created_by: r.get(at + 8),
            created_at: r.get(at + 9),
            state_by: r.get(at + 10),
            state_at: r.get(at + 11),
            op: r.get(at + 12),
        }
    }

    /// The same, when the row may be missing (a LEFT JOIN): None then.
    pub fn read_opt(r: &tokio_postgres::Row, at: usize) -> Option<Row> {
        r.get::<_, Option<i64>>(at).map(|_| Row::read(r, at))
    }

    /// How many columns `read` takes.
    pub const fn width() -> usize {
        N_COLS
    }

    /// The other address, from `me`'s side.
    pub fn peer(&self, me: &str) -> &str {
        if self.lo == me {
            &self.hi
        } else {
            &self.lo
        }
    }

    /// The fingerprint of the owner that `me` is in this thread.
    fn fp_of(&self, me: &str) -> &str {
        if self.lo == me {
            &self.lo_fp
        } else {
            &self.hi_fp
        }
    }

    fn peer_fp(&self, me: &str) -> &str {
        if self.lo == me {
            &self.hi_fp
        } else {
            &self.lo_fp
        }
    }

    /// This hub's name for this thread, never another's: a thread made later
    /// under the same name has a different one. Opaque to clients.
    pub fn id(&self) -> String {
        id_of(self.n)
    }

    /// The thread object as `me` is shown it (docs/v2-additions.md, "The
    /// thread object"): the other address as `with`, its owner as the
    /// roster's opaque token, never a fingerprint.
    pub fn json(&self, me: &str) -> Value {
        let peer = self.peer(me);
        json!({
            "id": self.id(),
            "with": peer,
            "peer_owner": crate::api::pictures::owner_token(peer, self.peer_fp(me)),
            "thread": self.thread,
            "state": if self.open { "open" } else { "closed" },
            "rev": self.rev,
            "created_by": self.created_by,
            "created_at": clock::iso(self.created_at),
            "state_by": self.state_by,
            "state_at": clock::iso(self.state_at),
        })
    }

    /// What the two logs keep of it once it is removed.
    fn tombstone(&self, me: &str) -> Value {
        json!({ "id": self.id(), "with": self.peer(me), "thread": self.thread })
    }
}

pub fn id_of(n: i64) -> String {
    n.to_string()
}

/// The refusal every route answers for a thread that does not exist.
pub fn unknown<T>(name: &str, with: &str) -> ApiResult<T> {
    Err(ApiError::Body(
        StatusCode::UNPROCESSABLE_ENTITY,
        json!({
            "detail": format!("no thread named '{name}' with {with}: create it first (POST /api/threads)"),
            "unknown_thread": name,
        }),
    ))
}

/// The thread `name` between `me` and `with`, if `me` (as the owner it is
/// now) has one; locked until commit when `lock`.
pub async fn find(c: &impl GenericClient, me: &str, with: &str, name: &str, lock: bool) -> Result<Option<Row>, tokio_postgres::Error> {
    let (lo, hi) = pair(me, with);
    let row = db::query_opt(
        c,
        &format!(
            "SELECT {COLS} FROM threads t
              WHERE t.lo = $1 AND t.hi = $2 AND t.thread = $3
                AND EXISTS (SELECT 1 FROM identities i WHERE i.slug = $4
                             AND i.fingerprint = CASE WHEN t.lo = $4 THEN t.lo_fp ELSE t.hi_fp END){}",
            if lock { " FOR UPDATE OF t" } else { "" }
        ),
        &[&lo, &hi, &name, &me],
    )
    .await?;
    Ok(row.map(|r| Row::read(&r, 0)))
}

/// Append these threads to these addresses' logs of thread changes, moving
/// an entry that is already there to the end. Call it LAST in a transaction
/// (before `sync::log_changes` when both are written): it holds the
/// addresses' head rows, taken in address order, until commit.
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
                INSERT INTO mailbox_heads (slug, seq, thread_seq) VALUES ($1, 0, $3)
                ON CONFLICT (slug) DO UPDATE SET thread_seq = mailbox_heads.thread_seq + EXCLUDED.thread_seq
                RETURNING thread_seq)
             INSERT INTO thread_log (slug, seq, thread_n, owner_fp)
             SELECT $1, (SELECT thread_seq FROM head) - $3 + u.ord, u.n,
                    (SELECT CASE WHEN t.lo = $1 THEN t.lo_fp ELSE t.hi_fp END FROM threads t WHERE t.n = u.n)
               FROM unnest($2::bigint[]) WITH ORDINALITY AS u(n, ord)
             ON CONFLICT (slug, thread_n) DO UPDATE SET seq = EXCLUDED.seq, gone = NULL, owner_fp = EXCLUDED.owner_fp",
            &[slug, &ns, &(k as i64)],
        )
        .await?;
        rest = &rest[k..];
    }
    Ok(())
}

/// These threads are removed: their entries in these addresses' logs move
/// to the end as tombstones (`(address, thread n, {"id", "with",
/// "thread"}, the fingerprint of the owner that address was in the
/// thread)`), so each address's apps learn of it after the row is gone. An
/// entry belongs to that owner: a later owner of the address never reads it
/// (`owner_changed`, `news`).
/// Call it LAST, as `log_changes`.
async fn log_gone(tx: &impl GenericClient, mut entries: Vec<(String, i64, Value, String)>) -> Result<(), tokio_postgres::Error> {
    entries.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
    entries.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1);
    let mut rest = entries.as_slice();
    while let Some((slug, _, _, _)) = rest.first() {
        let k = rest.iter().take_while(|e| &e.0 == slug).count();
        let ns: Vec<i64> = rest[..k].iter().map(|e| e.1).collect();
        let gone: Vec<&Value> = rest[..k].iter().map(|e| &e.2).collect();
        let fps: Vec<&str> = rest[..k].iter().map(|e| e.3.as_str()).collect();
        db::execute(
            tx,
            "WITH head AS (
                INSERT INTO mailbox_heads (slug, seq, thread_seq) VALUES ($1, 0, $4)
                ON CONFLICT (slug) DO UPDATE SET thread_seq = mailbox_heads.thread_seq + EXCLUDED.thread_seq
                RETURNING thread_seq)
             INSERT INTO thread_log (slug, seq, thread_n, gone, owner_fp)
             SELECT $1, (SELECT thread_seq FROM head) - $4 + u.ord, u.n, u.g, u.fp
               FROM unnest($2::bigint[], $3::jsonb[], $5::text[]) WITH ORDINALITY AS u(n, g, fp, ord)
             ON CONFLICT (slug, thread_n) DO UPDATE SET seq = EXCLUDED.seq, gone = EXCLUDED.gone, owner_fp = EXCLUDED.owner_fp",
            &[slug, &ns, &gone, &(k as i64), &fps],
        )
        .await?;
        rest = &rest[k..];
    }
    Ok(())
}

/// What a removal did, for after its commit: the open threads to take out of
/// the mirror and the addresses whose parked calls are owed the news.
#[derive(Default, Debug)]
pub struct Removed {
    pub threads: Vec<Row>,
    pub wake: Vec<String>,
}

impl Removed {
    /// After the commit: the mirror and the wake-ups.
    pub fn done(&self, hub: &Hub) {
        for t in &self.threads {
            hub.threads.set(&t.lo, &t.hi, &t.thread, (t.n, REMOVED_REV), false);
        }
        hub.presence.wake(self.wake.iter().map(String::as_str));
    }
}

/// `slug` is registered by the owner `fp`: the threads a previous owner of
/// that address had are removed, inside the registering transaction, and
/// the other side of each is told (`gone`). Their mail stays, as
/// main-conversation mail. Every entry of the address's log of thread
/// changes that another owner's is goes too, removal records included and
/// whether or not a thread row is left to remove (review 2026-12-04, finding
/// 2: a removal record names a contact and a thread), so a new owner of a
/// recycled address never hears of one. The same owner coming back keeps
/// its entries, and so still hears of a removal that happened while it was
/// away.
pub async fn owner_changed(tx: &impl GenericClient, slug: &str, fp: &str) -> Result<Removed, tokio_postgres::Error> {
    db::execute(tx, "DELETE FROM thread_log WHERE slug = $1 AND owner_fp IS DISTINCT FROM $2", &[&slug, &fp]).await?;
    let rows = db::query(
        tx,
        &format!("SELECT {COLS} FROM threads t WHERE (t.lo = $1 AND t.lo_fp <> $2) OR (t.hi = $1 AND t.hi_fp <> $2) ORDER BY t.n FOR UPDATE OF t"),
        &[&slug, &fp],
    )
    .await?;
    if rows.is_empty() {
        return Ok(Removed::default());
    }
    let threads: Vec<Row> = rows.iter().map(|r| Row::read(r, 0)).collect();
    let ns: Vec<i64> = threads.iter().map(|t| t.n).collect();
    // their mail is main-conversation mail from now on; rows are taken in
    // message order, as every writer of message rows takes them
    db::execute(
        tx,
        "UPDATE messages SET thread_n = NULL WHERE n IN (SELECT n FROM messages WHERE thread_n = ANY($1) ORDER BY n FOR UPDATE)",
        &[&ns],
    )
    .await?;
    db::execute(tx, "DELETE FROM threads WHERE n = ANY($1)", &[&ns]).await?;
    let gone: Vec<(String, i64, Value, String)> = threads
        .iter()
        .filter(|t| t.peer(slug) != slug)
        .map(|t| (t.peer(slug).to_string(), t.n, t.tombstone(t.peer(slug)), t.fp_of(t.peer(slug)).to_string()))
        .collect();
    let mut wake: Vec<String> = gone.iter().map(|g| g.0.clone()).collect();
    wake.sort();
    wake.dedup();
    log_gone(tx, gone).await?;
    Ok(Removed { threads, wake })
}

/// The sweep's part (docs/v2-additions.md, "Removal"): a thread's record
/// goes only when it is closed, neither side holds any mail in it, and it
/// has stayed closed since before `cut`. Both sides are told. Returns how
/// many went.
pub async fn sweep(hub: &Hub, cut: chrono::DateTime<chrono::Utc>) -> anyhow::Result<u64> {
    let mut swept = 0u64;
    loop {
        let mut c = hub.db.get().await?;
        let tx = c.transaction().await?;
        // a thread a send or a state change holds right now is left for the
        // next pass, never waited for
        let rows = db::query(
            &tx,
            &format!(
                "SELECT {COLS} FROM threads t
                  WHERE t.state = 'closed' AND t.state_at < $1
                    AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.thread_n = t.n)
                  ORDER BY t.n LIMIT {SWEEP_BATCH} FOR UPDATE OF t SKIP LOCKED"
            ),
            &[&cut],
        )
        .await?;
        if rows.is_empty() {
            tx.commit().await?;
            break;
        }
        let threads: Vec<Row> = rows.iter().map(|r| Row::read(r, 0)).collect();
        let ns: Vec<i64> = threads.iter().map(|t| t.n).collect();
        db::execute(&tx, "DELETE FROM threads WHERE n = ANY($1)", &[&ns]).await?;
        let mut gone = Vec::with_capacity(threads.len() * 2);
        for t in &threads {
            gone.push((t.lo.clone(), t.n, t.tombstone(&t.lo), t.lo_fp.clone()));
            if t.hi != t.lo {
                gone.push((t.hi.clone(), t.n, t.tombstone(&t.hi), t.hi_fp.clone()));
            }
        }
        let mut wake: Vec<String> = gone.iter().map(|g| g.0.clone()).collect();
        wake.sort();
        wake.dedup();
        log_gone(&tx, gone).await?;
        tx.commit().await?;
        let batch = threads.len() as i64;
        swept += batch as u64;
        Removed { threads, wake }.done(hub);
        if batch < SWEEP_BATCH {
            break;
        }
    }
    Ok(swept)
}

/// A position in an address's log of thread changes (`<seq>`; opaque to
/// clients). An empty one is the beginning: every thread the address has.
pub fn parse_cursor(v: &Value) -> ApiResult<i64> {
    let bad = || crate::api::refuse(StatusCode::UNPROCESSABLE_ENTITY, "threads is not a thread cursor from this hub");
    match v {
        Value::String(s) if s.is_empty() => Ok(0),
        Value::String(s) if s.len() <= 18 && s.bytes().all(|b| b.is_ascii_digit()) => s.parse::<i64>().or_else(|_| bad()),
        _ => bad(),
    }
}

/// The thread news of one address after a cursor: what a sync or a poll
/// answer carries under `threads`.
#[derive(Debug)]
pub struct News {
    pub cursor: i64,
    pub changes: Vec<Value>,
    pub more: bool,
    pub reset: bool,
}

impl News {
    pub fn any(&self) -> bool {
        !self.changes.is_empty() || self.more || self.reset
    }

    pub fn json(&self) -> Value {
        let mut v = json!({ "cursor": self.cursor.to_string(), "changes": self.changes, "more": self.more });
        if self.reset {
            v["reset"] = json!(true);
        }
        v
    }
}

/// Every thread of `slug` that was created, closed, reopened or removed
/// after `after`, once each, as it is now (a bounded batch of it).
pub async fn news(c: &impl GenericClient, slug: &str, after: i64) -> Result<News, tokio_postgres::Error> {
    let head: i64 = db::query_one(c, "SELECT COALESCE((SELECT thread_seq FROM mailbox_heads WHERE slug = $1), 0)", &[&slug]).await?.get(0);
    // a cursor beyond what this hub has written comes from another history
    // (a restored database): start over
    let reset = after > head;
    let from = if reset { 0 } else { after };
    let rows = db::query(
        c,
        &format!(
            "SELECT l.seq, l.gone, {COLS} FROM thread_log l LEFT JOIN threads t ON t.n = l.thread_n
              WHERE l.slug = $1 AND l.seq > $2
                -- an entry is its owner's: never another owner's of the same address
                AND l.owner_fp = (SELECT i.fingerprint FROM identities i WHERE i.slug = $1)
              ORDER BY l.seq LIMIT {}",
            NEWS_BATCH + 1
        ),
        &[&slug, &from],
    )
    .await?;
    let more = rows.len() > NEWS_BATCH;
    let mut cursor = from;
    let mut changes = Vec::new();
    for r in rows.iter().take(NEWS_BATCH) {
        cursor = r.get(0);
        if let Some(mut gone) = r.get::<_, Option<Value>>(1) {
            gone["gone"] = json!(true);
            changes.push(gone);
        } else if let Some(t) = Row::read_opt(r, 2) {
            changes.push(t.json(slug));
        }
        // a row with neither is a thread removed between the two reads: its
        // tombstone comes with a later answer
    }
    Ok(News { cursor, changes, more, reset })
}

/// The OPEN threads of every address, in memory: `(the other address, the
/// name)` per address, sorted. Loaded at start and changed only by this
/// process's own writes, after they commit (one hub serves a database).
#[derive(Default)]
pub struct Open {
    by_address: papaya::HashMap<String, Arc<Vec<(String, String)>>>,
    /// What each thread NAME of a pair was last set from: the thread's
    /// number and its revision. Every change goes through this lock, one at a
    /// time (two changes to one address's list would otherwise lose one),
    /// and a change older than the one already applied is dropped: writes
    /// commit in one order and may get here in another (a close and the
    /// send that reopens it; review 2026-12-04, MH-1).
    applied: std::sync::Mutex<std::collections::HashMap<(String, String, String), (i64, i64)>>,
}

/// The revision a REMOVED thread is set with: after every state it had. A
/// thread made later under the same name has a higher number.
pub const REMOVED_REV: i64 = i64::MAX;

impl Open {
    /// Everything, at start.
    pub async fn load(&self, c: &impl GenericClient) -> Result<(), tokio_postgres::Error> {
        let rows = db::query(c, "SELECT lo, hi, thread FROM threads WHERE state = 'open' ORDER BY lo, hi, thread", &[]).await?;
        let mut all: std::collections::BTreeMap<String, Vec<(String, String)>> = Default::default();
        for r in &rows {
            let (lo, hi, name): (String, String, String) = (r.get(0), r.get(1), r.get(2));
            all.entry(lo.clone()).or_default().push((hi.clone(), name.clone()));
            if lo != hi {
                all.entry(hi).or_default().push((lo, name));
            }
        }
        let mut applied = self.applied.lock().unwrap_or_else(|e| e.into_inner());
        applied.clear();
        let map = self.by_address.pin();
        map.clear();
        for (k, mut v) in all {
            v.sort();
            map.insert(k, Arc::new(v));
        }
        Ok(())
    }

    /// The thread `name` of the pair is open now, or no longer, as of the
    /// revision `rev` of thread number `n` ([`REMOVED_REV`] for a removed
    /// one). An older state than the one already applied changes nothing.
    pub fn set(&self, lo: &str, hi: &str, name: &str, (n, rev): (i64, i64), open: bool) {
        let mut applied = self.applied.lock().unwrap_or_else(|e| e.into_inner());
        let key = (lo.to_string(), hi.to_string(), name.to_string());
        if applied.get(&key).is_some_and(|at| *at > (n, rev)) {
            return;
        }
        applied.insert(key, (n, rev));
        self.set_side(lo, hi, name, open);
        if lo != hi {
            self.set_side(hi, lo, name, open);
        }
    }

    fn set_side(&self, me: &str, peer: &str, name: &str, open: bool) {
        let map = self.by_address.pin();
        let mut list: Vec<(String, String)> = map.get(me).map(|v| (**v).clone()).unwrap_or_default();
        let at = list.binary_search_by(|e| (e.0.as_str(), e.1.as_str()).cmp(&(peer, name)));
        match (at, open) {
            (Err(i), true) => list.insert(i, (peer.to_string(), name.to_string())),
            (Ok(i), false) => {
                list.remove(i);
            }
            _ => return,
        }
        if list.is_empty() {
            map.remove(me);
        } else {
            map.insert(me.to_string(), Arc::new(list));
        }
    }

    /// The open threads of `address`: `(the other address, the name)`, sorted.
    pub fn of(&self, address: &str) -> Arc<Vec<(String, String)>> {
        self.by_address.pin().get(address).cloned().unwrap_or_default()
    }
}

/// What `viewer` is told of the other side of each of its open threads
/// (docs/v2-additions.md, "Who is listening"): `{with: {thread: (listening,
/// active_now)}}`, only for the threads that have a status. From memory; a
/// lockdown hides it as it hides presence, a block does not.
pub fn status_view(hub: &Hub, viewer: &str) -> StatusView {
    let mut view = StatusView::new();
    for (peer, name) in hub.threads.of(viewer).iter() {
        if let Some(s) = status_of(hub, viewer, peer, name) {
            view.entry(peer.clone()).or_default().insert(name.clone(), s);
        }
    }
    view
}

/// The status `viewer` is told of `peer`'s side of their OPEN thread `name`.
pub fn status_of(hub: &Hub, viewer: &str, peer: &str, name: &str) -> Option<(bool, bool)> {
    if peer != viewer && hub.lockdown.closed_to(peer, std::slice::from_ref(&viewer.to_string())) {
        return None;
    }
    hub.presence.thread_status(peer, viewer, name)
}

pub type StatusView = std::collections::BTreeMap<String, std::collections::BTreeMap<String, (bool, bool)>>;

pub fn status_json(s: (bool, bool)) -> Value {
    json!({ "listening": s.0, "active_now": s.1 })
}

pub fn view_json(view: &StatusView) -> Value {
    Value::Object(view.iter().map(|(peer, threads)| (peer.clone(), Value::Object(threads.iter().map(|(t, s)| (t.clone(), status_json(*s))).collect()))).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn name_grammar() {
        for good in ["a", "0", "release-notes", "v2-7-0", "a1-b2-c3", &"a".repeat(64)] {
            assert!(valid_name(good), "{good}");
        }
        for bad in ["", "-", "-a", "a-", "a--b", "A", "a_b", "a.b", "a b", "é", "main ", &"a".repeat(65)] {
            assert!(!valid_name(bad), "{bad}");
        }
    }

    #[test]
    fn pairs_are_ordered_bytewise() {
        assert_eq!(pair("b", "a"), ("a", "b"));
        assert_eq!(pair("a", "b"), ("a", "b"));
        assert_eq!(pair("a", "a"), ("a", "a"));
        assert_eq!(pair("Z.x", "a.x"), ("Z.x", "a.x"));
    }

    #[test]
    fn cursors() {
        assert_eq!(parse_cursor(&json!("")).ok(), Some(0));
        assert_eq!(parse_cursor(&json!("42")).ok(), Some(42));
        for bad in [json!("x"), json!("-1"), json!("+1"), json!("1.5"), json!(5), json!(true), Value::Null, json!("9".repeat(19))] {
            assert!(parse_cursor(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_mirror_keeps_both_sides_sorted() {
        let open = Open::default();
        open.set("a", "b", "zeta", (1, 1), true);
        open.set("a", "b", "alpha", (2, 1), true);
        open.set("a", "c", "mid", (3, 1), true);
        open.set("a", "a", "notes", (4, 1), true);
        open.set("a", "b", "alpha", (2, 1), true); // twice changes nothing
        let pairs = |who: &str| open.of(who).iter().map(|(p, n)| format!("{p}/{n}")).collect::<Vec<_>>();
        assert_eq!(pairs("a"), ["a/notes", "b/alpha", "b/zeta", "c/mid"]);
        assert_eq!(pairs("b"), ["a/alpha", "a/zeta"]);
        open.set("a", "b", "alpha", (2, 2), false);
        open.set("a", "b", "never-there", (9, REMOVED_REV), false);
        open.set("a", "a", "notes", (4, 2), false);
        assert_eq!(pairs("a"), ["b/zeta", "c/mid"]);
        assert_eq!(pairs("b"), ["a/zeta"]);
        open.set("a", "b", "zeta", (1, 2), false);
        assert!(open.of("b").is_empty());
    }

    /// Review 2026-12-04, MH-1: writes commit in one order and may reach the
    /// mirror in another.
    #[test]
    fn the_mirror_keeps_the_newest_state_whatever_order_the_changes_arrive_in() {
        let open = Open::default();
        let has = |name: &str| open.of("a").iter().any(|(_, n)| n == name);
        open.set("a", "b", "plans", (5, 1), true);
        // closed at rev 2, reopened by a send at rev 3: the reopen gets here first
        open.set("a", "b", "plans", (5, 3), true);
        open.set("a", "b", "plans", (5, 2), false);
        assert!(has("plans"), "the older close must not undo the reopen");
        // POSITIVE CONTROL: a newer close does close it
        open.set("a", "b", "plans", (5, 4), false);
        assert!(!has("plans"));
        // removed, then a state from before the removal arrives
        open.set("a", "b", "plans", (5, 5), true);
        open.set("a", "b", "plans", (5, REMOVED_REV), false);
        open.set("a", "b", "plans", (5, 6), true);
        assert!(!has("plans"), "nothing reopens a removed thread");
        // a thread made later under the same name is another, newer one
        open.set("a", "b", "plans", (8, 1), true);
        assert!(has("plans"));
    }

    /// Review 2026-12-04, MH-1: two changes to one address's list at the same
    /// moment both stay.
    #[test]
    fn the_mirror_loses_no_change_made_at_the_same_moment_as_another() {
        let open = std::sync::Arc::new(Open::default());
        let (workers, each) = (8, 200);
        let started = std::sync::Arc::new(std::sync::Barrier::new(workers));
        let all: Vec<_> = (0..workers)
            .map(|w| {
                let (open, started) = (open.clone(), started.clone());
                std::thread::spawn(move || {
                    started.wait();
                    for i in 0..each {
                        // one address ("a") in every one of them
                        open.set("a", &format!("peer-{w}"), &format!("t-{i}"), ((w * each + i) as i64, 1), true);
                    }
                })
            })
            .collect();
        for t in all {
            t.join().unwrap();
        }
        assert_eq!(open.of("a").len(), workers * each);
        assert!(open.of("a").windows(2).all(|p| p[0] < p[1]), "sorted, each once");
    }
}
