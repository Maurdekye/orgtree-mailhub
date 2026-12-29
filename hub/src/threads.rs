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
//! of an address, and closed empty threads the sweep takes), and monotonic
//! per-thread `active_at` updates (`lo_active_at` / `hi_active_at`, v2.8.0).
//!
//! A thread belongs to its two owners, each an address and the fingerprint
//! of its secret, as a block does (`crate::blocks`).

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
pub const COLS: &str = "t.n, t.lo, t.hi, t.lo_fp, t.hi_fp, t.thread, t.state, t.rev, t.created_by, t.created_at, t.state_by, t.state_at, t.op, t.lo_active_at, t.hi_active_at, (SELECT jsonb_build_object('revision', p.revision, 'sha256', p.sha256, 'width', p.width, 'height', p.height, 'bytes', p.bytes) FROM thread_pictures p WHERE p.thread_n = t.n) AS picture";
const N_COLS: usize = 16;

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
    pub lo_active_at: Option<chrono::DateTime<chrono::Utc>>,
    pub hi_active_at: Option<chrono::DateTime<chrono::Utc>>,
    pub picture: Option<Value>,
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
            lo_active_at: r.get(at + 13),
            hi_active_at: r.get(at + 14),
            picture: r.get(at + 15),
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

    /// When the OTHER side of this thread was last active in it, if known.
    /// Self-threads (`lo == hi`) omit per-thread activity across all surfaces,
    /// matching contact-level `active_now` and live `thread_active`.
    pub fn peer_active_at(&self, me: &str) -> Option<chrono::DateTime<chrono::Utc>> {
        if self.lo == self.hi {
            None
        } else if self.lo == me {
            self.hi_active_at
        } else {
            self.lo_active_at
        }
    }

    /// The fingerprint of the owner that `me` is in this thread.
    pub fn fp_of(&self, me: &str) -> &str {
        if self.lo == me {
            &self.lo_fp
        } else {
            &self.hi_fp
        }
    }

    pub fn peer_fp(&self, me: &str) -> &str {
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

    /// The thread object as `me` is shown it, omitting peer `active_at` when
    /// `hide_active` is true (lockdown) or unknown.
    pub fn json_for(&self, me: &str, hide_active: bool) -> Value {
        let mut v = self.json(me);
        if !hide_active {
            if let Some(at) = self.peer_active_at(me) {
                v["active_at"] = json!(clock::iso(at));
            }
        }
        v
    }

    /// The thread object as `me` is shown it (docs/v2-additions.md, "The
    /// thread object"): the other address as `with`, its owner as the
    /// roster's opaque token, never a fingerprint.
    pub fn json(&self, me: &str) -> Value {
        let peer = self.peer(me);
        let mut v = json!({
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
        });
        if let Some(pic) = &self.picture {
            v["picture"] = pic.clone();
        }
        v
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
/// (after `sync::lock_heads` on the union of slugs when both `thread_log` and
/// `mailbox_log` are written): it holds the addresses' head rows, taken in
/// address order, until commit.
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

/// What a removal did, for after its commit: the addresses whose parked calls
/// are owed the news, the removed thread IDs to drop from live presence, and
/// an optional `(slug, new_fp)` owner turnover to purge from live presence.
#[derive(Default, Debug)]
pub struct Removed {
    pub wake: Vec<String>,
    pub removed_ns: Vec<i64>,
    pub owner_reset: Option<(String, String)>,
}

impl Removed {
    /// After the commit: purge removed threads / former owners from live
    /// presence and wake the addresses owed the removal news.
    pub fn done(&self, hub: &Hub) {
        if !self.removed_ns.is_empty() {
            hub.presence.forget_threads(&self.removed_ns);
        }
        if let Some((slug, fp)) = &self.owner_reset {
            hub.presence.forget_other_owner(slug, fp);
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
    let owner_reset = Some((slug.to_string(), fp.to_string()));
    let rows = db::query(
        tx,
        &format!("SELECT {COLS} FROM threads t WHERE (t.lo = $1 AND t.lo_fp <> $2) OR (t.hi = $1 AND t.hi_fp <> $2) ORDER BY t.n FOR UPDATE OF t"),
        &[&slug, &fp],
    )
    .await?;
    if rows.is_empty() {
        return Ok(Removed { owner_reset, ..Default::default() });
    }
    let threads: Vec<Row> = rows.iter().map(|r| Row::read(r, 0)).collect();
    let ns: Vec<i64> = threads.iter().map(|t| t.n).collect();
    // their mail is main-conversation mail from now on; rows are taken in
    // message order, as every writer of message rows takes them
    db::execute(
        tx,
        "WITH moved AS (
            UPDATE messages SET thread_n = NULL WHERE n IN
              (SELECT n FROM messages WHERE thread_n = ANY($1) ORDER BY n FOR UPDATE)
            RETURNING to_slug)
         INSERT INTO unread_epochs (slug,epoch)
         SELECT DISTINCT to_slug, 1 FROM moved ORDER BY to_slug
         ON CONFLICT (slug) DO UPDATE SET epoch = unread_epochs.epoch + 1",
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
    Ok(Removed { wake, removed_ns: ns, owner_reset })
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
        Removed { wake, removed_ns: ns, owner_reset: None }.done(hub);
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

/// Authoritative in-tx view of `actor`'s lockdown: `None` when lockdown is off
/// (every peer is allowed to see activity-only thread news), or `Some(allowed)`
/// when lockdown is on for `(actor, actor_fp)`.
async fn lockdown_allowed(
    tx: &impl GenericClient,
    actor: &str,
    actor_fp: &str,
) -> Result<Option<std::collections::HashSet<String>>, tokio_postgres::Error> {
    let on: bool = db::query_opt(
        tx,
        "SELECT on_ FROM lockdowns WHERE address = $1 AND owner_fp = $2",
        &[&actor, &actor_fp],
    )
    .await?
    .is_some_and(|r| r.get(0));
    if !on {
        return Ok(None);
    }
    let rows = db::query(tx, "SELECT allowed FROM lockdown_allow WHERE address = $1", &[&actor]).await?;
    Ok(Some(rows.iter().map(|r| r.get(0)).collect()))
}

/// Re-log threads of `(actor, actor_fp)` that already have a non-null
/// `active_at` for peers that just regained access (lockdown lifted when
/// `only_peers` is `None`, or newly added allow entries when `Some`). Returns
/// sorted, deduplicated peers whose `thread_log` received entries.
pub async fn refresh_active_for_peers(
    tx: &impl GenericClient,
    actor: &str,
    actor_fp: &str,
    only_peers: Option<&[String]>,
    exclude_peers: &std::collections::HashSet<String>,
) -> Result<Vec<String>, tokio_postgres::Error> {
    let rows = match only_peers {
        None => {
            db::query(
                tx,
                "SELECT n, CASE WHEN lo = $1 THEN hi ELSE lo END AS peer
                   FROM threads
                  WHERE ((lo = $1 AND lo_fp = $2 AND lo_active_at IS NOT NULL)
                      OR (hi = $1 AND hi_fp = $2 AND hi_active_at IS NOT NULL))
                    AND lo <> hi
                  ORDER BY n",
                &[&actor, &actor_fp],
            )
            .await?
        }
        Some(list) if list.is_empty() => return Ok(Vec::new()),
        Some(list) => {
            db::query(
                tx,
                "SELECT n, CASE WHEN lo = $1 THEN hi ELSE lo END AS peer
                   FROM threads
                  WHERE ((lo = $1 AND lo_fp = $2 AND lo_active_at IS NOT NULL AND hi = ANY($3))
                      OR (hi = $1 AND hi_fp = $2 AND hi_active_at IS NOT NULL AND lo = ANY($3)))
                    AND lo <> hi
                  ORDER BY n",
                &[&actor, &actor_fp, &list],
            )
            .await?
        }
    };
    let mut to_log: Vec<(String, i64)> = Vec::new();
    let mut peers: Vec<String> = Vec::new();
    for r in &rows {
        let n: i64 = r.get(0);
        let peer: String = r.get(1);
        if exclude_peers.contains(&peer) {
            continue;
        }
        peers.push(peer.clone());
        to_log.push((peer, n));
    }
    if !to_log.is_empty() {
        log_changes(tx, to_log).await?;
    }
    peers.sort_unstable();
    peers.dedup();
    Ok(peers)
}

/// Advance `actor`'s monotonic `active_at` on open thread `(actor, with, name)`
/// inside an existing transaction (e.g. `POST /api/threads/send`). Skipped when
/// `actor` is Invisible. Returns `Some(peer)` if updated AND `peer` is allowed
/// by `actor`'s lockdown so the caller can log thread news for the peer without
/// leaking activity-only updates to locked-out viewers.
pub async fn touch_active_in_tx(
    tx: &impl GenericClient,
    actor: &str,
    t: &Row,
    at: chrono::DateTime<chrono::Utc>,
) -> Result<Option<String>, tokio_postgres::Error> {
    if t.lo == t.hi {
        return Ok(None);
    }
    let invisible: bool = db::query_opt(tx, "SELECT status = 'invisible' FROM identities WHERE slug = $1", &[&actor])
        .await?
        .is_some_and(|r| r.get(0));
    if invisible {
        return Ok(None);
    }
    let col = if t.lo == actor { "lo_active_at" } else { "hi_active_at" };
    let moved = db::execute(
        tx,
        &format!("UPDATE threads SET {col} = $2 WHERE n = $1 AND ({col} IS NULL OR {col} < $2)"),
        &[&t.n, &at],
    )
    .await?;
    if moved == 0 {
        return Ok(None);
    }
    let peer = t.peer(actor);
    let allowed = lockdown_allowed(tx, actor, t.fp_of(actor)).await?;
    if allowed.as_ref().is_some_and(|a| !a.contains(peer)) {
        return Ok(None);
    }
    Ok(Some(peer.to_string()))
}

/// Advance `actor`'s monotonic `active_at` on one or more threads in a single
/// lock-ordered transaction (`ORDER BY t.n FOR UPDATE`, then `log_changes`).
/// Skipped when `actor` is Invisible unless `allow_invisible` is true (used
/// once when an active address turns Invisible), or if `actor` no longer has
/// authenticated owner fingerprint `actor_fp`. When an item carries
/// `thread_ref`, only the exact thread generation (`t.n::text = thread_ref`)
/// matches so delayed reports for a reused thread name are dropped. Suppresses
/// `thread_log` entries for peers outside `actor`'s lockdown allow list while
/// still updating the stored timestamp. Returns sorted, deduplicated peers
/// whose `thread_log` received entries so callers can wake only those peers.
pub async fn touch_active_many(
    c: &mut deadpool_postgres::Object,
    actor: &str,
    actor_fp: &str,
    items: &[(String, String, Option<String>, chrono::DateTime<chrono::Utc>)],
    allow_invisible: bool,
) -> Result<Vec<String>, tokio_postgres::Error> {
    if items.is_empty() {
        return Ok(Vec::new());
    }
    let mut best: std::collections::HashMap<(&str, &str, Option<&str>), chrono::DateTime<chrono::Utc>> = std::collections::HashMap::new();
    for (w, t, tref, at) in items {
        if w == actor {
            continue;
        }
        best.entry((w.as_str(), t.as_str(), tref.as_deref()))
            .and_modify(|cur| {
                if *at > *cur {
                    *cur = *at;
                }
            })
            .or_insert(*at);
    }
    if best.is_empty() {
        return Ok(Vec::new());
    }
    let tx = c.transaction().await?;
    // Lock `actor`'s identity row FOR SHARE before reading lockdown policy so
    // activity writes and `api/lockdown.rs::set` (`identities FOR UPDATE` ->
    // `lockdowns` -> `refresh_active_for_peers` -> `mailbox_heads`) strictly
    // serialize without changing global lock order (`identities` -> `threads` -> `mailbox_heads`).
    let Some(id_row) = db::query_opt(&tx, "SELECT fingerprint, status FROM identities WHERE slug = $1 FOR SHARE", &[&actor]).await? else {
        return Ok(Vec::new());
    };
    let (fp, status): (String, String) = (id_row.get(0), id_row.get(1));
    if !crate::auth::ct_eq(fp.as_bytes(), actor_fp.as_bytes()) {
        return Ok(Vec::new());
    }
    if !allow_invisible && status == "invisible" {
        return Ok(Vec::new());
    }
    let allowed = lockdown_allowed(&tx, actor, &fp).await?;
    let mut los: Vec<&str> = Vec::with_capacity(best.len());
    let mut his: Vec<&str> = Vec::with_capacity(best.len());
    let mut names: Vec<&str> = Vec::with_capacity(best.len());
    let mut refs: Vec<Option<&str>> = Vec::with_capacity(best.len());
    let mut ats: Vec<chrono::DateTime<chrono::Utc>> = Vec::with_capacity(best.len());
    for ((w, t, tref), at) in &best {
        let (lo, hi) = pair(actor, w);
        los.push(lo);
        his.push(hi);
        names.push(t);
        refs.push(*tref);
        ats.push(*at);
    }
    let locked = db::query(
        &tx,
        "SELECT t.n, t.lo, t.hi, t.lo_active_at, t.hi_active_at, u.at
           FROM threads t
           JOIN unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::timestamptz[]) AS u(lo, hi, thread, thread_ref, at)
             ON t.lo = u.lo AND t.hi = u.hi AND t.thread = u.thread
          WHERE ((t.lo = $6 AND t.lo_fp = $7) OR (t.hi = $6 AND t.hi_fp = $7))
            AND (u.thread_ref IS NULL OR t.n::text = u.thread_ref)
            AND t.lo <> t.hi
          ORDER BY t.n FOR UPDATE OF t",
        &[&los, &his, &names, &refs, &ats, &actor, &fp],
    )
    .await?;
    let mut to_log: Vec<(String, i64)> = Vec::new();
    let mut logged_peers: Vec<String> = Vec::new();
    for r in &locked {
        let n: i64 = r.get(0);
        let lo: String = r.get(1);
        let hi: String = r.get(2);
        let lo_at: Option<chrono::DateTime<chrono::Utc>> = r.get(3);
        let hi_at: Option<chrono::DateTime<chrono::Utc>> = r.get(4);
        let at: chrono::DateTime<chrono::Utc> = r.get(5);
        let (is_lo, cur) = if lo == actor { (true, lo_at) } else { (false, hi_at) };
        if cur.is_some_and(|c_at| c_at >= at) {
            continue;
        }
        let col = if is_lo { "lo_active_at" } else { "hi_active_at" };
        db::execute(&tx, &format!("UPDATE threads SET {col} = $2 WHERE n = $1"), &[&n, &at]).await?;
        let peer = if is_lo { hi } else { lo };
        if peer != actor && allowed.as_ref().is_none_or(|a| a.contains(&peer)) {
            logged_peers.push(peer.clone());
            to_log.push((peer, n));
        }
    }
    if !to_log.is_empty() {
        log_changes(&tx, to_log).await?;
    }
    tx.commit().await?;
    logged_peers.sort_unstable();
    logged_peers.dedup();
    Ok(logged_peers)
}

/// Resolve reported `(with, thread, thread_ref?)` entries into live hub thread
/// entries bound to the exact thread ID and both current owner fingerprints.
/// Non-existent, self-, former-owner, or stale-`thread_ref` (reused name)
/// threads are dropped so they never enter live memory.
pub async fn resolve_live(
    c: &impl GenericClient,
    actor: &str,
    actor_fp: &str,
    entries: &std::collections::HashSet<(String, String, Option<String>)>,
) -> Result<std::collections::HashSet<crate::presence::LiveThread>, tokio_postgres::Error> {
    if entries.is_empty() {
        return Ok(std::collections::HashSet::new());
    }
    let mut los: Vec<&str> = Vec::with_capacity(entries.len());
    let mut his: Vec<&str> = Vec::with_capacity(entries.len());
    let mut names: Vec<&str> = Vec::with_capacity(entries.len());
    let mut refs: Vec<Option<&str>> = Vec::with_capacity(entries.len());
    for (w, t, tref) in entries {
        if w == actor {
            continue;
        }
        let (lo, hi) = pair(actor, w);
        los.push(lo);
        his.push(hi);
        names.push(t);
        refs.push(tref.as_deref());
    }
    if los.is_empty() {
        return Ok(std::collections::HashSet::new());
    }
    let rows = db::query(
        c,
        "SELECT t.n, t.lo, t.hi, t.lo_fp, t.hi_fp, t.thread
           FROM threads t
           JOIN unnest($1::text[], $2::text[], $3::text[], $4::text[]) AS u(lo, hi, thread, thread_ref)
             ON t.lo = u.lo AND t.hi = u.hi AND t.thread = u.thread
          WHERE ((t.lo = $5 AND t.lo_fp = $6) OR (t.hi = $5 AND t.hi_fp = $6))
            AND (u.thread_ref IS NULL OR t.n::text = u.thread_ref)
            AND t.lo <> t.hi",
        &[&los, &his, &names, &refs, &actor, &actor_fp],
    )
    .await?;
    let mut out = std::collections::HashSet::with_capacity(rows.len());
    for r in &rows {
        let n: i64 = r.get(0);
        let lo: String = r.get(1);
        let hi: String = r.get(2);
        let lo_fp: String = r.get(3);
        let hi_fp: String = r.get(4);
        let thread: String = r.get(5);
        let (with, peer_fp) = if lo == actor { (hi, hi_fp) } else { (lo, lo_fp) };
        out.insert(crate::presence::LiveThread {
            n,
            with,
            thread,
            reporter_fp: actor_fp.to_string(),
            peer_fp,
        });
    }
    Ok(out)
}

/// Return `(with, thread)` pairs from `refs` whose supplied `thread_ref` does
/// not match the current live thread ID for `(actor, actor_fp)` (either the
/// thread was removed or recreated under a newer ID). Used so delayed
/// `POST /api/presence {thread_active}` reports carrying a stale `thread_ref`
/// leave any active lease on a replacement thread untouched.
pub async fn stale_thread_refs(
    c: &impl GenericClient,
    actor: &str,
    actor_fp: &str,
    refs: &[(String, String, String)],
) -> Result<std::collections::HashSet<(String, String)>, tokio_postgres::Error> {
    if refs.is_empty() {
        return Ok(std::collections::HashSet::new());
    }
    let mut los: Vec<&str> = Vec::with_capacity(refs.len());
    let mut his: Vec<&str> = Vec::with_capacity(refs.len());
    let mut names: Vec<&str> = Vec::with_capacity(refs.len());
    for (w, t, _) in refs {
        if w == actor {
            continue;
        }
        let (lo, hi) = pair(actor, w);
        los.push(lo);
        his.push(hi);
        names.push(t);
    }
    if los.is_empty() {
        return Ok(std::collections::HashSet::new());
    }
    let rows = db::query(
        c,
        "SELECT t.lo, t.hi, t.thread, t.n::text
           FROM threads t
           JOIN unnest($1::text[], $2::text[], $3::text[]) AS u(lo, hi, thread)
             ON t.lo = u.lo AND t.hi = u.hi AND t.thread = u.thread
          WHERE ((t.lo = $4 AND t.lo_fp = $5) OR (t.hi = $4 AND t.hi_fp = $5))
            AND t.lo <> t.hi",
        &[&los, &his, &names, &actor, &actor_fp],
    )
    .await?;
    let mut current_ids: std::collections::HashMap<(String, String), String> = std::collections::HashMap::with_capacity(rows.len());
    for r in &rows {
        let lo: String = r.get(0);
        let hi: String = r.get(1);
        let thread: String = r.get(2);
        let id: String = r.get(3);
        let with = if lo == actor { hi } else { lo };
        current_ids.insert((with, thread), id);
    }
    let mut stale = std::collections::HashSet::new();
    for (w, t, r) in refs {
        if w == actor {
            continue;
        }
        if current_ids.get(&(w.clone(), t.clone())).map(String::as_str) != Some(r.as_str()) {
            stale.insert((w.clone(), t.clone()));
        }
    }
    Ok(stale)
}

/// Filter candidate live `(peer -> [(thread_n, name)])` entries against the
/// viewer's actual current threads in PostgreSQL so a race with removal or
/// address turnover can never leak a thread name.
pub async fn filter_live_for_viewer(
    c: &impl GenericClient,
    viewer: &str,
    viewer_fp: &str,
    candidates: std::collections::BTreeMap<String, Vec<(i64, String)>>,
) -> Result<std::collections::BTreeMap<String, Vec<String>>, tokio_postgres::Error> {
    if candidates.is_empty() {
        return Ok(std::collections::BTreeMap::new());
    }
    let mut ns: Vec<i64> = candidates.values().flat_map(|v| v.iter().map(|(n, _)| *n)).collect();
    ns.sort_unstable();
    ns.dedup();
    let rows = db::query(
        c,
        "SELECT t.n FROM threads t
          WHERE t.n = ANY($1)
            AND ((t.lo = $2 AND t.lo_fp = $3) OR (t.hi = $2 AND t.hi_fp = $3))",
        &[&ns, &viewer, &viewer_fp],
    )
    .await?;
    let valid: std::collections::HashSet<i64> = rows.iter().map(|r| r.get(0)).collect();
    let mut out = std::collections::BTreeMap::new();
    for (peer, items) in candidates {
        let mut names: Vec<String> = items.into_iter().filter(|(n, _)| valid.contains(n)).map(|(_, name)| name).collect();
        if !names.is_empty() {
            names.sort_unstable();
            names.dedup();
            out.insert(peer, names);
        }
    }
    Ok(out)
}

/// Advance `actor`'s monotonic `active_at` on exact threads identified by
/// [`crate::presence::LiveThread`] (`t.n` + both owner fingerprints). Delayed
/// reports for a removed or replaced thread cannot touch a newer thread of the
/// same name. Suppresses `thread_log` for peers outside `actor`'s lockdown
/// allow list and returns the sorted, deduplicated peers whose `thread_log`
/// received entries.
pub async fn touch_active_by_id(
    c: &mut deadpool_postgres::Object,
    actor: &str,
    items: &[(crate::presence::LiveThread, chrono::DateTime<chrono::Utc>)],
    allow_invisible: bool,
) -> Result<Vec<String>, tokio_postgres::Error> {
    if items.is_empty() {
        return Ok(Vec::new());
    }
    let mut best: std::collections::HashMap<i64, (&crate::presence::LiveThread, chrono::DateTime<chrono::Utc>)> = std::collections::HashMap::new();
    for (lt, at) in items {
        best.entry(lt.n)
            .and_modify(|cur| {
                if *at > cur.1 {
                    cur.1 = *at;
                }
            })
            .or_insert((lt, *at));
    }
    let tx = c.transaction().await?;
    // Lock `actor`'s identity row FOR SHARE before reading lockdown policy so
    // activity writes and `api/lockdown.rs::set` (`identities FOR UPDATE` ->
    // `lockdowns` -> `refresh_active_for_peers` -> `mailbox_heads`) strictly
    // serialize without changing global lock order (`identities` -> `threads` -> `mailbox_heads`).
    let Some(id_row) = db::query_opt(&tx, "SELECT fingerprint, status FROM identities WHERE slug = $1 FOR SHARE", &[&actor]).await? else {
        return Ok(Vec::new());
    };
    let (fp, status): (String, String) = (id_row.get(0), id_row.get(1));
    if !allow_invisible && status == "invisible" {
        return Ok(Vec::new());
    }
    let allowed = lockdown_allowed(&tx, actor, &fp).await?;
    let mut ns: Vec<i64> = Vec::with_capacity(best.len());
    let mut peer_fps: Vec<&str> = Vec::with_capacity(best.len());
    let mut ats: Vec<chrono::DateTime<chrono::Utc>> = Vec::with_capacity(best.len());
    for (n, (lt, at)) in &best {
        if lt.reporter_fp != fp {
            continue;
        }
        ns.push(*n);
        peer_fps.push(lt.peer_fp.as_str());
        ats.push(*at);
    }
    if ns.is_empty() {
        return Ok(Vec::new());
    }
    let locked = db::query(
        &tx,
        "SELECT t.n, t.lo, t.hi, t.lo_active_at, t.hi_active_at, u.at
           FROM threads t
           JOIN unnest($1::bigint[], $2::text[], $3::timestamptz[]) AS u(n, peer_fp, at)
             ON t.n = u.n
          WHERE ((t.lo = $4 AND t.lo_fp = $5 AND t.hi_fp = u.peer_fp)
              OR (t.hi = $4 AND t.hi_fp = $5 AND t.lo_fp = u.peer_fp))
          ORDER BY t.n FOR UPDATE OF t",
        &[&ns, &peer_fps, &ats, &actor, &fp],
    )
    .await?;
    let mut to_log: Vec<(String, i64)> = Vec::new();
    let mut logged_peers: Vec<String> = Vec::new();
    for r in &locked {
        let n: i64 = r.get(0);
        let lo: String = r.get(1);
        let hi: String = r.get(2);
        let lo_at: Option<chrono::DateTime<chrono::Utc>> = r.get(3);
        let hi_at: Option<chrono::DateTime<chrono::Utc>> = r.get(4);
        let at: chrono::DateTime<chrono::Utc> = r.get(5);
        let (is_lo, cur) = if lo == actor { (true, lo_at) } else { (false, hi_at) };
        if cur.is_some_and(|c_at| c_at >= at) {
            continue;
        }
        let col = if is_lo { "lo_active_at" } else { "hi_active_at" };
        db::execute(&tx, &format!("UPDATE threads SET {col} = $2 WHERE n = $1"), &[&n, &at]).await?;
        let peer = if is_lo { hi } else { lo };
        if peer != actor && allowed.as_ref().is_none_or(|a| a.contains(&peer)) {
            logged_peers.push(peer.clone());
            to_log.push((peer, n));
        }
    }
    if !to_log.is_empty() {
        log_changes(&tx, to_log).await?;
    }
    tx.commit().await?;
    logged_peers.sort_unstable();
    logged_peers.dedup();
    Ok(logged_peers)
}

/// Every thread of `(slug, viewer_fp)` that was created, closed, reopened,
/// removed, or had its peer's `active_at` moved after `after`, once each, as it
/// is now. Scoped to the authenticated `viewer_fp` so address turnover during a
/// parked poll or sync can never return another owner's thread changes.
pub async fn news(hub: &Hub, c: &impl GenericClient, slug: &str, viewer_fp: &str, after: i64) -> Result<News, tokio_postgres::Error> {
    let heads = db::query_one(c, &format!("SELECT COALESCE((SELECT thread_seq FROM mailbox_heads WHERE slug = $1), 0), {}", crate::restored::BASE_SQL), &[&slug]).await?;
    let (head, base): (i64, i64) = (heads.get(0), heads.get(1));
    // a cursor beyond what this hub has written, or from before a restore
    // (`crate::restored`), comes from another history: start over
    let reset = after > head || (after > 0 && after < base);
    let from = if reset { 0 } else { after };
    let rows = db::query(
        c,
        &format!(
            "SELECT l.seq, l.gone, {COLS} FROM thread_log l LEFT JOIN threads t ON t.n = l.thread_n
              WHERE l.slug = $1 AND l.seq > $2
                -- an entry is its authenticated owner's: never another owner's of the same address
                AND l.owner_fp = $3
                AND (t.n IS NULL OR (t.lo = $1 AND t.lo_fp = $3) OR (t.hi = $1 AND t.hi_fp = $3))
              ORDER BY l.seq LIMIT {}",
            NEWS_BATCH + 1
        ),
        &[&slug, &from, &viewer_fp],
    )
    .await?;
    let more = rows.len() > NEWS_BATCH;
    let mut cursor = from;
    let mut changes = Vec::new();
    let viewer = [slug.to_string()];
    for r in rows.iter().take(NEWS_BATCH) {
        cursor = r.get(0);
        if let Some(mut gone) = r.get::<_, Option<Value>>(1) {
            gone["gone"] = json!(true);
            changes.push(gone);
        } else if let Some(t) = Row::read_opt(r, 2) {
            let peer = t.peer(slug);
            let hide = peer != slug && hub.lockdown.closed_to(peer, &viewer);
            changes.push(t.json_for(slug, hide));
        }
        // a row with neither is a thread removed between the two reads: its
        // tombstone comes with a later answer
    }
    Ok(News { cursor, changes, more, reset })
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
}
