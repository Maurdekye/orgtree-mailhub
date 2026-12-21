//! G4: history kept until deleted. Mail stays on the hub until its owners
//! delete it (unless the operator sets `HUB_RETENTION_DAYS`):
//! `GET /api/conversations` lists who an address has mail with, `GET
//! /api/history` pages through one conversation, newest first, and `DELETE
//! /api/messages/{id}` and `DELETE /api/conversations/{address}` delete the
//! caller's copies only — the other side keeps theirs. A message's row (and
//! its files) goes when neither side has a copy any more. Deletions reach the
//! caller's other devices through sync.
//!
//! v2.7.0 (threads; docs/v2-additions.md, "History, conversations, delete"):
//! each of these is the whole pair by default, as older apps expect; a
//! filter narrows it to one thread (`thread=<name>`) or to the main
//! conversation, the mail in no thread (`main=1`).

use std::sync::Arc;

use chrono::{DateTime, TimeZone, Utc};
use deadpool_postgres::GenericClient;
use http::StatusCode;
use serde_json::{json, Map, Value};

use super::mail::{caller, envelope_v2, mark_seen, put_seen, put_thread_for, thread_name, Projection, ENVELOPE_COLS};
use super::{ok, refuse, sync, ApiError, ApiResult, Hub, Req};
use crate::blobs::blob_path;
use crate::clock;
use crate::db;

pub const HISTORY_DEFAULT: i64 = 50;
pub const HISTORY_MAX: i64 = 200;
pub const CONVERSATIONS_MAX: i64 = 1000;
/// Messages one step of a conversation delete handles (each step is its own
/// short transaction).
const DELETE_BATCH: i64 = 1000;

/// Which conversation of a pair a request means (v2.7.0).
#[derive(Clone, Copy, Debug, PartialEq)]
enum Scope {
    /// all the mail of the two addresses, as before 2.7.0
    Pair,
    /// one thread (`threads.n`)
    Thread(i64),
    /// the main conversation: mail in no thread
    Main,
}

impl Scope {
    /// What narrows a query over `messages` to it (the thread's number is the
    /// hub's own, never the caller's text).
    fn sql(self) -> String {
        match self {
            Scope::Pair => String::new(),
            Scope::Thread(n) => format!(" AND thread_n = {n}"),
            Scope::Main => " AND thread_n IS NULL".to_string(),
        }
    }
}

/// `main`: absent, or `1`/`true` for the main conversation only.
fn parse_main(v: Option<&str>) -> ApiResult<bool> {
    match v {
        None | Some("") | Some("0") | Some("false") => Ok(false),
        Some("1") | Some("true") => Ok(true),
        Some(_) => refuse(StatusCode::UNPROCESSABLE_ENTITY, "main must be 1 (the main conversation only)"),
    }
}

/// The conversation `thread=<name>` or `main=1` narrows a request to; both
/// together are refused, and so is a thread that does not exist.
async fn scope(c: &impl GenericClient, me: &str, with: &str, thread: Option<&str>, main: Option<&str>) -> ApiResult<Scope> {
    let main = parse_main(main)?;
    match thread.filter(|t| !t.is_empty()) {
        None if main => Ok(Scope::Main),
        None => Ok(Scope::Pair),
        Some(_) if main => refuse(StatusCode::UNPROCESSABLE_ENTITY, "give thread or main, not both"),
        Some(name) if !crate::threads::valid_name(name) => refuse(StatusCode::UNPROCESSABLE_ENTITY, crate::threads::NAME_RULE),
        Some(name) => match crate::threads::find(c, me, with, name, false).await? {
            Some(t) => Ok(Scope::Thread(t.n)),
            None => crate::threads::unknown(name, with),
        },
    }
}

/// `threads=1`: the caller knows threads, so envelopes carry `thread`.
fn asks_threads(v: Option<&str>) -> bool {
    matches!(v, Some("1") | Some("true"))
}

/// `reactions=1`: the caller knows reactions, so messages with reactions carry `reactions`.
fn asks_reactions(v: Option<&str>) -> bool {
    matches!(v, Some("1") | Some("true"))
}

/// A message as history shows it: poll's envelope plus its receipt ladder
/// (`received_at` is in the envelope).
pub(super) fn with_ladder(r: &tokio_postgres::Row) -> Map<String, Value> {
    let mut m = envelope_v2(r);
    m.insert("fetched_at".into(), json!(r.get::<_, Option<DateTime<Utc>>>("fetched_at").map(clock::iso)));
    m.insert("delivered_at".into(), json!(r.get::<_, Option<String>>("delivered_at")));
    m.insert("read_at".into(), json!(r.get::<_, Option<String>>("read_at")));
    m
}

/// `GET /api/conversations[?slug=][&main=1 | &thread=<name>][&threads=1]`:
/// one row per address the caller has mail with (newest first): the last
/// message and how many are unread. v2.7.0: with `main=1`, each row's
/// `unread` and `last` are the main conversation's alone (`last` null when
/// all the mail with that address is in threads; the rows and their order
/// stay the pair's); with `thread=<name>`, only the addresses the caller has
/// a thread of that name with, each row's `unread` and `last` that
/// thread's alone (`last` null for a thread with no mail of the caller's
/// left; the rows and their order are still the pair's, by the newest
/// message with that address in any conversation, so an address the
/// caller has no mail with at all has no row even when a thread of that
/// name exists); `threads=1` adds `thread` to `last`. Without either
/// filter the answer is as it was before 2.7.0.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn conversations(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let main = parse_main(req.query("main"))?;
    // one thread, by name (review 2026-12-04, finding 9): the caller's own thread of that name with each address
    let thread = match req.query("thread") {
        None => None,
        Some(t) if crate::threads::valid_name(t) => Some(t.to_string()),
        Some(_) => {
            return refuse(
                StatusCode::UNPROCESSABLE_ENTITY,
                "thread must be a thread's name: 1 to 64 characters, lowercase letters and digits in groups joined by single hyphens",
            )
        }
    };
    if main && thread.is_some() {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, "give thread or main, not both");
    }
    let marked = main || thread.is_some() || asks_threads(req.query("threads"));
    let viewer = super::mail::caller_with_owner(hub, req).await?;
    let me = viewer.slug;
    let c = hub.db.get().await?;
    mark_seen(hub, &c, std::slice::from_ref(&me)).await?;
    // what narrows a row's count and its newest message: nothing, mail in no thread, or mail in the row's
    // thread of that name (`tt`, joined below)
    let within = match (&thread, main) {
        (Some(_), _) => Some("thread_n = tt.n"),
        (None, true) => Some("thread_n IS NULL"),
        (None, false) => None,
    };
    let narrowed = within.map(|w| format!(" AND {w}")).unwrap_or_default();
    // the newest message of the conversation shown: the pair's own newest,
    // or the newest of the narrowed part
    let shown = match within {
        Some(w) => format!(
            "(SELECT b.n FROM (
            (SELECT n, received_at FROM messages
              WHERE from_slug = $1 AND to_slug = latest.p AND sender_deleted_at IS NULL AND {w}
              ORDER BY received_at DESC, n DESC LIMIT 1)
            UNION ALL
            (SELECT n, received_at FROM messages
              WHERE from_slug = latest.p AND to_slug = $1 AND recipient_deleted_at IS NULL AND {w}
              ORDER BY received_at DESC, n DESC LIMIT 1)
          ) b ORDER BY b.received_at DESC, b.n DESC LIMIT 1)"
        ),
        None => "latest.last_n".to_string(),
    };
    // the caller's thread of that name with the row's address: the pair's row whose owner on the caller's
    // side is the caller's owner now (as `threads::find` reads it)
    let joined = if thread.is_some() {
        " JOIN threads tt ON tt.thread = $3
              AND ((tt.lo = $1 AND tt.hi = latest.p) OR (tt.hi = $1 AND tt.lo = latest.p))
              AND EXISTS (SELECT 1 FROM identities i WHERE i.slug = $1
                           AND i.fingerprint = CASE WHEN tt.lo = $1 THEN tt.lo_fp ELSE tt.hi_fp END)"
    } else {
        ""
    };
    let mut args: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vec![&me, &CONVERSATIONS_MAX];
    if let Some(t) = &thread {
        args.push(t);
    }
    // who the caller has mail with: a loose index scan per direction, so
    // the cost follows the number of correspondents, not of messages
    let rows = db::query(
        &c,
        &format!(
            "WITH RECURSIVE
               out_peers(p) AS (
                 (SELECT to_slug FROM messages WHERE from_slug = $1 ORDER BY to_slug LIMIT 1)
                 UNION ALL
                 SELECT (SELECT to_slug FROM messages WHERE from_slug = $1 AND to_slug > o.p ORDER BY to_slug LIMIT 1)
                   FROM out_peers o WHERE o.p IS NOT NULL),
               in_peers(p) AS (
                 (SELECT from_slug FROM messages WHERE to_slug = $1 ORDER BY from_slug LIMIT 1)
                 UNION ALL
                 SELECT (SELECT from_slug FROM messages WHERE to_slug = $1 AND from_slug > i.p ORDER BY from_slug LIMIT 1)
                   FROM in_peers i WHERE i.p IS NOT NULL),
               peers AS (SELECT p FROM out_peers WHERE p IS NOT NULL UNION SELECT p FROM in_peers WHERE p IS NOT NULL),
               latest AS (
                 SELECT peers.p,
                        (SELECT b.n FROM (
                            (SELECT n, received_at FROM messages
                              WHERE from_slug = $1 AND to_slug = peers.p AND sender_deleted_at IS NULL
                              ORDER BY received_at DESC, n DESC LIMIT 1)
                            UNION ALL
                            (SELECT n, received_at FROM messages
                              WHERE from_slug = peers.p AND to_slug = $1 AND recipient_deleted_at IS NULL
                              ORDER BY received_at DESC, n DESC LIMIT 1)
                          ) b ORDER BY b.received_at DESC, b.n DESC LIMIT 1) AS last_n
                   FROM peers)
             SELECT latest.p AS peer,
                    (SELECT count(*) FROM messages u
                      WHERE u.to_slug = $1 AND u.from_slug = latest.p AND u.read_at IS NULL AND u.seen_at IS NULL AND u.recipient_deleted_at IS NULL{narrowed}) AS unread,
                    {shown} AS shown_n
               FROM latest JOIN messages m ON m.n = latest.last_n{joined}
              ORDER BY m.received_at DESC, m.n DESC
              LIMIT $2"
        ),
        &args,
    )
    .await?;
    // each row's last message, in one read
    let shown_ns: Vec<i64> = rows.iter().filter_map(|r| r.get::<_, Option<i64>>("shown_n")).collect();
    let thread_col = if marked { format!(", {}", thread_name("messages")) } else { String::new() };
    let found = db::query(&c, &format!("SELECT {ENVELOPE_COLS}{thread_col} FROM messages WHERE n = ANY($1)"), &[&shown_ns]).await?;
    let mut last: std::collections::HashMap<i64, Value> = found
        .iter()
        .filter_map(|r| {
            let mut m = with_ladder(r);
            if put_thread_for(&mut m, r, hub, &me, &viewer.fingerprint) != Projection::Visible {
                return None;
            }
            put_seen(&mut m, r, &me);
            Some((r.get::<_, i64>("n"), Value::Object(m)))
        })
        .collect();
    let list: Vec<Value> = rows
        .iter()
        .filter_map(|r| {
            let shown: Option<i64> = r.get("shown_n");
            let message = shown.and_then(|n| last.remove(&n));
            // a message deleted between the two reads: the row comes with the
            // next call. A conversation that has none at all (the main one,
            // or the named thread) is a row with `last` null, as documented
            // (review 2026-12-04, MH-4b)
            if message.is_none() && !((main || thread.is_some()) && shown.is_none()) {
                return None;
            }
            Some(json!({ "with": r.get::<_, String>("peer"), "unread": r.get::<_, i64>("unread"), "last": message.unwrap_or(Value::Null) }))
        })
        .collect();
    ok(json!({ "slug": me, "conversations": list }))
}

/// A history position: the (received_at, n) of the oldest message a page
/// returned, as `<unix ms>-<n>`; or a bare `<unix ms>`, a time (lazy
/// history): what the hub received before it, as the position `(ms, 0)`
/// (no row is numbered 0).
fn parse_before(v: Option<&str>) -> ApiResult<Option<(DateTime<Utc>, i64)>> {
    let Some(v) = v.filter(|v| !v.is_empty()) else { return Ok(None) };
    let bad = || refuse(StatusCode::UNPROCESSABLE_ENTITY, "before is not a history cursor from this hub");
    let (ms, n) = v.split_once('-').unwrap_or((v, "0"));
    let num = |x: &str| x.bytes().all(|b| b.is_ascii_digit()).then(|| x.parse::<i64>().ok()).flatten();
    match (num(ms).and_then(|ms| Utc.timestamp_millis_opt(ms).single()), num(n)) {
        (Some(t), Some(n)) => Ok(Some((t, n))),
        _ => bad(),
    }
}

/// `GET /api/history?with=<address>[&before=<cursor>|<unix ms>][&limit=<n>][&slug=]`:
/// one conversation, newest first, `limit` (default 50, at most 200) per
/// page; `before` in the answer fetches the next older page (null at the
/// start of the conversation). A bare time starts the paging there: what
/// the hub received before that millisecond.
///
/// v2.7.0: `&thread=<name>` pages one thread, `&main=1` the main
/// conversation only; neither is the whole pair, as before. With either, or
/// with `&threads=1`, envelopes carry `thread`.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn history(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let viewer = super::mail::caller_with_owner(hub, req).await?;
    let me = viewer.slug;
    let with = match req.query("with") {
        Some(w) if !w.is_empty() && !w.contains('\0') => w.to_string(),
        _ => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "with is required: the address of the conversation"),
    };
    let limit = match req.query("limit") {
        None | Some("") => HISTORY_DEFAULT,
        Some(l) => match l.trim().parse::<i64>() {
            Ok(l) => l.clamp(1, HISTORY_MAX),
            Err(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "limit must be a whole number"),
        },
    };
    let before = parse_before(req.query("before"))?;
    // the start: later than any message the hub can hold
    let (at, n) = before.unwrap_or((Utc.with_ymd_and_hms(9999, 12, 31, 0, 0, 0).single().unwrap_or_else(Utc::now), i64::MAX));
    let thread = req.query("thread").map(str::to_string);
    let main = req.query("main").map(str::to_string);
    let asked = asks_threads(req.query("threads"));
    let asked_reactions = asks_reactions(req.query("reactions"));
    let c = hub.db.get().await?;
    mark_seen(hub, &c, std::slice::from_ref(&me)).await?;
    let scope = scope(&c, &me, &with, thread.as_deref(), main.as_deref()).await?;
    let narrowed = scope.sql();
    // `thread` in the envelope, for a caller that knows threads
    let thread_col = if asked || scope != Scope::Pair { format!(", {}", thread_name("messages")) } else { String::new() };
    let rows = db::query(
        &c,
        &format!(
            "SELECT {ENVELOPE_COLS}, {translation}{thread_col} FROM messages WHERE n IN (
                (SELECT n FROM messages
                  WHERE from_slug = $1 AND to_slug = $2 AND sender_deleted_at IS NULL AND (received_at, n) < ($3, $4){narrowed}
                  ORDER BY received_at DESC, n DESC LIMIT $5)
                UNION
                (SELECT n FROM messages
                  WHERE from_slug = $2 AND to_slug = $1 AND recipient_deleted_at IS NULL AND (received_at, n) < ($3, $4){narrowed}
                  ORDER BY received_at DESC, n DESC LIMIT $5))
             ORDER BY received_at DESC, n DESC LIMIT $5",
            translation = crate::translate::columns("messages")
        ),
        &[&me, &with, &at, &n, &(limit + 1)],
    )
    .await?;
    let more = rows.len() as i64 > limit;
    let page: Vec<&tokio_postgres::Row> = rows.iter().take(limit as usize).collect();
    let next = if more {
        page.last().map(|r| format!("{}-{}", r.get::<_, DateTime<Utc>>("received_at").timestamp_millis(), r.get::<_, i64>("n")))
    } else {
        None
    };
    let mut rx_map = if asked_reactions {
        let ns: Vec<i64> = page.iter().map(|r| r.get("n")).collect();
        crate::reactions::for_messages(&c, &ns).await?
    } else {
        std::collections::HashMap::new()
    };
    let mut messages = Vec::with_capacity(page.len());
    for r in page {
        let mut m = with_ladder(r);
        if !put_thread_for(&mut m, r, hub, &me, &viewer.fingerprint).on_page()? {
            continue;
        }
        put_seen(&mut m, r, &me);
        // v2.4.0: its translation, for its reader only
        if r.get::<_, String>("to_slug") == me {
            if let Some(t) = crate::translate::envelope_translation(r) {
                m.insert("translation".into(), t);
            }
        }
        // v2.9.0: reactions when requested and non-empty
        if let Some(rx) = rx_map.remove(&r.get::<_, i64>("n")) {
            if !rx.is_empty() {
                m.insert("reactions".into(), Value::Array(rx));
            }
        }
        messages.push(Value::Object(m));
    }
    ok(json!({ "slug": me, "with": with, "messages": messages, "before": next }))
}

/// The caller's copies of these (locked) messages are deleted: each row
/// whose last copy this was goes, with its files (returned, to remove after
/// commit). Mail to the caller still in v1's queue counts as handed over.
/// Returns the deleted `(n, id)`, the files to remove, and the senders owed a
/// "fetched" receipt.
async fn delete_copies(
    tx: &impl GenericClient,
    me: &str,
    ns: &[i64],
) -> Result<(Vec<(i64, String)>, Vec<String>, Vec<String>), tokio_postgres::Error> {
    let now = clock::now();
    let rows = db::query(
        tx,
        "UPDATE messages SET
            sender_deleted_at = CASE WHEN from_slug = $2 THEN COALESCE(sender_deleted_at, $3) ELSE sender_deleted_at END,
            recipient_deleted_at = CASE WHEN to_slug = $2 THEN COALESCE(recipient_deleted_at, $3) ELSE recipient_deleted_at END,
            fetched_at = CASE WHEN to_slug = $2 AND state = 'queued' THEN $3 ELSE fetched_at END,
            receipts_pushed = CASE WHEN to_slug = $2 AND state = 'queued' THEN false ELSE receipts_pushed END,
            state = CASE WHEN to_slug = $2 THEN 'fetched' ELSE state END
          WHERE n = ANY($1)
          RETURNING n, id, from_slug, sender_deleted_at IS NOT NULL AND recipient_deleted_at IS NOT NULL, fetched_at = $3",
        &[&ns, &me, &now],
    )
    .await?;
    let mut gone = Vec::with_capacity(rows.len());
    let mut purge: Vec<String> = Vec::new();
    let mut owed: Vec<String> = Vec::new();
    for r in &rows {
        let id: String = r.get(1);
        if r.get::<_, bool>(3) {
            purge.push(id.clone());
        }
        if r.get::<_, Option<bool>>(4).unwrap_or(false) {
            owed.push(r.get(2));
        }
        gone.push((r.get(0), id));
    }
    let mut files = Vec::new();
    if !purge.is_empty() {
        // neither side keeps a copy: the message and its files go
        let att = db::query(tx, "DELETE FROM attachments WHERE message_id = ANY($1) RETURNING id", &[&purge]).await?;
        files.extend(att.iter().map(|r| r.get::<_, String>(0)));
        db::execute(tx, "DELETE FROM messages WHERE id = ANY($1)", &[&purge]).await?;
    }
    // v2.4.0 / v2.9.0: the reader's translations and reaction log go with their copies
    crate::translate::forget(tx, me, ns).await?;
    db::execute(tx, "DELETE FROM reaction_log WHERE slug = $1 AND message_n = ANY($2)", &[&me, &ns]).await?;
    sync::log_deletions(tx, me, &gone).await?;
    Ok((gone, files, owed))
}

async fn remove_files(hub: &Hub, files: &[String]) {
    let dir = hub.cfg.blob_dir();
    for id in files {
        if let Some(p) = blob_path(&dir, id) {
            let _ = tokio::fs::remove_file(p).await;
        }
    }
}

/// `DELETE /api/messages/{id}[?slug=]`: the caller's copy of one message.
/// `{"deleted": 1}`, or 0 when it was already deleted; 404 when the caller
/// has no such message.
#[tracing::instrument(level = "debug", skip(hub, req), ret(level = "debug"), err(level = "debug", Debug))]
pub async fn delete_message(hub: &Arc<Hub>, req: &mut Req, id: &str) -> ApiResult {
    let me = caller(hub, req).await?;
    if id.contains('\0') {
        return refuse(StatusCode::NOT_FOUND, "no such message");
    }
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    let Some(row) = db::query_opt(
        &tx,
        "SELECT n, (from_slug = $2 AND sender_deleted_at IS NULL) OR (to_slug = $2 AND recipient_deleted_at IS NULL)
           FROM messages WHERE id = $1 AND (from_slug = $2 OR to_slug = $2) FOR UPDATE",
        &[&id, &me],
    )
    .await?
    else {
        return refuse(StatusCode::NOT_FOUND, "no such message");
    };
    let (n, mine): (i64, bool) = (row.get(0), row.get(1));
    if !mine {
        return ok(json!({ "deleted": 0 }));
    }
    let (gone, files, owed) = delete_copies(&tx, &me, &[n]).await?;
    tx.commit().await?;
    remove_files(hub, &files).await;
    mark_seen(hub, &c, std::slice::from_ref(&me)).await?;
    hub.presence.wake_sync([me.as_str()]);
    hub.presence.wake(owed.iter().map(String::as_str));
    ok(json!({ "deleted": gone.len() }))
}

/// `POST /api/messages/{id}/cancel[?slug=]` (v2.9.0, feature `cancel_send`):
/// atomically cancel sending a message while it is still unread by the recipient.
///
/// Lock order matches the hub invariant: `messages` (`FOR UPDATE`) -> `attachments`
/// (`ORDER BY id FOR UPDATE`) -> `device_push` -> `mailbox_heads` (sorted slug order).
///
/// - If `read_at` is set: `409 Conflict` (`reason: "already_read"`).
/// - If delivered to a recipient with Read receipts OFF (`delivered_at` &
///   `delivered_no_read_receipts`), privately marked `seen_at`, or pulled by a
///   legacy `/api/poll` client (`polled_at`): `409 Conflict` (`reason: "already_delivered"`).
/// - On success: removes message row (cascading pending translations), removes
///   attachments & long-body blob, records tombstone in `cancelled_messages`
///   (idempotent retry & blocks late send resurrection), queues push retraction,
///   and logs sync `deleted` tombstones for both sender and recipient.
#[tracing::instrument(level = "debug", skip(hub, req), ret(level = "debug"), err(level = "debug", Debug))]
pub async fn cancel_message(hub: &Arc<Hub>, req: &mut Req, id: &str) -> ApiResult {
    let viewer = super::mail::caller_with_owner(hub, req).await?;
    let me = viewer.slug;
    if id.is_empty() || id.contains('\0') {
        return refuse(StatusCode::NOT_FOUND, "no such message");
    }
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    let Some(row) = db::query_opt(
        &tx,
        "SELECT m.n, m.from_slug, m.to_slug, m.sender_deleted_at, m.recipient_deleted_at,
                m.delivered_at, m.delivered_no_read_receipts, m.read_at, m.seen_at, m.polled_at,
                (SELECT th.thread FROM threads th WHERE th.n = m.thread_n) AS thread_name,
                m.copy_targets IS NOT NULL, m.copy_envelope -> 'route_facts'
           FROM messages m WHERE m.id = $1 FOR UPDATE",
        &[&id],
    )
    .await?
    else {
        let prev = db::query_opt(
            &tx,
            "SELECT late_read_at, route_facts FROM cancelled_messages WHERE id = $1 AND from_slug = $2",
            &[&id, &me],
        )
        .await?;
        if let Some(prev) = prev {
            if prev.get::<_, Option<Value>>(1).is_some_and(|f| !super::retention::owns(&f, hub, id, &me, &viewer.fingerprint, true)) {
                return refuse(StatusCode::NOT_FOUND, "no such message");
            }
            let mut ans = json!({ "cancelled": true, "already_cancelled": true });
            if let Some(late) = prev.get::<_, Option<String>>(0).filter(|s| !s.is_empty()) {
                ans["late_read_at"] = json!(late);
            }
            return ok(ans);
        }
        return refuse(StatusCode::NOT_FOUND, "no such message");
    };
    let n: i64 = row.get(0);
    let from_slug: String = row.get(1);
    let to_slug: String = row.get(2);
    let sender_deleted = row.get::<_, Option<DateTime<Utc>>>(3).is_some();
    let recipient_deleted = row.get::<_, Option<DateTime<Utc>>>(4).is_some();
    let delivered_at: Option<String> = row.get(5);
    let delivered_no_rr: bool = row.get(6);
    let read_at: Option<String> = row.get(7);
    let seen_at: Option<String> = row.get(8);
    let polled_at: Option<DateTime<Utc>> = row.get(9);
    let thread_name: Option<String> = row.get(10);

    let mut facts: Option<Value> = row.get(12);
    if from_slug != me || sender_deleted || facts.as_ref().is_some_and(|f| !super::retention::owns(f, hub, id, &me, &viewer.fingerprint, true)) {
        return refuse(StatusCode::NOT_FOUND, "no such message");
    }
    let is_set = |v: &Option<String>| v.as_deref().is_some_and(|s| !s.is_empty());
    let refusal = if let Some(read_at) = read_at.as_deref().filter(|s| !s.is_empty()) {
        Some(json!({
            "detail": "Already read, so it can't be unsent",
            "reason": "already_read",
            "read_at": read_at,
            "now": clock::now().timestamp_millis(),
        }))
    } else if (is_set(&delivered_at) && delivered_no_rr) || is_set(&seen_at) || polled_at.is_some() {
        Some(json!({
            "detail": "Already delivered, so it can't be unsent",
            "reason": "already_delivered",
        }))
    } else {
        None
    };
    if let Some(body) = refusal {
        // Only an actual cancellation attempt establishes a refusal. Do
        // not expose the private reason or read timestamp in route news.
        #[cfg(feature = "copy-test")]
        if let Some(f) = &mut facts {
            if super::retention::record_terminal(f, hub, super::retention::Terminal::Refused)? {
                super::metadata::write_live(&tx, hub, id, f).await?;
                tx.commit().await?;
                hub.presence.wake([from_slug.as_str(), to_slug.as_str()]);
            }
        }
        return Err(ApiError::Body(StatusCode::CONFLICT, body));
    }
    // Reject contradictory retained evidence under the same row lock
    // before deleting any attachments or changing the message.
    if let Some(f) = &mut facts {
        super::retention::record_terminal(f, hub, super::retention::Terminal::Cancelled)?;
    }

    // Attachments (and long-body blob) locked in id order before removal.
    let att_rows = db::query(
        &tx,
        "SELECT id FROM attachments WHERE message_id = $1 ORDER BY id FOR UPDATE",
        &[&id],
    )
    .await?;
    let files: Vec<String> = att_rows.iter().map(|r| r.get(0)).collect();
    if !files.is_empty() {
        db::execute(&tx, "DELETE FROM attachments WHERE id = ANY($1)", &[&files]).await?;
    }
    let now = clock::now();
    db::execute(
        &tx,
        "INSERT INTO cancelled_messages (id, from_slug, to_slug, cancelled_at, route_facts)
         VALUES ($1, $2, $3, $4, $5) ON CONFLICT (id) DO NOTHING",
        &[&id, &from_slug, &to_slug, &now, &facts],
    )
    .await?;
    // Cascades to translate_jobs, message_translations, and message_reactions.
    db::execute(&tx, "DELETE FROM messages WHERE n = $1", &[&n]).await?;
    db::execute(&tx, "DELETE FROM reaction_log WHERE message_n = $1", &[&n]).await?;
    if !recipient_deleted && to_slug != from_slug {
        crate::push::queue_cancel(&tx, &to_slug, n, &from_slug, thread_name.as_deref(), row.get(11)).await?;
    }
    sync::log_cancel_deletions(
        &tx,
        &from_slug,
        &to_slug,
        n,
        id,
        !recipient_deleted,
        thread_name.as_deref(),
    )
    .await?;
    #[cfg(feature = "copy-test")]
    if let Some(f) = &facts {
        super::route_news::append(&tx, hub, id, f).await?;
    }
    tx.commit().await?;

    remove_files(hub, &files).await;
    mark_seen(hub, &c, std::slice::from_ref(&me)).await?;
    // Wake both parked polls (cancel-aware /api/poll recipients) and syncs for
    // `to_slug`, plus the sender's own synced devices.
    hub.presence.wake([to_slug.as_str()]);
    if from_slug != to_slug {
        if facts.is_some() {
            hub.presence.wake([from_slug.as_str()]);
        } else {
            hub.presence.wake_sync([from_slug.as_str()]);
        }
    }
    ok(json!({ "cancelled": true }))
}

/// `DELETE /api/conversations/{address}[?slug=]`: every copy the caller has
/// of its conversation with that address, in short steps. `{"deleted": N}`.
/// v2.7.0: `?thread=<name>` deletes the caller's copies in that thread
/// only, `?main=1` in the main conversation only. The thread's record is
/// never changed by a delete.
#[tracing::instrument(level = "debug", skip(hub, req), ret(level = "debug"), err(level = "debug", Debug))]
pub async fn delete_conversation(hub: &Arc<Hub>, req: &mut Req, with: &str) -> ApiResult {
    let thread = req.query("thread").map(str::to_string);
    let main = req.query("main").map(str::to_string);
    let me = caller(hub, req).await?;
    let mut c = hub.db.get().await?;
    let narrowed = scope(&c, &me, with, thread.as_deref(), main.as_deref()).await?.sql();
    // the conversation as it stands now: mail arriving meanwhile stays
    let upto: i64 = db::query_one(&c, "SELECT COALESCE(max(n), 0) FROM messages", &[]).await?.get(0);
    let mut deleted = 0usize;
    let mut owed_all: Vec<String> = Vec::new();
    // rows another writer holds right now are left for a later step, never
    // waited for; a few rounds of that give up rather than spin
    let mut idle_rounds = 0;
    loop {
        let tx = c.transaction().await?;
        let rows = db::query(
            &tx,
            &format!(
                "SELECT n FROM messages WHERE n IN (
                    (SELECT n FROM messages WHERE from_slug = $1 AND to_slug = $2 AND sender_deleted_at IS NULL AND n <= $4{narrowed}
                      ORDER BY n LIMIT $3)
                    UNION
                    (SELECT n FROM messages WHERE from_slug = $2 AND to_slug = $1 AND recipient_deleted_at IS NULL AND n <= $4{narrowed}
                      ORDER BY n LIMIT $3))
                 ORDER BY n LIMIT $3 FOR UPDATE SKIP LOCKED"
            ),
            &[&me, &with, &DELETE_BATCH, &upto],
        )
        .await?;
        let ns: Vec<i64> = rows.iter().map(|r| r.get(0)).collect();
        if ns.is_empty() {
            tx.commit().await?;
            let left = db::query_opt(
                &c,
                &format!(
                    "SELECT 1 FROM messages WHERE n <= $3 AND ((from_slug = $1 AND to_slug = $2 AND sender_deleted_at IS NULL)
                        OR (from_slug = $2 AND to_slug = $1 AND recipient_deleted_at IS NULL)){narrowed} LIMIT 1"
                ),
                &[&me, &with, &upto],
            )
            .await?;
            idle_rounds += 1;
            if left.is_none() || idle_rounds > 40 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            continue;
        }
        let (gone, files, owed) = delete_copies(&tx, &me, &ns).await?;
        tx.commit().await?;
        remove_files(hub, &files).await;
        deleted += gone.len();
        owed_all.extend(owed);
        hub.presence.wake_sync([me.as_str()]);
    }
    mark_seen(hub, &c, std::slice::from_ref(&me)).await?;
    owed_all.sort();
    owed_all.dedup();
    hub.presence.wake(owed_all.iter().map(String::as_str));
    ok(json!({ "deleted": deleted }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_cursors() {
        assert_eq!(parse_before(None).ok(), Some(None));
        assert_eq!(parse_before(Some("")).ok(), Some(None));
        let t = Utc.timestamp_millis_opt(1_760_000_000_123).single().unwrap();
        assert_eq!(parse_before(Some("1760000000123-42")).ok(), Some(Some((t, 42))));
        // a bare time: before row 0 at that millisecond, so strictly before it
        assert_eq!(parse_before(Some("1760000000123")).ok(), Some(Some((t, 0))));
        for bad in ["x", "1-", "-1", "1-x", "+1-2", "1-2-3", "12x", "1.5", "99999999999999999999"] {
            assert!(parse_before(Some(bad)).is_err(), "{bad}");
        }
    }
}
