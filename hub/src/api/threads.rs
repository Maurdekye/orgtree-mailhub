//! `POST /api/threads`, `POST /api/threads/state` and `GET /api/threads`
//! (feature `threads`, v2.7.0; `crate::threads`; docs/v2-additions.md,
//! "Threads"): create a thread with another address, close or reopen it,
//! and list or search the caller's threads. Sending into one is
//! `POST /api/threads/send`, a thin entry to `mail::send_core`.
//!
//! Create, close and reopen are refused where a send from the caller to the
//! other address would be: the same block and lockdown questions, asked
//! under the same row locks (both addresses' rows, taken in address order).

use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use deadpool_postgres::GenericClient;
use http::{Method, StatusCode};
use serde_json::{json, Map, Value};

use super::mail::{authed, mark_seen, one_address, valid_slug, ENVELOPE_COLS};
use super::{ok, read_limited, refuse, ApiError, ApiResult, Hub, Req};
use crate::auth;
use crate::clock;
use crate::db;
use crate::threads::{self, Row, COLS, LIST_DEFAULT, LIST_MAX, NAME_RULE, NEW_PER_MINUTE, OP_MAX};
use crate::wire::py_repr_str;

/// `with`: the other address of the thread.
fn with_of(body: &Map<String, Value>) -> ApiResult<String> {
    match body.get("with") {
        Some(Value::String(a)) if valid_slug(a) => Ok(a.clone()),
        _ => refuse(StatusCode::UNPROCESSABLE_ENTITY, "with must be an address on this hub"),
    }
}

/// `thread`: the thread's name.
fn name_of(body: &Map<String, Value>) -> ApiResult<String> {
    match body.get("thread") {
        Some(Value::String(t)) if threads::valid_name(t) => Ok(t.clone()),
        _ => refuse(StatusCode::UNPROCESSABLE_ENTITY, NAME_RULE),
    }
}

/// Both addresses' identity rows, locked in address order as a send locks
/// its recipient's (a block's and a lockdown's writes take them too, so
/// each is ordered before or after this): the caller's fingerprint and the
/// other's, or the refusal.
async fn lock_pair(tx: &impl GenericClient, me: &str, with: &str) -> ApiResult<()> {
    let both: Vec<&str> = if me == with { vec![me] } else { vec![me, with] };
    let rows = db::query(tx, "SELECT slug FROM identities WHERE slug = ANY($1) ORDER BY slug FOR UPDATE", &[&both]).await?;
    let has = |s: &str| rows.iter().any(|r| r.get::<_, String>(0) == s);
    if !has(me) {
        // unregistered between the credential check and here
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    if !has(with) {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("no org registered as {}", py_repr_str(with)));
    }
    Ok(())
}

/// What stops a send from `me` to `with` stops these too: a block first,
/// then a lockdown, each with its own 403 body.
async fn refused_as_a_send(tx: &impl GenericClient, me: &str, with: &str) -> ApiResult<()> {
    if let Some(b) = crate::blocks::refusal(tx, me, with).await? {
        return Err(ApiError::Body(StatusCode::FORBIDDEN, b));
    }
    if let Some(b) = crate::lockdown::refusal(tx, me, with).await? {
        return Err(ApiError::Body(StatusCode::FORBIDDEN, b));
    }
    Ok(())
}

/// `age_ms` before `now`; a negative age is now, one of more than ten years
/// is ten years.
pub(super) fn ago(now: chrono::DateTime<chrono::Utc>, age_ms: i64) -> chrono::DateTime<chrono::Utc> {
    now - chrono::Duration::milliseconds(age_ms.clamp(0, 3650 * 86_400_000))
}

/// `age_ms` (docs/multi-hub-v1.md, "One thread on several hubs"): how long
/// ago the caller's change was decided. Read only while multi-hub delivery is
/// on; any other hub ignores the field, as before.
fn age_of(hub: &Hub, body: &serde_json::Map<String, Value>) -> ApiResult<Option<i64>> {
    match body.get("age_ms").filter(|_| hub.copies_on()) {
        None => Ok(None),
        Some(v) => match v.as_i64() {
            Some(age) => Ok(Some(age)),
            None => refuse(StatusCode::UNPROCESSABLE_ENTITY, "age_ms must be a whole number of milliseconds"),
        },
    }
}

/// `POST /api/threads {"with", "thread", "op"?, "age_ms"?, "slug"?}`. With
/// `age_ms` it copies a thread another hub has: that thread's state is this old.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn create(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let body = req.json_object_strict_max(4096).await?;
    let slugs = authed(hub, req).await?;
    if slugs.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let me = one_address(&slugs, body.get("slug"))?;
    let with = with_of(&body)?;
    req.refusal_to = Some(with.clone());
    let name = name_of(&body)?;
    let op = match body.get("op") {
        None | Some(Value::Null) => None,
        Some(Value::String(o)) if (1..=OP_MAX).contains(&o.len()) && o.bytes().all(|b| (0x21..=0x7e).contains(&b)) => Some(o.clone()),
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("op must be 1 to {OP_MAX} printable ASCII characters without spaces")),
    };
    let age = age_of(hub, &body)?;
    let (lo, hi) = threads::pair(&me, &with);
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    lock_pair(&tx, &me, &with).await?;
    let viewer = [me.clone()];
    let hide = with != me && hub.lockdown.closed_to(&with, &viewer);
    if let Some(existing) = threads::find(&tx, &me, &with, &name, true).await? {
        // the same create again (a lost answer): answered as the first was
        if op.is_some() && existing.op == op && existing.created_by == me {
            tx.commit().await?;
            mark_seen(hub, &c, std::slice::from_ref(&me)).await?;
            return ok(json!({ "thread": existing.json_for(&me, hide), "created": true, "duplicate": true }));
        }
        refused_as_a_send(&tx, &me, &with).await?;
        // nothing is taken over silently: the caller decides what to do
        // with the thread that is there
        return Err(ApiError::Body(
            StatusCode::CONFLICT,
            json!({ "detail": format!("a thread named '{name}' already exists with {with}"), "thread": existing.json_for(&me, hide) }),
        ));
    }
    refused_as_a_send(&tx, &me, &with).await?;
    // a name another owner pair left behind cannot be here: registering
    // removes a previous owner's threads (`threads::owner_changed`)
    let kept: i64 = db::query_one(&tx, "SELECT count(*) FROM threads WHERE lo = $1 AND hi = $2", &[&lo, &hi]).await?.get(0);
    let limit = hub.cfg.threads_per_pair;
    if kept >= limit {
        return Err(ApiError::Body(
            StatusCode::UNPROCESSABLE_ENTITY,
            json!({
                "detail": format!("there are already {kept} threads with {with}, the most this hub keeps for two addresses ({limit}): a closed thread without mail is removed in time"),
                "max_threads_per_pair": limit,
            }),
        ));
    }
    // the creator's own row is held, so its creates are counted one at a time
    let now = clock::now();
    let window = chrono::Duration::seconds(60);
    let recent = db::query_one(&tx, "SELECT count(*), min(created_at) FROM threads WHERE created_by = $1 AND created_at > $2", &[&me, &(now - window)]).await?;
    if recent.get::<_, i64>(0) >= NEW_PER_MINUTE {
        let oldest: Option<chrono::DateTime<chrono::Utc>> = recent.get(1);
        let left = oldest.map(|o| (o + window - now).num_milliseconds()).unwrap_or(60_000);
        let after = ((left + 999) / 1000).clamp(1, 60);
        return Err(ApiError::Retry(
            json!({ "detail": format!("too many new threads: an address makes at most {NEW_PER_MINUTE} a minute"), "retry_after": after }),
            after,
        ));
    }
    let row = db::query_one(
        &tx,
        &format!(
            "WITH made AS (
                INSERT INTO threads (lo, hi, lo_fp, hi_fp, thread, created_by, created_at, state_by, state_at, op)
                SELECT $1::text, $2::text, (SELECT fingerprint FROM identities WHERE slug = $1), (SELECT fingerprint FROM identities WHERE slug = $2),
                       $3::text, $4::text, $5::timestamptz, $4, $7::timestamptz, $6::text
                RETURNING *)
             SELECT {COLS} FROM made t"
        ),
        &[&lo, &hi, &name, &me, &now, &op, &ago(now, age.unwrap_or(0))],
    )
    .await?;
    let made = Row::read(&row, 0);
    // last: this holds the two logs' heads
    threads::log_changes(&tx, vec![(lo.to_string(), made.n), (hi.to_string(), made.n)]).await?;
    tx.commit().await?;
    mark_seen(hub, &c, std::slice::from_ref(&me)).await?;
    // both sides' parked calls: the other side sees it at once
    hub.presence.wake([me.as_str(), with.as_str()]);
    ok(json!({ "thread": made.json(&me), "created": true }))
}

/// `POST /api/threads/state {"with", "thread", "state": "open"|"closed", "if_rev"?, "thread_ref"?, "age_ms"?, "slug"?}`.
/// With `age_ms` the time of the decision settles what is newer, not `if_rev`:
/// the thread keeps that time, and a later state or message refuses it.
/// `thread_ref` is the id of the thread the caller decided about: a thread
/// made later under the same name is another one and is not changed (it
/// answers as an unknown thread; review 2026-12-04).
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn state(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let body = req.json_object_strict_max(4096).await?;
    let slugs = authed(hub, req).await?;
    if slugs.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let me = one_address(&slugs, body.get("slug"))?;
    let with = with_of(&body)?;
    req.refusal_to = Some(with.clone());
    let name = name_of(&body)?;
    let open = match body.get("state") {
        Some(Value::String(s)) if s == "open" => true,
        Some(Value::String(s)) if s == "closed" => false,
        _ => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "state must be open or closed"),
    };
    let if_rev = match body.get("if_rev") {
        None | Some(Value::Null) => None,
        Some(Value::Number(n)) if n.as_i64().is_some_and(|r| r >= 0) => n.as_i64(),
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "if_rev must be the thread's revision (a whole number)"),
    };
    let thread_ref = match body.get("thread_ref") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "thread_ref must be the thread's id (a string)"),
    };
    let age = age_of(hub, &body)?;
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    lock_pair(&tx, &me, &with).await?;
    refused_as_a_send(&tx, &me, &with).await?;
    let Some(mut t) = threads::find(&tx, &me, &with, &name, true).await? else {
        return threads::unknown(&name, &with);
    };
    // the caller decided about another thread of this name: this one is
    // not it, whatever state it is in
    if thread_ref.is_some_and(|r| r != threads::id_of(t.n)) {
        return threads::unknown(&name, &with);
    }
    let viewer = [me.clone()];
    let hide = with != me && hub.lockdown.closed_to(&with, &viewer);
    let now = clock::now();
    let at = ago(now, age.unwrap_or(0));
    // already in the state asked for: nothing changes, whatever revision
    // the caller last saw. A later decision for it is remembered, so an
    // event from before that decision can't undo it.
    if t.open == open {
        if age.is_some() && at > t.state_at {
            db::execute(&tx, "UPDATE threads SET state_at = $2 WHERE n = $1", &[&t.n, &at]).await?;
        }
        tx.commit().await?;
        mark_seen(hub, &c, std::slice::from_ref(&me)).await?;
        return ok(json!({ "thread": t.json_for(&me, hide) }));
    }
    if age.is_some() {
        let mut newer = t.state_at > at;
        if !newer && !open {
            // a message into an open thread leaves its state alone, but a close
            // decided before that message was written must not hide it. The
            // thread was open then: say so, or a hub that took the close and
            // never got the message would look newer.
            let wrote: Option<chrono::DateTime<chrono::Utc>> = db::query_one(
                &tx,
                "SELECT max(COALESCE((copy_envelope ->> 'written_at')::timestamptz, received_at)) FROM messages WHERE thread_n = $1",
                &[&t.n],
            )
            .await?
            .get(0);
            if let Some(wrote) = wrote.filter(|w| *w > at) {
                db::execute(&tx, "UPDATE threads SET state_at = $2 WHERE n = $1", &[&t.n, &wrote]).await?;
                t.state_at = wrote;
                newer = true;
            }
        }
        if newer {
            tx.commit().await?;
            return Err(ApiError::Body(
                StatusCode::CONFLICT,
                json!({ "detail": "the thread changed after this was decided", "thread": t.json_for(&me, hide) }),
            ));
        }
    } else if if_rev.is_some_and(|r| r != t.rev) {
        return Err(ApiError::Body(
            StatusCode::CONFLICT,
            json!({ "detail": format!("the thread changed since revision {}", if_rev.unwrap_or_default()), "thread": t.json_for(&me, hide) }),
        ));
    }
    let row = db::query_one(
        &tx,
        &format!(
            "WITH moved AS (
                UPDATE threads SET state = $2, rev = rev + 1, state_by = $3, state_at = $4 WHERE n = $1 RETURNING *)
             SELECT {COLS} FROM moved t"
        ),
        &[&t.n, &(if open { "open" } else { "closed" }), &me, &at],
    )
    .await?;
    let moved = Row::read(&row, 0);
    threads::log_changes(&tx, vec![(moved.lo.clone(), moved.n), (moved.hi.clone(), moved.n)]).await?;
    tx.commit().await?;
    mark_seen(hub, &c, std::slice::from_ref(&me)).await?;
    hub.presence.wake([me.as_str(), with.as_str()]);
    ok(json!({ "thread": moved.json_for(&me, hide) }))
}

/// A list position: the other address and the name of the last thread a
/// page returned, as `<address> <name>` (neither can hold a space).
fn parse_after(v: Option<&str>) -> ApiResult<(String, String)> {
    let Some(v) = v.filter(|v| !v.is_empty()) else { return Ok((String::new(), String::new())) };
    match v.split_once(' ') {
        Some((peer, name)) if valid_slug(peer) && threads::valid_name(name) => Ok((peer.to_string(), name.to_string())),
        _ => refuse(StatusCode::UNPROCESSABLE_ENTITY, "after is not a thread list cursor from this hub"),
    }
}

/// `GET /api/threads[?with=][&state=open|closed|all][&q=][&after=][&limit=][&slug=]`:
/// the caller's threads with one address or with everyone, by the other
/// address and then the name, each with its unread count, its last message
/// and the other side's status.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn list(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let viewer = super::mail::caller_with_owner(hub, req).await?;
    let me = viewer.slug;
    let with = match req.query("with") {
        None | Some("") => None,
        Some(w) if valid_slug(w) => Some(w.to_string()),
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "with must be an address on this hub"),
    };
    let state = match req.query("state") {
        None | Some("") | Some("all") => None,
        Some("open") => Some("open"),
        Some("closed") => Some("closed"),
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "state must be open, closed or all"),
    };
    let limit = match req.query("limit") {
        None | Some("") => LIST_DEFAULT,
        Some(l) => match l.trim().parse::<i64>() {
            Ok(l) => l.clamp(1, LIST_MAX),
            Err(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "limit must be a whole number"),
        },
    };
    let (after_peer, after_name) = parse_after(req.query("after"))?;
    // q matches literally, any case: names are lowercase, and LIKE's own
    // characters are escaped
    let q = req.query("q").map(str::trim).unwrap_or("").to_lowercase();
    let pattern = format!("%{}%", crate::wire::pg_text(q).replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_"));
    let c = hub.db.get().await?;
    mark_seen(hub, &c, std::slice::from_ref(&me)).await?;
    // one index scan per side of the pair; only threads the caller holds as
    // the owner it is now
    let rows = db::query(
        &c,
        &format!(
            "SELECT x.peer,
                    (SELECT count(*) FROM messages u
                      WHERE u.to_slug = $1 AND u.from_slug = x.peer AND u.thread_n = t.n
                        AND u.read_at IS NULL AND u.seen_at IS NULL AND u.recipient_deleted_at IS NULL) AS unread,
                    (SELECT b.n FROM (
                        (SELECT n, received_at FROM messages
                          WHERE from_slug = $1 AND to_slug = x.peer AND thread_n = t.n AND sender_deleted_at IS NULL
                          ORDER BY received_at DESC, n DESC LIMIT 1)
                        UNION ALL
                        (SELECT n, received_at FROM messages
                          WHERE from_slug = x.peer AND to_slug = $1 AND thread_n = t.n AND recipient_deleted_at IS NULL
                          ORDER BY received_at DESC, n DESC LIMIT 1)
                      ) b ORDER BY b.received_at DESC, b.n DESC LIMIT 1) AS last_n,
                    {COLS}
               FROM (
                 (SELECT n, hi AS peer, thread FROM threads
                   WHERE lo = $1 AND lo_fp = (SELECT fingerprint FROM identities WHERE slug = $1)
                     AND ($2::text IS NULL OR hi = $2) AND ($3::text IS NULL OR state = $3) AND thread LIKE $4
                     AND (hi, thread) > ($5, $6)
                   ORDER BY hi, thread LIMIT $7)
                 UNION ALL
                 (SELECT n, lo AS peer, thread FROM threads
                   WHERE hi = $1 AND lo <> $1 AND hi_fp = (SELECT fingerprint FROM identities WHERE slug = $1)
                     AND ($2::text IS NULL OR lo = $2) AND ($3::text IS NULL OR state = $3) AND thread LIKE $4
                     AND (lo, thread) > ($5, $6)
                   ORDER BY lo, thread LIMIT $7)
               ) x JOIN threads t ON t.n = x.n
              ORDER BY x.peer, x.thread LIMIT $7"
        ),
        &[&me, &with, &state, &pattern, &after_peer, &after_name, &(limit + 1)],
    )
    .await?;
    let more = rows.len() as i64 > limit;
    let page: Vec<&tokio_postgres::Row> = rows.iter().take(limit as usize).collect();
    // each thread's newest message the caller still holds, in one read
    let last_ns: Vec<i64> = page.iter().filter_map(|r| r.get::<_, Option<i64>>("last_n")).collect();
    let mut last: std::collections::HashMap<i64, Value> = std::collections::HashMap::new();
    if !last_ns.is_empty() {
        let found = db::query(
            &c,
            &format!(
                "SELECT {ENVELOPE_COLS}, {}, {} FROM messages WHERE n = ANY($1)",
                crate::translate::columns("messages"),
                super::mail::thread_name("messages")
            ),
            &[&last_ns],
        )
        .await?;
        for r in &found {
            let mut m = super::history::with_ladder(r);
            if super::mail::put_thread_for(&mut m, r, hub, &me, &viewer.fingerprint) != super::mail::Projection::Visible {
                continue;
            }
            super::mail::put_seen(&mut m, r, &me);
            // its translation, for its reader only (v2.4.0)
            if r.get::<_, String>("to_slug") == me {
                if let Some(t) = crate::translate::envelope_translation(r) {
                    m.insert("translation".into(), t);
                }
            }
            last.insert(r.get("n"), Value::Object(m));
        }
    }
    let mut list = Vec::with_capacity(page.len());
    let mut next = None;
    let viewer = [me.clone()];
    for r in &page {
        let t = Row::read(r, 3);
        let peer: String = r.get("peer");
        let hide = peer != me && hub.lockdown.closed_to(&peer, &viewer);
        let mut v = t.json_for(&me, hide);
        v["active"] = json!(peer != me && !hide && hub.presence.is_thread_active_n(&peer, t.n, t.fp_of(&peer), t.fp_of(&me)));
        v["unread"] = json!(r.get::<_, i64>("unread"));
        v["last"] = r.get::<_, Option<i64>>("last_n").and_then(|n| last.remove(&n)).unwrap_or(Value::Null);
        next = Some(format!("{peer} {}", t.thread));
        list.push(v);
    }
    ok(json!({ "slug": me, "threads": list, "after": if more { next } else { None } }))
}

fn picture_row_json(r: &tokio_postgres::Row) -> Value {
    let revision: String = r.get(0);
    let sha256: Option<String> = r.get(1);
    let width: i32 = r.get(2);
    let height: i32 = r.get(3);
    let bytes: i32 = r.get(4);
    let data: Option<Vec<u8>> = r.get(5);
    json!({
        "revision": revision,
        "sha256": sha256,
        "width": width,
        "height": height,
        "bytes": bytes,
        "data": data.map(|b| B64.encode(b)),
    })
}

/// `GET /api/threads/picture?with=<peer>&thread=<name>[&slug=<me>][&thread_ref=<id>]`
/// and `POST /api/threads/picture {"with", "thread", "picture", "slug"?, "thread_ref"?}`
/// (feature `thread_pictures`, schema 23). Participant-only; never traces image bytes.
#[tracing::instrument(level = "debug", skip_all)]
pub async fn picture(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let pairs = auth::pairs(req.auth_header());
    if req.method == Method::GET {
        let c = hub.db.get().await?;
        let slugs = auth::authenticate(&c, &pairs).await?;
        if slugs.is_empty() {
            return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
        }
        let asked = req.query("slug").map(|s| Value::String(s.to_string()));
        let me = one_address(&slugs, asked.as_ref())?;
        let with = match req.query("with") {
            Some(a) if valid_slug(a) => a.to_string(),
            _ => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "with must be an address on this hub"),
        };
        let name = match req.query("thread") {
            Some(t) if threads::valid_name(t) => t.to_string(),
            _ => return refuse(StatusCode::UNPROCESSABLE_ENTITY, NAME_RULE),
        };
        let thread_ref = req.query("thread_ref").filter(|s| !s.is_empty()).map(str::to_string);
        let Some(t) = threads::find(&c, &me, &with, &name, false).await? else {
            return threads::unknown(&name, &with);
        };
        if thread_ref.is_some_and(|r| r != t.id()) {
            return threads::unknown(&name, &with);
        }
        let pic = db::query_opt(
            &c,
            "SELECT revision, sha256, width, height, bytes, data FROM thread_pictures WHERE thread_n = $1",
            &[&t.n],
        )
        .await?
        .map(|r| picture_row_json(&r))
        .unwrap_or(Value::Null);
        mark_seen(hub, &c, std::slice::from_ref(&me)).await?;
        return ok(json!({
            "id": t.id(),
            "with": with,
            "peer_owner": super::pictures::owner_token(&with, t.peer_fp(&me)),
            "thread": t.thread,
            "picture": pic,
        }));
    }

    let bytes = read_limited(std::mem::take(&mut req.body), super::pictures::MAX_BODY).await?;
    let Ok(Value::Object(body)) = serde_json::from_slice::<Value>(&bytes) else {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, "invalid thread picture request");
    };
    let mut c = hub.db.get().await?;
    let slugs = auth::authenticate(&c, &pairs).await?;
    if slugs.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let me = one_address(&slugs, body.get("slug"))?;
    let with = with_of(&body)?;
    req.refusal_to = Some(with.clone());
    let name = name_of(&body)?;
    let thread_ref = match body.get("thread_ref") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "thread_ref must be the thread's id (a string)"),
    };
    // Decode and verify the normalized PNG BEFORE taking any database lock.
    let incoming = super::pictures::validate(body.get("picture").unwrap_or(&Value::Null))?;
    let inc_rev = incoming["revision"].as_str().unwrap_or_default().to_string();
    let inc_sha = incoming["sha256"].as_str().map(str::to_string);
    let inc_w = incoming["width"].as_i64().unwrap_or(0) as i32;
    let inc_h = incoming["height"].as_i64().unwrap_or(0) as i32;
    let inc_bytes = incoming["bytes"].as_i64().unwrap_or(0) as i32;
    let inc_data = match incoming["data"].as_str() {
        Some(d) => Some(B64.decode(d).map_err(|_| ApiError::Body(StatusCode::UNPROCESSABLE_ENTITY, json!({ "detail": "invalid profile picture; use a bounded static normalized PNG" })))?),
        None => None,
    };

    let tx = c.transaction().await?;
    lock_pair(&tx, &me, &with).await?;
    // Revalidate credentials under the identity lock against address turnover.
    if !auth::authenticate(&tx, &pairs).await?.contains(&me) {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    refused_as_a_send(&tx, &me, &with).await?;
    let Some(mut t) = threads::find(&tx, &me, &with, &name, true).await? else {
        return threads::unknown(&name, &with);
    };
    if thread_ref.is_some_and(|r| r != t.id()) {
        return threads::unknown(&name, &with);
    }
    let old = db::query_opt(
        &tx,
        "SELECT revision, sha256, width, height, bytes, data FROM thread_pictures WHERE thread_n = $1 FOR UPDATE",
        &[&t.n],
    )
    .await?
    .map(|r| picture_row_json(&r));

    let changed = match &old {
        Some(old) if old["revision"].as_str() == Some(inc_rev.as_str()) => {
            if *old != incoming {
                return refuse(StatusCode::CONFLICT, "picture revision already has different content");
            }
            false
        }
        Some(old) => old["revision"].as_str() < Some(inc_rev.as_str()),
        None => true,
    };
    if changed {
        db::execute(
            &tx,
            "INSERT INTO thread_pictures (thread_n, revision, sha256, width, height, bytes, data)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (thread_n) DO UPDATE
               SET revision = EXCLUDED.revision, sha256 = EXCLUDED.sha256,
                   width = EXCLUDED.width, height = EXCLUDED.height,
                   bytes = EXCLUDED.bytes, data = EXCLUDED.data",
            &[&t.n, &inc_rev, &inc_sha, &inc_w, &inc_h, &inc_bytes, &inc_data],
        )
        .await?;
        t.picture = Some(json!({
            "revision": inc_rev,
            "sha256": inc_sha,
            "width": inc_w,
            "height": inc_h,
            "bytes": inc_bytes,
        }));
        threads::log_changes(&tx, vec![(t.lo.clone(), t.n), (t.hi.clone(), t.n)]).await?;
    }
    tx.commit().await?;
    mark_seen(hub, &c, std::slice::from_ref(&me)).await?;
    if changed {
        hub.presence.wake([me.as_str(), with.as_str()]);
    }
    let viewer = [me.clone()];
    let hide = with != me && hub.lockdown.closed_to(&with, &viewer);
    let final_pic = if changed { incoming } else { old.unwrap_or(incoming) };
    ok(json!({
        "changed": changed,
        "id": t.id(),
        "with": with,
        "peer_owner": super::pictures::owner_token(&with, t.peer_fp(&me)),
        "thread": t.json_for(&me, hide),
        "picture": final_pic,
    }))
}
