//! Registration, the multiplexed long poll, custody (ack), send, receipts
//! and the roster: v1 `app.py`, route for route.

use std::sync::Arc;
use std::time::{Duration, Instant};

use deadpool_postgres::GenericClient;
use http::StatusCode;
use serde_json::{json, Value};

use super::sync;
use super::{ok, refuse, ApiError, ApiResult, Hub, Req};
use crate::auth;
use crate::clock;
use crate::db;
use crate::presence::Listener;
use crate::wire::{get_or, pg_text, py_iter, py_prefix, py_repr_str, py_str, py_strip, sqlite_text};

/// v1 BODY_MAX. v1 cut every body here; v2 keeps bodies whole (G6) and
/// shows v1's routes this much of a longer one, then says it continues, and
/// keeps it as the preview of a body stored in a file.
pub const BODY_MAX: usize = 20000;
/// A body up to this many bytes is kept in its row and carried whole by
/// sync and history; a longer one lives in a file fetched on demand
/// (`GET /api/messages/{id}/body`), so their answers stay small.
pub const INLINE_BODY_MAX: usize = 64 * 1024;
pub const MAX_FILES_PER_MESSAGE: usize = 10;
/// v1 POLL_CEILING: the longest a poll parks, whatever `wait` asks.
pub const POLL_CEILING: f64 = 55.0;
/// Messages one poll answer carries at most (v1 had no cap; the rest come
/// with the next poll, which returns at once while mail is queued).
pub const POLL_BATCH: i64 = 500;

pub const ENVELOPE_COLS: &str = "n, id, from_slug, to_slug, body, kind, thread_id, sent_at, received_at, state, fetched_at, delivered_at, \
                                 read_at, seen_at, attachments, reply_to, body_bytes, body_part, meta, copy_envelope, thread_n, \
                                 (copy_plan IS NOT NULL OR copy_targets IS NOT NULL) AS copy_reserved";

/// `seen_at` in an envelope (v2.8.0, feature `private_read`): when its
/// addressee marked it read on its own devices only. Told only to that
/// addressee (`asker`), never to the sender, and only once it is set.
pub fn put_seen(m: &mut serde_json::Map<String, Value>, r: &tokio_postgres::Row, asker: &str) {
    if r.get::<_, String>("to_slug") != asker {
        return;
    }
    if let Some(at) = r.try_get::<_, Option<String>>("seen_at").ok().flatten() {
        m.insert("seen_at".into(), json!(at));
    }
}

/// The name of the thread a message is filed in (v2.7.0), as the column
/// `thread_name` that `put_thread` reads. Selected only for a caller that
/// asked for thread news, so everyone else's envelopes stay as 2.6 sent
/// them (docs/v2-additions.md, "How a reader tells").
pub fn thread_name(alias: &str) -> String {
    format!("(SELECT th.thread FROM threads th WHERE th.n = {alias}.thread_n) AS thread_name")
}

/// `thread` in an envelope: the name of the thread the hub filed the
/// message in, when its row was selected with `thread_name` and it is in
/// one. `thread_id` beside it stays what the sender wrote.
pub fn put_thread(m: &mut serde_json::Map<String, Value>, r: &tokio_postgres::Row) {
    put_thread_name(m, r);
}

// A hidden row is not the viewer's. An unverifiable row might be, so a
// page that advances custody or recovery must stop before issuing a cursor.
#[derive(PartialEq, Eq)]
#[cfg_attr(not(feature = "receiver-read"), allow(dead_code))]
#[must_use]
pub(super) enum Projection {
    Visible,
    Hidden,
    Unavailable,
}

impl Projection {
    pub(super) fn on_page(self) -> ApiResult<bool> {
        match self {
            Self::Visible => Ok(true),
            Self::Hidden => Ok(false),
            Self::Unavailable => refuse(StatusCode::SERVICE_UNAVAILABLE, "mail temporarily unavailable"),
        }
    }
}

#[cfg(feature = "receiver-read")]
pub(super) fn classify(
    r: &tokio_postgres::Row, hub: &Hub, slug: &str, fp: &str,
) -> (Projection, Option<Value>) {
    let Some(env) = r.get::<_, Option<Value>>("copy_envelope") else {
        return (if r.get("copy_reserved") { Projection::Unavailable } else { Projection::Visible }, None);
    };
    let Some(fact) = super::retention::local(&env["route_facts"], hub, r.get("id")) else {
        return (Projection::Unavailable, None);
    };
    let role = if r.get::<_, &str>("from_slug") == slug {
        "from_owner"
    } else if r.get::<_, &str>("to_slug") == slug {
        "to_owner"
    } else {
        return (Projection::Hidden, None);
    };
    if fact[role] != super::pictures::owner_token(slug, fp) {
        return (Projection::Hidden, None);
    }
    if !super::retention::matches_envelope(&env, fact, r.get("thread_n"), r.get("thread_id"), &r.get("attachments")) {
        return (Projection::Unavailable, None);
    }
    // Its thread is gone, so it reads as the plain main mail it now is. The
    // signed extension would name a thread this hub no longer has.
    if super::retention::refiled(&env, r.get("thread_n"), r.get("thread_id")) {
        return (Projection::Visible, None);
    }
    (Projection::Visible, Some(env))
}

pub(super) fn put_thread_for(
    m: &mut serde_json::Map<String, Value>, r: &tokio_postgres::Row,
    _hub: &Hub, _slug: &str, _fp: &str,
) -> Projection {
    put_thread(m, r);
    #[cfg(feature = "receiver-read")]
    {
        let (status, env) = classify(r, _hub, _slug, _fp);
        if let Some(Value::Object(fields)) = env {
            // A stored extension must never replace v2 identity or body fields.
            m.extend(fields.into_iter().filter(|(k, _)| matches!(k.as_str(),
                "conversation" | "thread_ref" | "thread" | "attachments" | "content_digest" | "route_facts")));
        }
        status
    }
    #[cfg(not(feature = "receiver-read"))]
    Projection::Visible
}

pub(super) fn put_thread_name(m: &mut serde_json::Map<String, Value>, r: &tokio_postgres::Row) {
    if let Some(name) = r.try_get::<_, Option<String>>("thread_name").ok().flatten() {
        m.insert("thread".into(), json!(name));
    }
}

/// What a v1 route says after the first 20,000 characters of a longer body
/// (ruling 8 October: never a silent cut).
pub fn continues_line(total_bytes: i64) -> String {
    format!("\n\n[message continues: {total_bytes} bytes — open it in a client that supports long messages]")
}

/// The longest `reply_to` a send may carry (message ids are client-minted;
/// this only stops a reference from being used as a payload).
pub const REPLY_TO_MAX: usize = 4096;
/// The most a message's `meta` may hold, as compact JSON. It carries a
/// client's own small structure (Hubchat's question cards and multi-replies),
/// never a payload: bodies and files have their own limits.
pub const META_MAX: usize = 4096;
pub const PROFILE_NAME_MAX: usize = 48;
pub const PROFILE_ABOUT_MAX: usize = 200;

/// `^[a-z0-9][a-z0-9._-]{0,127}$`
pub fn valid_slug(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && b.len() <= 128
        && (b[0].is_ascii_lowercase() || b[0].is_ascii_digit())
        && b.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'.' | b'_' | b'-'))
}

/// The wire shape a recipient sees on poll (v1 `row_to_envelope`). A body
/// over 20,000 characters is cut there with a line saying it continues
/// (v1 clients cannot fetch the rest).
pub fn envelope(r: &tokio_postgres::Row) -> serde_json::Map<String, Value> {
    let body: String = r.get("body");
    let (shown, cut) = match r.get::<_, Option<i64>>("body_bytes") {
        // a body kept in a file: the row holds its first 20,000 characters
        Some(total) => (body + &continues_line(total), Some(total)),
        None if body.len() > BODY_MAX && body.chars().nth(BODY_MAX).is_some() => {
            let total = body.len() as i64;
            (format!("{}{}", py_prefix(&body, BODY_MAX), continues_line(total)), Some(total))
        }
        None => (body, None),
    };
    let mut m = envelope_with_body(r, shown);
    // a client that knows it can fetch the whole body (GET /api/messages/{id}/body)
    if let Some(total) = cut {
        m.insert("body_bytes".into(), json!(total));
    }
    m
}

/// The same message as v2's routes (sync, history) carry it: the whole body
/// when it is kept in the row; otherwise its first 20,000 characters and
/// `body_bytes`, the whole body's size (fetch it from
/// `GET /api/messages/{id}/body`).
pub fn envelope_v2(r: &tokio_postgres::Row) -> serde_json::Map<String, Value> {
    let mut m = envelope_with_body(r, r.get("body"));
    if let Some(total) = r.get::<_, Option<i64>>("body_bytes") {
        m.insert("body_bytes".into(), json!(total));
    }
    m
}

fn envelope_with_body(r: &tokio_postgres::Row, body: String) -> serde_json::Map<String, Value> {
    let mut m = serde_json::Map::new();
    m.insert("id".into(), json!(r.get::<_, String>("id")));
    m.insert("from".into(), json!(r.get::<_, String>("from_slug")));
    m.insert("to".into(), json!(r.get::<_, String>("to_slug")));
    m.insert("body".into(), json!(body));
    m.insert("kind".into(), json!(r.get::<_, Option<String>>("kind")));
    m.insert("thread_id".into(), json!(r.get::<_, Option<String>>("thread_id")));
    m.insert("sent_at".into(), json!(r.get::<_, Option<String>>("sent_at")));
    m.insert("received_at".into(), json!(clock::iso(r.get("received_at"))));
    m.insert("attachments".into(), r.get::<_, Value>("attachments"));
    // G3: present only when the sender set it, so v1 envelopes keep v1's keys
    if let Some(reply_to) = r.get::<_, Option<String>>("reply_to") {
        m.insert("reply_to".into(), json!(reply_to));
    }
    // the same for a client's meta, handed back as it was sent
    if let Some(meta) = r.get::<_, Option<Value>>("meta") {
        m.insert("meta".into(), meta);
    }
    m
}

/// Parse optional `"client_kinds"` boolean opt-in from a JSON request body.
/// Clients that omit it or send `false` receive pre-2.8.0 legacy kind words
/// (`"org"` / `"chat"` / `"person"`) on reads so un-upgraded clients keep
/// recognizing orgs and chats.
pub(crate) fn parse_client_kinds(v: Option<&Value>) -> ApiResult<bool> {
    match v {
        None | Some(Value::Null) | Some(Value::Bool(false)) => Ok(false),
        Some(Value::Bool(true)) => Ok(true),
        Some(_) => refuse(StatusCode::UNPROCESSABLE_ENTITY, "client_kinds must be true or false"),
    }
}

/// Query-string opt-in (`?client_kinds=1` or `?client_kinds=true`) for GET
/// roster/directory and empty-body POST poll.
pub(crate) fn wants_client_kinds_query(req: &Req) -> bool {
    matches!(req.query("client_kinds"), Some("1" | "true"))
}

/// The roster every client is sent: all registered addresses with presence.
#[tracing::instrument(level = "debug", skip_all)]
pub async fn roster(hub: &Hub, c: &impl GenericClient, client_kinds: bool) -> ApiResult<Vec<Value>> {
    let rows = db::query(c, &format!("SELECT {ROSTER_COLS} FROM identities ORDER BY slug"), &[]).await?;
    Ok(rows.iter().map(|r| roster_entry(hub, r, client_kinds)).collect())
}

/// The `last_seen` everyone is shown: an Invisible person's held at the
/// moment they chose it (schema 12), so it does not move on with their calls.
macro_rules! shown_seen {
    () => {
        "CASE WHEN identities.status = 'invisible' THEN COALESCE(identities.status_since, identities.last_seen) ELSE identities.last_seen END"
    };
}
pub const SHOWN_SEEN: &str = shown_seen!();

/// The `active_at` everyone is shown (v2.6.0). An Invisible person's is
/// held as it is: nothing writes it while they stay Invisible
/// (`sync::active_ended`).
macro_rules! shown_active {
    () => {
        "identities.active_at"
    };
}
pub const SHOWN_ACTIVE: &str = shown_active!();

const ROSTER_COLS: &str = concat!("slug, org_name, username, blurb, ", shown_seen!(), ", kind,
    (SELECT v - 'data' FROM hub_meta WHERE k = 'profile_picture:' || identities.slug || ':' || identities.fingerprint), fingerprint, language, ",
    shown_active!(), ", name_at, about_at, kind_at");

/// One roster row as v1 sent it (presence from this process).
pub fn roster_entry(hub: &Hub, r: &tokio_postgres::Row, client_kinds: bool) -> Value {
    let v = roster_json(hub, &r.get::<_, String>(0), r.get(1), r.get(2), r.get(3), r.get(4), r.get(5), r.get(6), r.get(7), r.get(8), r.get(9), client_kinds);
    with_times(v, r.get(10), r.get(11), r.get(12))
}

/// v2.6.1 / v2.8.0: when the name, about line and kind were set (unix
/// milliseconds, or null for not known), so each device keeps the newest
/// (crate::profile_times).
pub fn with_times(mut v: Value, name_at: Option<i64>, about_at: Option<i64>, kind_at: Option<i64>) -> Value {
    v["name_at"] = json!(name_at);
    v["about_at"] = json!(about_at);
    v["kind_at"] = json!(kind_at);
    v
}

pub fn roster_json(
    hub: &Hub,
    slug: &str,
    org_name: String,
    username: String,
    blurb: String,
    last_seen: Option<chrono::DateTime<chrono::Utc>>,
    kind: String,
    picture: Option<Value>,
    fingerprint: String,
    language: Option<String>,
    active_at: Option<chrono::DateTime<chrono::Utc>>,
    client_kinds: bool,
) -> Value {
    let shown_kind = if client_kinds {
        if kind.is_empty() { crate::kinds::DEFAULT_KIND.to_string() } else { kind }
    } else {
        crate::kinds::legacy_kind(&kind).into_owned()
    };
    let mut value = json!({
        "slug": slug,
        "org_name": org_name,
        "username": username,
        "blurb": blurb,
        "online": hub.presence.online(slug),
        // v2.3.0: online, but busy (`crate::presence`), and Do not disturb
        // (a part of busy while online)
        "busy": hub.presence.busy(slug),
        "dnd": hub.presence.dnd(slug),
        "last_seen": last_seen.map(clock::iso),
        "kind": shown_kind,
        // v2.6.0 / v2.8.0: active now (device in use or declared active), and
        // when it was last active, symmetric across all kinds
        "active": hub.presence.active(slug),
        "active_at": active_at.map(clock::iso),
    });
    if let Some(picture) = picture { value["picture"] = picture; }
    // v2.4.0 / v2.8.0: reading language, symmetric across all kinds
    if let Some(l) = language.filter(|l| !l.is_empty()) { value["language"] = json!(l); }
    value["picture_owner"] = json!(super::pictures::owner_token(slug,&fingerprint));
    value
}

/// Every credential a request proves, with the device that signed it when
/// one did (G5). Read before the future starts, as `authed`.
pub(super) fn authed_callers<'a>(hub: &'a Hub, req: &Req) -> impl std::future::Future<Output = ApiResult<Vec<auth::Caller>>> + Send + 'a {
    authed_callers_of(hub, auth::pairs(req.auth_header()))
}

/// `authed_callers` for credentials already read (the stream keeps its own).
pub(crate) fn authed_callers_of<'a>(hub: &'a Hub, pairs: Vec<auth::Pair>) -> impl std::future::Future<Output = ApiResult<Vec<auth::Caller>>> + Send + 'a {
    async move {
        if pairs.is_empty() {
            return Ok(Vec::new());
        }
        let c = hub.db.get().await?;
        Ok(auth::authenticate_callers(&c, &pairs).await?)
    }
}

/// The one address a v2 GET or DELETE acts for (`?slug=` when the header
/// signs in several). The request is read before the future starts, so the
/// future does not borrow it.
pub(super) fn caller<'a>(hub: &'a Hub, req: &Req) -> impl std::future::Future<Output = ApiResult<String>> + Send + 'a {
    let auth = caller_with_owner(hub, req);
    async move { Ok(auth.await?.slug) }
}

pub(super) fn caller_with_owner<'a>(hub: &'a Hub, req: &Req) -> impl std::future::Future<Output = ApiResult<auth::Caller>> + Send + 'a {
    let asked = req.query("slug").map(|s| Value::String(s.to_string()));
    let auth = authed_callers(hub, req);
    async move {
        let callers = auth.await?;
        let slugs: Vec<_> = callers.iter().map(|c| c.slug.clone()).collect();
        if slugs.is_empty() {
            return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
        }
        let me = one_address(&slugs, asked.as_ref())?;
        match callers.into_iter().find(|c| c.slug == me) {
            Some(c) => Ok(c),
            None => refuse(StatusCode::UNAUTHORIZED, "no valid org credentials"),
        }
    }
}

/// The one address a v2 call acts for: the `slug` asked for, which the
/// header must sign in, or else the only address it signs in.
pub(crate) fn one_address(slugs: &[String], asked: Option<&Value>) -> ApiResult<String> {
    match asked {
        Some(Value::String(s)) if slugs.contains(s) => Ok(s.clone()),
        Some(Value::Null) | None => {
            let mut distinct = slugs.to_vec();
            distinct.sort();
            distinct.dedup();
            if distinct.len() != 1 {
                return refuse(StatusCode::UNPROCESSABLE_ENTITY, "several addresses signed in: name the one to use (slug)");
            }
            Ok(distinct.remove(0))
        }
        Some(_) => refuse(StatusCode::UNAUTHORIZED, "no valid credentials for that address"),
    }
}

/// One address's roster row, if it is registered.
pub async fn roster_one(hub: &Hub, c: &impl GenericClient, slug: &str, client_kinds: bool) -> ApiResult<Option<Value>> {
    let row = db::query_opt(c, &format!("SELECT {ROSTER_COLS} FROM identities WHERE slug = $1"), &[&slug]).await?;
    Ok(row.map(|r| roster_entry(hub, &r, client_kinds)))
}

/// v1 `_mark_seen`: the last authenticated call, in memory (presence) and
/// in the roster's `last_seen`.
#[tracing::instrument(level = "debug", skip(hub, c), ret(level = "debug"), err(level = "debug", Debug))]
pub async fn mark_seen(hub: &Hub, c: &impl GenericClient, slugs: &[String]) -> ApiResult<()> {
    if slugs.is_empty() {
        return Ok(());
    }
    hub.presence.mark_seen(slugs);
    let mut sorted: Vec<&str> = slugs.iter().map(String::as_str).collect();
    sorted.sort_unstable();
    sorted.dedup();
    db::execute(c, "UPDATE identities SET last_seen = $1 WHERE slug = ANY($2)", &[&clock::now(), &sorted]).await?;
    Ok(())
}

/// The authenticated slugs of a request. The header is read before the
/// returned future starts, so the future does not borrow the request (whose
/// body is not `Sync`).
pub(super) fn authed<'a>(hub: &'a Hub, req: &Req) -> impl std::future::Future<Output = ApiResult<Vec<String>>> + Send + 'a {
    authed_pairs(hub, auth::pairs(req.auth_header()))
}

/// `authed` for credentials already read (the stream keeps its own).
pub(crate) fn authed_pairs<'a>(hub: &'a Hub, pairs: Vec<auth::Pair>) -> impl std::future::Future<Output = ApiResult<Vec<String>>> + Send + 'a {
    async move {
        if pairs.is_empty() {
            return Ok(Vec::new());
        }
        let c = hub.db.get().await?;
        Ok(auth::authenticate(&c, &pairs).await?)
    }
}

fn str_field(body: &serde_json::Map<String, Value>, key: &str) -> String {
    get_or(body, key).map(py_str).unwrap_or_default()
}

fn crash<T>(what: &str) -> ApiResult<T> {
    Err(ApiError::Internal(anyhow::anyhow!("{what}")))
}

// ------------------------------------------------------------------ register

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn register(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let body = req.json_object().await?;
    let slug = py_strip(&str_field(&body, "slug")).to_string();
    if !valid_slug(&slug) {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, "malformed slug");
    }
    // the secret arrives in the auth header, never in the body or URL
    let secret = auth::register_secret(req.auth_header(), &slug);
    if secret.is_empty() {
        return refuse(
            StatusCode::UNAUTHORIZED,
            "registration requires X-Org-Auth: <slug>:<secret> for the slug being registered",
        );
    }
    let fp = auth::fingerprint(&secret);
    let asked_kind = match body.get("kind") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => match crate::kinds::parse_kind(s) {
            Ok(k) => k,
            Err(why) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, why),
        },
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "kind must be a string"),
    };
    let client_kinds = parse_client_kinds(body.get("client_kinds"))?;
    let org_name = pg_text(str_field(&body, "org_name"));
    let username = pg_text(str_field(&body, "username"));
    let blurb = pg_text(str_field(&body, "blurb"));
    // v2.6.1 / v2.8.0: when display fields and kind were set (crate::profile_times)
    let time = |key: &str| crate::profile_times::parse(body.get(key)).or_else(|why| refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("{key}: {why}")));
    let (name_at, about_at, kind_at) = (time("name_at")?, time("about_at")?, time("kind_at")?);
    // v2.6.0: a lockdown to apply with the registration (review I4: a new
    // address is never reachable before its lockdown)
    let lock_change = match body.get("lockdown") {
        None | Some(Value::Null) => None,
        Some(Value::Object(o)) => Some(super::lockdown::parse(o, &slug)?),
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "lockdown must be an object"),
    };
    let mut lock_applied = false;
    let mut c = hub.db.get().await?;
    let mut changed = false;
    for _ in 0..3 {
        let row = db::query_opt(
            &c,
            "SELECT fingerprint, org_name, username, blurb, kind, shared_key_enabled, name_at, about_at, kind_at FROM identities WHERE slug = $1",
            &[&slug],
        )
        .await?;
        let Some(row) = row else {
            // first write wins the address
            let tx = c.transaction().await?;
            sync::roster_lock(&tx).await?;
            let now = clock::now();
            let ms = now.timestamp_millis();
            let (n_at, a_at, k_at) = (name_at.map(|t| t.min(ms)), about_at.map(|t| t.min(ms)), kind_at.map(|t| t.min(ms)));
            let initial_kind = asked_kind.as_deref().unwrap_or(crate::kinds::DEFAULT_KIND);
            let created_by_token_id: Option<&str> = req.hub_token.as_ref().map(|t| t.id.as_str());
            let inserted = db::execute(
                &tx,
                "INSERT INTO identities (slug, fingerprint, org_name, username, blurb, registered_at, last_seen, kind, name_at, about_at, kind_at, created_by_token_id)
                 VALUES ($1, $2, $3, $4, $5, $6, $6, $7, $8, $9, $10, $11) ON CONFLICT (slug) DO NOTHING",
                &[&slug, &fp, &org_name, &username, &blurb, &now, &initial_kind, &n_at, &a_at, &k_at, &created_by_token_id],
            )
            .await?;
            let mut reg_lock_wake: Vec<String> = Vec::new();
            if let (1, Some(ch)) = (inserted, &lock_change) {
                reg_lock_wake = super::lockdown::apply(&tx, &slug, &fp, ch).await?;
                lock_applied = true;
            }
            // v2.7.0 / v2.9.0: threads and reaction logs belong to their owners.
            // A previous owner's go with this claim, in the same transaction, and
            // the other side of each thread is told; this owner's are kept.
            // v2.11.0: so does its feed state; its staged feed uploads' bytes
            // go after the commit
            let mut feed_files: Vec<String> = Vec::new();
            let removed = if inserted == 1 {
                crate::reactions::owner_changed(&tx, &slug, &fp).await?;
                feed_files = crate::feeds::owner_changed(&tx, &slug, &fp).await?;
                crate::threads::owner_changed(&tx, &slug, &fp).await?
            } else {
                Default::default()
            };
            tx.commit().await?;
            removed.done(hub);
            for id in &feed_files {
                if let Some(p) = crate::blobs::blob_path(&hub.cfg.blob_dir(), id) {
                    let _ = tokio::fs::remove_file(p).await;
                }
            }
            if !reg_lock_wake.is_empty() {
                hub.presence.wake(reg_lock_wake.iter().map(String::as_str));
            }
            if inserted == 1 {
                changed = true;
                break;
            }
            continue; // claimed in between: whose is it?
        };
        let stored: String = row.get(0);
        if !auth::ct_eq(stored.as_bytes(), fp.as_bytes()) {
            return refuse(StatusCode::FORBIDDEN, "slug is owned by another identity");
        }
        // registering is a use of the shared secret, which stops working once
        // the address turns it off or rotates its identity key (G5)
        if !row.get::<_, bool>(5) {
            return refuse(StatusCode::UNAUTHORIZED, "this address no longer accepts its shared secret");
        }
        // re-registration refreshes display fields and kind symmetrically
        // across all kinds (crate::profile_times); one that changes nothing
        // leaves the roster's order alone
        let stored_kind: String = row.get(4);
        let stored_kind_at: Option<i64> = row.get(8);
        let now_ms = crate::profile_times::now_ms();
        let field = |stored: String, stored_at: Option<i64>, sent: &str, sent_at: Option<i64>| {
            match crate::profile_times::decide(&stored, stored_at, Some(sent), sent_at, now_ms) {
                crate::profile_times::Outcome::Set(at) => (sent.to_string(), at),
                _ => (stored, stored_at),
            }
        };
        let kind_field = |stored: String, stored_at: Option<i64>| {
            match crate::profile_times::decide_kind(&stored, stored_at, asked_kind.as_deref(), kind_at, now_ms) {
                crate::profile_times::Outcome::Set(at) => (asked_kind.clone().unwrap_or(stored), at),
                _ => (stored, stored_at),
            }
        };
        let (name_now, name_at_now) = field(row.get(1), row.get(6), &org_name, name_at);
        let (blurb_now, about_at_now) = field(row.get(3), row.get(7), &blurb, about_at);
        let (kind_now, kind_at_now) = kind_field(stored_kind.clone(), stored_kind_at);
        if (row.get::<_, String>(1), row.get::<_, String>(2), row.get::<_, String>(3)) == (name_now.clone(), username.clone(), blurb_now.clone())
            && (row.get::<_, Option<i64>>(6), row.get::<_, Option<i64>>(7), stored_kind_at) == (name_at_now, about_at_now, kind_at_now)
            && kind_now == stored_kind
        {
            break;
        }
        let tx = c.transaction().await?;
        sync::roster_lock(&tx).await?;
        // decided again on the row as locked: another device's profile change
        // may have landed since the read above
        let Some(locked) = db::query_opt(&tx, "SELECT org_name, blurb, kind, name_at, about_at, kind_at FROM identities WHERE slug = $1 AND fingerprint = $2 FOR UPDATE", &[&slug, &fp]).await? else {
            continue; // removed in between: claim it again
        };
        let (name_now, name_at_now) = field(locked.get(0), locked.get(3), &org_name, name_at);
        let (blurb_now, about_at_now) = field(locked.get(1), locked.get(4), &blurb, about_at);
        let (kind_now, kind_at_now) = kind_field(locked.get(2), locked.get(5));
        let updated = db::execute(
            &tx,
            "UPDATE identities SET org_name = $2, username = $3, blurb = $4, kind = $6, name_at = $7, about_at = $8, kind_at = $9, roster_seq = nextval('roster_seq')
              WHERE slug = $1 AND fingerprint = $5",
            &[&slug, &name_now, &username, &blurb_now, &fp, &kind_now, &name_at_now, &about_at_now, &kind_at_now],
        )
        .await?;
        tx.commit().await?;
        if updated == 1 {
            changed = true;
            break;
        }
        // removed in between: claim it again
    }
    if changed {
        hub.presence.roster_changed();
    }
    // v2.6.0: blocks belong to their owner. A previous owner's go; this
    // owner's (set before it left) count again.
    let stale = db::execute(&c, "DELETE FROM blocks WHERE blocker = $1 AND blocker_fp <> $2", &[&slug, &fp]).await?;
    let before = hub.blocks.of(&slug);
    let now_blocks = hub.blocks.reload(&c, &slug).await?;
    if stale > 0 || *before != now_blocks {
        let mut woke: Vec<&str> = vec![slug.as_str()];
        woke.extend(before.iter().chain(now_blocks.iter()).map(String::as_str));
        hub.presence.wake_sync(woke);
    }
    // v2.6.0: a lockdown too (a previous owner's goes; this owner's counts
    // again), applied now when it came with this registration and was not
    // applied with the insert
    let mut lock_wake: Vec<String> = Vec::new();
    if let (false, Some(ch)) = (lock_applied, &lock_change) {
        let tx = c.transaction().await?;
        if db::query_opt(&tx, "SELECT 1 FROM identities WHERE slug = $1 AND fingerprint = $2 FOR UPDATE", &[&slug, &fp]).await?.is_some() {
            lock_wake = super::lockdown::apply(&tx, &slug, &fp, ch).await?;
        }
        tx.commit().await?;
    }
    let stale = db::execute(&c, "DELETE FROM lockdowns WHERE address = $1 AND owner_fp <> $2", &[&slug, &fp]).await?;
    let before = hub.lockdown.of(&slug);
    let now_lock = hub.lockdown.reload(&c, &slug).await?;
    if stale > 0 || before != now_lock {
        db::execute(&c, "UPDATE identities SET roster_seq = nextval('roster_seq') WHERE slug = $1", &[&slug]).await?;
        hub.presence.roster_changed();
    }
    if !lock_wake.is_empty() {
        hub.presence.wake(lock_wake.iter().map(String::as_str));
    }
    mark_seen(hub, &c, std::slice::from_ref(&slug)).await?;
    let mut roster = roster(hub, &c, client_kinds).await?;
    hub.lockdown.mask_all(&mut roster, std::slice::from_ref(&slug));
    // v2.6.0: its own lockdown as it stands, so a client re-applies at once
    // what it finds missing
    let lockdown = super::lockdown::answer(&c, &slug).await?;
    hub.routes.signal();
    ok(json!({ "ok": true, "name": hub.cfg.hub_name, "version": crate::VERSION, "retention_days": hub.cfg.retention_days, "roster": roster, "lockdown": lockdown }))
}

// ---------------------------------------------------------------- unregister

/// The polite exit: an authenticated client removes its own roster row(s).
/// Queued mail ages out through retention; the same secret re-mints the same
/// address later.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn unregister(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let slugs = authed(hub, req).await?;
    if slugs.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials in X-Org-Auth");
    }
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    sync::roster_lock(&tx).await?;
    let gone = sync::leave(&tx, &slugs).await?;
    tx.commit().await?;
    hub.routes.offline(&gone);
    for s in &slugs {
        hub.presence.forget(s);
        // v2.6.0: its blocks stop counting while it is gone
        let had = hub.blocks.of(s);
        hub.blocks.forget(s);
        // and its lockdown (lists naming it keep it: user answer 7)
        hub.lockdown.forget(s);
        hub.presence.wake_sync(had.iter().map(String::as_str));
    }
    if !gone.is_empty() {
        hub.presence.roster_changed();
    }
    ok(json!({ "unregistered": slugs }))
}

// ---------------------------------------------------------------------- poll

/// One long poll carries, for every org whose credentials it presents: the
/// queued mail (until acked), the receipts its senders are owed (each pushed
/// once), and the roster.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn poll(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    // query parameters are validated before the handler body, as in FastAPI
    let wait = req.query_float("wait", 25.0)?;
    let query_ck = wants_client_kinds_query(req);
    // v2.7.0 / v2.8.0 / v2.9.0: a poll that asks for thread news, reaction news,
    // cancel news, or canonical client kinds says so in a JSON body. A poll never
    // read its body before: no body, or one that is not a JSON object, is the poll
    // it always was.
    // (v2.11.0: or feed news, `feeds`)
    let (threads, reactions, cancels, feeds, body_ck, route_body) = {
        let body = std::mem::take(&mut req.body);
        match super::read_limited(body, POLL_BODY_MAX).await {
            Ok(bytes) => match serde_json::from_slice::<Value>(&bytes) {
                Ok(Value::Object(mut o)) => {
                    let ck = parse_client_kinds(o.get("client_kinds"))?;
                    (o.remove("threads"), o.remove("reactions"), o.remove("cancels"), o.remove("feeds"), ck, o)
                }
                _ => (None, None, None, None, false, serde_json::Map::new()),
            },
            Err(_) => (None, None, None, None, false, serde_json::Map::new()),
        }
    };
    let guard = Some(hub.tokens.guard(req.hub_token.as_ref()));
    poll_core(hub, auth::pairs(req.auth_header()), wait, threads, reactions, cancels, feeds, query_ck || body_ck, guard, route_body).await
}

/// The largest body a poll reads (its thread cursors; anything larger is
/// ignored, as every poll body was before 2.7.0).
const POLL_BODY_MAX: usize = 256 * 1024;

/// The thread cursors a poll sent (`threads`: `{"<slug>": "<cursor>"}` for
/// polling addresses of its own), or None for a poll that did not ask.
fn poll_threads(slugs: &[String], threads: Option<Value>) -> ApiResult<Option<Vec<(String, i64)>>> {
    let bad = || refuse(StatusCode::UNPROCESSABLE_ENTITY, "threads must be an object of this poll's own addresses and their thread cursors");
    match threads {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(o)) => {
            let mut asked = Vec::with_capacity(o.len());
            for (slug, cursor) in &o {
                if !cursor.is_string() {
                    return bad();
                }
                // an address this poll's credentials did not prove is left
                // out of the answer, as its mail is: one stale credential of
                // several does not cost the others their poll (review
                // 2026-12-04, MH-3). A poll that names none of its own is
                // refused.
                if slugs.contains(slug) {
                    asked.push((slug.clone(), crate::threads::parse_cursor(cursor)?));
                }
            }
            if asked.is_empty() && !o.is_empty() {
                return bad();
            }
            asked.sort();
            Ok(Some(asked))
        }
        Some(_) => bad(),
    }
}

/// The reaction cursors a poll sent (`reactions`: `{"<slug>": "<cursor>"}` for
/// polling addresses of its own), or None for a poll that did not ask.
fn poll_reactions(slugs: &[String], reactions: Option<Value>) -> ApiResult<Option<Vec<(String, i64)>>> {
    let bad = || refuse(StatusCode::UNPROCESSABLE_ENTITY, "reactions must be an object of this poll's own addresses and their reaction cursors");
    match reactions {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(o)) => {
            let mut asked = Vec::with_capacity(o.len());
            for (slug, cursor) in &o {
                if !cursor.is_string() {
                    return bad();
                }
                if slugs.contains(slug) {
                    asked.push((slug.clone(), crate::reactions::parse_cursor(cursor)?));
                }
            }
            if asked.is_empty() && !o.is_empty() {
                return bad();
            }
            asked.sort();
            Ok(Some(asked))
        }
        Some(_) => bad(),
    }
}

/// The feed news cursors a poll sent (`feeds`: `{"<slug>": "<cursor>"}` for
/// polling addresses of its own, v2.11.0), or None for a poll that did not
/// ask. Unproved addresses are left out; a map naming none of its own is 422.
fn poll_feeds(slugs: &[String], feeds: Option<Value>) -> ApiResult<Option<Vec<(String, crate::feeds::news::Cursor)>>> {
    let bad = || refuse(StatusCode::UNPROCESSABLE_ENTITY, "feeds must be an object of this poll's own addresses and their feed news cursors");
    match feeds {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(o)) => {
            let mut asked = Vec::with_capacity(o.len());
            for (slug, cursor) in &o {
                if !cursor.is_string() {
                    return bad();
                }
                if slugs.contains(slug) {
                    asked.push((slug.clone(), crate::feeds::news::parse_cursor(cursor)?));
                }
            }
            if asked.is_empty() {
                return bad();
            }
            asked.sort_by(|a, b| a.0.cmp(&b.0));
            Ok(Some(asked))
        }
        Some(_) => bad(),
    }
}

/// Cancel tombstones carried by one `/api/poll` answer per asking address.
const CANCEL_NEWS_BATCH: usize = 200;

/// Recipient cancel news for one cancel-aware `/api/poll` address (v2.9.0).
struct CancelNews {
    cursor: i64,
    ids: Vec<String>,
    more: bool,
    reset: bool,
    bootstrapped: bool,
}

impl CancelNews {
    fn any(&self) -> bool {
        !self.ids.is_empty() || self.more || self.reset || self.bootstrapped
    }

    fn json(&self) -> Value {
        let mut o = json!({
            "ids": self.ids,
            "cursor": self.cursor.to_string(),
            "more": self.more,
        });
        if self.reset {
            o["reset"] = json!(true);
        }
        o
    }
}

/// The cancel cursors a cancel-aware poll sent (`cancels`: `{"<slug>": "<cursor>"}`
/// where `""` bootstraps to the current head and digits resume after that seq),
/// or None for a legacy poll that did not opt in.
fn poll_cancels(slugs: &[String], cancels: Option<Value>) -> ApiResult<Option<Vec<(String, Option<i64>)>>> {
    let bad = || refuse(StatusCode::UNPROCESSABLE_ENTITY, "cancels must be an object of this poll's own addresses and their cancel cursors");
    match cancels {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(o)) => {
            let mut asked = Vec::with_capacity(o.len());
            for (slug, cursor) in &o {
                let Some(s) = cursor.as_str() else {
                    return bad();
                };
                let parsed = if s.is_empty() {
                    None
                } else if s.len() <= 18 && s.bytes().all(|b| b.is_ascii_digit()) {
                    let Ok(n) = s.parse::<i64>() else { return bad() };
                    Some(n)
                } else {
                    return bad();
                };
                if slugs.contains(slug) {
                    asked.push((slug.clone(), parsed));
                }
            }
            if asked.is_empty() && !o.is_empty() {
                return bad();
            }
            asked.sort();
            Ok(Some(asked))
        }
        Some(_) => bad(),
    }
}

/// Whether `slug` is still registered under the authenticated owner fingerprint
/// `expected_fp`. Used before continuing or answering parked calls so address
/// turnover can never deliver another owner's data or touch their presence.
pub(crate) async fn owner_matches(c: &impl GenericClient, slug: &str, expected_fp: &str) -> Result<bool, tokio_postgres::Error> {
    Ok(db::query_opt(c, "SELECT fingerprint FROM identities WHERE slug = $1", &[&slug])
        .await?
        .is_some_and(|r| auth::ct_eq(r.get::<_, String>(0).as_bytes(), expected_fp.as_bytes())))
}

/// The subset of `slugs` still registered under their authenticated owner
/// fingerprints (`owner_fps`). Any address that unregistered or changed owner
/// since authentication drops out.
pub(super) async fn still_owned(
    c: &impl GenericClient,
    slugs: &[String],
    owner_fps: &std::collections::HashMap<String, String>,
) -> Result<std::collections::HashSet<String>, tokio_postgres::Error> {
    if slugs.is_empty() {
        return Ok(std::collections::HashSet::new());
    }
    let rows = db::query(c, "SELECT slug, fingerprint FROM identities WHERE slug = ANY($1)", &[&slugs]).await?;
    let mut live = std::collections::HashSet::with_capacity(rows.len());
    for r in rows {
        let slug: String = r.get(0);
        let current_fp: String = r.get(1);
        if owner_fps.get(&slug).is_some_and(|authed_fp| auth::ct_eq(current_fp.as_bytes(), authed_fp.as_bytes())) {
            live.insert(slug);
        }
    }
    Ok(live)
}

/// `POST /api/poll` without its HTTP shell: the credentials, the wait,
/// (v2.7.0) the thread cursors, (v2.9.0) the reaction cursors and optional
/// cancel cursors, answered as the route answers (the stream calls this too, v2.5.0).
pub(crate) async fn poll_core(
    hub: &Arc<Hub>,
    pairs: Vec<auth::Pair>,
    wait: f64,
    threads: Option<Value>,
    reactions: Option<Value>,
    cancels: Option<Value>,
    feeds: Option<Value>,
    client_kinds: bool,
    guard: Option<crate::tokens::TokenGuard>,
    route_body: serde_json::Map<String, Value>,
) -> ApiResult {
    let callers = authed_callers_of(hub, pairs).await?;
    if callers.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials in X-Org-Auth");
    }
    let mut slugs: Vec<String> = Vec::with_capacity(callers.len());
    let mut owner_fps: std::collections::HashMap<String, String> = std::collections::HashMap::with_capacity(callers.len());
    for caller in &callers {
        owner_fps.entry(caller.slug.clone()).or_insert_with(|| caller.fingerprint.clone());
        slugs.push(caller.slug.clone());
    }
    let mut asked = poll_threads(&slugs, threads)?;
    let mut asked_rx = poll_reactions(&slugs, reactions)?;
    let mut asked_cancels = poll_cancels(&slugs, cancels)?;
    let mut asked_feeds = poll_feeds(&slugs, feeds)?;
    let wait = if wait.is_nan() { 0.0 } else { wait.clamp(0.0, POLL_CEILING) };
    #[cfg(mh_copies)]
    let updates = super::route_news::Request::poll(hub, &callers, route_body.get("route_updates").filter(|_| hub.copies_on()))?;
    let mut exchange = crate::receiver_routes::Exchange::new(hub, true);
    for caller in callers {
        exchange.add(&caller.slug, &caller.fingerprint, caller.device.as_deref(), guard.as_ref(), &route_body);
    }
    drop(route_body);
    let deadline = Instant::now() + Duration::from_secs_f64(exchange.wait(wait));
    let parked = hub.presence.park(&slugs);
    // dropped before it answers, the client hung up (v2.0.2: gone soon)
    let answer = async {
        loop {
            if let Some(g) = &guard {
                g.check_now(hub).map_err(crate::tokens::TokenRefusal::into_api_error)?;
            }
            // Re-verify every authenticated owner before touching presence
            // slots or reading data: if an address unregistered or changed
            // owner while parked, drop it (or 401 if none remain) so a
            // former owner never receives a replacement owner's threads/mail
            // and never recreates a presence slot for an unregistered slug.
            {
                let c = hub.db.get().await?;
                let live = still_owned(&c, &slugs, &owner_fps).await?;
                slugs.retain(|s| live.contains(s));
                if let Some(a) = asked.as_mut() {
                    a.retain(|(s, _)| live.contains(s));
                }
                if let Some(a) = asked_rx.as_mut() {
                    a.retain(|(s, _)| live.contains(s));
                }
                if let Some(a) = asked_cancels.as_mut() {
                    a.retain(|(s, _)| live.contains(s));
                }
                if let Some(a) = asked_feeds.as_mut() {
                    a.retain(|(s, _)| live.contains(s));
                }
                if slugs.is_empty() {
                    return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials in X-Org-Auth");
                }
            }
            let slots = hub.presence.slots_for(&slugs);
            let listener = Listener::new(&slots);
            #[cfg(mh_copies)]
            let route_ready = updates.ready(hub).await?;
            #[cfg(not(mh_copies))]
            let route_ready = false;
            let (messages, receipts, news, rx_news, c_news) =
                poll_check(hub, &slugs, &owner_fps, asked.as_deref(), asked_rx.as_deref(), asked_cancels.as_deref()).await?;
            let news = asked.is_some().then_some(news);
            let rx_news = asked_rx.is_some().then_some(rx_news);
            let c_news = asked_cancels.is_some().then_some(c_news);
            let thread_news = news.as_ref().is_some_and(|n| n.iter().any(|x| x.1.any()));
            let reaction_news = rx_news.as_ref().is_some_and(|n| n.iter().any(|x| x.1.any()));
            let cancel_news = c_news.as_ref().is_some_and(|n| n.iter().any(|x| x.1.any()));
            // v2.11.0: the feed news after the mail, for a poll that asked
            let f_news = match &asked_feeds {
                Some(a) => {
                    let c = hub.db.get().await?;
                    let mut out = Vec::with_capacity(a.len());
                    for (slug, after) in a {
                        if let Some(fp) = owner_fps.get(slug) {
                            out.push((slug.clone(), crate::feeds::news::news(&c, slug, fp, after).await?));
                        }
                    }
                    Some(out)
                }
                None => None,
            };
            let feed_news = f_news.as_ref().is_some_and(|n| n.iter().any(|x| x.1.any()));
            if !messages.is_empty() || !receipts.is_empty() || thread_news || reaction_news || cancel_news || feed_news || Instant::now() >= deadline || route_ready || exchange.news().await {
                if let Some(g) = &guard {
                    g.check_now(hub).map_err(crate::tokens::TokenRefusal::into_api_error)?;
                }
                return poll_answer(hub, &slugs, &owner_fps, messages, receipts, news, rx_news, c_news, f_news, client_kinds).await;
            }
            tokio::select! {
                (code, detail) = async {
                    match &guard {
                        Some(g) => g.terminated(hub).await,
                        None => std::future::pending().await,
                    }
                } => {
                    return Err(ApiError::Body(
                        StatusCode::FORBIDDEN,
                        json!({ "detail": detail, "code": code }),
                    ));
                }
                _ = listener.wait() => {}
                _ = exchange.changed() => {}
                _ = tokio::time::sleep_until(deadline.into()) => {
                    if let Some(g) = &guard {
                        g.check_now(hub).map_err(crate::tokens::TokenRefusal::into_api_error)?;
                    }
                    return poll_answer(hub, &slugs, &owner_fps, Vec::new(), Vec::new(), news, rx_news, c_news, f_news, client_kinds).await;
                }
                _ = hub.shutdown.cancelled() => return poll_answer(hub, &slugs, &owner_fps, Vec::new(), Vec::new(), news, rx_news, c_news, f_news, client_kinds).await,
            }
        }
    }
    .await;
    parked.finish();
    let mut out = answer?;
    // Poll may already have claimed mail. A failed optional read must
    // leave the normal answer intact and the caller's old cursor usable.
    #[cfg(mh_copies)]
    if updates.finish(hub, &mut out).await.is_err() {
        tracing::warn!("route metadata temporarily unavailable");
    }
    if hub.routes_on() {
        exchange.finish(&mut out).await;
        if let Some(g) = &guard {
            g.check_now(hub).map_err(crate::tokens::TokenRefusal::into_api_error)?;
        }
    }
    ok(out)
}

/// What is waiting for these addresses: their queued mail, the receipts
/// their senders are owed, and for a poll that asked, each asking address's
/// thread news (v2.7.0), reaction news (v2.9.0), and cancel news (v2.9.0)
/// after its cursors.
#[tracing::instrument(level = "debug", skip(hub, owner_fps))]
async fn poll_check(
    hub: &Hub,
    slugs: &[String],
    owner_fps: &std::collections::HashMap<String, String>,
    asked: Option<&[(String, i64)]>,
    asked_rx: Option<&[(String, i64)]>,
    asked_cancels: Option<&[(String, Option<i64>)]>,
) -> ApiResult<(
    Vec<Value>,
    Vec<(String, Value)>,
    Vec<(String, crate::threads::News)>,
    Vec<(String, crate::reactions::News)>,
    Vec<(String, CancelNews)>,
)> {
    let c = hub.db.get().await?;
    #[cfg(feature = "receiver-read")]
    let mut c = c;
    // For cancel-aware pollers bootstrapping (`""`), capture each slug's
    // `mailbox_heads.seq` BEFORE querying `messages` so a concurrent cancel of
    // a message returned by this poll lands strictly AFTER the returned cursor.
    let mut boot_heads: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
    let mut cancel_slugs: Vec<String> = Vec::new();
    if let Some(cs) = asked_cancels {
        cancel_slugs.reserve(cs.len());
        for (slug, after) in cs {
            cancel_slugs.push(slug.clone());
            if after.is_none() {
                let head: i64 = db::query_one(
                    &c,
                    "SELECT COALESCE((SELECT seq FROM mailbox_heads WHERE slug = $1), 0)",
                    &[slug],
                )
                .await?
                .get(0);
                boot_heads.insert(slug.clone(), head);
            }
        }
    }
    // v2.7.0: `thread` in the envelope, for a poll that asked.
    // v2.9.0 (`cancel_send`): lock queued rows in message order (`ORDER BY n FOR UPDATE`)
    // so `/api/poll` and `POST /api/messages/{id}/cancel` serialize cleanly. Legacy
    // `/api/poll` clients (not in `cancel_slugs`) stamp `polled_at` so unsend closes
    // at delivery; cancel-aware poll clients leave `polled_at` unset so unsend stays
    // open until `read_at` (or `delivered_no_read_receipts`).
    let thread_col = if asked.is_some() { format!(", {}", thread_name("messages")) } else { String::new() };
    #[cfg(feature = "receiver-read")]
    let messages = super::retention::poll(hub, &mut c, slugs, owner_fps, &cancel_slugs, &thread_col).await?;
    #[cfg(not(feature = "receiver-read"))]
    let msgs = db::query(
        &c,
        &format!(
            "WITH due AS (
                SELECT n FROM messages WHERE state = 'queued' AND to_slug = ANY($1)
                 ORDER BY received_at, n LIMIT {POLL_BATCH}),
              locked AS (
                SELECT n AS ln FROM messages WHERE n IN (SELECT n FROM due) AND state = 'queued'
                 ORDER BY n FOR UPDATE),
              updated AS (
                UPDATE messages
                   SET polled_at = CASE WHEN messages.to_slug = ANY($3) THEN messages.polled_at ELSE COALESCE(messages.polled_at, $2) END
                  FROM locked WHERE messages.n = locked.ln AND messages.state = 'queued'
                RETURNING {ENVELOPE_COLS}{thread_col})
             SELECT * FROM updated ORDER BY received_at, n"
        ),
        &[&slugs, &clock::now(), &cancel_slugs],
    )
    .await?;
    #[cfg(not(feature = "receiver-read"))]
    let messages = msgs.iter().map(|r| {
        let mut m = envelope(r);
        put_thread(&mut m, r);
        Value::Object(m)
    }).collect();
    // claimed and marked pushed in one statement: two parked polls for the
    // same sender can never both answer with the same receipt. Loss-tolerant
    // by design, as in v1: a dropped response self-heals at the next change.
    let owed = db::query(
        &c,
        "WITH owed AS (
            UPDATE messages SET receipts_pushed = true
             WHERE NOT receipts_pushed AND from_slug = ANY($1)
             RETURNING n, id, from_slug, fetched_at, delivered_at, read_at)
         SELECT from_slug, id, fetched_at, delivered_at, read_at FROM owed ORDER BY from_slug, n",
        &[&slugs],
    )
    .await?;
    // the mail is read first and the thread, reaction & cancel news after it, so
    // the news of a message's thread, reactions or cancel is in this answer or a
    // subsequent one without gaps
    let mut news = Vec::new();
    for (slug, after) in asked.unwrap_or_default() {
        if let Some(fp) = owner_fps.get(slug) {
            news.push((slug.clone(), crate::threads::news(hub, &c, slug, fp, *after).await?));
        }
    }
    let mut rx_news = Vec::new();
    for (slug, after) in asked_rx.unwrap_or_default() {
        if let Some(fp) = owner_fps.get(slug) {
            rx_news.push((slug.clone(), crate::reactions::news(&c, slug, fp, *after).await?));
        }
    }
    let mut c_news = Vec::new();
    for (slug, after_opt) in asked_cancels.unwrap_or_default() {
        match after_opt {
            None => {
                let cursor = boot_heads.get(slug).copied().unwrap_or(0);
                c_news.push((
                    slug.clone(),
                    CancelNews { cursor, ids: Vec::new(), more: false, reset: false, bootstrapped: true },
                ));
            }
            Some(after) => {
                let cur_head: i64 = db::query_one(
                    &c,
                    "SELECT COALESCE((SELECT seq FROM mailbox_heads WHERE slug = $1), 0)",
                    &[slug],
                )
                .await?
                .get(0);
                let reset = *after > cur_head;
                let from = if reset { 0 } else { *after };
                let rows = db::query(
                    &c,
                    &format!(
                        "SELECT seq, deleted_id
                           FROM mailbox_log
                          WHERE slug = $1 AND seq > $2 AND deleted_id IS NOT NULL AND deleted_from IS NOT NULL
                          ORDER BY seq LIMIT {}",
                        CANCEL_NEWS_BATCH + 1
                    ),
                    &[slug, &from],
                )
                .await?;
                let more = rows.len() > CANCEL_NEWS_BATCH;
                let page = &rows[..rows.len().min(CANCEL_NEWS_BATCH)];
                let ids: Vec<String> = page.iter().map(|r| r.get::<_, String>(1)).collect();
                let cursor = if more {
                    page.last().map(|r| r.get::<_, i64>(0)).unwrap_or(from)
                } else {
                    page.last().map(|r| r.get::<_, i64>(0)).unwrap_or(from).max(cur_head)
                };
                c_news.push((
                    slug.clone(),
                    CancelNews { cursor, ids, more, reset, bootstrapped: false },
                ));
            }
        }
    }
    let receipts = owed
        .iter()
        .map(|r| {
            let from_slug: String = r.get(0);
            let fetched: Option<chrono::DateTime<chrono::Utc>> = r.get(2);
            let delivered: Option<String> = r.get(3);
            let read: Option<String> = r.get(4);
            let state = if read.as_deref().map(|s| !s.is_empty()).unwrap_or(false) {
                "read"
            } else if delivered.as_deref().map(|s| !s.is_empty()).unwrap_or(false) {
                "delivered"
            } else if fetched.is_some() {
                "fetched"
            } else {
                "received"
            };
            (
                from_slug,
                json!({
                    "id": r.get::<_, String>(1),
                    "state": state,
                    "fetched_at": fetched.map(clock::iso),
                    "delivered_at": delivered,
                    "read_at": read,
                }),
            )
        })
        .collect();
    Ok((messages, receipts, news, rx_news, c_news))
}

#[tracing::instrument(level = "debug", skip_all)]
#[allow(clippy::too_many_arguments)]
async fn poll_answer(
    hub: &Hub,
    slugs: &[String],
    owner_fps: &std::collections::HashMap<String, String>,
    messages: Vec<Value>,
    receipts: Vec<(String, Value)>,
    news: Option<Vec<(String, crate::threads::News)>>,
    rx_news: Option<Vec<(String, crate::reactions::News)>>,
    c_news: Option<Vec<(String, CancelNews)>>,
    f_news: Option<Vec<(String, crate::feeds::news::News)>>,
    client_kinds: bool,
) -> ApiResult<Value> {
    let c = hub.db.get().await?;
    // Discard any address whose owner changed or unregistered while this poll
    // was pending; if none remain, discard the reply (401) before marking seen
    // or building thread/presence output.
    let live = still_owned(&c, slugs, owner_fps).await?;
    let active_slugs: Vec<String> = slugs.iter().filter(|s| live.contains(s.as_str())).cloned().collect();
    if active_slugs.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials in X-Org-Auth");
    }
    let messages: Vec<Value> = messages
        .into_iter()
        .filter(|m| m.get("to").and_then(Value::as_str).is_some_and(|s| live.contains(s)))
        .collect();
    let receipts: Vec<Value> = receipts
        .into_iter()
        .filter(|(from, _)| live.contains(from.as_str()))
        .map(|(_, v)| v)
        .collect();
    let news = news.map(|ns| ns.into_iter().filter(|(s, _)| live.contains(s.as_str())).collect::<Vec<_>>());
    let rx_news = rx_news.map(|ns| ns.into_iter().filter(|(s, _)| live.contains(s.as_str())).collect::<Vec<_>>());
    let c_news = c_news.map(|ns| ns.into_iter().filter(|(s, _)| live.contains(s.as_str())).collect::<Vec<_>>());
    let f_news = f_news.map(|ns| ns.into_iter().filter(|(s, _)| live.contains(s.as_str())).collect::<Vec<_>>());
    mark_seen(hub, &c, &active_slugs).await?;
    let mut roster = roster(hub, &c, client_kinds).await?;
    // v2.6.0 (lockdown review 5): one roster serves every polling address,
    // so an address in lockdown shows its presence only when it lists them
    // all
    hub.lockdown.mask_all_strict(&mut roster, &active_slugs);
    let mut out = json!({
        "name": hub.cfg.hub_name,
        "version": crate::VERSION,
        "now": clock::now().timestamp_millis(),
        "messages": messages,
        "receipts": receipts,
        "roster": roster,
    });
    // v2.6.0: while any address on the hub is in lockdown, for each polling
    // address, every address in lockdown as it sees it (`{}` when none);
    // and each polling address's own lockdown when it has one. A poll
    // answer is whole, so on a hub that lists `lockdown` a missing `locked`
    // means no address is in lockdown (an answer with none stays as 2.5's)
    if hub.lockdown.any() {
        let mut per = serde_json::Map::new();
        for s in &active_slugs {
            per.insert(s.clone(), Value::Object(hub.lockdown.view(std::slice::from_ref(s))));
        }
        out["locked"] = Value::Object(per);
        let mut own = serde_json::Map::new();
        for s in &active_slugs {
            if let Some(l) = hub.lockdown.of(s) {
                own.insert(s.clone(), crate::lockdown::own(Some(&l)));
            }
        }
        if !own.is_empty() {
            out["lockdown"] = Value::Object(own);
        }
    }
    // v2.6.0: for each polling address that blocks anyone or is blocked,
    // whom it blocks and who blocks it (Orgtree polls; the user's 19:06Z
    // "Show it in their DM" holds for orgs too). Left out when there is
    // none, so such an answer is as before.
    let mut blocking = serde_json::Map::new();
    for s in &active_slugs {
        let (mine, by) = (hub.blocks.of(s), hub.blocks.by(s));
        if !mine.is_empty() || !by.is_empty() {
            blocking.insert(s.clone(), json!({ "blocks": *mine, "blocked_by": *by }));
        }
    }
    if !blocking.is_empty() {
        out["blocking"] = Value::Object(blocking);
    }
    // v2.7.0 / v2.8.0: for a poll that asked, each asking address's thread news
    // and live per-thread active peers (`thread_active`), scoped strictly to
    // the owner fingerprint established at authentication (never re-read from a
    // replacement owner).
    if let Some(news) = news {
        let mut threads = serde_json::Map::new();
        let mut thread_active = serde_json::Map::new();
        for (slug, n) in &news {
            threads.insert(slug.clone(), n.json());
            let live_threads = match owner_fps.get(slug) {
                Some(fp) => {
                    let cand = hub.presence.thread_active_entries_for(slug, fp, &hub.lockdown);
                    crate::threads::filter_live_for_viewer(&c, slug, fp, cand).await?
                }
                None => std::collections::BTreeMap::new(),
            };
            thread_active.insert(slug.clone(), json!(live_threads));
        }
        out["threads"] = Value::Object(threads);
        out["thread_active"] = Value::Object(thread_active);
    }
    if let Some(rx_news) = rx_news {
        let mut reactions = serde_json::Map::new();
        for (slug, n) in &rx_news {
            reactions.insert(slug.clone(), n.json());
        }
        out["reactions"] = Value::Object(reactions);
    }
    if let Some(c_news) = c_news {
        let mut cancels = serde_json::Map::new();
        for (slug, n) in &c_news {
            cancels.insert(slug.clone(), n.json());
        }
        out["cancels"] = Value::Object(cancels);
    }
    // v2.11.0: each asking address's feed news
    if let Some(f_news) = f_news {
        let mut feeds = serde_json::Map::new();
        for (slug, n) in &f_news {
            feeds.insert(slug.clone(), n.json());
        }
        out["feeds"] = Value::Object(feeds);
    }
    Ok(out)
}

// ----------------------------------------------------------------------- ack

/// Custody transfer: the recipient persisted the mail. Only the addressee may
/// ack; a second ack is a no-op.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn ack(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let body = req.json_object().await?;
    let Ok(items) = py_iter(body.get("ids")) else { return crash("ack: `ids` is not iterable") };
    // an id PostgreSQL cannot hold matches no stored message
    let ids: Vec<String> = items.iter().map(py_str).filter(|i| !i.contains('\0')).collect();
    let cancel_send = matches!(body.get("cancel_send"), Some(Value::Bool(true)));
    let callers = authed_callers(hub, req).await?;
    let slugs: Vec<_> = callers.iter().map(|who| who.slug.clone()).collect();
    if slugs.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let c = hub.db.get().await?;
    #[cfg(feature = "receiver-read")]
    let mut c = c;
    #[cfg(feature = "receiver-read")]
    let rows = super::retention::claim(hub, &mut c, &callers,
        super::retention::Claim::Ack(&slugs, &ids, cancel_send)).await?;
    // rows locked in message order, as every writer of message rows does.
    // Cancel-aware poll clients pass `cancel_send: true` so `polled_at` stays
    // NULL and unsend remains open until `read_at` (or `delivered_no_read_receipts`).
    #[cfg(not(feature = "receiver-read"))]
    let rows = db::query(
        &c,
        "WITH due AS (
            SELECT n FROM messages WHERE id = ANY($2) AND state = 'queued' AND to_slug = ANY($3) ORDER BY n FOR UPDATE)
         UPDATE messages m
            SET state = 'fetched',
                fetched_at = $1,
                polled_at = CASE WHEN $4 THEN m.polled_at ELSE COALESCE(m.polled_at, $1) END,
                receipts_pushed = false
           FROM due WHERE m.n = due.n AND m.state = 'queued'
         RETURNING m.from_slug",
        &[&clock::now(), &ids, &slugs, &cancel_send],
    )
    .await?;
    mark_seen(hub, &c, &slugs).await?;
    let senders: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
    hub.presence.wake(senders.iter().map(String::as_str));
    ok(json!({ "acked": rows.len() }))
}

// ---------------------------------------------------------------------- send

/// Idempotent on the client-minted id: a retry answers `duplicate: true`
/// with the ORIGINAL `received_at`, and the first payload wins. The 200 IS
/// the "received" receipt.
///
/// `POST /api/send`: the message is in the main conversation. Its
/// `thread_id` is opaque text kept in the envelope, as it was in 2.6, even
/// when it equals a thread's name (docs/v2-additions.md, "Sending into a
/// thread").
pub async fn send(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    send_core(hub, req, false).await
}

/// `POST /api/threads/send` (v2.7.0): the same send, into the thread its
/// `thread_id` names. A thin entry: everything a send is happens in
/// `send_core`. An older hub has no such route, so a message meant for a
/// thread is never accepted there as a plain one.
pub async fn send_named(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    send_core(hub, req, true).await
}

/// The one send every message goes through. `named`: the message goes into
/// the thread `thread_id` names, which must exist (never made by a send); a
/// new message reopens it when it is closed.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
async fn send_core(hub: &Arc<Hub>, req: &mut Req, named: bool) -> ApiResult {
    let body = req.object(true).await?;
    let to = py_strip(&str_field(&body, "to")).to_string();
    // the recipient this send names, for the request log line if the hub
    // refuses it (dispatch logs it with the refusal's detail; never the body)
    req.refusal_to = Some(to.clone());
    let callers = authed_callers(hub, req).await?;
    let frm = get_or(&body, "from").map(py_str).unwrap_or_else(|| callers.first().map(|c| c.slug.clone()).unwrap_or_default());
    let Some(_sender) = callers.iter().find(|c| c.slug == frm) else {
        return refuse(StatusCode::UNAUTHORIZED, "sender credentials required");
    };
    // A receiver must never acknowledge an explicit copy as an ordinary v2 send.
    let receiver_only = cfg!(feature = "receiver-read") && !hub.copies_on();
    if receiver_only && body.contains_key("copy") {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, "direct copy sends disabled");
    }
    let copying = hub.copies_on() && body.contains_key("copy");
    // v2.7.0: the thread a named send goes into, checked before anything is
    // written
    let into_thread = if named {
        match body.get("thread_id") {
            Some(Value::String(t)) if crate::threads::valid_name(t) => Some(t.clone()),
            None | Some(Value::Null) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "thread_id is required: the thread's name"),
            Some(_) => {
                return refuse(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "thread_id must be a thread's name: 1 to 64 characters, lowercase letters and digits in groups joined by single hyphens",
                )
            }
        }
    } else {
        None
    };
    // v2.6.0: a sender an address in lockdown does not list is refused
    // before its body touches the disk (review M4); the decision is made
    // again inside the transaction below. A retry of mail accepted before
    // the lockdown stays accepted.
    // In a receiver-only build a retained copy is a taken ID, never a
    // legacy retry. Apply this at both lookups so neither can skip refusal.
    if hub.lockdown.stops(&frm, &to) {
        let c = hub.db.get().await?;
        let mid = get_or(&body, "id").map(py_str).unwrap_or_default();
        let retry_sql = if receiver_only {
            "SELECT 1 FROM messages WHERE id = $1 AND from_slug = $2 AND to_slug = $3 AND copy_envelope IS NULL"
        } else {
            "SELECT 1 FROM messages WHERE id = $1 AND from_slug = $2 AND to_slug = $3"
        };
        let known = !mid.is_empty()
            && db::query_opt(&c, retry_sql, &[&mid, &frm, &to]).await?.is_some();
        if !known {
            if let Some(b) = crate::blocks::refusal(&c, &frm, &to).await? {
                return Err(ApiError::Body(StatusCode::FORBIDDEN, b));
            }
            if let Some(b) = crate::lockdown::refusal(&c, &frm, &to).await? {
                return Err(ApiError::Body(StatusCode::FORBIDDEN, b));
            }
        }
    }
    #[cfg(mh_copies)]
    let copy = super::copies::Request::parse(hub, _sender, &body, named).await?;
    let proof = super::files::token(_sender);
    // G6: the body is kept whole. One too long for its row goes to a file
    // first (or comes from an upload, `body_part`), before any lock is held.
    let mut long = match body.get("body_part") {
        None | Some(Value::Null) => {
            let text = pg_text(str_field(&body, "body"));
            if text.len() > INLINE_BODY_MAX {
                Some(LongBody::write(hub, &frm, text).await?)
            } else {
                None
            }
        }
        Some(Value::String(part)) => {
            if body.get("body").is_some_and(|b| !b.is_null() && b != &json!("")) {
                return refuse(StatusCode::UNPROCESSABLE_ENTITY, "give body or body_part, not both");
            }
            let uploaded = LongBody::uploaded(hub, &frm, &proof, part).await;
            #[cfg(mh_copies)]
            let uploaded = uploaded.map_err(|err| match err {
                ApiError::Http(StatusCode::UNPROCESSABLE_ENTITY, _) if copying => super::copies::invalid(),
                other => other,
            });
            Some(uploaded?)
        }
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "body_part must be an upload id (a string)"),
    };
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    // the recipient's row is locked for the length of this short
    // transaction: per recipient, commit order is received_at order.
    // For thread sends, lock both sender and recipient in address order
    // (same order as `api/threads.rs::lock_pair`) so `touch_active_in_tx`
    // serializes its lockdown check with the sender's concurrent lockdown edits.
    if to.contains('\0') {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("no org registered as {}", py_repr_str(&to)));
    }
    // Legacy requests can also name protected uploads. Lock both parties
    // in the same order before binding any new private attachment.
    let protect = hub.copies_on()
        && (long.is_some() || body.get("attachments").and_then(Value::as_array).is_some_and(|a| !a.is_empty()));
    if (into_thread.is_some() || copying || protect) && frm != to {
        let both: &[&str] = &[frm.as_str(), to.as_str()];
        let rows = db::query(&tx, "SELECT slug FROM identities WHERE slug = ANY($1) ORDER BY slug FOR UPDATE", &[&both]).await?;
        if !rows.iter().any(|r| r.get::<_, String>(0) == frm) {
            return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
        }
        if !rows.iter().any(|r| r.get::<_, String>(0) == to) {
            return refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("no org registered as {}", py_repr_str(&to)));
        }
    } else {
        let known = db::query_opt(&tx, "SELECT 1 FROM identities WHERE slug = $1 FOR UPDATE", &[&to]).await?.is_some();
        if !known {
            return refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("no org registered as {}", py_repr_str(&to)));
        }
    }
    // v2.7.0: the thread's row, held until commit: a close, a removal and
    // this send are each ordered before or after one another
    let thread = match &into_thread {
        Some(name) => crate::threads::find(&tx, &frm, &to, name, true).await?,
        None => None,
    };
    let thread_n = thread.as_ref().map(|t| t.n);
    let mid = get_or(&body, "id").map(py_str).unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
    if mid.contains('\0') {
        // v1 stored it; PostgreSQL cannot, and stripping could collide
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, "message id contains a NUL character");
    }
    let Ok(items) = py_iter(body.get("attachments")) else { return crash("send: `attachments` is not iterable") };
    let att_ids: Vec<String> = items.iter().map(py_str).collect();
    if att_ids.len() > MAX_FILES_PER_MESSAGE {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("at most {MAX_FILES_PER_MESSAGE} attachments"));
    }
    let lookup: Vec<String> = att_ids.iter().filter(|a| !a.contains('\0')).cloned().collect();
    let mut locking = lookup.clone();
    if let Some(LongBody { uploaded: true, part, .. }) = &long {
        if lookup.contains(part) {
            return refuse(StatusCode::UNPROCESSABLE_ENTITY, "body_part is also listed as an attachment");
        }
        locking.push(part.clone());
    }
    let recipient = if protect {
        if !owner_matches(&tx, &frm, &_sender.fingerprint).await? {
            return refuse(StatusCode::UNAUTHORIZED, "sender changed");
        }
        let r = db::query_one(&tx, "SELECT fingerprint FROM identities WHERE slug=$1", &[&to]).await?;
        Some(super::pictures::owner_token(&to, r.get(0)))
    } else { None };
    // Same lock order as cancellation. Never hold a blob row while
    // waiting on an existing message.
    let prior = db::query_opt(&tx, "SELECT from_slug, to_slug, thread_n, copy_envelope, copy_plan FROM messages WHERE id = $1 FOR UPDATE", &[&mid]).await?;
    let known = prior.as_ref().is_some_and(|r| {
        r.get::<_, String>(0) == frm
            && r.get::<_, String>(1) == to
            && r.get::<_, Option<i64>>(2) == thread_n
            && (into_thread.is_none() || thread_n.is_some())
            && (!receiver_only || r.get::<_, Option<Value>>(3).is_none())
    });
    let taken = prior.is_some() && !known;
    let rows = db::query(
        &tx,
        "SELECT id, name, bytes, owner_slug, message_id, upload_owner, name_tainted, verified_sha256 FROM attachments WHERE id = ANY($1) ORDER BY id FOR UPDATE",
        &[&locking],
    )
    .await?;
    #[cfg(mh_copies)]
    if let Some(request) = &copy {
        request.payload.check_locked(&rows, _sender, known.then_some(mid.as_str()))?;
    }
    for r in &rows {
        if let Some(saved) = r.get::<_, Option<&str>>("upload_owner") {
            if saved != proof || recipient.is_none() || r.get::<_,&str>("owner_slug") != frm {
                // a listed file is refused in v1's words; the long text's part has none
                let id: &str = r.get("id");
                return refuse(StatusCode::UNPROCESSABLE_ENTITY, match att_ids.iter().any(|a| a == id) {
                    true => format!("unknown attachment {}", py_repr_str(id)),
                    false => "unknown upload".into(),
                });
            }
        }
    }
    if let Some(LongBody { uploaded: true, part, .. }) = &long {
        let Some(r) = rows.iter().find(|r| r.get::<_, &str>(0) == part && r.get::<_, &str>(3) == frm) else {
            return refuse(StatusCode::UNPROCESSABLE_ENTITY, "unavailable body_part");
        };
        if r.get::<_, Option<&str>>(4).is_some_and(|v| !v.is_empty() && v != mid) {
            return refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("body_part {} already bound", py_repr_str(part)));
        }
    }
    let found: std::collections::HashMap<String, &tokio_postgres::Row> = rows.iter().map(|r| (r.get::<_, String>(0), r)).collect();
    let mut metas = Vec::with_capacity(att_ids.len());
    for aid in &att_ids {
        let Some(row) = found.get(aid).filter(|r| r.get::<_, String>(3) == frm) else {
            return refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("unknown attachment {}", py_repr_str(aid)));
        };
        if let Some(bound) = row.get::<_, Option<String>>(4) {
            if !bound.is_empty() && bound != mid {
                return refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("attachment {} already bound", py_repr_str(aid)));
            }
        }
        metas.push(json!({ "id": row.get::<_, String>(0), "name": row.get::<_, String>(1), "bytes": row.get::<_, i64>(2) }));
    }
    let (text, body_bytes, body_part) = match &long {
        Some(l) => (l.preview.clone(), Some(l.bytes), Some(l.part.clone())),
        None => (pg_text(str_field(&body, "body")), None, None),
    };
    let (Ok(kind), Ok(thread_id), Ok(sent_at)) =
        (sqlite_text(body.get("kind")), sqlite_text(body.get("thread_id")), sqlite_text(body.get("sent_at")))
    else {
        return crash("send: a list or object where text belongs");
    };
    let (kind, thread_id, sent_at) = (kind.map(pg_text), thread_id.map(pg_text), sent_at.map(pg_text));
    // Retire kind="request" (Mail hub 2.10.0, USER 2026-12-13 m5e6b3eefa5b3):
    // reject new sends on both /api/send and /api/threads/send; pre-existing stored rows stay untouched.
    if kind.as_deref().is_some_and(|k| k.trim().eq_ignore_ascii_case("request")) {
        return refuse(
            StatusCode::BAD_REQUEST,
            "kind \"request\" is no longer supported; send it as a message",
        );
    }
    // G3: the message this one answers, as the sender names it (never checked
    // for existence: it may be deleted, or on another hub)
    let reply_to = match body.get("reply_to") {
        None | Some(Value::Null) => None,
        Some(Value::String(r)) if r.contains('\0') => {
            return refuse(StatusCode::UNPROCESSABLE_ENTITY, "reply_to contains a NUL character");
        }
        Some(Value::String(r)) if r.chars().count() > REPLY_TO_MAX => {
            return refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("reply_to is longer than {REPLY_TO_MAX} characters"));
        }
        Some(Value::String(r)) => Some(r.clone()),
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "reply_to must be a message id (a string)"),
    };
    // a client's own small structure, stored as sent and never read here
    let meta = match body.get("meta") {
        None | Some(Value::Null) => None,
        Some(v @ Value::Object(_)) => {
            let text = serde_json::to_string(v).unwrap_or_default();
            if text.len() > META_MAX {
                return refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("meta is larger than {META_MAX} bytes"));
            }
            // PostgreSQL's jsonb cannot hold a NUL character
            if text.contains("\\u0000") {
                return refuse(StatusCode::UNPROCESSABLE_ENTITY, "meta contains a NUL character");
            }
            Some(v.clone())
        }
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "meta must be a JSON object"),
    };
    let received = clock::now();
    // a retry is answered without touching the insert: v1's INSERT OR
    // IGNORE never used up a message number, and neither does this
    // v2.6.0 (lockdown review 10): a retry is the same sender writing to the
    // same recipient; an id another message holds is no retry, and is told
    // so after the block and lockdown checks (so it reveals nothing more)
    // v2.7.0: and in the same conversation. A message id is one message in
    // one place: the same thread again, or the main conversation again
    // v2.7.0 (review 2026-12-04): the id of the thread the message was written
    // for, when the sender says it. A thread made later under the same name
    // has another id and does not take the message
    let thread_ref = match (named, body.get("thread_ref")) {
        (true, Some(Value::String(r))) => Some(r.clone()),
        (true, Some(Value::Null)) | (_, None) | (false, _) => None,
        (true, Some(_)) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "thread_ref must be the thread's id (a string)"),
    };
    if !known {
        // v2.6.0: blocking. Asked under the recipient's row lock, which a
        // block's write takes too, so a block that committed first is seen;
        // a retry of mail accepted before it stays accepted (above).
        if let Some(body) = crate::blocks::refusal(&tx, &frm, &to).await? {
            return Err(ApiError::Body(StatusCode::FORBIDDEN, body));
        }
        // v2.6.0: lockdown, asked the same way (its write takes the same
        // row lock); a block is told first
        if let Some(body) = crate::lockdown::refusal(&tx, &frm, &to).await? {
            return Err(ApiError::Body(StatusCode::FORBIDDEN, body));
        }
        #[cfg(mh_copies)]
        if copying && named && thread_ref.as_deref() != thread_n.map(crate::threads::id_of).as_deref() {
            return Err(super::copies::conflict("thread_changed"));
        }
        // v2.7.0: a thread that does not exist is refused, so a typing
        // mistake never starts a conversation
        if let (Some(name), None) = (&into_thread, &thread) {
            return crate::threads::unknown(name, &to);
        }
        // the thread of that name is another one than the sender wrote for
        if let (Some(name), Some(t), Some(r)) = (&into_thread, &thread, &thread_ref) {
            if crate::threads::id_of(t.n) != *r {
                return crate::threads::unknown(name, &to);
            }
        }
        if taken {
            #[cfg(mh_copies)]
            if copying || hub.copies_on() && prior.as_ref().is_some_and(|r| r.get::<_, Option<Value>>(3).is_some()) {
                return Err(super::copies::conflict("copy_conflict"));
            }
            return refuse(StatusCode::CONFLICT, "this message id is already used by another message");
        }
        // v2.9.0 (`cancel_send`): a late send retry never resurrects a cancelled message
        if db::query_opt(&tx, "SELECT 1 FROM cancelled_messages WHERE id = $1", &[&mid]).await?.is_some() {
            return refuse(StatusCode::CONFLICT, "this message was unsent");
        }
        // G8: the limit bounds one message, its body and files together
        let Ok(limit) = crate::blobs::attachment_limit(&hub.cfg) else {
            return refuse(StatusCode::SERVICE_UNAVAILABLE, "attachment limit configuration is invalid");
        };
        // Repetitions cost their full size. Never wrap even for a corrupt
        // stored length. Accepted replays bypass only this fresh-send cap.
        let total = metas.iter().try_fold(body_bytes.map_or(Some(text.len() as u64), |n| u64::try_from(n).ok())
            .ok_or_else(|| ApiError::Http(StatusCode::PAYLOAD_TOO_LARGE, "invalid body size".into()))?,
            |sum, m| sum.checked_add(m["bytes"].as_u64()?))
            .ok_or_else(|| ApiError::Http(StatusCode::PAYLOAD_TOO_LARGE, "message size out of range".into()))?;
        if total > limit {
            return Err(ApiError::Body(
                StatusCode::PAYLOAD_TOO_LARGE,
                json!({
                    "detail": format!("message exceeds hub limit of {limit} bytes (body and attachments come to {total})"),
                    "max_message_bytes": limit,
                }),
            ));
        }
    }
    #[cfg(mh_copies)]
    let envelope = {
        if let Some(request) = &copy {
            request.verify(&tx, _sender, &to, thread_n).await?;
        }
        if known {
            super::copies::replay(copy.as_ref(), prior.as_ref().and_then(|r| r.get(3)), prior.as_ref().and_then(|r| r.get(4)))?
        } else {
            copy.as_ref().map(|request| {
                let mut envelope = request.receipt(hub, received)?;
                // for this hub alone (`threads::state`): no answer or projection carries it
                if let Some(at) = request.written_at(received) {
                    envelope["written_at"] = json!(at.to_rfc3339());
                }
                request.payload.project(&mut envelope);
                Ok::<_,ApiError>(envelope)
            }).transpose()?
        }
    };
    #[cfg(not(mh_copies))]
    let envelope: Option<Value> = None;
    #[cfg(mh_copies)]
    let targets = match copy.as_ref().and_then(|c| c.selectors.map(|s| (c, s))) {
        Some((copy, selectors)) if !known => Some(hub.routes.targets(hub, &tx, (&frm, copy.from), (&to, copy.to), selectors).await?),
        _ => None
    };
    #[cfg(not(mh_copies))]
    let targets: Option<Value> = None;
    let inserted = if known {
        None
    } else {
        db::query_opt(
            &tx,
            "INSERT INTO messages (id, from_slug, to_slug, body, kind, thread_id, sent_at, received_at, attachments, reply_to,
                                   body_bytes, body_part, meta, thread_n, copy_envelope, copy_targets)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16) ON CONFLICT (id) DO NOTHING RETURNING n",
            &[&mid, &frm, &to, &text, &kind, &thread_id, &sent_at, &received, &Value::Array(metas), &reply_to, &body_bytes, &body_part, &meta, &thread_n, &envelope, &targets],
        )
        .await?
    };
    let fresh = inserted.is_some();
    // A concurrent different pair can win the unique ID after our lookup.
    // Never acknowledge its row or hand out an uncommitted fact.
    #[cfg(mh_copies)]
    if hub.copies_on() && !fresh && !known {
        return Err(super::copies::conflict("copy_conflict"));
    }
    let mut reopened = false;
    let mut translating = false;
    let received = if let Some(row) = inserted {
        #[cfg(mh_copies)]
        if let Some(request) = &copy {
            request.payload.publish(&tx).await?;
            db::execute(&tx, "UPDATE messages SET copy_plan=$2 WHERE id=$1", &[&mid, &request.plan()]).await?;
        }
        db::execute(&tx, "UPDATE attachments SET message_id = $1 WHERE id = ANY($2)", &[&mid, &lookup]).await?;
        if let Some(l) = &long {
            l.bind(&tx, &mid, &frm).await?;
        }
        if let Some(recipient) = &recipient {
            db::execute(&tx, "UPDATE attachments SET recipient_owner=$1 WHERE id=ANY($2) AND upload_owner IS NOT NULL",
                &[recipient,&locking]).await?;
            if let Some(LongBody { uploaded: false, part, .. }) = &long {
                #[cfg(mh_copies)]
                let digest = copy.as_ref().map(|request| &request.payload.body_hash);
                #[cfg(not(mh_copies))]
                let digest: Option<&String> = None;
                db::execute(&tx, "UPDATE attachments SET upload_owner=$2, recipient_owner=$3, verified_sha256=$4 WHERE id=$1",
                    &[part, &proof, recipient, &digest]).await?;
            }
        }
        // v2.4.0: a translation for its reader, after commit, in the worker;
        // their push wake waits for it a few seconds
        translating = crate::translate::plan(&tx, hub, &frm, &to, row.get(0), &text, body_bytes.is_some()).await?;
        // Queue only: network delivery happens after commit in the worker.
        let at = if translating {
            received + chrono::Duration::from_std(crate::translate::HOLD).unwrap_or_default()
        } else {
            clock::now()
        };
        crate::push::queue_selected(&tx, &to, at, targets.as_ref()).await?;
        // v2.7.0: a new message reopens a closed thread (a repeat of one the
        // hub already accepted never gets here); its news goes to both sides.
        // v2.8.0: sending into a thread also advances the sender's per-thread
        // `active_at` (when not Invisible) and logs thread news for the peer.
        let mut thread_log_entries: Vec<(String, i64)> = Vec::new();
        if let Some(t) = thread.as_ref() {
            // docs/multi-hub-v1.md: a copy that was still on its way when the
            // thread was closed doesn't open it again.
            #[cfg(mh_copies)]
            let late = copy.as_ref().is_some_and(|c| c.written_before(t.state_at, received));
            #[cfg(not(mh_copies))]
            let late = false;
            // reopened when it was written, not when it got here: a close
            // decided in between and heard of later still counts
            #[cfg(mh_copies)]
            let since = copy.as_ref().and_then(|c| c.written_at(received)).unwrap_or(received);
            #[cfg(not(mh_copies))]
            let since = received;
            if !t.open && !late {
                db::execute(&tx, "UPDATE threads SET state = 'open', rev = rev + 1, state_by = $2, state_at = $3 WHERE n = $1", &[&t.n, &frm, &since]).await?;
                thread_log_entries.push((t.lo.clone(), t.n));
                thread_log_entries.push((t.hi.clone(), t.n));
                reopened = true;
            }
            if let Some(peer) = crate::threads::touch_active_in_tx(&tx, &frm, t, received).await? {
                if peer != frm {
                    thread_log_entries.push((peer, t.n));
                }
            }
        }
        let mut heads = vec![frm.clone(), to.clone()];
        heads.extend(thread_log_entries.iter().map(|(s, _)| s.clone()));
        sync::lock_heads(&tx, heads).await?;
        if !thread_log_entries.is_empty() {
            crate::threads::log_changes(&tx, thread_log_entries).await?;
        }
        // G1: both sides' devices see it (last: heads are already locked in sorted order)
        sync::log_changes(&tx, vec![(frm.clone(), row.get(0)), (to.clone(), row.get(0))]).await?;
        #[cfg(mh_copies)]
        if let Some(v) = &envelope {
            super::route_news::append(&tx, hub, &mid, &v["route_facts"]).await?;
        }
        received
    } else {
        db::query_one(&tx, "SELECT received_at FROM messages WHERE id = $1", &[&mid]).await?.get(0)
    };
    tx.commit().await?;
    if let (true, Some(l)) = (fresh, long.as_mut()) {
        l.keep();
    }
    mark_seen(hub, &c, std::slice::from_ref(&frm)).await?;
    if reopened {
        hub.presence.wake([frm.as_str(), to.as_str()]);
    }
    if fresh {
        hub.presence.wake([to.as_str()]);
        if envelope.is_some() {
            hub.presence.wake([frm.as_str()]);
        } else {
            hub.presence.wake_sync([frm.as_str()]);
        }
        // v2.6.0 / v2.8.0: sending a message monotonically advances `active_at`
        // for any non-invisible kind (the message is stored: a failure here is
        // logged, the send stands)
        if let Err(e) = sent_active_at(hub, &mut c, &frm, received).await {
            tracing::warn!(error = ?e, "could not keep when sender was last active");
        }
    }
    if translating {
        hub.translate.wake.notify_one();
    }
    let mut result = json!({ "id": mid, "received_at": clock::iso(received), "duplicate": !fresh });
    if let Some(Value::Object(mut fields)) = envelope {
        fields.remove("attachments");
        fields.remove("written_at");
        result.as_object_mut().unwrap().extend(fields);
    }
    ok(result)
}

/// Any non-invisible address sent a message at `at`: monotonically advance
/// `active_at` (v2.8.0 `client_kinds`, symmetric across all kinds). Its roster
/// row goes out again via `soft_roster_changed` (devices in use hear it at
/// once, the rest with their next answer). On the send's own connection: a
/// second one, asked for while holding the first, hung the hub when as many
/// sends arrived at once as the pool has connections (v2.12.2).
async fn sent_active_at(hub: &Hub, c: &mut deadpool_postgres::Object, frm: &str, at: chrono::DateTime<chrono::Utc>) -> ApiResult<()> {
    let tx = c.transaction().await?;
    sync::roster_lock(&tx).await?;
    let moved = db::execute(
        &tx,
        "UPDATE identities SET active_at = $2, roster_seq = nextval('roster_seq')
          WHERE slug = $1 AND status <> 'invisible' AND (active_at IS NULL OR active_at < $2)",
        &[&frm, &at],
    )
    .await?;
    tx.commit().await?;
    if moved > 0 {
        hub.presence.soft_roster_changed();
    }
    Ok(())
}

/// A body too long for its row (G6): in a file under blobs/, an attachments
/// row the message binds. Either the hub wrote it from the JSON body, or the
/// sender uploaded it and named it `body_part`.
struct LongBody {
    part: String,
    bytes: i64,
    /// the first 20,000 characters, kept in the row
    preview: String,
    uploaded: bool,
    /// a file this send wrote: removed unless the message came to exist
    written: Option<crate::blobs::UploadFiles>,
}

impl LongBody {
    #[tracing::instrument(level = "debug", skip(hub, text), fields(bytes = text.len()), err(level = "debug", Debug))]
    async fn write(hub: &Hub, owner: &str, text: String) -> ApiResult<LongBody> {
        let dir = hub.cfg.blob_dir();
        tokio::fs::create_dir_all(&dir).await?;
        let part = uuid::Uuid::new_v4().simple().to_string();
        let files = crate::blobs::UploadFiles { partial: dir.join(format!("{part}.part")), final_path: dir.join(&part), committed: false };
        tokio::fs::write(&files.partial, text.as_bytes()).await?;
        tokio::fs::rename(&files.partial, &files.final_path).await?;
        tracing::debug!(owner, part, "long body written");
        Ok(LongBody { preview: py_prefix(&text, BODY_MAX).to_string(), bytes: text.len() as i64, part, uploaded: false, written: Some(files) })
    }

    /// An upload named as the body: the sender's own, not bound to another
    /// message, UTF-8 text without NUL (read through once, never whole).
    #[tracing::instrument(level = "debug", skip(hub, proof), err(level = "debug", Debug))]
    async fn uploaded(hub: &Hub, owner: &str, proof: &str, part: &str) -> ApiResult<LongBody> {
        let unknown = || refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("unknown body_part {}", py_repr_str(part)));
        if part.contains('\0') {
            return unknown();
        }
        let c = hub.db.get().await?;
        let Some(row) = db::query_opt(&c, "SELECT owner_slug, bytes FROM attachments WHERE id = $1 AND (upload_owner IS NULL OR upload_owner=$2)", &[&part,&proof]).await? else {
            return unknown();
        };
        drop(c);
        if row.get::<_, String>(0) != owner {
            return unknown();
        }
        let Some(path) = crate::blobs::blob_path(&hub.cfg.blob_dir(), part) else { return unknown() };
        let Ok(file) = tokio::fs::File::open(&path).await else { return unknown() };
        let preview = match crate::wire::read_text_preview(file, BODY_MAX).await? {
            crate::wire::TextCheck::Text(preview) => preview,
            crate::wire::TextCheck::NotUtf8 => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "body_part is not UTF-8 text"),
            crate::wire::TextCheck::Nul => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "body_part contains a NUL character"),
        };
        Ok(LongBody { part: part.to_string(), bytes: row.get(1), preview, uploaded: true, written: None })
    }

    /// Bind the body to its (new) message, inside the send's transaction.
    async fn bind(&self, tx: &impl GenericClient, mid: &str, owner: &str) -> ApiResult<()> {
        if self.uploaded {
            let n = db::execute(
                tx,
                "UPDATE attachments SET message_id = $1 WHERE id = $2 AND (message_id IS NULL OR message_id = '' OR message_id = $1)",
                &[&mid, &self.part],
            )
            .await?;
            if n == 0 {
                return refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("body_part {} already bound", py_repr_str(&self.part)));
            }
        } else {
            db::execute(
                tx,
                "INSERT INTO attachments (id, owner_slug, name, bytes, created_at, message_id) VALUES ($1, $2, 'body.txt', $3, $4, $5)",
                &[&self.part, &owner, &self.bytes, &clock::now(), &mid],
            )
            .await?;
        }
        Ok(())
    }

    fn keep(&mut self) {
        if let Some(f) = self.written.as_mut() {
            f.committed = true;
        }
    }
}

// ------------------------------------------------------------------ receipts

/// `delivered` and `read` from the recipient's side. Each is written only
/// while unset (the ladder never moves backwards) and only by the addressee;
/// other states are ignored, not refused. v2.8.0 (`private_read`): `seen`,
/// read on the addressee's own devices only. It is written while neither
/// `seen_at` nor `read_at` is set, and only the addressee's devices hear of
/// it: no change for the sender, no wake, no receipt to push.
///
/// v2.9.0 (`cancel_send`, schema 25): optional `"claim": true` performs an
/// atomic pre-delivery read claim and returns per-message `"results"` with
/// status `"read"`, `"already_read"`, `"cancelled"` (when the sender already
/// cancelled the message to this addressee; leaves `late_read_at` unset), or
/// `"not_found"`. Non-claim `"read"` receipts arriving for an already-cancelled
/// message to this addressee (e.g. after a client-side hub outage) record the
/// first `late_read_at` on `cancelled_messages`, log a warning, and surface
/// `"late_reads"` in the response rather than hiding the event.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn receipts(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let body = req.json_object().await?;
    let slugs = authed(hub, req).await?;
    if slugs.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let claim = matches!(body.get("claim"), Some(Value::Bool(true)));
    let Ok(items) = py_iter(body.get("receipts")) else { return crash("receipts: `receipts` is not iterable") };
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    let mut recorded = 0usize;
    let mut senders: Vec<String> = Vec::new();
    let mut recipients: Vec<String> = Vec::new();
    let mut changed: Vec<(String, i64)> = Vec::new();
    let mut results: Vec<Value> = Vec::new();
    let mut late_candidates: Vec<(String, String)> = Vec::new();
    enum ReceiptKind {
        Delivered { no_rr: bool },
        Read,
        Seen,
    }
    let mut todo: Vec<(String, ReceiptKind, String)> = Vec::new();
    for r in &items {
        let Value::Object(r) = r else { return crash("receipts: an entry is not an object") };
        let mid = str_field(r, "id");
        if mid.contains('\0') {
            continue; // matches no stored message
        }
        let state = str_field(r, "state");
        let kind = match state.as_str() {
            "delivered" => {
                // v2.9.0 (`cancel_send`): when the recipient has read receipts
                // OFF at delivery (`read_receipts: false`), record that so the
                // cancel window ends at delivery without any read oracle.
                let no_rr = matches!(r.get("read_receipts"), Some(Value::Bool(false)));
                ReceiptKind::Delivered { no_rr }
            }
            "read" => ReceiptKind::Read,
            "seen" => ReceiptKind::Seen,
            _ => continue,
        };
        let at = pg_text(get_or(r, "at").map(py_str).unwrap_or_else(clock::now_iso));
        todo.push((mid, kind, at));
    }
    // every row these receipts can touch is locked first, in message order
    // (the order every writer of message rows takes them in), so two devices
    // of one reader, or a receipt and a delete/cancel, cannot deadlock
    let ids: Vec<&str> = todo.iter().map(|t| t.0.as_str()).collect();
    let locked_rows = db::query(
        &tx,
        "SELECT n, id, read_at FROM messages WHERE id = ANY($1) AND to_slug = ANY($2) ORDER BY n FOR UPDATE",
        &[&ids, &slugs],
    )
    .await?;
    let mut locked_live: std::collections::HashSet<String> = std::collections::HashSet::with_capacity(locked_rows.len());
    for row in &locked_rows {
        locked_live.insert(row.get::<_, String>(1));
    }
    for (mid, kind, at) in &todo {
        let (rows, private) = match *kind {
            ReceiptKind::Delivered { no_rr } => {
                let rows = db::query(
                    &tx,
                    "UPDATE messages SET delivered_at = $1, delivered_no_read_receipts = $4, receipts_pushed = false
                      WHERE id = $2 AND delivered_at IS NULL AND to_slug = ANY($3)
                      RETURNING from_slug, to_slug, n, sender_deleted_at IS NULL, recipient_deleted_at IS NULL",
                    &[at, mid, &slugs, &no_rr],
                )
                .await?;
                if rows.is_empty() && no_rr {
                    // A second device of the recipient with read receipts OFF
                    // latches `delivered_no_read_receipts` silently (no sender
                    // wake or change log entry).
                    db::execute(
                        &tx,
                        "UPDATE messages SET delivered_no_read_receipts = true
                          WHERE id = $1 AND to_slug = ANY($2) AND delivered_at IS NOT NULL AND NOT delivered_no_read_receipts",
                        &[mid, &slugs],
                    )
                    .await?;
                }
                (rows, false)
            }
            ReceiptKind::Read => {
                let rows = db::query(
                    &tx,
                    "UPDATE messages SET read_at = $1, receipts_pushed = false
                      WHERE id = $2 AND read_at IS NULL AND to_slug = ANY($3)
                      RETURNING from_slug, to_slug, n, sender_deleted_at IS NULL, recipient_deleted_at IS NULL",
                    &[at, mid, &slugs],
                )
                .await?;
                if claim {
                    let status = if !rows.is_empty() {
                        "read"
                    } else if locked_live.contains(mid) {
                        "already_read"
                    } else {
                        let cancelled = db::query_opt(
                            &tx,
                            "SELECT 1 FROM cancelled_messages WHERE id = $1 AND to_slug = ANY($2)",
                            &[mid, &slugs],
                        )
                        .await?
                        .is_some();
                        if cancelled { "cancelled" } else { "not_found" }
                    };
                    results.push(json!({ "id": mid, "status": status }));
                } else if rows.is_empty() && !locked_live.contains(mid) {
                    late_candidates.push((mid.clone(), at.clone()));
                }
                (rows, false)
            }
            // the sender is not told: its change is never logged (`false`)
            ReceiptKind::Seen => {
                let rows = db::query(
                    &tx,
                    "UPDATE messages SET seen_at = $1
                      WHERE id = $2 AND seen_at IS NULL AND read_at IS NULL AND to_slug = ANY($3)
                      RETURNING from_slug, to_slug, n, false, recipient_deleted_at IS NULL",
                    &[at, mid, &slugs],
                )
                .await?;
                (rows, true)
            }
        };
        recorded += rows.len();
        for row in &rows {
            let (from, to, n): (String, String, i64) = (row.get(0), row.get(1), row.get(2));
            // a copy its owner deleted stays deleted (G4)
            if row.get::<_, bool>(3) {
                changed.push((from.clone(), n));
            }
            if row.get::<_, bool>(4) {
                changed.push((to.clone(), n));
            }
            // nothing wakes the sender for a private mark
            if !private {
                senders.push(from);
            }
            recipients.push(to);
        }
    }
    // Non-claim late reads on already-cancelled messages (hub outage fallback):
    // lock `cancelled_messages` in sorted `id` order AFTER `messages` (deadlock-free),
    // keep the first `late_read_at`, log loudly, and report them in `late_reads`.
    let mut late_reads: Vec<Value> = Vec::new();
    if !late_candidates.is_empty() {
        late_candidates.sort_by(|a, b| a.0.cmp(&b.0));
        late_candidates.dedup_by(|a, b| a.0 == b.0);
        for (mid, at) in &late_candidates {
            if let Some(row) = db::query_opt(
                &tx,
                "UPDATE cancelled_messages
                    SET late_read_at = COALESCE(late_read_at, $1)
                  WHERE id = $2 AND to_slug = ANY($3)
                  RETURNING from_slug, to_slug, late_read_at",
                &[at, mid, &slugs],
            )
            .await?
            {
                let from_slug: String = row.get(0);
                let to_slug: String = row.get(1);
                let recorded_at: String = row.get(2);
                tracing::warn!(
                    message_id = %mid,
                    from = %from_slug,
                    to = %to_slug,
                    late_read_at = %recorded_at,
                    "late read receipt arrived for an already-cancelled message"
                );
                late_reads.push(json!({ "id": mid, "late_read_at": recorded_at }));
            }
        }
    }
    // G1: the receipt reaches the sender's devices and the reader's other
    // devices (read on one is read on all)
    sync::log_changes(&tx, changed).await?;
    tx.commit().await?;
    mark_seen(hub, &c, &slugs).await?;
    hub.presence.wake(senders.iter().map(String::as_str));
    hub.presence.wake_sync(recipients.iter().map(String::as_str));
    let mut ans = json!({ "recorded": recorded });
    if claim {
        ans["results"] = Value::Array(results);
    }
    if !late_reads.is_empty() {
        ans["late_reads"] = Value::Array(late_reads);
    }
    ok(ans)
}

// -------------------------------------------------------------------- roster

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn roster_route(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let client_kinds = wants_client_kinds_query(req);
    let slugs = authed(hub, req).await?;
    if slugs.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let c = hub.db.get().await?;
    mark_seen(hub, &c, &slugs).await?;
    let mut roster = roster(hub, &c, client_kinds).await?;
    hub.lockdown.mask_all(&mut roster, &slugs);
    ok(json!({ "name": hub.cfg.hub_name, "version": crate::VERSION, "roster": roster }))
}

// ----------------------------------------------------------------- directory

/// Entries one directory page carries at most.
pub const DIRECTORY_MAX: i64 = 500;

/// G9: `GET /api/directory[?q=][&after=][&limit=100]` — every registered
/// address (a page at a time, by address), or those whose address, name,
/// username or about line contains `q` (any case). `after` from an answer
/// fetches the next page; it is null on the last.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn directory(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let client_kinds = wants_client_kinds_query(req);
    let q = req.query("q").map(py_strip).unwrap_or("").to_string();
    let after = req.query("after").unwrap_or("").to_string();
    let limit = match req.query("limit") {
        None | Some("") => 100,
        Some(l) => match l.trim().parse::<i64>() {
            Ok(l) => l.clamp(1, DIRECTORY_MAX),
            Err(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "limit must be a whole number"),
        },
    };
    let slugs = authed(hub, req).await?;
    if slugs.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let c = hub.db.get().await?;
    mark_seen(hub, &c, &slugs).await?;
    // q matches literally: LIKE's own characters are escaped
    let pattern = format!("%{}%", pg_text(q).replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_"));
    let rows = db::query(
        &c,
        &format!(
            "SELECT {ROSTER_COLS} FROM identities
              WHERE slug > $1
                AND (slug ILIKE $2 OR org_name ILIKE $2 OR username ILIKE $2 OR blurb ILIKE $2)
              ORDER BY slug LIMIT $3"
        ),
        &[&pg_text(after), &pattern, &(limit + 1)],
    )
    .await?;
    let more = rows.len() as i64 > limit;
    let mut entries: Vec<Value> = rows.iter().take(limit as usize).map(|r| roster_entry(hub, r, client_kinds)).collect();
    hub.lockdown.mask_all(&mut entries, &slugs);
    let next = if more { entries.last().and_then(|e| e["slug"].as_str()).map(str::to_string) } else { None };
    ok(json!({ "name": hub.cfg.hub_name, "version": crate::VERSION, "entries": entries, "after": next }))
}

// ------------------------------------------------------------------- profile

/// G2 / v2.8.0: the owner edits the display name (`name`, up to 48 characters),
/// the about line (`about`, up to 200), reading `language`, and informational
/// `kind` after registration; the roster carries them so every directory shows
/// the change at its next poll/sync. The address and username never change.
/// `org_name`/`blurb` are accepted as the same fields' roster spellings.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn profile(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let body = req.json_object_strict().await?;
    let slugs = authed(hub, req).await?;
    if slugs.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let slug = one_address(&slugs, body.get("slug"))?;
    let client_kinds = parse_client_kinds(body.get("client_kinds"))?;
    let field = |names: [&str; 2], max: usize, what: &str| -> ApiResult<Option<String>> {
        // `name` wins over its roster spelling `org_name`; a null counts as absent
        let value = names.iter().find_map(|n| body.get(*n).filter(|v| !v.is_null()));
        match value {
            None => Ok(None),
            Some(Value::String(s)) => {
                let s = pg_text(py_strip(s).to_string());
                if s.chars().count() > max {
                    return refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("{what} is longer than {max} characters"));
                }
                Ok(Some(s))
            }
            Some(_) => refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("{what} must be a string")),
        }
    };
    let name = field(["name", "org_name"], PROFILE_NAME_MAX, "name")?;
    let about = field(["about", "blurb"], PROFILE_ABOUT_MAX, "about")?;
    // v2.8.0: any address can update its informational `kind` (crate::kinds)
    let kind = match body.get("kind") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => match crate::kinds::parse_kind(s) {
            Ok(Some(k)) => Some(k),
            Ok(None) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "kind cannot be empty"),
            Err(why) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, why),
        },
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "kind must be a string"),
    };
    // v2.6.1 / v2.8.0: each field's set time; `at` stands for any field without its own
    let time = |key: &str| crate::profile_times::parse(body.get(key)).or_else(|why| refuse(StatusCode::UNPROCESSABLE_ENTITY, format!("{key}: {why}")));
    let at = time("at")?;
    let (name_at, about_at, language_at, kind_at) = (time("name_at")?.or(at), time("about_at")?.or(at), time("language_at")?.or(at), time("kind_at")?.or(at));
    // v2.4.0 / v2.8.0: the language an address reads in (a BCP 47 tag; "" for
    // none), symmetric across all kinds
    let language = match body.get("language") {
        None | Some(Value::Null) => None,
        Some(Value::String(l)) if l.is_empty() => Some(None),
        Some(Value::String(l)) if crate::translate::valid_language(l) => Some(Some(l.clone())),
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "language must be a language tag such as en, he or pt-BR, or empty for none"),
    };
    if name.is_none() && about.is_none() && language.is_none() && kind.is_none() {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, "nothing to update: give name, about, language or kind");
    }
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    let row = db::query_opt(&tx, "SELECT kind, org_name, blurb, language, name_at, about_at, language_at, kind_at FROM identities WHERE slug = $1 FOR UPDATE", &[&slug]).await?;
    let Some(row) = row else {
        // unregistered between the credential check and the update
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    };
    // v2.6.1 / v2.8.0: each field takes the sent value only when it is the
    // newest (crate::profile_times); a field that lost makes the answer `stale`
    use crate::profile_times::{decide_edit, Outcome};
    let now_ms = crate::profile_times::now_ms();
    let mut stale = false;
    let mut field_at = |stored: String, stored_at: Option<i64>, sent: Option<&str>, sent_at: Option<i64>| match decide_edit(&stored, stored_at, sent, sent_at, now_ms) {
        Outcome::Set(t) => (sent.unwrap_or_default().to_string(), t),
        Outcome::Kept { stale: s } => {
            stale |= s;
            (stored, stored_at)
        }
        Outcome::Absent => (stored, stored_at),
    };
    let stored_kind: String = row.get(0);
    let (kind_now, kind_at_now) = field_at(stored_kind.clone(), row.get(7), kind.as_deref(), kind_at);
    let (name_now, name_at_now) = field_at(row.get(1), row.get(4), name.as_deref(), name_at);
    let (about_now, about_at_now) = field_at(row.get(2), row.get(5), about.as_deref(), about_at);
    let stored_language: Option<String> = row.get(3);
    let language_sent: Option<String> = language.clone().map(|l| l.unwrap_or_default());
    let (language_now, language_at_now) = field_at(stored_language.clone().unwrap_or_default(), row.get(6), language_sent.as_deref(), language_at);
    let language_now = Some(language_now).filter(|l| !l.is_empty());
    // every profile field is on the roster too, so a change reaches everyone's next sync
    let roster = (kind_now.as_str(), name_now.as_str(), about_now.as_str(), &language_now) != (stored_kind.as_str(), row.get::<_, String>(1).as_str(), row.get::<_, String>(2).as_str(), &stored_language)
        || (kind_at_now, name_at_now, about_at_now, language_at_now) != (row.get::<_, Option<i64>>(7), row.get::<_, Option<i64>>(4), row.get::<_, Option<i64>>(5), row.get::<_, Option<i64>>(6));
    if roster {
        sync::roster_lock(&tx).await?;
        db::execute(
            &tx,
            "UPDATE identities SET kind = $2, org_name = $3, blurb = $4, language = $5, kind_at = $6, name_at = $7, about_at = $8, language_at = $9, roster_seq = nextval('roster_seq')
              WHERE slug = $1",
            &[&slug, &kind_now, &name_now, &about_now, &language_now, &kind_at_now, &name_at_now, &about_at_now, &language_at_now],
        )
        .await?;
    }
    let language = language_now;
    tx.commit().await?;
    if roster {
        hub.presence.roster_changed();
    }
    mark_seen(hub, &c, std::slice::from_ref(&slug)).await?;
    let me = roster_one(hub, &c, &slug, client_kinds).await?.unwrap_or(Value::Null);
    let mut answer = json!({ "ok": true, "profile": me, "language": language, "language_at": language_at_now });
    if stale {
        // v2.6.1: a sent value lost to a newer one; `profile` and `language` are the winners
        answer["stale"] = json!(true);
    }
    ok(answer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slug_grammar() {
        for good in ["a", "zz1.tester.abc123", "0-x_y.z", &"a".repeat(128)] {
            assert!(valid_slug(good), "{good}");
        }
        for bad in ["", " ", "UPPER.case.aaaaaa", ".leading.dot", "-leading-dash", "has space", &"a".repeat(129), "emoji.😀.a"] {
            assert!(!valid_slug(bad), "{bad}");
        }
    }

    #[test]
    fn poll_cancels_cursor_validation() {
        let slugs = vec!["acme.aa".to_string()];
        assert!(poll_cancels(&slugs, None).unwrap().is_none());
        assert_eq!(poll_cancels(&slugs, Some(json!({ "acme.aa": "" }))).unwrap(), Some(vec![("acme.aa".to_string(), None)]));
        assert_eq!(poll_cancels(&slugs, Some(json!({ "acme.aa": "42" }))).unwrap(), Some(vec![("acme.aa".to_string(), Some(42))]));
        for bad in [json!("nope"), json!({ "acme.aa": "-1" }), json!({ "acme.aa": "abc" }), json!({ "acme.aa": 12 }), json!({ "other.bb": "" })] {
            assert!(poll_cancels(&slugs, Some(bad.clone())).is_err(), "expected 422 for {bad}");
        }
    }
}
