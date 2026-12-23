//! `/healthz` and the read-only operator view (`/`, `/ui/data`,
//! `/ui/messages`). The operator view is UNAUTHENTICATED by ruling: on the
//! closed network the hub serves, hub access is read access to all mail.
//! The public listener never serves it.

use std::sync::Arc;

use axum::body::Body;
use http::{header, HeaderValue, Response, StatusCode};
use serde_json::{json, Value};

use super::mail::{envelope, roster};
use super::{ok, refuse, ApiError, ApiResult, Hub, Req, Resp, INDEX_HTML};
use crate::blobs;
use crate::clock;
use crate::db;
use crate::wire::{self, pg_text};

/// How long `/healthz` waits for a free database connection.
const HEALTH_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn healthz(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let sec = crate::tokens::effective_secure(&hub.cfg);
    if matches!(sec, crate::tokens::SecureState::Invalid) {
        return Err(ApiError::Body(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "detail": "hub security configuration is invalid", "code": "hub_config_invalid" }),
        ));
    }
    let Ok(limit) = blobs::attachment_limit(&hub.cfg) else {
        return refuse(StatusCode::SERVICE_UNAVAILABLE, "attachment limit configuration is invalid");
    };
    // v2.11.0: the one cap on posts a feed answer returns (contract A1)
    let Ok(max_feed_history) = crate::feeds::limits::max_feed_history(&hub.cfg) else {
        return refuse(StatusCode::SERVICE_UNAVAILABLE, "max_feed_history configuration is invalid");
    };
    let (admitted, token_info) = match crate::tokens::header_token(&req.headers) {
        Some(raw) => {
            let (tok, info) = hub.tokens.probe_health_token(&hub.db, raw, req.peer_ip).await;
            (tok, Some(info))
        }
        None => (None, None),
    };
    let secure = sec.is_enabled();
    let redacted = secure && admitted.is_none();
    let mut health = json!({
        "ok": true,
        "name": hub.cfg.hub_name,
        "hub_id": hub.hub_id,
        "secure": secure,
        "retention_days": hub.cfg.retention_days,
        "max_attachment_bytes": limit,
        // G8: the same limit, named for what it bounds now: one message,
        // its body and files together
        "max_message_bytes": limit,
        "version": crate::VERSION,
        "features": features(hub),
        // v2.7.0: how many threads two addresses keep between them
        "max_threads_per_pair": hub.cfg.threads_per_pair,
        // v2.11.0: feeds (contract A1)
        "max_feed_history": max_feed_history,
        // the hub's clock in unix milliseconds, so a client on several hubs
        // can estimate each one's offset (lazy history orders by hub times)
        "now": clock::now().timestamp_millis(),
    });
    let on_door = req.on_door;
    if !redacted {
        #[cfg(mh_copies)]
        super::copies::health(hub, &mut health);
        #[cfg(feature = "receiver-read")]
        if hub.copies_on() {
        } else if let Some(current) = hub.route_keys.last() {
            health["route_keys"] = Value::Array(hub.route_keys.iter().map(|k| k.wire.clone()).collect());
            health["route_key"] = json!({"version":current.version, "public_key":current.wire["public_key"]});
        }
        // A hub whose connections are all in use is busy, not down: it says so
        // soon, without what it would have to count. (The container's health
        // check waits 3 s, and an unhealthy hub may be restarted.)
        if let Some(c) = hub.db.get_within(HEALTH_WAIT).await? {
            let row = db::query_one(
                &c,
                "SELECT (SELECT count(*) FROM identities), (SELECT count(*) FROM messages WHERE state = 'queued')",
                &[],
            )
            .await?;
            if let Value::Object(o) = &mut health {
                o.insert("orgs".into(), json!(row.get::<_, i64>(0)));
                o.insert("queued".into(), json!(row.get::<_, i64>(1)));
            }
            // v2.4.0: translation, for the hub's owner (Orgtree's Hosting tab): on
            // or off, whether its key works, this month's spend. Never at the door.
            // On a secure hub, operator token only.
            let show_translation = !on_door
                && (!secure
                    || admitted
                        .as_ref()
                        .is_some_and(|t| t.kind == crate::tokens::TokenKind::Operator));
            if show_translation {
                if let Value::Object(o) = &mut health {
                    o.insert("translation".into(), crate::translate::health(hub, &c).await?);
                }
            }
        } else if let Value::Object(o) = &mut health {
            o.insert("database_busy".into(), json!(true));
        }
    }
    // where the relay-only door listens, so a client on this machine can
    // hand its address to a phone. The main port only: a client on the door
    // already has its address, and strangers there get no internal ones.
    if let (false, Some(door), Value::Object(o)) = (on_door, hub.door.get(), &mut health) {
        if redacted {
            o.insert("door_redacted".into(), json!(true));
        } else {
            let mut d = json!({ "port": door.port(), "bind": door.ip().to_string() });
            // where clients reach it, when the operator says that differs
            // (Docker's port mapping, a tunnel): HUB_PUBLIC_ADVERTISE, v2.0.2
            if let Some(a) = &hub.cfg.public_advertise {
                d["advertise"] = json!(a);
            }
            o.insert("door".into(), d);
        }
    }
    if !on_door && admitted.as_ref().is_some_and(|t| t.kind == crate::tokens::TokenKind::Operator) {
        if let (Some(src), Value::Object(o)) = (sec.source(), &mut health) {
            o.insert("secure_source".into(), json!(src));
        }
    }
    if let (Some(info), Value::Object(o)) = (token_info, &mut health) {
        o.insert("token".into(), info);
    }
    ok(health)
}

/// `FEATURES`, plus `stream` unless the operator turned it off
/// (`HUB_STREAM_MAX=0`, v2.5.0).
fn features(hub: &Hub) -> Vec<&'static str> {
    let mut f = FEATURES.to_vec();
    if hub.cfg.stream_max > 0 {
        f.push("stream");
    }
    if cfg!(feature = "multihub") && hub.cfg.multihub {
        f.extend(MULTIHUB_FEATURES);
    }
    f
}

/// Multi-hub delivery (docs/multi-hub-v1.md), told only while it is served.
/// `retained_copy_reads_v1` and `unread_membership_v1` promise a party the
/// verified reads of its own accepted copies (docs/receiver-read.md).
const MULTIHUB_FEATURES: &[&str] = &[
    "device_routes_v1",
    "message_copies_v1",
    "route_facts_v1",
    "push_ids_v1",
    "retained_copy_reads_v1",
    "unread_membership_v1",
];

/// The protocol additions this hub serves (docs/v2-additions.md), so a
/// client can tell what a hub supports without probing routes.
pub const FEATURES: &[&str] =
    &["person", "profile", "profile_pictures", "reply_to", "sync", "devices", "history", "delete", "long_messages", "message_limit", "directory", "uploads", "link", "device_keys", "active", "lazy_history", "door", "unifiedpush", "meta", "typing", "busy", "dnd", "status", "invisible", "translate", "webpush", "last_active", "blocking", "lockdown", "profile_at", "attachment-copy", "threads", "private_read", "client_kinds", "cancel_send", "thread_pictures", "reactions", "client_kind_system", "secure_hubs", "offline", "feeds", "feed_references", "feed_view"];

/// v1 read the page in text mode, so line endings reached the browser as
/// `\n` whatever the checkout's were; the embedded copy is served the same.
static INDEX: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| INDEX_HTML.replace("\r\n", "\n").replace('\r', "\n"));

pub fn index() -> Resp {
    let mut r = Response::new(Body::from(INDEX.as_str()));
    r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("text/html; charset=utf-8"));
    r
}

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn ui_data(hub: &Arc<Hub>) -> ApiResult {
    let c = hub.db.get().await?;
    let mut rows = roster(hub, &c, true).await?;
    let counts = db::query(&c, "SELECT to_slug, count(*) FROM messages WHERE state = 'queued' GROUP BY to_slug", &[]).await?;
    let counts: std::collections::HashMap<String, i64> = counts.iter().map(|r| (r.get(0), r.get(1))).collect();
    for r in rows.iter_mut() {
        let slug = r["slug"].as_str().unwrap_or("").to_string();
        if let Value::Object(o) = r {
            o.insert("queued".into(), json!(counts.get(&slug).copied().unwrap_or(0)));
        }
    }
    let (open, welcomed, with_token, without_token) = hub.streams.counts_detailed();
    ok(json!({ "name": hub.cfg.hub_name, "version": crate::VERSION, "retention_days": hub.cfg.retention_days, "orgs": rows, "streams": { "open": open, "welcomed": welcomed, "with_token": with_token, "without_token": without_token } }))
}

/// Newest first, `limit` clamped to 1..500, keyset-paged by
/// (`before_at`, `before_n`) — strictly older rows in the same
/// (received_at, n) order, so paging stays stable while mail arrives.
/// `org` filters to one address; `client` to every address of one client
/// (its registered username or the slug's middle segment, case and _/-
/// folded on both sides).
fn ui_params(req: &Req) -> ApiResult<(i64, i64, String, String, String)> {
    let mut errors = Vec::new();
    let mut int_param = |name: &str, default: i64| match req.query(name) {
        None => default,
        Some(v) => wire::parse_query_int(v).unwrap_or_else(|| {
            errors.push(wire::query_error(name, false, v)["detail"][0].clone());
            default
        }),
    };
    let limit = int_param("limit", 100);
    let before_n = int_param("before_n", 0);
    if !errors.is_empty() {
        return Err(ApiError::Body(StatusCode::UNPROCESSABLE_ENTITY, json!({ "detail": errors })));
    }
    Ok((limit, before_n, pg_text(req.query_str("org", "")), req.query_str("client", ""), req.query_str("before_at", "")))
}

#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn ui_messages(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    // FastAPI validated every declared parameter and reported all failures
    let (limit, before_n, org, client, before_at) = ui_params(req)?;
    let limit = limit.clamp(1, 500);
    let cursor = if before_at.is_empty() {
        None
    } else {
        match clock::parse(&before_at) {
            Some(t) => Some(t),
            None => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "before_at is not a timestamp"),
        }
    };
    let c = hub.db.get().await?;
    // v2.7.0: with the thread each message is filed in, if any
    let cols = format!("{}, {}", super::mail::ENVELOPE_COLS, super::mail::thread_name("messages"));
    let page = "AND ($2::timestamptz IS NULL OR received_at < $2 OR (received_at = $2 AND n < $3))
                ORDER BY received_at DESC, n DESC LIMIT $4";
    let rows = if !org.is_empty() {
        db::query(
            &c,
            &format!("SELECT {cols} FROM messages WHERE (from_slug = $1 OR to_slug = $1) {page}"),
            &[&org, &cursor, &before_n, &limit],
        )
        .await?
    } else if !client.is_empty() {
        let fold = |s: &str| s.to_lowercase().replace('_', "-");
        let seg = |slug: &str| {
            let parts: Vec<&str> = slug.split('.').collect();
            if parts.len() > 2 {
                parts[1].to_string()
            } else {
                String::new()
            }
        };
        let want = fold(&client);
        let all = db::query(&c, "SELECT slug, username FROM identities", &[]).await?;
        let slugs: Vec<String> = all
            .iter()
            .filter(|r| {
                let slug: String = r.get(0);
                let user: String = r.get(1);
                !want.is_empty() && (fold(&user) == want || fold(&seg(&slug)) == want)
            })
            .map(|r| r.get(0))
            .collect();
        if slugs.is_empty() {
            Vec::new()
        } else {
            db::query(
                &c,
                &format!("SELECT {cols} FROM messages WHERE (from_slug = ANY($1) OR to_slug = ANY($1)) {page}"),
                &[&slugs, &cursor, &before_n, &limit],
            )
            .await?
        }
    } else {
        db::query(
            &c,
            &format!("SELECT {cols} FROM messages WHERE $1::text IS NULL {page}"),
            &[&None::<String>, &cursor, &before_n, &limit],
        )
        .await?
    };
    let messages: Vec<Value> = rows
        .iter()
        .map(|m| {
            let mut e = envelope(m);
            super::mail::put_thread_name(&mut e, m);
            e.insert("state".into(), json!(m.get::<_, String>("state")));
            e.insert("delivered_at".into(), json!(m.get::<_, Option<String>>("delivered_at")));
            e.insert("read_at".into(), json!(m.get::<_, Option<String>>("read_at")));
            e.insert("n".into(), json!(m.get::<_, i64>("n")));
            Value::Object(e)
        })
        .collect();
    ok(json!({ "messages": messages }))
}
