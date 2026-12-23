//! The HTTP surface: v1's thirteen routes, dispatched on the percent-decoded
//! path the way Starlette routed them, with v1's refusal shapes:
//! `{"detail": "<text>"}` for a refusal, `{"detail": [...]}` (422) for a bad
//! query number, plain-text `Internal Server Error` (500) for a request the
//! v1 handler crashed on, `{"detail": "Not Found"}`/`"Method Not Allowed"`
//! for unknown routes, and a 307 to the slash-twin of a path that only
//! differs by its trailing slash.

mod retention;
#[cfg(mh_copies)]
mod metadata;
#[cfg(feature = "receiver-read")]
mod route_news;
#[cfg(feature = "receiver-read")]
mod unread;
#[cfg(mh_copies)]
mod payload;
pub mod blocks;
#[cfg(mh_copies)]
pub(crate) mod copies;
pub mod feeds;
pub mod lockdown;
pub mod files;
pub mod history;
pub mod keys;
pub mod mail;
pub mod ops;
pub mod pictures;
pub mod reactions;
pub mod stream;
pub mod sync;
pub mod threads;
pub mod transfers;
pub mod typing;

use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use bytes::Bytes;
use http::{header, HeaderValue, Method, Request, Response, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Map, Value};
use tokio_util::sync::CancellationToken;

use crate::config::Config;
use crate::db::Db;
use crate::presence::Presence;
use crate::wire;

/// The read-only operator page, unchanged from v1.
pub const INDEX_HTML: &str = include_str!("../../static/index.html");

/// Largest JSON request body read (v1 read any size; a body this large is
/// refused 413 rather than buffered).
pub const MAX_JSON_BODY: usize = 32 * 1024 * 1024;

/// Cancels its inner `CancellationToken` when dropped (stopping `tokens::watch_loop`
/// as soon as `Hub` is dropped, without keeping `Arc<Hub>` alive).
pub struct CancelOnDrop(pub CancellationToken);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

fn method_not_allowed(allow: &'static str) -> Resp {
    let mut r = json(StatusCode::METHOD_NOT_ALLOWED, &serde_json::json!({ "detail": "Method Not Allowed" }));
    r.headers_mut().insert(header::ALLOW, HeaderValue::from_static(allow));
    r
}

impl Hub {
    /// Route presence and push hints: compiled in and switched on
    /// (`HUB_MULTIHUB`; the private fixtures are always on).
    pub(crate) fn routes_on(&self) -> bool {
        cfg!(mh_routes) && (cfg!(feature = "route-test") || self.cfg.multihub)
    }
    /// Accepting, signing and settling direct copies: the same switch.
    pub(crate) fn copies_on(&self) -> bool {
        cfg!(mh_copies) && (cfg!(feature = "copy-test") || self.cfg.multihub)
    }
}

pub struct Hub {
    pub cfg: Config,
    pub db: Db,
    /// Stable non-secret hub identity UUID persisted in `hub_meta` (`hub_id`, v2.10.0).
    pub hub_id: String,
    /// Set while multi-hub delivery is on: only then does a hub sign copies.
    #[cfg(mh_copies)]
    pub(crate) route_key: Option<crate::route_history::SignerState>,
    #[cfg(feature = "receiver-read")]
    pub(crate) route_keys: Vec<crate::route_history::public::Entry>,
    pub presence: Presence,
    pub(crate) routes: crate::receiver_routes::Table,
    /// files read and hashed lately (`crate::blobs::Checked`)
    #[cfg_attr(not(mh_copies), allow(dead_code))]
    pub(crate) checked: crate::blobs::Checked,
    /// the typing heartbeats of the last seconds (feature `typing`; memory
    /// only)
    pub typing: crate::typing::Typing,
    pub shutdown: CancellationToken,
    /// resumable uploads a request is writing to right now (one at a time)
    pub writing: papaya::HashSet<String>,
    /// where the relay-only door (the public listener) listens, once it
    /// does: the bound socket, so a host name or port 0 in the settings
    /// shows as what it became
    pub door: std::sync::OnceLock<std::net::SocketAddr>,
    /// Registration DNS budget, including OS lookups that outlive our timeout.
    pub push_dns: Arc<tokio::sync::Semaphore>,
    /// Delivery has a separate budget so registration cannot consume its slots.
    pub push_delivery_dns: Arc<tokio::sync::Semaphore>,
    /// One registration lookup per authenticated address until the OS returns.
    pub push_dns_addresses: Arc<papaya::HashSet<String>>,
    /// The translation worker's nudge and pace (v2.4.0)
    pub translate: crate::translate::Shared,
    /// who blocks whom, as the database says (v2.6.0; `crate::blocks`)
    pub blocks: crate::blocks::Blocks,
    /// who is in lockdown and whom each lists, as the database says (v2.6.0;
    /// `crate::lockdown`)
    pub lockdown: crate::lockdown::Lockdowns,
    /// the open WebSocket streams (v2.5.0)
    pub streams: stream::Streams,
    /// per-address rolling reaction rate limit (v2.9.0; 60 writes / 60s)
    pub reactions_rate: crate::reactions::RateLimiter,
    /// optional hub access tokens & invalid-credential rate limiter (v2.10.0)
    pub tokens: crate::tokens::Tokens,
    /// stops `tokens::watch_loop` when this `Hub` drops
    pub(crate) _watch_stop: CancelOnDrop,
    /// wakes the feed fan-out worker after a commit that recorded a feed
    /// change (v2.11.0; `crate::feeds::fanout`)
    pub feed_fanout: Arc<tokio::sync::Notify>,
    /// the parked syncs that name a feed in `feeds_view`, in memory only
    /// (`feed_view`; `crate::feeds::viewers`)
    pub feed_viewers: Arc<crate::feeds::viewers::Viewers>,
}

pub type Resp = Response<Body>;

#[derive(Debug)]
pub enum ApiError {
    /// v1's `HTTPException(status, detail)`
    Http(StatusCode, String),
    /// a framework-shaped refusal whose whole body is given
    Body(StatusCode, Value),
    /// too many requests (429): the body, and after how many seconds to try
    /// again (the `Retry-After` header)
    Retry(Value, i64),
    /// anything v1 would have crashed on: 500, plain text
    Internal(anyhow::Error),
}

pub type ApiResult<T = Resp> = Result<T, ApiError>;

pub fn refuse<T>(status: StatusCode, detail: impl Into<String>) -> ApiResult<T> {
    Err(ApiError::Http(status, detail.into()))
}

impl From<tokio_postgres::Error> for ApiError {
    fn from(e: tokio_postgres::Error) -> Self {
        ApiError::Internal(e.into())
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        ApiError::Internal(e)
    }
}

impl From<std::io::Error> for ApiError {
    fn from(e: std::io::Error) -> Self {
        ApiError::Internal(e.into())
    }
}

pub fn json(status: StatusCode, v: &Value) -> Resp {
    let mut r = Response::new(Body::from(serde_json::to_vec(v).unwrap_or_default()));
    *r.status_mut() = status;
    r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    r
}

pub fn ok(v: Value) -> ApiResult {
    Ok(json(StatusCode::OK, &v))
}

pub fn plain(status: StatusCode, text: &'static str) -> Resp {
    let mut r = Response::new(Body::from(text));
    *r.status_mut() = status;
    r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain; charset=utf-8"));
    r
}

/// The disk of the data folder or of PostgreSQL has no room left.
fn storage_full(e: &anyhow::Error) -> bool {
    use std::io::ErrorKind::{QuotaExceeded, StorageFull};
    e.chain().any(|cause| {
        cause.downcast_ref::<std::io::Error>().is_some_and(|e| matches!(e.kind(), StorageFull | QuotaExceeded))
            || cause
                .downcast_ref::<tokio_postgres::Error>()
                .and_then(|e| e.code())
                .is_some_and(|c| *c == tokio_postgres::error::SqlState::DISK_FULL)
    })
}

impl ApiError {
    /// The detail a 4xx refusal carries, for the request log line: the same
    /// text the sender is told. A 5xx has none (its error goes to tracing).
    fn log_detail(&self) -> Option<String> {
        match self {
            ApiError::Http(s, d) if s.is_client_error() => Some(d.clone()),
            ApiError::Body(s, v) if s.is_client_error() => match v.get("detail") {
                Some(Value::String(d)) => Some(d.clone()),
                Some(other) => Some(other.to_string()),
                None => None,
            },
            ApiError::Retry(v, _) => v.get("detail").and_then(Value::as_str).map(str::to_string),
            _ => None,
        }
    }

    pub fn into_response(self) -> Resp {
        match self {
            ApiError::Http(s, detail) => json(s, &serde_json::json!({ "detail": detail })),
            ApiError::Body(s, body) => json(s, &body),
            ApiError::Retry(body, after) => {
                let mut r = json(StatusCode::TOO_MANY_REQUESTS, &body);
                if let Ok(v) = HeaderValue::from_str(&after.to_string()) {
                    r.headers_mut().insert(header::RETRY_AFTER, v);
                }
                r
            }
            // its own answer, so a client can tell "full" from "try again soon"
            ApiError::Internal(e) if storage_full(&e) => {
                tracing::error!(error = %format!("{e:#}"), "the disk is full");
                json(StatusCode::INSUFFICIENT_STORAGE, &serde_json::json!({ "detail": "the hub's disk is full", "code": "storage_full" }))
            }
            ApiError::Internal(e) => {
                tracing::error!(error = %format!("{e:#}"), "request failed");
                plain(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
            }
        }
    }
}

/// One request, as the handlers see it.
pub struct Req {
    pub method: Method,
    /// percent-decoded, as ASGI's scope["path"]
    pub path: String,
    /// the recipient a send named, recorded for the request log line if the
    /// hub refuses the send (slugs and the refusal reason only, never a body)
    pub refusal_to: Option<String>,
    pub headers: http::HeaderMap,
    query: Vec<(String, String)>,
    raw_query: Option<String>,
    pub body: Body,
    /// it came through the relay-only door, not the main port
    pub on_door: bool,
    /// peer IP from `ConnectInfo<SocketAddr>`, when served over TCP
    pub peer_ip: Option<std::net::IpAddr>,
    /// active hub access token verified for this request (v2.10.0)
    pub hub_token: Option<crate::tokens::AdmittedToken>,
}

/// Marks a request the public listener let through (`dispatch_public`).
#[derive(Clone, Copy)]
pub(crate) struct ThroughDoor;

impl Req {
    fn new(req: Request<Body>) -> Req {
        let (parts, body) = req.into_parts();
        let query = parts.uri.query().map(|q| form_urlencoded::parse(q.as_bytes()).into_owned().collect()).unwrap_or_default();
        let raw_query = parts.uri.query().map(str::to_string);
        let on_door = parts.extensions.get::<ThroughDoor>().is_some();
        let peer_ip = parts
            .extensions
            .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
            .map(|c| c.0.ip());
        Req {
            method: parts.method,
            path: wire::decoded_path(parts.uri.path()),
            refusal_to: None,
            headers: parts.headers,
            query,
            raw_query,
            body,
            on_door,
            peer_ip,
            hub_token: None,
        }
    }

    /// A query parameter; repeated names take the last value (Starlette).
    pub fn query(&self, name: &str) -> Option<&str> {
        self.query.iter().rev().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }

    pub fn query_float(&self, name: &str, default: f64) -> ApiResult<f64> {
        match self.query(name) {
            None => Ok(default),
            Some(v) => wire::parse_query_float(v)
                .ok_or_else(|| ApiError::Body(StatusCode::UNPROCESSABLE_ENTITY, wire::query_error(name, true, v))),
        }
    }

    pub fn query_int(&self, name: &str, default: i64) -> ApiResult<i64> {
        match self.query(name) {
            None => Ok(default),
            Some(v) => wire::parse_query_int(v)
                .ok_or_else(|| ApiError::Body(StatusCode::UNPROCESSABLE_ENTITY, wire::query_error(name, false, v))),
        }
    }

    pub fn query_str(&self, name: &str, default: &str) -> String {
        self.query(name).unwrap_or(default).to_string()
    }

    pub fn auth_header(&self) -> Option<&HeaderValue> {
        self.headers.get("x-org-auth")
    }

    /// `await request.json()` where the handler then calls `.get` on it:
    /// anything but a JSON object is the 500 v1 answered.
    pub async fn json_object(&mut self) -> ApiResult<Map<String, Value>> {
        self.object(false).await
    }

    async fn object(&mut self, _send: bool) -> ApiResult<Map<String, Value>> {
        let body = std::mem::take(&mut self.body);
        let bytes = read_limited(body, MAX_JSON_BODY).await?;
        match serde_json::from_slice::<Value>(&bytes) {
            Ok(Value::Object(o)) => {
                #[cfg(mh_copies)]
                if _send && o.contains_key("copy") {
                    copies::validate_raw(&bytes)?;
                }
                Ok(o)
            },
            Ok(_) => Err(ApiError::Internal(anyhow::anyhow!("request body is JSON but not an object"))),
            Err(e) => Err(ApiError::Internal(anyhow::anyhow!("request body is not JSON: {e}"))),
        }
    }

    /// The body of a v2 route (no v1 behaviour to keep): anything but a
    /// JSON object is a 400 that says so.
    pub async fn json_object_strict(&mut self) -> ApiResult<Map<String, Value>> {
        self.json_object_strict_max(MAX_JSON_BODY).await
    }

    /// `json_object_strict` for a route whose bodies are small: more than
    /// `limit` bytes is a 413.
    pub async fn json_object_strict_max(&mut self, limit: usize) -> ApiResult<Map<String, Value>> {
        let body = std::mem::take(&mut self.body);
        let bytes = read_limited(body, limit).await?;
        match serde_json::from_slice::<Value>(&bytes) {
            Ok(Value::Object(o)) => Ok(o),
            _ => refuse(StatusCode::BAD_REQUEST, "the request body must be a JSON object"),
        }
    }
}

pub(super) async fn read_limited(body: Body, limit: usize) -> ApiResult<Bytes> {
    let limited = http_body_util::Limited::new(body, limit);
    match limited.collect().await {
        Ok(c) => Ok(c.to_bytes()),
        Err(e) if e.is::<http_body_util::LengthLimitError>() => refuse(StatusCode::PAYLOAD_TOO_LARGE, "request body too large"),
        Err(e) => Err(ApiError::Internal(anyhow::anyhow!("could not read the request body: {e}"))),
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Route {
    Register,
    Unregister,
    Poll,
    Ack,
    Send,
    Receipts,
    Upload,
    Download,
    AttachmentCopy,
    Roster,
    Profile,
    Picture,
    Sync,
    Typing,
    Devices,
    Active,
    Busy,
    Offline,
    Status,
    PushSet,
    PushDelete,
    Enrol,
    SignOut,
    IdentityGet,
    IdentitySet,
    BlocksGet,
    BlocksSet,
    LockdownGet,
    LockdownSet,
    ThreadsList,
    ThreadsCreate,
    ThreadsState,
    ThreadsSend,
    ThreadsPicture,
    Reactions,
    Conversations,
    Directory,
    History,
    DeleteMessage,
    CancelMessage,
    #[cfg(feature = "receiver-read")]
    MessageRoutes,
    #[cfg(feature = "receiver-read")]
    UnreadMembership,
    MessageBody,
    DeleteConversation,
    UploadStart,
    UploadStatus,
    UploadAppend,
    UploadCancel,
    LinkPut,
    LinkTake,
    LinkCancel,
    Redeem,
    Health,
    Index,
    UiData,
    UiMessages,
    /// v2.11.0: every `/api/feeds` path; the method is checked by `api::feeds`
    Feeds(feeds::FeedPath),
}

/// Starlette's route table: `Some(Ok(route))` on a full match,
/// `Some(Err(allowed))` when only the method differs, `None` otherwise.
fn route(method: &Method, path: &str) -> Option<Result<Route, &'static str>> {
    use Route::*;
    if let Some(p) = feeds::path(path) {
        return Some(Ok(Feeds(p)));
    }
    if path == "/api/profile-picture" {
        return Some(if matches!(*method, Method::GET | Method::POST) { Ok(Picture) } else { Err("GET, POST") });
    }
    // paths with several methods
    let get_or_post = |get: Route, post: Route| -> Option<Result<Route, &'static str>> {
        Some(if *method == Method::GET {
            Ok(get)
        } else if *method == Method::POST {
            Ok(post)
        } else {
            Err("GET, POST")
        })
    };
    match path {
        "/api/push" => return Some(match *method {
            Method::POST => Ok(PushSet),
            Method::DELETE => Ok(PushDelete),
            _ => Err("POST, DELETE"),
        }),
        "/api/devices" => return get_or_post(Devices, Enrol),
        "/api/identity" => return get_or_post(IdentityGet, IdentitySet),
        "/api/blocks" => return get_or_post(BlocksGet, BlocksSet),
        "/api/lockdown" => return get_or_post(LockdownGet, LockdownSet),
        "/api/threads" => return get_or_post(ThreadsList, ThreadsCreate),
        "/api/threads/picture" => return get_or_post(ThreadsPicture, ThreadsPicture),
        _ => {}
    }
    // POST here is the active signal; DELETE still signs out a device that
    // happens to be called "active" (device ids are the client's own)
    if path == "/api/devices/active" {
        return Some(match *method {
            Method::POST => Ok(Active),
            Method::DELETE => Ok(SignOut),
            _ => Err("POST, DELETE"),
        });
    }
    if let Some(device) = path.strip_prefix("/api/devices/") {
        if device.is_empty() {
            return None;
        }
        return Some(if *method == Method::DELETE { Ok(SignOut) } else { Err("DELETE") });
    }
    if let Some(id) = path.strip_prefix("/api/uploads/") {
        if id.is_empty() || id.contains('/') {
            return None;
        }
        return Some(if *method == Method::GET {
            Ok(UploadStatus)
        } else if *method == Method::PATCH {
            Ok(UploadAppend)
        } else if *method == Method::DELETE {
            Ok(UploadCancel)
        } else {
            Err("GET, PATCH, DELETE")
        });
    }
    let (r, m) = match path {
        "/api/register" => (Register, Method::POST),
        "/api/unregister" => (Unregister, Method::POST),
        "/api/poll" => (Poll, Method::POST),
        "/api/ack" => (Ack, Method::POST),
        "/api/send" => (Send, Method::POST),
        "/api/threads/state" => (ThreadsState, Method::POST),
        "/api/threads/send" => (ThreadsSend, Method::POST),
        "/api/reactions" => (Reactions, Method::POST),
        "/api/receipts" => (Receipts, Method::POST),
        "/api/attachments" => (Upload, Method::POST),
        "/api/attachments/copy" => (AttachmentCopy, Method::POST),
        "/api/roster" => (Roster, Method::GET),
        "/api/profile" => (Profile, Method::POST),
        "/api/sync" => (Sync, Method::POST),
        "/api/typing" => (Typing, Method::POST),
        "/api/presence" => (Busy, Method::POST),
        "/api/offline" => (Offline, Method::POST),
        "/api/status" => (Status, Method::POST),
        #[cfg(feature = "receiver-read")]
        "/api/unread-membership" => (UnreadMembership, Method::POST),
        "/api/conversations" => (Conversations, Method::GET),
        "/api/directory" => (Directory, Method::GET),
        "/api/history" => (History, Method::GET),
        "/api/uploads" => (UploadStart, Method::POST),
        "/api/link/put" => (LinkPut, Method::POST),
        "/api/link/take" => (LinkTake, Method::POST),
        "/api/link/cancel" => (LinkCancel, Method::POST),
        "/api/tokens/redeem" => (Redeem, Method::POST),
        "/healthz" => (Health, Method::GET),
        "/" => (Index, Method::GET),
        "/ui/data" => (UiData, Method::GET),
        "/ui/messages" => (UiMessages, Method::GET),
        p => {
            if let Some(aid) = p.strip_prefix("/api/attachments/") {
                if aid.is_empty() || aid.contains('/') {
                    return None;
                }
                (Download, Method::GET)
            } else if let Some(id) = p.strip_prefix("/api/messages/") {
                // a message id is the client's: everything after the prefix
                // (G6: `.../body` read with GET is the message's whole body;
                // v2.9.0: `.../cancel` with POST cancels an unread sent message)
                if id.is_empty() {
                    return None;
                }
                #[cfg(feature = "receiver-read")]
                if (*method == Method::GET || (cfg!(mh_copies) && *method == Method::POST))
                    && id.strip_suffix("/routes").is_some_and(orgtree_mailhub_routing::wire::valid_route_id) {
                    return Some(Ok(MessageRoutes));
                }
                match id.strip_suffix("/body") {
                    Some(mid) if !mid.is_empty() && *method == Method::GET => (MessageBody, Method::GET),
                    _ => match id.strip_suffix("/cancel") {
                        Some(mid) if !mid.is_empty() && *method != Method::DELETE => (CancelMessage, Method::POST),
                        _ => (DeleteMessage, Method::DELETE),
                    },
                }
            } else if let Some(with) = p.strip_prefix("/api/conversations/") {
                if with.is_empty() || with.contains('/') {
                    return None;
                }
                (DeleteConversation, Method::DELETE)
            } else {
                return None;
            }
        }
    };
    let allow = if m == Method::GET {
        "GET"
    } else if m == Method::DELETE {
        "DELETE"
    } else {
        "POST"
    };
    Some(if *method == m { Ok(r) } else { Err(allow) })
}

/// The full app (port 7370): API, health and the operator UI.
#[tracing::instrument(level = "debug", skip_all, fields(method = %req.method(), path = %req.uri().path()))]
pub async fn dispatch(hub: Arc<Hub>, req: Request<Body>) -> Resp {
    // v2.5.0: the one WebSocket route, unless the operator turned it off
    // (then an upgrade is refused as before)
    if hub.cfg.stream_max > 0 && wire::decoded_path(req.uri().path()) == stream::PATH {
        return stream::handshake(hub, req).await;
    }
    if is_websocket(req.headers()) {
        return websocket_refused();
    }
    let t0 = Instant::now();
    #[cfg(feature = "account-observe")]
    {
        let decoded = wire::decoded_path(req.uri().path());
        if crate::account_observe::is_observe_path(&decoded)
            || crate::account_observe::is_observe_trailing_slash_path(&decoded)
        {
            return crate::account_observe::dispatch_observe(hub, Req::new(req), t0).await;
        }
    }
    let slugs = crate::auth::logged_slugs(req.headers().get("x-org-auth"));
    let mut req = Req::new(req);
    let path = req.path.clone();
    // Web apps (crate::web): what a page in a browser is owed on top of the
    // ordinary answer. A listed page's preflight is the browser asking, not the
    // page: it is answered here, reaches no route and is not a request line.
    let web = crate::web::cors(&hub.cfg, &req.method, &path, &req.headers);
    if let crate::web::Cors::Preflight(origin) = &web {
        tracing::debug!("a listed web page's preflight answered");
        return crate::web::preflight(origin);
    }
    let mut refusal_detail: Option<String> = None;
    // v2.10.0 (`secure_hubs`): gate `/api/*` (except `/api/tokens/redeem`) and
    // `/ui/*` BEFORE route matching / 404 / slash-redirect so unknown paths and
    // trailing-slash variants cannot be probed without a valid hub token, while
    // still flowing through request logging and CORS `web.mark`.
    let required_token = if path == "/api/tokens/redeem" || path == "/" || path == "/healthz" {
        None
    } else if path.starts_with("/api/") {
        Some(crate::tokens::TokenKind::Member)
    } else if path.starts_with("/ui/") {
        Some(crate::tokens::TokenKind::Operator)
    } else {
        None
    };
    let gate_err = match required_token {
        Some(kind) => match hub.tokens.authorize(
            &hub.cfg,
            &hub.db,
            crate::tokens::header_token(&req.headers),
            kind,
            req.peer_ip,
        )
        .await
        {
            crate::tokens::TokenCheck::Allowed(tok) => {
                req.hub_token = tok;
                None
            }
            crate::tokens::TokenCheck::Refused(r) => Some(r.into_api_error()),
        },
        None => None,
    };
    let mut resp = if let Some(err) = gate_err {
        refusal_detail = err.log_detail();
        err.into_response()
    } else {
        match route(&req.method, &path) {
            Some(Ok(r)) => {
                // boxed: a debug build's futures are large, and one more by value overflows a thread's stack
                #[cfg(debug_assertions)]
                let answer = crate::db::one_request(Box::pin(handle(&hub, r, &mut req))).await;
                #[cfg(not(debug_assertions))]
                let answer = handle(&hub, r, &mut req).await;
                match answer {
                    Ok(resp) => resp,
                    Err(e) => {
                        refusal_detail = e.log_detail();
                        e.into_response()
                    }
                }
            }
            Some(Err(allow)) => {
                method_not_allowed(allow)
            }
            None => slash_redirect(&req).unwrap_or_else(|| json(StatusCode::NOT_FOUND, &serde_json::json!({ "detail": "Not Found" }))),
        }
    };
    let status = resp.status();
    let refusal = status.is_client_error().then_some(crate::log::Refusal { to: req.refusal_to.as_deref(), detail: refusal_detail.as_deref() });
    crate::log::request_line(&path, &slugs, status.as_u16(), t0.elapsed(), refusal);
    web.mark(resp.headers_mut());
    resp
}

/// The FR-10 public listener (port 7371): a route split, not a tunnel.
/// `/api/*` and `/healthz` pass to the app; every other path is a plain-text
/// 404 that never reaches it (the operator UI is an unauthenticated view of
/// all mail).
#[tracing::instrument(level = "debug", skip_all, fields(listener = "public"))]
pub async fn dispatch_public(hub: Arc<Hub>, mut req: Request<Body>) -> Resp {
    let path = wire::decoded_path(req.uri().path());
    let stream_route = hub.cfg.stream_max > 0 && path == stream::PATH;
    if is_websocket(req.headers()) && !stream_route {
        return websocket_refused();
    }
    if !(path.starts_with("/api/") || path == "/healthz") {
        let mut r = Response::new(Body::from("not found"));
        *r.status_mut() = StatusCode::NOT_FOUND;
        r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
        return r;
    }
    req.extensions_mut().insert(ThroughDoor);
    dispatch(hub, req).await
}

/// A WebSocket handshake, on either listener. v1 had no WebSocket route and
/// its public wrapper closed any WebSocket scope, so the server refused the
/// handshake — 403, plain text, before the app's request log ever saw it.
pub(crate) fn is_websocket(h: &http::HeaderMap) -> bool {
    h.get(header::UPGRADE).and_then(|v| v.to_str().ok()).map(|v| v.eq_ignore_ascii_case("websocket")).unwrap_or(false)
}

fn websocket_refused() -> Resp {
    let mut r = Response::new(Body::empty());
    *r.status_mut() = StatusCode::FORBIDDEN;
    r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
    r
}

/// Starlette's `redirect_slashes`: a path that matches no route but whose
/// slash-twin matches one (in any method) is redirected there, 307.
fn slash_redirect(req: &Req) -> Option<Resp> {
    if req.path == "/" {
        return None;
    }
    let twin = if req.path.ends_with('/') { req.path.trim_end_matches('/').to_string() } else { format!("{}/", req.path) };
    let _matched = route(&Method::GET, &twin).or_else(|| route(&Method::POST, &twin))?;
    let host = req.headers.get(header::HOST).map(|h| wire::latin1(h.as_bytes())).unwrap_or_else(|| "localhost".into());
    // RedirectResponse quotes the URL with this safe set
    const SAFE: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
        .remove(b'-').remove(b'.').remove(b'_').remove(b'~').remove(b':').remove(b'/').remove(b'%').remove(b'#')
        .remove(b'?').remove(b'=').remove(b'@').remove(b'[').remove(b']').remove(b'!').remove(b'$').remove(b'&')
        .remove(b'\'').remove(b'(').remove(b')').remove(b'*').remove(b'+').remove(b',').remove(b';');
    let mut url = format!("http://{host}{twin}");
    if let Some(q) = req.raw_query.as_deref().filter(|q| !q.is_empty()) {
        url.push('?');
        url.push_str(q);
    }
    let url = percent_encoding::utf8_percent_encode(&url, SAFE).to_string();
    let mut r = Response::new(Body::empty());
    *r.status_mut() = StatusCode::TEMPORARY_REDIRECT;
    if let Ok(v) = HeaderValue::from_str(&url) {
        r.headers_mut().insert(header::LOCATION, v);
    }
    Some(r)
}

async fn handle(hub: &Arc<Hub>, r: Route, req: &mut Req) -> ApiResult {
    match r {
        Route::Register => mail::register(hub, req).await,
        Route::Unregister => mail::unregister(hub, req).await,
        Route::Poll => mail::poll(hub, req).await,
        Route::Ack => mail::ack(hub, req).await,
        Route::Send => mail::send(hub, req).await,
        Route::PushSet => crate::push::registration(hub, req, false).await,
        Route::PushDelete => crate::push::registration(hub, req, true).await,
        Route::Receipts => mail::receipts(hub, req).await,
        Route::Roster => mail::roster_route(hub, req).await,
        Route::Profile => mail::profile(hub, req).await,
        Route::Picture => pictures::picture(hub, req).await,
        Route::Sync => sync::sync(hub, req).await,
        Route::Typing => typing::typing(hub, req).await,
        Route::Devices => sync::devices(hub, req).await,
        Route::Active => sync::active(hub, req).await,
        Route::Busy => sync::presence(hub, req).await,
        Route::Offline => sync::offline(hub, req).await,
        Route::Status => sync::status(hub, req).await,
        Route::Enrol => keys::enrol(hub, req).await,
        Route::SignOut => {
            let device = req.path.strip_prefix("/api/devices/").unwrap_or_default().to_string();
            keys::sign_out(hub, req, &device).await
        }
        Route::IdentityGet => keys::get_identity(hub, req).await,
        Route::IdentitySet => keys::set_identity(hub, req).await,
        Route::BlocksGet => blocks::list(hub, req).await,
        Route::BlocksSet => blocks::set(hub, req).await,
        Route::LockdownGet => lockdown::get(hub, req).await,
        Route::LockdownSet => lockdown::set(hub, req).await,
        Route::ThreadsList => threads::list(hub, req).await,
        Route::ThreadsCreate => threads::create(hub, req).await,
        Route::ThreadsState => threads::state(hub, req).await,
        Route::ThreadsSend => mail::send_named(hub, req).await,
        Route::ThreadsPicture => threads::picture(hub, req).await,
        Route::Reactions => reactions::react(hub, req).await,
        Route::Conversations => history::conversations(hub, req).await,
        Route::Directory => mail::directory(hub, req).await,
        Route::History => history::history(hub, req).await,
        Route::DeleteMessage => {
            let id = req.path.strip_prefix("/api/messages/").unwrap_or_default().to_string();
            history::delete_message(hub, req, &id).await
        }
        #[cfg(feature = "receiver-read")]
        Route::UnreadMembership => unread::page(hub, req).await,
        #[cfg(feature = "receiver-read")]
        Route::MessageRoutes => {
            let id = req.path.strip_prefix("/api/messages/").and_then(|p| p.strip_suffix("/routes")).unwrap_or_default().to_string();
            #[cfg(mh_copies)]
            if req.method == Method::POST {
                if !hub.copies_on() {
                    return Ok(method_not_allowed("GET"));
                }
                return metadata::publish(hub, req, &id).await;
            }
            retention::get(hub, req, &id).await
        }
        Route::CancelMessage => {
            let id = req.path.strip_prefix("/api/messages/").and_then(|p| p.strip_suffix("/cancel")).unwrap_or_default().to_string();
            history::cancel_message(hub, req, &id).await
        }
        Route::MessageBody => {
            let id = req.path.strip_prefix("/api/messages/").and_then(|p| p.strip_suffix("/body")).unwrap_or_default().to_string();
            files::message_body(hub, req, &id).await
        }
        Route::UploadStart => transfers::start(hub, req).await,
        Route::UploadStatus | Route::UploadAppend | Route::UploadCancel => {
            let id = req.path.strip_prefix("/api/uploads/").unwrap_or_default().to_string();
            match r {
                Route::UploadStatus => transfers::status(hub, req, &id).await,
                Route::UploadAppend => transfers::append(hub, req, &id).await,
                _ => transfers::cancel(hub, req, &id).await,
            }
        }
        Route::LinkPut => transfers::link_put(hub, req).await,
        Route::LinkTake => transfers::link_take(hub, req).await,
        Route::LinkCancel => transfers::link_cancel(hub, req).await,
        Route::Redeem => crate::tokens::redeem_route(hub, req).await,
        Route::DeleteConversation => {
            let with = req.path.strip_prefix("/api/conversations/").unwrap_or_default().to_string();
            history::delete_conversation(hub, req, &with).await
        }
        Route::Upload => files::upload(hub, req).await,
        Route::Download => files::download(hub, req).await,
        Route::AttachmentCopy => files::copy(hub, req).await,
        Route::Health => ops::healthz(hub, req).await,
        Route::Index => Ok(ops::index()),
        Route::UiData => ops::ui_data(hub).await,
        Route::UiMessages => ops::ui_messages(hub, req).await,
        Route::Feeds(p) => feeds::handle(hub, p, req).await,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_full_disk_is_507_and_any_other_failure_stays_500() {
        use super::ApiError;
        let answer = |e: ApiError| e.into_response().status().as_u16();
        // what the OS itself reports: ENOSPC, ERROR_DISK_FULL
        let os = std::io::Error::from_raw_os_error(if cfg!(windows) { 112 } else { 28 });
        assert_eq!(answer(os.into()), 507);
        let wrapped = anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::StorageFull)).context("writing a body");
        assert_eq!(answer(wrapped.into()), 507);
        assert_eq!(answer(std::io::Error::from(std::io::ErrorKind::PermissionDenied).into()), 500);
    }

    use super::*;

    #[test]
    fn routes_like_starlette() {
        assert_eq!(route(&Method::POST, "/api/poll"), Some(Ok(Route::Poll)));
        assert_eq!(route(&Method::POST, "/api/presence"), Some(Ok(Route::Busy)));
        assert_eq!(route(&Method::GET, "/api/presence"), Some(Err("POST")));
        assert_eq!(route(&Method::POST, "/api/offline"), Some(Ok(Route::Offline)));
        assert_eq!(route(&Method::GET, "/api/offline"), Some(Err("POST")));
        assert_eq!(route(&Method::POST, "/api/status"), Some(Ok(Route::Status)));
        assert_eq!(route(&Method::GET, "/api/status"), Some(Err("POST")));
        assert_eq!(route(&Method::GET, "/api/poll"), Some(Err("POST")));
        assert_eq!(route(&Method::GET, "/api/attachments/abc"), Some(Ok(Route::Download)));
        assert_eq!(route(&Method::GET, "/api/attachments/"), None);
        assert_eq!(route(&Method::GET, "/api/attachments/a/b"), None);
        assert_eq!(route(&Method::GET, "/api/../ui/messages"), None);
        assert_eq!(route(&Method::HEAD, "/healthz"), Some(Err("GET")));
        // v2.7.0
        assert_eq!(route(&Method::GET, "/api/threads"), Some(Ok(Route::ThreadsList)));
        assert_eq!(route(&Method::POST, "/api/threads"), Some(Ok(Route::ThreadsCreate)));
        assert_eq!(route(&Method::POST, "/api/threads/state"), Some(Ok(Route::ThreadsState)));
        assert_eq!(route(&Method::POST, "/api/threads/send"), Some(Ok(Route::ThreadsSend)));
        assert_eq!(route(&Method::GET, "/api/threads/send"), Some(Err("POST")));
        assert_eq!(route(&Method::GET, "/api/threads/picture"), Some(Ok(Route::ThreadsPicture)));
        assert_eq!(route(&Method::POST, "/api/threads/picture"), Some(Ok(Route::ThreadsPicture)));
        assert_eq!(route(&Method::DELETE, "/api/threads/picture"), Some(Err("GET, POST")));
        assert_eq!(route(&Method::POST, "/api/threads/other"), None);
        // v2.9.0
        assert_eq!(route(&Method::POST, "/api/messages/abc/cancel"), Some(Ok(Route::CancelMessage)));
        assert_eq!(route(&Method::GET, "/api/messages/abc/cancel"), Some(Err("POST")));
        assert_eq!(route(&Method::DELETE, "/api/messages/abc/cancel"), Some(Ok(Route::DeleteMessage)));
        assert_eq!(route(&Method::POST, "/api/reactions"), Some(Ok(Route::Reactions)));
        assert_eq!(route(&Method::GET, "/api/reactions"), Some(Err("POST")));
        // v2.11.0: feed paths take every method; api::feeds answers a wrong one
        assert_eq!(route(&Method::GET, "/api/feeds"), Some(Ok(Route::Feeds(feeds::FeedPath::List))));
        assert_eq!(route(&Method::DELETE, "/api/feeds/send"), Some(Ok(Route::Feeds(feeds::FeedPath::Send))));
        assert_eq!(route(&Method::GET, "/api/feeds/nothing"), None);
    }
}
