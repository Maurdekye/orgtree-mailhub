//! In-process loopback mock Mail hub (`#[cfg(feature = "mock-hub")]`) for hermetic unit testing
//! of connectors without PostgreSQL.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::ws::{CloseFrame, Message as WsMsg, WebSocket, WebSocketUpgrade};
use axum::extract::{Request, State};
use axum::response::IntoResponse;
use axum::Router;
use bytes::Bytes;
use http::{header, HeaderValue, Method, Response, StatusCode};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::address::HubAddress;
use crate::rt;

mod copies;
mod feeds;
pub use feeds::{FeedRequestRecord, MOCK_HUB_ID};

const DEFAULT_FEATURES: &[&str] = &[
    "person",
    "profile",
    "profile_pictures",
    "reply_to",
    "sync",
    "devices",
    "history",
    "delete",
    "long_messages",
    "message_limit",
    "directory",
    "uploads",
    "link",
    "device_keys",
    "active",
    "lazy_history",
    "door",
    "unifiedpush",
    "meta",
    "typing",
    "busy",
    "dnd",
    "status",
    "invisible",
    "translate",
    "webpush",
    "last_active",
    "blocking",
    "lockdown",
    "profile_at",
    "attachment-copy",
    "threads",
    "private_read",
    "client_kinds",
    "cancel_send",
    "thread_pictures",
    "stream",
    "feeds",
    "feed_references",
];

#[derive(Clone)]
struct Registered {
    slug: String,
    secret_fp: String,
    name: String,
    username: String,
    about: String,
    kind: String,
}

#[derive(Clone)]
struct StoredMessage {
    seq: u64,
    id: String,
    from: String,
    to: String,
    body: String,
    thread: Option<String>,
    received_at: String,
    acked: bool,
    delivered_at: Option<String>,
    read_at: Option<String>,
    /// The members a direct copy adds to its envelope (mock/copies.rs).
    copy: Option<Value>,
}

#[derive(Clone)]
struct StoredAttachment {
    id: String,
    name: String,
    data: Vec<u8>,
    etag: String,
}

#[derive(Clone)]
struct PartialUpload {
    id: String,
    name: String,
    total: u64,
    sha256: Option<String>,
    buf: Vec<u8>,
}

struct InjectedRedirect {
    path_prefix: String,
    status: u16,
    location: String,
}

struct InjectedHttp {
    status: u16,
    body: Value,
    retry_after: Option<String>,
}

struct InjectedWsUpgrade {
    status: u16,
    body: String,
}

#[derive(Clone)]
enum WsCloseFault {
    OnHello(u16),
    OnRequest(u16),
    ImmediateDropAfterWelcome,
}

struct MockState {
    hub_name: String,
    version: Option<String>,
    features: Vec<String>,
    max_attachment_bytes: Option<u64>,
    now_offset_ms: i64,

    identities: BTreeMap<String, Registered>,
    next_seq: u64,
    messages: Vec<StoredMessage>,
    attachments: HashMap<String, StoredAttachment>,
    uploads: HashMap<String, PartialUpload>,

    // Fault injection queues
    redirects: VecDeque<InjectedRedirect>,
    http_faults: VecDeque<InjectedHttp>,
    ws_upgrade_faults: VecDeque<InjectedWsUpgrade>,
    ws_max_request: usize,
    ws_close_faults: VecDeque<WsCloseFault>,
    upload_409_once: Option<u64>,
    upload_422_sha_once: bool,

    // Observability counters
    healthz_calls: u64,
    ws_opens: u64,
    ws_clean_closes: u64,
    ws_sync_calls: u64,
    ws_poll_calls: u64,
    http_sync_calls: u64,
    http_poll_calls: u64,
    receipts_recorded: u64,
    receipts: Vec<Value>,
    range_headers: Vec<String>,
    last_register_bodies: Vec<Value>,

    // Mail hub 2.11.0 feeds (mock/feeds.rs)
    feeds: feeds::FeedsState,
    sync_bodies: Vec<Value>,
    poll_bodies: Vec<Value>,
}

impl Default for MockState {
    fn default() -> Self {
        Self {
            hub_name: "mock-hub".into(),
            version: Some("2.9.0".into()),
            features: DEFAULT_FEATURES.iter().map(|s| (*s).to_string()).collect(),
            max_attachment_bytes: Some(50 * 1024 * 1024),
            now_offset_ms: 0,
            identities: BTreeMap::new(),
            next_seq: 0,
            messages: Vec::new(),
            attachments: HashMap::new(),
            uploads: HashMap::new(),
            redirects: VecDeque::new(),
            http_faults: VecDeque::new(),
            ws_upgrade_faults: VecDeque::new(),
            ws_max_request: 65536,
            ws_close_faults: VecDeque::new(),
            upload_409_once: None,
            upload_422_sha_once: false,
            healthz_calls: 0,
            ws_opens: 0,
            ws_clean_closes: 0,
            ws_sync_calls: 0,
            ws_poll_calls: 0,
            http_sync_calls: 0,
            http_poll_calls: 0,
            receipts_recorded: 0,
            receipts: Vec::new(),
            range_headers: Vec::new(),
            last_register_bodies: Vec::new(),
            feeds: feeds::FeedsState::default(),
            sync_bodies: Vec::new(),
            poll_bodies: Vec::new(),
        }
    }
}

/// Hermetic in-process loopback Mail hub server for unit testing connectors.
pub struct MockHub {
    address: HubAddress,
    state: Arc<Mutex<MockState>>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for MockHub {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
    }
}

impl MockHub {
    /// Start a new mock hub listening on an ephemeral `127.0.0.1:0` port.
    pub async fn start() -> Self {
        let state = Arc::new(Mutex::new(MockState::default()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback mock hub");
        let addr = listener.local_addr().expect("mock hub local_addr");
        let address = HubAddress::parse(&format!("http://127.0.0.1:{}", addr.port()))
            .expect("valid loopback address");

        let app = Router::new()
            .route("/api/stream", axum::routing::get(handle_ws))
            .fallback(handle_http)
            .with_state(state.clone());

        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = rx.await;
                })
                .await;
        });

        Self {
            address,
            state,
            shutdown: Some(tx),
        }
    }

    pub fn address(&self) -> &HubAddress {
        &self.address
    }

    pub fn url(&self) -> &str {
        self.address.as_str()
    }

    pub fn set_version(&self, version: Option<&str>) {
        self.state.lock().unwrap().version = version.map(str::to_string);
    }

    pub fn set_ws_max_request(&self, limit: usize) {
        self.state.lock().unwrap().ws_max_request = limit;
    }

    pub fn set_features(&self, features: &[&str]) {
        self.state.lock().unwrap().features = features.iter().map(|s| (*s).to_string()).collect();
    }

    /// Configure the mock hub to behave like a legacy v1 hub (no version, no features, no max_attachment_bytes).
    pub fn set_legacy_v1(&self) {
        let mut s = self.state.lock().unwrap();
        s.version = None;
        s.features.clear();
        s.max_attachment_bytes = None;
    }

    pub fn inject_redirect(&self, path_prefix: &str, status: u16, location: &str) {
        self.state.lock().unwrap().redirects.push_back(InjectedRedirect {
            path_prefix: path_prefix.to_string(),
            status,
            location: location.to_string(),
        });
    }

    pub fn inject_http_status(&self, status: u16, body: Value, retry_after: Option<&str>) {
        self.state.lock().unwrap().http_faults.push_back(InjectedHttp {
            status,
            body,
            retry_after: retry_after.map(str::to_string),
        });
    }

    pub fn inject_ws_upgrade_status(&self, status: u16, body: &str) {
        self.state
            .lock()
            .unwrap()
            .ws_upgrade_faults
            .push_back(InjectedWsUpgrade {
                status,
                body: body.to_string(),
            });
    }

    pub fn inject_ws_close_on_hello(&self, code: u16) {
        self.state
            .lock()
            .unwrap()
            .ws_close_faults
            .push_back(WsCloseFault::OnHello(code));
    }

    pub fn inject_ws_close_on_request(&self, code: u16) {
        self.state
            .lock()
            .unwrap()
            .ws_close_faults
            .push_back(WsCloseFault::OnRequest(code));
    }

    pub fn inject_ws_drop_after_welcome(&self) {
        self.state
            .lock()
            .unwrap()
            .ws_close_faults
            .push_back(WsCloseFault::ImmediateDropAfterWelcome);
    }

    pub fn inject_upload_409_once(&self, forced_offset: u64) {
        self.state.lock().unwrap().upload_409_once = Some(forced_offset);
    }

    pub fn inject_upload_422_sha_once(&self) {
        self.state.lock().unwrap().upload_422_sha_once = true;
    }

    /// Replace an existing attachment's stored bytes and ETag (to test `If-Range` mismatch rewind).
    pub fn mutate_attachment_etag(&self, id: &str, new_bytes: Vec<u8>, new_etag: &str) {
        if let Some(att) = self.state.lock().unwrap().attachments.get_mut(id) {
            att.data = new_bytes;
            att.etag = new_etag.to_string();
        }
    }

    pub fn healthz_calls(&self) -> u64 {
        self.state.lock().unwrap().healthz_calls
    }

    pub fn ws_opens(&self) -> u64 {
        self.state.lock().unwrap().ws_opens
    }

    pub fn ws_clean_closes(&self) -> u64 {
        self.state.lock().unwrap().ws_clean_closes
    }

    pub fn ws_sync_calls(&self) -> u64 {
        self.state.lock().unwrap().ws_sync_calls
    }

    pub fn ws_poll_calls(&self) -> u64 {
        self.state.lock().unwrap().ws_poll_calls
    }

    pub fn http_sync_calls(&self) -> u64 {
        self.state.lock().unwrap().http_sync_calls
    }

    pub fn http_poll_calls(&self) -> u64 {
        self.state.lock().unwrap().http_poll_calls
    }

    pub fn receipts_recorded(&self) -> u64 {
        self.state.lock().unwrap().receipts_recorded
    }

    pub fn range_headers(&self) -> Vec<String> {
        self.state.lock().unwrap().range_headers.clone()
    }

    pub fn register_bodies(&self) -> Vec<Value> {
        self.state.lock().unwrap().last_register_bodies.clone()
    }

    /// Every `/api/sync` request body received (HTTP and stream), in order.
    pub fn sync_bodies(&self) -> Vec<Value> {
        self.state.lock().unwrap().sync_bodies.clone()
    }

    /// Every `/api/poll` request body received (HTTP and stream), in order.
    pub fn poll_bodies(&self) -> Vec<Value> {
        self.state.lock().unwrap().poll_bodies.clone()
    }

    /// Every `/api/feeds*` and `/api/push` request received, in order.
    pub fn feed_requests(&self) -> Vec<FeedRequestRecord> {
        self.state.lock().unwrap().feeds.requests.clone()
    }

    /// Bodies of accepted `POST /api/push` registrations.
    pub fn push_bodies(&self) -> Vec<Value> {
        self.state.lock().unwrap().feeds.pushes.clone()
    }

    /// The hub id `/healthz` advertises (default [`MOCK_HUB_ID`]).
    pub fn set_hub_id(&self, hub_id: &str) {
        self.state.lock().unwrap().feeds.hub_id = hub_id.to_string();
    }

    /// The short names `/healthz` advertises while `feeds` is on (default none, as a hub before 2.14.0).
    pub fn set_hub_slug(&self, slug: Option<&str>, former: &[&str]) {
        let mut s = self.state.lock().unwrap();
        s.feeds.hub_slug = slug.map(Into::into);
        s.feeds.former_slugs = former.iter().map(|f| f.to_string()).collect();
    }

    /// `/healthz` `max_feed_history` while `feeds` is advertised (default `Some(256)`; `None` omits it).
    pub fn set_max_feed_history(&self, max: Option<u32>) {
        self.state.lock().unwrap().feeds.max_feed_history = max;
    }

    /// The next feed news answer (sync or poll) for a non-empty news cursor is `reset`
    /// with an empty change list: the hints of the stretch before it are lost (A6).
    pub fn inject_feed_news_reset_once(&self) {
        self.state.lock().unwrap().feeds.news_reset_once = true;
    }

    /// 5b: make post `post_id` of `feed_id` a reference for the reader `slug`, so every
    /// post the mock returns to that reader carries `reference: true` (never on the
    /// reader's own post). The mock has no mention rule: the test says which posts are
    /// references, so it can't drift from the hub's rule (K57). False when no such post.
    pub fn mark_feed_reference(&self, feed_id: &str, post_id: &str, slug: &str) -> bool {
        self.state.lock().unwrap().feeds.mark_reference(feed_id, post_id, slug)
    }
}

fn fp(secret: &str) -> String {
    hex::encode(Sha256::digest(secret.as_bytes()))
}

fn parse_auth_pairs(header_val: Option<&str>) -> Vec<(String, String)> {
    let Some(h) = header_val else {
        return Vec::new();
    };
    h.split_whitespace()
        .filter_map(|tok| {
            let (s, sec) = tok.split_once(':')?;
            if s.is_empty() || sec.is_empty() {
                return None;
            }
            Some((s.to_string(), sec.to_string()))
        })
        .collect()
}

fn authed_slugs(state: &MockState, pairs: &[(String, String)]) -> Vec<String> {
    let mut out = Vec::new();
    for (slug, sec) in pairs {
        if let Some(reg) = state.identities.get(slug) {
            if reg.secret_fp == fp(sec) && !out.contains(slug) {
                out.push(slug.clone());
            }
        }
    }
    out
}

fn json_resp(status: StatusCode, body: Value) -> Response<Body> {
    let mut r = Response::new(Body::from(body.to_string()));
    *r.status_mut() = status;
    r.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    r
}

fn envelope_json(m: &StoredMessage) -> Value {
    let mut v = json!({
        "id": m.id,
        "from": m.from,
        "to": m.to,
        "body": m.body,
        "received_at": m.received_at,
        "attachments": [],
        "delivered_at": m.delivered_at,
        "read_at": m.read_at,
    });
    if let Some(t) = &m.thread {
        v["thread"] = json!(t);
    }
    copies::extend(&mut v, m.copy.as_ref());
    v
}

fn roster_json(state: &MockState) -> Vec<Value> {
    state
        .identities
        .values()
        .map(|r| {
            json!({
                "slug": r.slug,
                "org_name": r.name,
                "username": r.username,
                "blurb": r.about,
                "online": true,
                "busy": false,
                "dnd": false,
                "kind": r.kind,
                "active": false,
                "picture_owner": crate::types::owner_token(&r.slug, &r.secret_fp),
            })
        })
        .collect()
}

fn run_sync(state: &mut MockState, slugs: &[String], body: &Value) -> (StatusCode, Value) {
    state.sync_bodies.push(body.clone());
    if slugs.is_empty() {
        return (
            StatusCode::UNAUTHORIZED,
            json!({"detail": "no valid org credentials"}),
        );
    }
    let slug = body
        .get("slug")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| slugs[0].clone());
    let after: u64 = body
        .get("cursor")
        .and_then(Value::as_str)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    let mut changes = Vec::new();
    let mut max_seq = after;
    for m in &state.messages {
        if m.seq > after && (m.to == slug || m.from == slug) {
            max_seq = max_seq.max(m.seq);
            changes.push(json!({"type": "message", "message": envelope_json(m)}));
        }
    }
    let mut out = json!({
        "name": state.hub_name,
        "version": state.version,
        "cursor": max_seq.to_string(),
        "changes": changes,
        "roster": roster_json(state),
        "roster_removed": [],
        "more": false,
        "identity_key_version": 0,
        "active": [],
        "now": rt::unix_ms() as i64 + state.now_offset_ms,
    });
    if body.get("threads").is_some() {
        out["threads"] = json!({"cursor": "0", "changes": [], "more": false});
    }
    if state.features.iter().any(|f| f == "feeds") {
        if let Some(fc) = body.get("feeds").and_then(Value::as_str) {
            match feeds::news(&mut state.feeds, &slug, fc) {
                Ok(n) => out["feeds"] = n,
                Err(e) => return e,
            }
        }
    }
    (StatusCode::OK, out)
}

fn run_poll(state: &mut MockState, slugs: &[String], body: &Value) -> (StatusCode, Value) {
    state.poll_bodies.push(body.clone());
    if slugs.is_empty() {
        return (
            StatusCode::UNAUTHORIZED,
            json!({"detail": "no valid org credentials in X-Org-Auth"}),
        );
    }
    let msgs: Vec<Value> = state
        .messages
        .iter()
        .filter(|m| !m.acked && slugs.contains(&m.to))
        .map(envelope_json)
        .collect();
    let mut out = json!({
        "name": state.hub_name,
        "version": state.version,
        "now": rt::unix_ms() as i64 + state.now_offset_ms,
        "messages": msgs,
        "receipts": [],
        "roster": roster_json(state),
    });
    if state.features.iter().any(|f| f == "feeds") {
        if let Some(map) = body.get("feeds").and_then(Value::as_object) {
            let mut news = serde_json::Map::new();
            for (slug, cur) in map {
                if !slugs.contains(slug) {
                    continue;
                }
                let Some(cur) = cur.as_str() else {
                    return (StatusCode::UNPROCESSABLE_ENTITY, json!({"detail": "invalid feeds map"}));
                };
                match feeds::news(&mut state.feeds, slug, cur) {
                    Ok(n) => {
                        news.insert(slug.clone(), n);
                    }
                    Err(e) => return e,
                }
            }
            if news.is_empty() {
                return (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    json!({"detail": "no requested feeds identity is authenticated"}),
                );
            }
            out["feeds"] = Value::Object(news);
        }
    }
    (StatusCode::OK, out)
}

async fn handle_ws(
    State(state): State<Arc<Mutex<MockState>>>,
    headers: http::HeaderMap,
    ws: WebSocketUpgrade,
) -> Response<Body> {
    let upgrade_fault = state.lock().unwrap().ws_upgrade_faults.pop_front();
    if let Some(f) = upgrade_fault {
        let mut r = Response::new(Body::from(f.body));
        *r.status_mut() = StatusCode::from_u16(f.status).unwrap_or(StatusCode::FORBIDDEN);
        return r;
    }

    let hdr_auth = headers
        .get("x-org-auth")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    if let Some(ref raw) = hdr_auth {
        let pairs = parse_auth_pairs(Some(raw));
        let slugs = authed_slugs(&state.lock().unwrap(), &pairs);
        if slugs.is_empty() {
            return json_resp(
                StatusCode::UNAUTHORIZED,
                json!({"detail": "no valid org credentials"}),
            );
        }
    }

    ws.protocols(["orgtree-hub-stream.1"])
        .on_upgrade(move |socket| drive_ws(state, socket, hdr_auth))
        .into_response()
}

async fn drive_ws(state: Arc<Mutex<MockState>>, mut ws: WebSocket, hdr_auth: Option<String>) {
    state.lock().unwrap().ws_opens += 1;

    // 1. Expect hello
    let hello_text = match ws.recv().await {
        Some(Ok(WsMsg::Text(t))) => t.to_string(),
        _ => return,
    };
    let Ok(hello) = serde_json::from_str::<Value>(&hello_text) else {
        let _ = ws
            .send(WsMsg::Close(Some(CloseFrame {
                code: 4400,
                reason: "bad hello".into(),
            })))
            .await;
        return;
    };

    let hello_auth = hello.get("auth").and_then(Value::as_str).map(str::to_string);
    if hdr_auth.is_some() && hello_auth.is_some() {
        let _ = ws
            .send(WsMsg::Close(Some(CloseFrame {
                code: 4400,
                reason: "send credentials once".into(),
            })))
            .await;
        return;
    }

    let auth_raw = hdr_auth.or(hello_auth);
    let pairs = parse_auth_pairs(auth_raw.as_deref());

    let fault = {
        let mut s = state.lock().unwrap();
        if matches!(s.ws_close_faults.front(), Some(WsCloseFault::OnHello(_))) {
            s.ws_close_faults.pop_front()
        } else {
            None
        }
    };
    if let Some(WsCloseFault::OnHello(code)) = fault {
        let _ = ws
            .send(WsMsg::Close(Some(CloseFrame {
                code,
                reason: "injected hello close".into(),
            })))
            .await;
        return;
    }

    let (slugs, hub_name, version) = {
        let s = state.lock().unwrap();
        (authed_slugs(&s, &pairs), s.hub_name.clone(), s.version.clone())
    };
    if slugs.is_empty() {
        let _ = ws
            .send(WsMsg::Close(Some(CloseFrame {
                code: 4401,
                reason: "no valid org credentials".into(),
            })))
            .await;
        return;
    }

    let welcome = json!({
        "type": "welcome",
        "v": 1,
        "hub": hub_name,
        "version": version,
        "slugs": slugs,
        "ping_s": 25,
        "max_request": state.lock().unwrap().ws_max_request,
    });
    if ws.send(WsMsg::Text(welcome.to_string().into())).await.is_err() {
        return;
    }

    let immediate_drop = {
        let mut s = state.lock().unwrap();
        if matches!(
            s.ws_close_faults.front(),
            Some(WsCloseFault::ImmediateDropAfterWelcome)
        ) {
            s.ws_close_faults.pop_front();
            true
        } else {
            false
        }
    };
    if immediate_drop {
        return;
    }

    while let Some(msg) = ws.recv().await {
        match msg {
            Ok(WsMsg::Text(t)) => {
                let req_fault = {
                    let mut s = state.lock().unwrap();
                    if matches!(s.ws_close_faults.front(), Some(WsCloseFault::OnRequest(_))) {
                        s.ws_close_faults.pop_front()
                    } else {
                        None
                    }
                };
                if let Some(WsCloseFault::OnRequest(code)) = req_fault {
                    let _ = ws
                        .send(WsMsg::Close(Some(CloseFrame {
                            code,
                            reason: "injected request close".into(),
                        })))
                        .await;
                    return;
                }
                let Ok(v) = serde_json::from_str::<Value>(t.as_str()) else {
                    let _ = ws
                        .send(WsMsg::Close(Some(CloseFrame {
                            code: 4400,
                            reason: "bad frame".into(),
                        })))
                        .await;
                    return;
                };
                let id = v.get("id").and_then(Value::as_u64).unwrap_or(0);
                let kind = v.get("type").and_then(Value::as_str).unwrap_or("");
                let body = v.get("body").cloned().unwrap_or_else(|| json!({}));

                let (status, ans) = {
                    let mut s = state.lock().unwrap();
                    let cur_slugs = authed_slugs(&s, &pairs);
                    match kind {
                        "sync" => {
                            s.ws_sync_calls += 1;
                            run_sync(&mut s, &cur_slugs, &body)
                        }
                        "poll" => {
                            s.ws_poll_calls += 1;
                            run_poll(&mut s, &cur_slugs, &body)
                        }
                        _ => (StatusCode::BAD_REQUEST, json!({"detail": "unknown op"})),
                    }
                };
                let frame = json!({
                    "type": "answer",
                    "id": id,
                    "status": status.as_u16(),
                    "body": ans,
                });
                if ws.send(WsMsg::Text(frame.to_string().into())).await.is_err() {
                    return;
                }
            }
            Ok(WsMsg::Close(frame)) => {
                if frame.as_ref().is_some_and(|f| f.code == 1000) {
                    state.lock().unwrap().ws_clean_closes += 1;
                }
                return;
            }
            Ok(_) => {}
            Err(_) => return,
        }
    }
}

async fn handle_http(State(state): State<Arc<Mutex<MockState>>>, req: Request<Body>) -> Response<Body> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let headers = req.headers().clone();
    let body_bytes = axum::body::to_bytes(req.into_body(), 64 * 1024 * 1024)
        .await
        .unwrap_or_default();

    // Check injected redirects first
    {
        let mut s = state.lock().unwrap();
        if let Some(pos) = s.redirects.iter().position(|r| path.starts_with(&r.path_prefix)) {
            let redir = s.redirects.remove(pos).unwrap();
            let mut resp = Response::new(Body::empty());
            *resp.status_mut() = StatusCode::from_u16(redir.status).unwrap_or(StatusCode::FOUND);
            resp.headers_mut().insert(
                header::LOCATION,
                HeaderValue::from_str(&redir.location).unwrap(),
            );
            return resp;
        }
        if path != "/healthz" {
            if let Some(fault) = s.http_faults.pop_front() {
                let mut resp = json_resp(
                    StatusCode::from_u16(fault.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                    fault.body,
                );
                if let Some(ra) = fault.retry_after {
                    resp.headers_mut()
                        .insert("retry-after", HeaderValue::from_str(&ra).unwrap());
                }
                return resp;
            }
        }
    }

    let auth_header = headers
        .get("x-org-auth")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let pairs = parse_auth_pairs(auth_header.as_deref());
    let qs: HashMap<String, String> = form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .collect();

    if path == "/api/push" || path == "/api/feeds" || path.starts_with("/api/feeds/") {
        let mut s = state.lock().unwrap();
        let slugs = authed_slugs(&s, &pairs);
        let feeds_on = s.features.iter().any(|f| f == "feeds");
        return feeds::handle(&mut s.feeds, feeds_on, &slugs, &method, &path, &query, &headers, &body_bytes);
    }

    if let Some(id) = path.strip_prefix("/api/messages/").and_then(|p| p.strip_suffix("/routes")) {
        let mut s = state.lock().unwrap();
        let slugs = authed_slugs(&s, &pairs);
        let input = (method == Method::POST)
            .then(|| serde_json::from_slice::<Value>(&body_bytes).unwrap_or_default());
        let (code, v) = copies::routes(&mut s, &slugs, id, input.as_ref());
        return json_resp(code, v);
    }

    match (method, path.as_str()) {
        (Method::GET, "/healthz") => {
            let mut s = state.lock().unwrap();
            s.healthz_calls += 1;
            let mut out = json!({
                "ok": true,
                "name": s.hub_name,
                "orgs": s.identities.len(),
                "now": rt::unix_ms() as i64 + s.now_offset_ms,
            });
            if let Some(v) = &s.version {
                out["version"] = json!(v);
            }
            if !s.features.is_empty() {
                out["features"] = json!(s.features);
            }
            if let Some(limit) = s.max_attachment_bytes {
                out["max_attachment_bytes"] = json!(limit);
                out["max_message_bytes"] = json!(limit);
            }
            if s.features.iter().any(|f| f == "feeds") {
                out["hub_id"] = json!(s.feeds.hub_id);
                if let Some(slug) = &s.feeds.hub_slug {
                    out["slug"] = json!(slug);
                    out["former_slugs"] = json!(s.feeds.former_slugs);
                }
                if let Some(max) = s.feeds.max_feed_history {
                    out["max_feed_history"] = json!(max);
                }
            }
            copies::health(&s, &mut out);
            json_resp(StatusCode::OK, out)
        }
        (Method::POST, "/api/register") => {
            let body: Value = serde_json::from_slice(&body_bytes).unwrap_or_else(|_| json!({}));
            let slug = body
                .get("slug")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let secret = pairs
                .iter()
                .find(|(s, _)| s == &slug)
                .map(|(_, sec)| sec.clone());
            let Some(secret) = secret else {
                return json_resp(
                    StatusCode::UNAUTHORIZED,
                    json!({"detail": "registration requires X-Org-Auth"}),
                );
            };
            let mut s = state.lock().unwrap();
            s.last_register_bodies.push(body.clone());
            let new_fp = fp(&secret);
            if let Some(existing) = s.identities.get(&slug) {
                if existing.secret_fp != new_fp {
                    return json_resp(
                        StatusCode::FORBIDDEN,
                        json!({"detail": "slug is owned by another identity"}),
                    );
                }
            }
            let reg = Registered {
                slug: slug.clone(),
                secret_fp: new_fp,
                name: body
                    .get("org_name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                username: body
                    .get("username")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                about: body
                    .get("blurb")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                kind: body
                    .get("kind")
                    .and_then(Value::as_str)
                    .unwrap_or("agent/org")
                    .to_string(),
            };
            s.identities.insert(slug, reg);
            let roster = roster_json(&s);
            json_resp(
                StatusCode::OK,
                json!({
                    "ok": true,
                    "name": s.hub_name,
                    "version": s.version,
                    "roster": roster,
                }),
            )
        }
        (Method::POST, "/api/send") => {
            let body: Value = serde_json::from_slice(&body_bytes).unwrap_or_else(|_| json!({}));
            let mut s = state.lock().unwrap();
            let slugs = authed_slugs(&s, &pairs);
            if slugs.is_empty() {
                return json_resp(
                    StatusCode::UNAUTHORIZED,
                    json!({"detail": "sender credentials required"}),
                );
            }
            let from = body
                .get("from")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| slugs[0].clone());
            let to = body.get("to").and_then(Value::as_str).unwrap_or("").to_string();
            let id = body
                .get("id")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
            if body
                .get("kind")
                .and_then(Value::as_str)
                .is_some_and(|k| k.trim().eq_ignore_ascii_case("request"))
            {
                return json_resp(
                    StatusCode::BAD_REQUEST,
                    json!({"detail": "kind \"request\" is no longer supported; send it as a message"}),
                );
            }
            let text = body
                .get("body")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let received_at = rt::now_utc().to_rfc3339();
            let copy = match copies::accept(&s, &body, &from, &to, &received_at) {
                Ok(c) => c,
                Err((code, v)) => return json_resp(code, v),
            };
            if let Some(prev) = s.messages.iter().find(|m| m.id == id) {
                if let Err((code, v)) = copies::replay(prev, copy.as_ref()) {
                    return json_resp(code, v);
                }
                let mut out = json!({"id": prev.id, "received_at": prev.received_at, "duplicate": true});
                copies::extend(&mut out, prev.copy.as_ref());
                return json_resp(StatusCode::OK, out);
            }
            s.next_seq += 1;
            let seq = s.next_seq;
            let mut out = json!({"id": id, "received_at": received_at, "duplicate": false});
            copies::extend(&mut out, copy.as_ref());
            s.messages.push(StoredMessage {
                seq,
                id: id.clone(),
                from,
                to,
                body: text,
                thread: None,
                received_at,
                acked: false,
                delivered_at: None,
                read_at: None,
                copy,
            });
            json_resp(StatusCode::OK, out)
        }
        (Method::POST, "/api/sync") => {
            let body: Value = serde_json::from_slice(&body_bytes).unwrap_or_else(|_| json!({}));
            let mut s = state.lock().unwrap();
            s.http_sync_calls += 1;
            let slugs = authed_slugs(&s, &pairs);
            let (code, val) = run_sync(&mut s, &slugs, &body);
            json_resp(code, val)
        }
        (Method::POST, "/api/poll") => {
            let body: Value = serde_json::from_slice(&body_bytes).unwrap_or_else(|_| json!({}));
            let mut s = state.lock().unwrap();
            s.http_poll_calls += 1;
            let slugs = authed_slugs(&s, &pairs);
            let (code, val) = run_poll(&mut s, &slugs, &body);
            json_resp(code, val)
        }
        (Method::POST, "/api/ack") => {
            let body: Value = serde_json::from_slice(&body_bytes).unwrap_or_else(|_| json!({}));
            let mut s = state.lock().unwrap();
            let slugs = authed_slugs(&s, &pairs);
            if slugs.is_empty() {
                return json_resp(
                    StatusCode::UNAUTHORIZED,
                    json!({"detail": "no valid org credentials"}),
                );
            }
            let ids: Vec<String> = body
                .get("ids")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            let mut acked = 0usize;
            for m in &mut s.messages {
                if !m.acked && ids.contains(&m.id) && slugs.contains(&m.to) {
                    m.acked = true;
                    acked += 1;
                }
            }
            json_resp(StatusCode::OK, json!({"acked": acked}))
        }
        (Method::POST, "/api/receipts") => {
            let body: Value = serde_json::from_slice(&body_bytes).unwrap_or_else(|_| json!({}));
            let mut s = state.lock().unwrap();
            let slugs = authed_slugs(&s, &pairs);
            if slugs.is_empty() {
                return json_resp(
                    StatusCode::UNAUTHORIZED,
                    json!({"detail": "no valid org credentials"}),
                );
            }
            let count = body
                .get("receipts")
                .and_then(Value::as_array)
                .map(Vec::len)
                .unwrap_or(0);
            s.receipts_recorded += count as u64;
            if let Some(items) = body.get("receipts").and_then(Value::as_array) {
                s.receipts.extend(items.iter().cloned());
            }
            json_resp(StatusCode::OK, json!({"recorded": count}))
        }
        (Method::POST, "/api/attachments") => {
            let mut s = state.lock().unwrap();
            let slugs = authed_slugs(&s, &pairs);
            if slugs.is_empty() {
                return json_resp(
                    StatusCode::UNAUTHORIZED,
                    json!({"detail": "no valid org credentials"}),
                );
            }
            let id = uuid::Uuid::new_v4().simple().to_string();
            let name = qs.get("name").cloned().unwrap_or_else(|| "file".into());
            let data = body_bytes.to_vec();
            let len = data.len() as u64;
            let etag = format!("\"{}\"", &hex::encode(Sha256::digest(&data))[..32]);
            s.attachments.insert(
                id.clone(),
                StoredAttachment {
                    id: id.clone(),
                    name,
                    data,
                    etag,
                },
            );
            json_resp(StatusCode::OK, json!({"id": id, "bytes": len}))
        }
        (Method::GET, p) if p.starts_with("/api/attachments/") => {
            let aid = p.trim_start_matches("/api/attachments/").to_string();
            let mut s = state.lock().unwrap();
            let slugs = authed_slugs(&s, &pairs);
            if slugs.is_empty() {
                return json_resp(
                    StatusCode::UNAUTHORIZED,
                    json!({"detail": "no valid org credentials"}),
                );
            }
            if let Some(rh) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
                s.range_headers.push(rh.to_string());
            }
            let Some(att) = s.attachments.get(&aid).cloned() else {
                return json_resp(StatusCode::NOT_FOUND, json!({"detail": "no such attachment"}));
            };
            let total = att.data.len() as u64;
            let if_range = headers.get(header::IF_RANGE).and_then(|v| v.to_str().ok());
            let range_hdr = headers.get(header::RANGE).and_then(|v| v.to_str().ok());

            let honor_range = range_hdr.is_some()
                && if_range.is_none_or(|ir| ir == att.etag);

            if honor_range {
                let rh = range_hdr.unwrap();
                if let Some(start_str) = rh.strip_prefix("bytes=").and_then(|r| r.strip_suffix('-'))
                {
                    if let Ok(start) = start_str.parse::<u64>() {
                        if start >= total {
                            let mut r = Response::new(Body::empty());
                            *r.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
                            r.headers_mut().insert(
                                header::CONTENT_RANGE,
                                HeaderValue::from_str(&format!("bytes */{total}")).unwrap(),
                            );
                            return r;
                        }
                        let slice = Bytes::copy_from_slice(&att.data[start as usize..]);
                        let mut r = Response::new(Body::from(slice.clone()));
                        *r.status_mut() = StatusCode::PARTIAL_CONTENT;
                        r.headers_mut().insert(
                            header::ETAG,
                            HeaderValue::from_str(&att.etag).unwrap(),
                        );
                        r.headers_mut().insert(
                            header::CONTENT_RANGE,
                            HeaderValue::from_str(&format!(
                                "bytes {}-{}/{}",
                                start,
                                total - 1,
                                total
                            ))
                            .unwrap(),
                        );
                        r.headers_mut().insert(
                            header::CONTENT_LENGTH,
                            HeaderValue::from_str(&slice.len().to_string()).unwrap(),
                        );
                        return r;
                    }
                }
            }

            let mut r = Response::new(Body::from(att.data.clone()));
            *r.status_mut() = StatusCode::OK;
            r.headers_mut()
                .insert(header::ETAG, HeaderValue::from_str(&att.etag).unwrap());
            r.headers_mut().insert(
                header::CONTENT_LENGTH,
                HeaderValue::from_str(&total.to_string()).unwrap(),
            );
            r
        }
        (Method::POST, "/api/uploads") => {
            let body: Value = serde_json::from_slice(&body_bytes).unwrap_or_else(|_| json!({}));
            let mut s = state.lock().unwrap();
            let slugs = authed_slugs(&s, &pairs);
            if slugs.is_empty() {
                return json_resp(
                    StatusCode::UNAUTHORIZED,
                    json!({"detail": "no valid org credentials"}),
                );
            }
            let total = body.get("bytes").and_then(Value::as_u64).unwrap_or(0);
            let name = body
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("file")
                .to_string();
            let sha256 = body
                .get("sha256")
                .and_then(Value::as_str)
                .map(str::to_string);
            let id = uuid::Uuid::new_v4().simple().to_string();
            if total == 0 {
                let etag = format!("\"{}\"", &hex::encode(Sha256::digest([]))[..32]);
                s.attachments.insert(
                    id.clone(),
                    StoredAttachment {
                        id: id.clone(),
                        name: name.clone(),
                        data: Vec::new(),
                        etag,
                    },
                );
                return json_resp(
                    StatusCode::OK,
                    json!({"id": id, "name": name, "bytes": 0, "offset": 0, "complete": true}),
                );
            }
            s.uploads.insert(
                id.clone(),
                PartialUpload {
                    id: id.clone(),
                    name: name.clone(),
                    total,
                    sha256,
                    buf: Vec::new(),
                },
            );
            json_resp(
                StatusCode::OK,
                json!({"id": id, "name": name, "bytes": total, "offset": 0, "complete": false}),
            )
        }
        (Method::PATCH, p) if p.starts_with("/api/uploads/") => {
            let uid = p.trim_start_matches("/api/uploads/").to_string();
            let offset: u64 = qs.get("offset").and_then(|v| v.parse().ok()).unwrap_or(0);
            let mut s = state.lock().unwrap();
            let slugs = authed_slugs(&s, &pairs);
            if slugs.is_empty() {
                return json_resp(
                    StatusCode::UNAUTHORIZED,
                    json!({"detail": "no valid org credentials"}),
                );
            }
            if let Some(forced) = s.upload_409_once.take() {
                return json_resp(
                    StatusCode::CONFLICT,
                    json!({"detail": format!("this upload is at offset {forced}"), "offset": forced}),
                );
            }
            let Some(up) = s.uploads.get_mut(&uid) else {
                return json_resp(StatusCode::NOT_FOUND, json!({"detail": "no such upload"}));
            };
            if offset != up.buf.len() as u64 {
                let cur = up.buf.len() as u64;
                return json_resp(
                    StatusCode::CONFLICT,
                    json!({"detail": format!("this upload is at offset {cur}"), "offset": cur}),
                );
            }
            up.buf.extend_from_slice(&body_bytes);
            if up.buf.len() as u64 == up.total {
                if s.upload_422_sha_once {
                    s.upload_422_sha_once = false;
                    s.uploads.get_mut(&uid).unwrap().buf.clear();
                    return json_resp(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        json!({"detail": "the bytes received do not match the upload's sha256; send them again from 0", "offset": 0}),
                    );
                }
                let finished = s.uploads.remove(&uid).unwrap();
                let got_sha = hex::encode(Sha256::digest(&finished.buf));
                if let Some(want) = &finished.sha256 {
                    if want != &got_sha {
                        s.uploads.insert(
                            uid.clone(),
                            PartialUpload {
                                buf: Vec::new(),
                                ..finished
                            },
                        );
                        return json_resp(
                            StatusCode::UNPROCESSABLE_ENTITY,
                            json!({"detail": "the bytes received do not match the upload's sha256; send them again from 0", "offset": 0}),
                        );
                    }
                }
                let etag = format!("\"{}\"", &got_sha[..32]);
                let total = finished.total;
                let name = finished.name.clone();
                s.attachments.insert(
                    finished.id.clone(),
                    StoredAttachment {
                        id: finished.id,
                        name: finished.name,
                        data: finished.buf,
                        etag,
                    },
                );
                return json_resp(
                    StatusCode::OK,
                    json!({"id": uid, "name": name, "bytes": total, "offset": total, "complete": true}),
                );
            }
            let cur = up.buf.len() as u64;
            let total = up.total;
            json_resp(
                StatusCode::OK,
                json!({"id": uid, "bytes": total, "offset": cur, "complete": false}),
            )
        }
        (Method::GET, p) if p.starts_with("/api/uploads/") => {
            let uid = p.trim_start_matches("/api/uploads/").to_string();
            let s = state.lock().unwrap();
            if let Some(up) = s.uploads.get(&uid) {
                return json_resp(
                    StatusCode::OK,
                    json!({"id": up.id, "name": up.name, "bytes": up.total, "offset": up.buf.len(), "complete": false}),
                );
            }
            if let Some(att) = s.attachments.get(&uid) {
                return json_resp(
                    StatusCode::OK,
                    json!({"id": att.id, "name": att.name, "bytes": att.data.len(), "offset": att.data.len(), "complete": true}),
                );
            }
            json_resp(StatusCode::NOT_FOUND, json!({"detail": "no such upload"}))
        }
        _ => json_resp(StatusCode::NOT_FOUND, json!({"detail": "not found"})),
    }
}
