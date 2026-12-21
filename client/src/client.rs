//! `HubClient` and `HubClientBuilder`: full typed Mail hub 2.9.0 protocol client.

use std::sync::{Arc, RwLock};
use std::time::Duration;

use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use serde_json::{json, Map, Value};
use tokio::sync::Mutex;

use crate::address::HubAddress;
use crate::auth::{valid_slug, Auth, Secret};
use crate::capabilities::{Capabilities, Health};
use crate::error::{Error, Refusal, Result};
use crate::poll::PollSession;
use crate::rt::{self, CancelToken, Instant};
use crate::stream::{StreamCarrier, StreamConfig, StreamOp, TransportStatus};
use crate::sync::SyncSession;
use crate::tls::TlsConfig;
use crate::transport::{ProxyPolicy, Transport, DEFAULT_MAX_JSON_BYTES};
use crate::types::*;

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_CAPABILITY_TTL: Duration = Duration::from_secs(300);

fn encode_path_segment(s: &str) -> String {
    utf8_percent_encode(s, NON_ALPHANUMERIC).to_string()
}

fn validate_client_label(label: &str) -> Result<String> {
    if label.len() > 64 || !label.bytes().all(|b| (0x20..=0x7e).contains(&b)) {
        return Err(Error::InvalidInput(
            "client_label must be at most 64 printable ASCII characters".into(),
        ));
    }
    Ok(label.to_string())
}

struct CachedCaps {
    caps: Capabilities,
    fetched_at: Instant,
}

/// Builder for [`HubClient`].
#[derive(Debug)]
pub struct HubClientBuilder {
    address: HubAddress,
    auth: Option<Auth>,
    access_token: Option<Secret>,
    client_label: Option<String>,
    user_agent: String,
    tls: TlsConfig,
    proxy: ProxyPolicy,
    connect_timeout: Duration,
    request_timeout: Duration,
    capability_ttl: Duration,
    max_json_bytes: u64,
    stream_config: StreamConfig,
    cancel: CancelToken,
}

impl HubClientBuilder {
    pub fn new(address: HubAddress) -> Self {
        Self {
            address,
            auth: None,
            access_token: None,
            client_label: None,
            user_agent: format!("orgtree-mailhub-client/{}", env!("CARGO_PKG_VERSION")),
            tls: TlsConfig::default(),
            proxy: ProxyPolicy::default(),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            capability_ttl: DEFAULT_CAPABILITY_TTL,
            max_json_bytes: DEFAULT_MAX_JSON_BYTES,
            stream_config: StreamConfig::default(),
            cancel: CancelToken::new(),
        }
    }

    pub fn auth(mut self, auth: Auth) -> Self {
        self.auth = Some(auth);
        self
    }

    /// Optional per-hub access token (`mht1_...`) sent on every request (`X-Hub-Token`)
    /// and WebSocket upgrade (native `X-Hub-Token` / browser `Sec-WebSocket-Protocol`).
    pub fn access_token(mut self, token: Secret) -> Self {
        self.access_token = Some(token);
        self
    }

    /// Optional client label sent in `/api/stream` `hello.client` (<= 64 printable ASCII chars).
    pub fn client_label(mut self, label: impl Into<String>) -> Self {
        self.client_label = Some(label.into());
        self
    }

    pub fn user_agent(mut self, user_agent: impl Into<String>) -> Self {
        self.user_agent = user_agent.into();
        self
    }

    pub fn tls(mut self, tls: TlsConfig) -> Self {
        self.tls = tls;
        self
    }

    pub fn proxy(mut self, proxy: ProxyPolicy) -> Self {
        self.proxy = proxy;
        self
    }

    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    pub fn capability_ttl(mut self, ttl: Duration) -> Self {
        self.capability_ttl = ttl;
        self
    }

    pub fn max_json_bytes(mut self, max_bytes: u64) -> Self {
        self.max_json_bytes = max_bytes;
        self
    }

    pub fn stream_config(mut self, config: StreamConfig) -> Self {
        self.stream_config = config;
        self
    }

    pub fn cancel_token(mut self, cancel: CancelToken) -> Self {
        self.cancel = cancel;
        self
    }

    pub fn build(self) -> Result<HubClient> {
        let client_label = match self.client_label {
            Some(l) => Some(validate_client_label(&l)?),
            None => Some(format!("mailhub-client/{}", env!("CARGO_PKG_VERSION"))),
        };
        let access_token = Arc::new(RwLock::new(self.access_token));
        let transport = Transport::new(
            &self.tls,
            &self.proxy,
            self.connect_timeout,
            &self.user_agent,
            self.max_json_bytes,
            access_token.clone(),
        )?;
        let carrier = Arc::new(StreamCarrier::new(self.stream_config, client_label));
        Ok(HubClient {
            address: self.address,
            auth: Arc::new(RwLock::new(self.auth)),
            access_token,
            transport,
            request_timeout: self.request_timeout,
            capability_ttl: self.capability_ttl,
            caps_cache: Arc::new(Mutex::new(None)),
            carrier,
            cancel: self.cancel,
        })
    }
}

/// Async client for one Orgtree Mail hub.
///
/// Cloning a `HubClient` is cheap and shares the HTTP pool, capability cache, and `/api/stream` carrier.
#[derive(Clone)]
pub struct HubClient {
    address: HubAddress,
    auth: Arc<RwLock<Option<Auth>>>,
    access_token: Arc<RwLock<Option<Secret>>>,
    pub(crate) transport: Transport,
    pub(crate) request_timeout: Duration,
    capability_ttl: Duration,
    caps_cache: Arc<Mutex<Option<CachedCaps>>>,
    pub(crate) carrier: Arc<StreamCarrier>,
    cancel: CancelToken,
}

impl HubClient {
    /// Start building a client for the given hub URL or host string.
    pub fn builder(address: &str) -> Result<HubClientBuilder> {
        Ok(HubClientBuilder::new(HubAddress::parse(address)?))
    }

    /// Start building a client from an already parsed [`HubAddress`].
    pub fn builder_with_address(address: HubAddress) -> HubClientBuilder {
        HubClientBuilder::new(address)
    }

    pub fn address(&self) -> &HubAddress {
        &self.address
    }

    pub fn cancel_token(&self) -> &CancelToken {
        &self.cancel
    }

    /// Return a cloned handle bound to a different [`CancelToken`] while sharing HTTP/TLS/cache.
    pub fn with_cancel(&self, cancel: CancelToken) -> Self {
        let mut cloned = self.clone();
        cloned.cancel = cancel;
        cloned
    }

    /// Update the active authentication credentials (for example, when Orgtree's multiplexed org set changes).
    pub fn set_auth(&self, auth: Auth) {
        let mut g = self.auth.write().unwrap_or_else(|e| e.into_inner());
        *g = Some(auth);
    }

    /// Update or clear the per-hub access token (`X-Hub-Token`, v2.10.0).
    /// Also takes effect on the next `/api/stream` request (recycling an open socket if changed).
    pub fn set_access_token(&self, token: Option<Secret>) {
        let mut g = self.access_token.write().unwrap_or_else(|e| e.into_inner());
        *g = token;
    }

    /// Snapshot the currently configured per-hub access token, if any.
    pub fn access_token(&self) -> Option<Secret> {
        self.access_token
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Redeem a short-lived hub invite code (`mhi1_...`) via `POST /api/tokens/redeem`
    /// for a fresh per-device `member` access token (`mht1_...`). Does NOT automatically
    /// store the token on `self`; call [`HubClient::set_access_token`] after persisting it.
    pub async fn redeem_invite(
        &self,
        invite: &str,
        label: Option<&str>,
    ) -> Result<RedeemedToken> {
        self.run_cancellable(async {
            let invite = invite.trim();
            if invite.is_empty() {
                return Err(Error::InvalidInput("invite code cannot be empty".into()));
            }
            let mut body = Map::new();
            body.insert("invite".into(), json!(invite));
            if let Some(l) = label.map(str::trim).filter(|s| !s.is_empty()) {
                body.insert("label".into(), json!(l));
            }
            let req = self
                .transport
                .client()
                .post(self.address.join("/api/tokens/redeem"))
                .timeout(self.request_timeout)
                .json(&Value::Object(body));
            #[derive(serde::Deserialize)]
            struct RawRedeemed {
                id: String,
                token: String,
                token_hint: String,
                label: String,
                kind: String,
                #[serde(default)]
                expires_at: Option<String>,
            }
            let raw: RawRedeemed = self.transport.execute_json(req).await?;
            Ok(RedeemedToken {
                id: raw.id,
                token: Secret::new(raw.token)?,
                token_hint: raw.token_hint,
                label: raw.label,
                kind: raw.kind,
                expires_at: raw.expires_at,
            })
        })
        .await
    }

    /// Snapshot the current authentication credentials.
    pub fn auth(&self) -> Result<Auth> {
        self.auth
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::InvalidInput("no auth credentials configured on HubClient".into()))
    }

    /// Current `/api/stream` vs HTTP long-poll transport status (never blocks on a parked poll).
    pub fn transport_status(&self) -> TransportStatus {
        self.carrier.status()
    }

    /// Gracefully close any open WebSocket stream (sending close code 1000).
    pub async fn close_stream(&self) {
        self.carrier.close().await;
    }

    pub(crate) fn auth_header(&self) -> Result<String> {
        self.auth()?.header_value()
    }

    async fn run_cancellable<T>(&self, fut: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        self.cancel.run(fut).await
    }

    pub(crate) async fn observe_version(&self, observed: Option<&str>) {
        let Some(ver) = observed else { return };
        let mut g = self.caps_cache.lock().await;
        if let Some(cached) = g.as_ref() {
            if cached.caps.version() != Some(ver) {
                *g = None;
            }
        }
    }

    // ------------------------------------------------------------------ health & capabilities

    /// Unauthenticated `GET /healthz` probe. Also refreshes the unified capability cache.
    pub async fn healthz(&self) -> Result<Health> {
        let caps = self.refresh_capabilities().await?;
        Ok(caps.health)
    }

    /// Return cached hub capabilities (probing `/healthz` when absent or past TTL).
    pub async fn capabilities(&self) -> Result<Capabilities> {
        {
            let g = self.caps_cache.lock().await;
            if let Some(cached) = g.as_ref() {
                if cached.fetched_at.elapsed() < self.capability_ttl {
                    return Ok(cached.caps.clone());
                }
            }
        }
        self.refresh_capabilities().await
    }

    /// Force a fresh `/healthz` probe and update the capability cache + clock offset.
    pub async fn refresh_capabilities(&self) -> Result<Capabilities> {
        self.run_cancellable(async {
            let asked_ms = rt::unix_ms() as i64;
            let req = self
                .transport
                .client()
                .get(self.address.join("/healthz"))
                .timeout(self.request_timeout);
            let health: Health = self.transport.execute_json(req).await?;
            let answered_ms = rt::unix_ms() as i64;
            if !health.ok {
                return Err(Error::NotAHub("hub /healthz returned ok=false".into()));
            }
            let caps = Capabilities::from_health(health, asked_ms, answered_ms);
            let mut g = self.caps_cache.lock().await;
            *g = Some(CachedCaps {
                caps: caps.clone(),
                fetched_at: Instant::now(),
            });
            Ok(caps)
        })
        .await
    }

    pub(crate) async fn require_feature(&self, feature: &'static str) -> Result<Capabilities> {
        let caps = self.capabilities().await?;
        if !caps.has(feature) {
            return Err(Error::UnsupportedFeature {
                feature,
                hub_version: caps.version().map(str::to_string),
            });
        }
        Ok(caps)
    }

    // ------------------------------------------------------------------ lifecycle & discovery

    /// Register (or refresh registration of) an identity via `POST /api/register`.
    pub async fn register(&self, req: RegisterRequest) -> Result<RegisterResponse> {
        self.run_cancellable(async {
            let auth = self.auth()?;
            let slug = match req.slug {
                Some(s) => s,
                None => auth
                    .sole_slug()
                    .ok_or_else(|| {
                        Error::InvalidInput(
                            "RegisterRequest::slug is required when using multiplexed auth".into(),
                        )
                    })?
                    .to_string(),
            };
            if !valid_slug(&slug) {
                return Err(Error::InvalidInput(format!("invalid slug '{slug}'")));
            }
            let header = auth.header_for_slug(&slug)?;
            let caps = self.capabilities().await?;

            if req.lockdown.is_some() && !caps.lockdown {
                return Err(Error::UnsupportedFeature {
                    feature: "lockdown",
                    hub_version: caps.version().map(str::to_string),
                });
            }

            let mut body = Map::new();
            body.insert("slug".into(), json!(slug));
            body.insert("org_name".into(), json!(req.name));
            body.insert("username".into(), json!(req.username));
            body.insert("blurb".into(), json!(req.about));
            if let Some(kind) = &req.kind {
                if let Some(wire) = kind.wire_for_hub(
                    caps.client_kinds,
                    req.allow_legacy_fallback,
                    caps.version().map(str::to_string),
                )? {
                    body.insert("kind".into(), json!(wire));
                }
            }
            if caps.client_kinds {
                body.insert("client_kinds".into(), json!(true));
            }
            if let Some(t) = req.name_at {
                body.insert("name_at".into(), json!(t));
            }
            if let Some(t) = req.about_at {
                body.insert("about_at".into(), json!(t));
            }
            if let Some(t) = req.kind_at {
                body.insert("kind_at".into(), json!(t));
            }
            if let Some(lockdown) = &req.lockdown {
                body.insert(
                    "lockdown".into(),
                    Value::Object(lockdown.to_json_body(false)),
                );
            }

            let http = self
                .transport
                .client()
                .post(self.address.join("/api/register"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&Value::Object(body));
            let resp: RegisterResponse = self.transport.execute_json(http).await?;
            self.observe_version(resp.version.as_deref()).await;
            Ok(resp)
        })
        .await
    }

    /// Unregister all identities in the current `Auth` via `POST /api/unregister`.
    pub async fn unregister(&self) -> Result<UnregisterResponse> {
        self.run_cancellable(async {
            let header = self.auth_header()?;
            let http = self
                .transport
                .client()
                .post(self.address.join("/api/unregister"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout);
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Fetch the full hub roster via `GET /api/roster?client_kinds=1`.
    pub async fn roster(&self) -> Result<RosterResponse> {
        self.run_cancellable(async {
            let header = self.auth_header()?;
            let http = self
                .transport
                .client()
                .get(self.address.join("/api/roster?client_kinds=1"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout);
            let resp: RosterResponse = self.transport.execute_json(http).await?;
            self.observe_version(resp.version.as_deref()).await;
            Ok(resp)
        })
        .await
    }

    /// Search/page the hub directory via `GET /api/directory`.
    pub async fn directory(&self, query: DirectoryQuery) -> Result<DirectoryResponse> {
        self.run_cancellable(async {
            self.require_feature("directory").await?;
            let header = self.auth_header()?;
            let mut ser = form_urlencoded::Serializer::new(String::new());
            ser.append_pair("client_kinds", "1");
            if let Some(q) = &query.q {
                ser.append_pair("q", q);
            }
            if let Some(after) = &query.after {
                ser.append_pair("after", after);
            }
            if let Some(limit) = query.limit {
                ser.append_pair("limit", &limit.to_string());
            }
            let url = self.address.join(&format!("/api/directory?{}", ser.finish()));
            let http = self
                .transport
                .client()
                .get(url)
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout);
            let resp: DirectoryResponse = self.transport.execute_json(http).await?;
            self.observe_version(resp.version.as_deref()).await;
            Ok(resp)
        })
        .await
    }

    // ------------------------------------------------------------------ messaging & history

    /// Send a message into the main conversation (`POST /api/send`).
    pub async fn send(&self, req: SendRequest) -> Result<SendOutcome> {
        self.run_cancellable(async {
            if !valid_slug(&req.to) {
                return Err(Error::InvalidInput(format!("invalid recipient slug '{}'", req.to)));
            }
            if req.kind.as_deref().is_some_and(|k| k.trim().eq_ignore_ascii_case("request")) {
                return Err(Error::InvalidInput(
                    "kind \"request\" is no longer supported; send it as a message".into(),
                ));
            }
            if req.body.is_some() && req.body_part.is_some() {
                return Err(Error::InvalidInput("provide body or body_part, not both".into()));
            }
            if req.attachments.len() > 10 {
                return Err(Error::InvalidInput("at most 10 attachments per message".into()));
            }
            if req.reply_to.is_some() || req.meta.is_some() || req.body_part.is_some() {
                let caps = self.capabilities().await?;
                if req.reply_to.is_some() && !caps.reply_to {
                    return Err(Error::UnsupportedFeature {
                        feature: "reply_to",
                        hub_version: caps.version().map(str::to_string),
                    });
                }
                if req.meta.is_some() && !caps.meta {
                    return Err(Error::UnsupportedFeature {
                        feature: "meta",
                        hub_version: caps.version().map(str::to_string),
                    });
                }
                if req.body_part.is_some() && !caps.long_messages {
                    return Err(Error::UnsupportedFeature {
                        feature: "long_messages",
                        hub_version: caps.version().map(str::to_string),
                    });
                }
            }
            let mut body = Map::new();
            if req.copy.is_some() {
                let caps = self.capabilities().await?;
                copies::insert(&mut body, req.copy.as_ref(), &caps, req.id.as_ref(), req.sent_at.as_deref(), "main".into())?;
            }
            let header = self.auth_header()?;
            let id = req.id.unwrap_or_else(MessageId::random);
            body.insert("id".into(), json!(id.as_str()));
            body.insert("to".into(), json!(req.to));
            if let Some(from) = req.from {
                body.insert("from".into(), json!(from));
            }
            if let Some(part) = req.body_part {
                body.insert("body_part".into(), json!(part));
            } else {
                body.insert("body".into(), json!(req.body.unwrap_or_default()));
            }
            if let Some(kind) = req.kind {
                body.insert("kind".into(), json!(kind));
            }
            if let Some(tid) = req.thread_id {
                body.insert("thread_id".into(), json!(tid));
            }
            if let Some(sent_at) = req.sent_at {
                body.insert("sent_at".into(), json!(sent_at));
            }
            if !req.attachments.is_empty() {
                body.insert("attachments".into(), json!(req.attachments));
            }
            if let Some(reply_to) = req.reply_to {
                body.insert("reply_to".into(), json!(reply_to));
            }
            if let Some(meta) = req.meta {
                if !meta.is_object() {
                    return Err(Error::InvalidInput("message meta must be a JSON object".into()));
                }
                body.insert("meta".into(), meta);
            }

            let http = self
                .transport
                .client()
                .post(self.address.join("/api/send"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&Value::Object(body));
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Send a message into an existing named hub thread (`POST /api/threads/send`).
    pub async fn send_in_thread(&self, req: ThreadSendRequest) -> Result<SendOutcome> {
        self.run_cancellable(async {
            if req.kind.as_deref().is_some_and(|k| k.trim().eq_ignore_ascii_case("request")) {
                return Err(Error::InvalidInput(
                    "kind \"request\" is no longer supported; send it as a message".into(),
                ));
            }
            let caps = self.require_feature("threads").await?;
            if !valid_slug(&req.to) {
                return Err(Error::InvalidInput(format!("invalid recipient slug '{}'", req.to)));
            }
            if !valid_thread_name(&req.thread) {
                return Err(Error::InvalidInput(format!(
                    "invalid thread name '{}'",
                    req.thread
                )));
            }
            if req.body.is_some() && req.body_part.is_some() {
                return Err(Error::InvalidInput("provide body or body_part, not both".into()));
            }
            if req.attachments.len() > 10 {
                return Err(Error::InvalidInput("at most 10 attachments per message".into()));
            }
            if req.reply_to.is_some() && !caps.reply_to {
                return Err(Error::UnsupportedFeature {
                    feature: "reply_to",
                    hub_version: caps.version().map(str::to_string),
                });
            }
            if req.meta.is_some() && !caps.meta {
                return Err(Error::UnsupportedFeature {
                    feature: "meta",
                    hub_version: caps.version().map(str::to_string),
                });
            }
            if req.body_part.is_some() && !caps.long_messages {
                return Err(Error::UnsupportedFeature {
                    feature: "long_messages",
                    hub_version: caps.version().map(str::to_string),
                });
            }

            let mut body = Map::new();
            if req.copy.is_some() && req.thread_ref.is_none() {
                return Err(Error::InvalidInput("message copy: a thread needs this hub's thread_ref".into()));
            }
            copies::insert(
                &mut body, req.copy.as_ref(), &caps, req.id.as_ref(), req.sent_at.as_deref(),
                format!("thread:{}", req.thread),
            )?;
            let header = self.auth_header()?;
            let id = req.id.unwrap_or_else(MessageId::random);
            body.insert("id".into(), json!(id.as_str()));
            body.insert("to".into(), json!(req.to));
            body.insert("thread_id".into(), json!(req.thread));
            if let Some(tr) = req.thread_ref {
                body.insert("thread_ref".into(), json!(tr));
            }
            if let Some(from) = req.from {
                body.insert("from".into(), json!(from));
            }
            if let Some(part) = req.body_part {
                body.insert("body_part".into(), json!(part));
            } else {
                body.insert("body".into(), json!(req.body.unwrap_or_default()));
            }
            if let Some(kind) = req.kind {
                body.insert("kind".into(), json!(kind));
            }
            if let Some(sent_at) = req.sent_at {
                body.insert("sent_at".into(), json!(sent_at));
            }
            if !req.attachments.is_empty() {
                body.insert("attachments".into(), json!(req.attachments));
            }
            if let Some(reply_to) = req.reply_to {
                body.insert("reply_to".into(), json!(reply_to));
            }
            if let Some(meta) = req.meta {
                if !meta.is_object() {
                    return Err(Error::InvalidInput("message meta must be a JSON object".into()));
                }
                body.insert("meta".into(), meta);
            }

            let http = self
                .transport
                .client()
                .post(self.address.join("/api/threads/send"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&Value::Object(body));
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Delete the caller's copy of one message (`DELETE /api/messages/{id}`).
    pub async fn delete_message(&self, id: &str, slug: Option<&str>) -> Result<DeleteResponse> {
        self.run_cancellable(async {
            self.require_feature("delete").await?;
            let header = self.auth_header()?;
            let mut path = format!("/api/messages/{}", encode_path_segment(id));
            if let Some(s) = slug {
                let mut ser = form_urlencoded::Serializer::new(String::new());
                ser.append_pair("slug", s);
                path.push('?');
                path.push_str(&ser.finish());
            }
            let http = self
                .transport
                .client()
                .delete(self.address.join(&path))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout);
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Unsend an unread message (`POST /api/messages/{id}/cancel`, 2.9.0 `cancel_send`).
    pub async fn cancel_message(&self, id: &str, slug: Option<&str>) -> Result<CancelOutcome> {
        self.run_cancellable(async {
            self.require_feature("cancel_send").await?;
            let header = self.auth_header()?;
            let mut path = format!("/api/messages/{}/cancel", encode_path_segment(id));
            if let Some(s) = slug {
                let mut ser = form_urlencoded::Serializer::new(String::new());
                ser.append_pair("slug", s);
                path.push('?');
                path.push_str(&ser.finish());
            }
            let http = self
                .transport
                .client()
                .post(self.address.join(&path))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout);
            self.transport.execute_json(http).await
        })
        .await
    }

    fn message_routes_path(&self, id: &str, slug: Option<&str>) -> Result<String> {
        if !crate::routing::wire::valid_route_id(id) {
            return Err(Error::InvalidInput("this message id can't have route facts".into()));
        }
        let mut path = format!("/api/messages/{id}/routes");
        if let Some(s) = slug {
            let mut ser = form_urlencoded::Serializer::new(String::new());
            ser.append_pair("slug", s);
            path.push('?');
            path.push_str(&ser.finish());
        }
        Ok(path)
    }

    /// The hubs known to hold a copied message, for its sender or recipient
    /// (`GET /api/messages/{id}/routes`, `route_facts_v1`).
    pub async fn message_routes(&self, id: &str, slug: Option<&str>) -> Result<RouteFacts> {
        self.run_cancellable(async {
            let path = self.message_routes_path(id, slug)?;
            self.require_feature("route_facts_v1").await?;
            let http = self
                .transport
                .client()
                .get(self.address.join(&path))
                .header("X-Org-Auth", self.auth_header()?)
                .timeout(self.request_timeout);
            let r: copies::MessageRoutes = self.transport.execute_json(http).await?;
            Ok(r.route_facts)
        })
        .await
    }

    /// Tell one accepted holder about the others (`POST /api/messages/{id}/routes`, sender
    /// only, `route_facts_v1`). Build `facts` with [`RouteFacts::union`]. Returns what the
    /// hub holds after merging.
    pub async fn publish_message_routes(
        &self,
        id: &str,
        slug: Option<&str>,
        facts: &RouteFacts,
    ) -> Result<RouteFacts> {
        self.run_cancellable(async {
            let path = self.message_routes_path(id, slug)?;
            self.require_feature("route_facts_v1").await?;
            let http = self
                .transport
                .client()
                .post(self.address.join(&path))
                .header("X-Org-Auth", self.auth_header()?)
                .timeout(self.request_timeout)
                .json(facts);
            let r: copies::MessageRoutes = self.transport.execute_json(http).await?;
            Ok(r.route_facts)
        })
        .await
    }

    /// List conversations (`GET /api/conversations`).
    pub async fn conversations(&self, query: ConversationsQuery) -> Result<ConversationsResponse> {
        self.run_cancellable(async {
            let caps = self.require_feature("history").await?;
            let needs_threads = query.include_threads || query.scope != ConversationScope::Pair;
            if needs_threads && !caps.threads {
                return Err(Error::UnsupportedFeature {
                    feature: "threads",
                    hub_version: caps.version().map(str::to_string),
                });
            }
            let header = self.auth_header()?;
            let mut ser = form_urlencoded::Serializer::new(String::new());
            if let Some(slug) = &query.slug {
                ser.append_pair("slug", slug);
            }
            match &query.scope {
                ConversationScope::Pair => {}
                ConversationScope::MainOnly => {
                    ser.append_pair("main", "1");
                }
                ConversationScope::Thread(t) => {
                    ser.append_pair("thread", t);
                }
            }
            if query.include_threads {
                ser.append_pair("threads", "1");
            }
            let qs = ser.finish();
            let path = if qs.is_empty() {
                "/api/conversations".to_string()
            } else {
                format!("/api/conversations?{qs}")
            };
            let http = self
                .transport
                .client()
                .get(self.address.join(&path))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout);
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Page conversation history (`GET /api/history`).
    pub async fn history(&self, query: HistoryQuery) -> Result<HistoryResponse> {
        self.run_cancellable(async {
            let caps = self.require_feature("history").await?;
            let needs_threads = query.include_threads || query.scope != ConversationScope::Pair;
            if needs_threads && !caps.threads {
                return Err(Error::UnsupportedFeature {
                    feature: "threads",
                    hub_version: caps.version().map(str::to_string),
                });
            }
            if query.with.is_empty() || query.with.contains('\0') {
                return Err(Error::InvalidInput("history 'with' address is required".into()));
            }
            let header = self.auth_header()?;
            let mut ser = form_urlencoded::Serializer::new(String::new());
            ser.append_pair("with", &query.with);
            if let Some(slug) = &query.slug {
                ser.append_pair("slug", slug);
            }
            if let Some(before) = &query.before {
                ser.append_pair("before", before);
            }
            if let Some(limit) = query.limit {
                ser.append_pair("limit", &limit.to_string());
            }
            match &query.scope {
                ConversationScope::Pair => {}
                ConversationScope::MainOnly => {
                    ser.append_pair("main", "1");
                }
                ConversationScope::Thread(t) => {
                    ser.append_pair("thread", t);
                }
            }
            if query.include_threads {
                ser.append_pair("threads", "1");
            }
            let path = format!("/api/history?{}", ser.finish());
            let http = self
                .transport
                .client()
                .get(self.address.join(&path))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout);
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Delete the caller's copies of a conversation (`DELETE /api/conversations/{with}`).
    pub async fn delete_conversation(
        &self,
        with: &str,
        scope: ConversationScope,
        slug: Option<&str>,
    ) -> Result<DeleteResponse> {
        self.run_cancellable(async {
            let caps = self.require_feature("delete").await?;
            if scope != ConversationScope::Pair && !caps.threads {
                return Err(Error::UnsupportedFeature {
                    feature: "threads",
                    hub_version: caps.version().map(str::to_string),
                });
            }
            let header = self.auth_header()?;
            let mut ser = form_urlencoded::Serializer::new(String::new());
            if let Some(s) = slug {
                ser.append_pair("slug", s);
            }
            match &scope {
                ConversationScope::Pair => {}
                ConversationScope::MainOnly => {
                    ser.append_pair("main", "1");
                }
                ConversationScope::Thread(t) => {
                    ser.append_pair("thread", t);
                }
            }
            let qs = ser.finish();
            let mut path = format!("/api/conversations/{}", encode_path_segment(with));
            if !qs.is_empty() {
                path.push('?');
                path.push_str(&qs);
            }
            let http = self
                .transport
                .client()
                .delete(self.address.join(&path))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout);
            self.transport.execute_json(http).await
        })
        .await
    }

    // ------------------------------------------------------------------ threads & thread pictures

    /// List or search threads (`GET /api/threads`).
    pub async fn list_threads(&self, query: ThreadListQuery) -> Result<ThreadListResponse> {
        self.run_cancellable(async {
            self.require_feature("threads").await?;
            let header = self.auth_header()?;
            let mut ser = form_urlencoded::Serializer::new(String::new());
            if let Some(slug) = &query.slug {
                ser.append_pair("slug", slug);
            }
            if let Some(with) = &query.with {
                ser.append_pair("with", with);
            }
            if query.state != ThreadStateFilter::All {
                ser.append_pair("state", query.state.as_str());
            }
            if let Some(q) = &query.q {
                ser.append_pair("q", q);
            }
            if let Some(after) = &query.after {
                ser.append_pair("after", after);
            }
            if let Some(limit) = query.limit {
                ser.append_pair("limit", &limit.to_string());
            }
            let qs = ser.finish();
            let path = if qs.is_empty() {
                "/api/threads".to_string()
            } else {
                format!("/api/threads?{qs}")
            };
            let http = self
                .transport
                .client()
                .get(self.address.join(&path))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout);
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Create a named thread with a peer (`POST /api/threads`).
    ///
    /// Returns [`CreateThreadOutcome::Exists`] if the hub answers 409 with an existing thread,
    /// or [`CreateThreadOutcome::Created`] (with `duplicate: true` on an idempotent `op` retry).
    pub async fn create_thread(&self, req: CreateThreadRequest) -> Result<CreateThreadOutcome> {
        self.run_cancellable(async {
            self.require_feature("threads").await?;
            if !valid_slug(&req.with) {
                return Err(Error::InvalidInput(format!("invalid peer slug '{}'", req.with)));
            }
            if !valid_thread_name(&req.thread) {
                return Err(Error::InvalidInput(format!(
                    "invalid thread name '{}'",
                    req.thread
                )));
            }
            let header = self.auth_header()?;
            let mut body = Map::new();
            body.insert("with".into(), json!(req.with));
            body.insert("thread".into(), json!(req.thread));
            if let Some(op) = req.op {
                body.insert("op".into(), json!(op));
            }
            if let Some(slug) = req.slug {
                body.insert("slug".into(), json!(slug));
            }
            let http = self
                .transport
                .client()
                .post(self.address.join("/api/threads"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&Value::Object(body));
            #[derive(serde::Deserialize)]
            struct RawCreated {
                thread: Thread,
                #[serde(default)]
                duplicate: bool,
            }
            match self.transport.execute_json::<RawCreated>(http).await {
                Ok(raw) => Ok(CreateThreadOutcome::Created {
                    thread: raw.thread,
                    duplicate: raw.duplicate,
                }),
                Err(Error::Refused(Refusal::ThreadConflict { current, .. })) => {
                    Ok(CreateThreadOutcome::Exists(*current))
                }
                Err(e) => Err(e),
            }
        })
        .await
    }

    /// Open or close a thread (`POST /api/threads/state`).
    pub async fn set_thread_state(&self, req: ThreadStateRequest) -> Result<ThreadStateResponse> {
        self.run_cancellable(async {
            self.require_feature("threads").await?;
            if !valid_slug(&req.with) {
                return Err(Error::InvalidInput(format!("invalid peer slug '{}'", req.with)));
            }
            if !valid_thread_name(&req.thread) {
                return Err(Error::InvalidInput(format!(
                    "invalid thread name '{}'",
                    req.thread
                )));
            }
            let header = self.auth_header()?;
            let mut body = Map::new();
            body.insert("with".into(), json!(req.with));
            body.insert("thread".into(), json!(req.thread));
            body.insert("state".into(), json!(req.state.as_str()));
            if let Some(rev) = req.if_rev {
                body.insert("if_rev".into(), json!(rev));
            }
            if let Some(tr) = req.thread_ref {
                body.insert("thread_ref".into(), json!(tr));
            }
            if let Some(slug) = req.slug {
                body.insert("slug".into(), json!(slug));
            }
            let http = self
                .transport
                .client()
                .post(self.address.join("/api/threads/state"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&Value::Object(body));
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Fetch a thread's picture record (`GET /api/threads/picture`, 2.9.0 `thread_pictures`).
    pub async fn get_thread_picture(
        &self,
        req: GetThreadPictureRequest,
    ) -> Result<ThreadPictureResponse> {
        self.run_cancellable(async {
            self.require_feature("thread_pictures").await?;
            if !valid_slug(&req.with) {
                return Err(Error::InvalidInput(format!("invalid peer slug '{}'", req.with)));
            }
            if !valid_thread_name(&req.thread) {
                return Err(Error::InvalidInput(format!(
                    "invalid thread name '{}'",
                    req.thread
                )));
            }
            let header = self.auth_header()?;
            let mut ser = form_urlencoded::Serializer::new(String::new());
            ser.append_pair("with", &req.with);
            ser.append_pair("thread", &req.thread);
            if let Some(tr) = &req.thread_ref {
                ser.append_pair("thread_ref", tr);
            }
            if let Some(slug) = &req.slug {
                ser.append_pair("slug", slug);
            }
            let path = format!("/api/threads/picture?{}", ser.finish());
            let http = self
                .transport
                .client()
                .get(self.address.join(&path))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout);
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Set or remove a thread's picture record (`POST /api/threads/picture`, 2.9.0 `thread_pictures`).
    pub async fn set_thread_picture(
        &self,
        req: SetThreadPictureRequest,
    ) -> Result<SetThreadPictureResponse> {
        self.run_cancellable(async {
            self.require_feature("thread_pictures").await?;
            if !valid_slug(&req.with) {
                return Err(Error::InvalidInput(format!("invalid peer slug '{}'", req.with)));
            }
            if !valid_thread_name(&req.thread) {
                return Err(Error::InvalidInput(format!(
                    "invalid thread name '{}'",
                    req.thread
                )));
            }
            let header = self.auth_header()?;
            let mut body = Map::new();
            body.insert("with".into(), json!(req.with));
            body.insert("thread".into(), json!(req.thread));
            body.insert("picture".into(), serde_json::to_value(&req.picture).map_err(|e| Error::InvalidInput(e.to_string()))?);
            if let Some(tr) = req.thread_ref {
                body.insert("thread_ref".into(), json!(tr));
            }
            if let Some(slug) = req.slug {
                body.insert("slug".into(), json!(slug));
            }
            let http = self
                .transport
                .client()
                .post(self.address.join("/api/threads/picture"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&Value::Object(body));
            self.transport.execute_json(http).await
        })
        .await
    }

    // ------------------------------------------------------------------ receipts

    /// Record `delivered`, `read`, and/or `seen` receipts (`POST /api/receipts`).
    ///
    /// `seen` items are omitted gracefully when the hub does not advertise `private_read`.
    pub async fn send_receipts(&self, batch: ReceiptBatch) -> Result<ReceiptsResponse> {
        self.run_cancellable(async {
            if batch.is_empty() {
                return Ok(ReceiptsResponse { recorded: 0 });
            }
            let has_seen = batch.receipts.iter().any(|r| r.state == ReceiptState::Seen);
            let receipts = if has_seen {
                let caps = self.capabilities().await?;
                if caps.private_read {
                    batch.receipts
                } else {
                    batch
                        .receipts
                        .into_iter()
                        .filter(|r| r.state != ReceiptState::Seen)
                        .collect()
                }
            } else {
                batch.receipts
            };
            if receipts.is_empty() {
                return Ok(ReceiptsResponse { recorded: 0 });
            }
            let header = self.auth_header()?;
            let http = self
                .transport
                .client()
                .post(self.address.join("/api/receipts"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&json!({ "receipts": receipts }));
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Best-effort bounded flush of receipts (used by `ConnectorRunner` after a handler completes,
    /// even if the handler itself triggered `cancel_token` for clean shutdown).
    pub(crate) async fn send_receipts_flush(
        &self,
        batch: ReceiptBatch,
        timeout: Duration,
    ) -> Result<ReceiptsResponse> {
        if batch.receipts.is_empty() {
            return Ok(ReceiptsResponse { recorded: 0 });
        }
        let header = self.auth_header()?;
        let http = self
            .transport
            .client()
            .post(self.address.join("/api/receipts"))
            .header("X-Org-Auth", header)
            .timeout(timeout)
            .json(&json!({ "receipts": batch.receipts }));
        self.transport.execute_json(http).await
    }

    // ------------------------------------------------------------------ presence, status, typing

    /// Declare presence (`POST /api/presence`, symmetric across all kinds in 2.8.0+).
    pub async fn set_presence(&self, req: PresenceUpdate) -> Result<PresenceResponse> {
        self.run_cancellable(async {
            self.require_feature("busy").await?;
            let header = self.auth_header()?;
            let mut body = Map::new();
            body.insert("busy".into(), json!(req.busy));
            if let Some(dnd) = req.dnd {
                body.insert("dnd".into(), json!(dnd));
            }
            if let Some(active) = req.active {
                body.insert("active".into(), json!(active));
            }
            if let Some(active_at) = req.active_at {
                body.insert("active_at".into(), json!(active_at));
            }
            if let Some(now) = req.now {
                body.insert("now".into(), json!(now));
            }
            match req.thread_active {
                ThreadActivePatch::Keep => {}
                ThreadActivePatch::Clear => {
                    body.insert("thread_active".into(), Value::Null);
                }
                ThreadActivePatch::Set(map) => {
                    body.insert("thread_active".into(), json!(map));
                }
            }
            if let Some(slug) = req.slug {
                body.insert("slug".into(), json!(slug));
            }
            let http = self
                .transport
                .client()
                .post(self.address.join("/api/presence"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&Value::Object(body));
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Set chosen status (`POST /api/status`: `auto`, `online`, `busy`, `dnd`, `invisible`).
    pub async fn set_status(&self, status: Status, slug: Option<&str>) -> Result<StatusResponse> {
        self.run_cancellable(async {
            let caps = self.require_feature("status").await?;
            if status == Status::Invisible && !caps.invisible {
                return Err(Error::UnsupportedFeature {
                    feature: "invisible",
                    hub_version: caps.version().map(str::to_string),
                });
            }
            let header = self.auth_header()?;
            let mut body = Map::new();
            body.insert("status".into(), json!(status.as_str()));
            if let Some(s) = slug {
                body.insert("slug".into(), json!(s));
            }
            let http = self
                .transport
                .client()
                .post(self.address.join("/api/status"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&Value::Object(body));
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Declare whether a syncing device is currently in foreground use (`POST /api/devices/active`).
    pub async fn set_device_active(
        &self,
        req: DeviceActiveRequest,
    ) -> Result<DeviceActiveResponse> {
        self.run_cancellable(async {
            self.require_feature("active").await?;
            let header = self.auth_header()?;
            let mut body = Map::new();
            body.insert("device_id".into(), json!(req.device_id));
            body.insert("active".into(), json!(req.active));
            if let Some(thread) = req.thread {
                body.insert("thread".into(), json!(thread));
            }
            if let Some(slug) = req.slug {
                body.insert("slug".into(), json!(slug));
            }
            let http = self
                .transport
                .client()
                .post(self.address.join("/api/devices/active"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&Value::Object(body));
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Send an ephemeral typing heartbeat (`POST /api/typing`).
    pub async fn send_typing(&self, req: TypingRequest) -> Result<TypingResponse> {
        self.run_cancellable(async {
            let caps = self.require_feature("typing").await?;
            if req.to.is_empty() || req.to.len() > 10 {
                return Err(Error::InvalidInput("typing 'to' requires 1..=10 addresses".into()));
            }
            if let Some(t) = &req.thread {
                if !caps.threads {
                    return Err(Error::UnsupportedFeature {
                        feature: "threads",
                        hub_version: caps.version().map(str::to_string),
                    });
                }
                if !valid_thread_name(t) {
                    return Err(Error::InvalidInput(format!("invalid thread name '{t}'")));
                }
            }
            let header = self.auth_header()?;
            let mut body = Map::new();
            body.insert("to".into(), json!(req.to));
            if let Some(t) = req.thread {
                body.insert("thread".into(), json!(t));
            }
            if let Some(slug) = req.slug {
                body.insert("slug".into(), json!(slug));
            }
            let http = self
                .transport
                .client()
                .post(self.address.join("/api/typing"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&Value::Object(body));
            self.transport.execute_json(http).await
        })
        .await
    }

    // ------------------------------------------------------------------ profile & pictures

    /// Update profile fields (`POST /api/profile`) with optional LWW timestamps.
    pub async fn update_profile(&self, req: ProfileUpdate) -> Result<ProfileUpdateResponse> {
        self.run_cancellable(async {
            let caps = self.require_feature("profile").await?;
            let header = self.auth_header()?;
            let mut body = Map::new();
            if let Some(slug) = req.slug {
                body.insert("slug".into(), json!(slug));
            }
            if let Some(name) = req.name {
                body.insert("name".into(), json!(name));
            }
            if let Some(about) = req.about {
                body.insert("about".into(), json!(about));
            }
            if let Some(lang) = req.language {
                body.insert("language".into(), json!(lang.unwrap_or_default()));
            }
            if let Some(kind) = &req.kind {
                if let Some(wire) = kind.wire_for_hub(
                    caps.client_kinds,
                    req.allow_legacy_fallback,
                    caps.version().map(str::to_string),
                )? {
                    body.insert("kind".into(), json!(wire));
                }
            }
            if caps.client_kinds {
                body.insert("client_kinds".into(), json!(true));
            }
            if let Some(at) = req.at {
                body.insert("at".into(), json!(at));
            }
            if let Some(t) = req.name_at {
                body.insert("name_at".into(), json!(t));
            }
            if let Some(t) = req.about_at {
                body.insert("about_at".into(), json!(t));
            }
            if let Some(t) = req.language_at {
                body.insert("language_at".into(), json!(t));
            }
            if let Some(t) = req.kind_at {
                body.insert("kind_at".into(), json!(t));
            }
            let http = self
                .transport
                .client()
                .post(self.address.join("/api/profile"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&Value::Object(body));
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Fetch an address's profile picture record (`GET /api/profile-picture?slug=...`).
    pub async fn get_profile_picture(&self, slug: &str) -> Result<ProfilePictureResponse> {
        self.run_cancellable(async {
            self.require_feature("profile_pictures").await?;
            let header = self.auth_header()?;
            let mut ser = form_urlencoded::Serializer::new(String::new());
            ser.append_pair("slug", slug);
            let path = format!("/api/profile-picture?{}", ser.finish());
            let http = self
                .transport
                .client()
                .get(self.address.join(&path))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout);
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Publish or remove the caller's profile picture (`POST /api/profile-picture`).
    pub async fn set_profile_picture(
        &self,
        picture: PictureRecord,
        slug: Option<&str>,
    ) -> Result<SetProfilePictureResponse> {
        self.run_cancellable(async {
            self.require_feature("profile_pictures").await?;
            let header = self.auth_header()?;
            let mut body = Map::new();
            body.insert(
                "picture".into(),
                serde_json::to_value(&picture).map_err(|e| Error::InvalidInput(e.to_string()))?,
            );
            if let Some(s) = slug {
                body.insert("slug".into(), json!(s));
            }
            let http = self
                .transport
                .client()
                .post(self.address.join("/api/profile-picture"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&Value::Object(body));
            self.transport.execute_json(http).await
        })
        .await
    }

    // ------------------------------------------------------------------ safety: blocks & lockdown

    /// Fetch the caller's block list (`GET /api/blocks`).
    pub async fn get_blocks(&self, slug: Option<&str>) -> Result<BlocksResponse> {
        self.run_cancellable(async {
            self.require_feature("blocking").await?;
            let header = self.auth_header()?;
            let path = match slug {
                Some(s) => {
                    let mut ser = form_urlencoded::Serializer::new(String::new());
                    ser.append_pair("slug", s);
                    format!("/api/blocks?{}", ser.finish())
                }
                None => "/api/blocks".to_string(),
            };
            let http = self
                .transport
                .client()
                .get(self.address.join(&path))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout);
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Block or unblock a peer address (`POST /api/blocks`).
    pub async fn set_block(
        &self,
        address: &str,
        blocked: bool,
        slug: Option<&str>,
    ) -> Result<BlocksResponse> {
        self.run_cancellable(async {
            self.require_feature("blocking").await?;
            if !valid_slug(address) {
                return Err(Error::InvalidInput(format!("invalid address '{address}'")));
            }
            let header = self.auth_header()?;
            let mut body = Map::new();
            body.insert("address".into(), json!(address));
            body.insert("blocked".into(), json!(blocked));
            if let Some(s) = slug {
                body.insert("slug".into(), json!(s));
            }
            let http = self
                .transport
                .client()
                .post(self.address.join("/api/blocks"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&Value::Object(body));
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Fetch the caller's lockdown policy (`GET /api/lockdown`).
    pub async fn get_lockdown(&self, slug: Option<&str>) -> Result<LockdownState> {
        self.run_cancellable(async {
            self.require_feature("lockdown").await?;
            let header = self.auth_header()?;
            let path = match slug {
                Some(s) => {
                    let mut ser = form_urlencoded::Serializer::new(String::new());
                    ser.append_pair("slug", s);
                    format!("/api/lockdown?{}", ser.finish())
                }
                None => "/api/lockdown".to_string(),
            };
            let http = self
                .transport
                .client()
                .get(self.address.join(&path))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout);
            self.transport.execute_json(http).await
        })
        .await
    }

    /// Set or lift lockdown (`POST /api/lockdown`).
    pub async fn set_lockdown(&self, policy: LockdownPolicy) -> Result<LockdownState> {
        self.run_cancellable(async {
            self.require_feature("lockdown").await?;
            let header = self.auth_header()?;
            let body = policy.to_json_body(true);
            let http = self
                .transport
                .client()
                .post(self.address.join("/api/lockdown"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&Value::Object(body));
            self.transport.execute_json(http).await
        })
        .await
    }

    // ------------------------------------------------------------------ poll / ack / sync

    /// Acknowledge persisted queued messages for any authenticated identity (`POST /api/ack`).
    pub async fn ack(&self, ids: &[impl AsRef<str>]) -> Result<AckResponse> {
        self.run_cancellable(async {
            if ids.is_empty() {
                return Ok(AckResponse { acked: 0 });
            }
            let header = self.auth_header()?;
            let list: Vec<&str> = ids.iter().map(AsRef::as_ref).collect();
            let http = self
                .transport
                .client()
                .post(self.address.join("/api/ack"))
                .header("X-Org-Auth", header)
                .timeout(self.request_timeout)
                .json(&json!({ "ids": list }));
            self.transport.execute_json(http).await
        })
        .await
    }

    // The carrier can refresh /healthz after the session prepared a body.
    // Rebuild private sections against that result before HTTP serialization.
    async fn receive_body<'a>(&self, body: &'a Value) -> Result<std::borrow::Cow<'a, Value>> {
        if !crate::route_exchange::extended(body) {
            return Ok(std::borrow::Cow::Borrowed(body));
        }
        let caps = self.capabilities().await?;
        Ok(crate::route_exchange::negotiated(body, Some(&caps)))
    }

    /// Execute one `POST /api/sync` call via `/api/stream` (or automatic HTTP long-poll fallback).
    pub(crate) async fn sync_raw(&self, body: &Value, wait_secs: u64, auth: &Auth) -> Result<SyncBatch> {
        self.run_cancellable(async {
            let auth_header = auth.header_value()?;
            let http_timeout = Duration::from_secs(wait_secs.saturating_add(30));

            let access_token = self.access_token();
            let raw = Box::pin(self.carrier.carry(
                &self.address,
                auth,
                access_token.as_ref(),
                #[cfg(not(target_arch = "wasm32"))]
                self.transport.tls_config(),
                StreamOp::Sync,
                body,
                wait_secs,
                |force_refresh| async move {
                    if force_refresh {
                        self.refresh_capabilities().await
                    } else {
                        self.capabilities().await
                    }
                },
                || {
                    let auth_header = auth_header.clone();
                    async move {
                        let req = self
                            .transport
                            .client()
                            .post(self.address.join("/api/sync"))
                            .header("X-Org-Auth", auth_header)
                            .timeout(http_timeout)
                            .json(self.receive_body(body).await?.as_ref());
                        let val: Value = self.transport.execute_json(req).await?;
                        let ver = val.get("version").and_then(Value::as_str).map(str::to_string);
                        Ok((val, ver))
                    }
                },
            ))
            .await?;
            let batch: SyncBatch = serde_json::from_value(raw)
                .map_err(|e| Error::NotAHub(format!("invalid /api/sync response: {e}")))?;
            self.observe_version(batch.version.as_deref()).await;
            Ok(batch)
        })
        .await
    }

    /// Execute one `POST /api/poll` call via `/api/stream` (or automatic HTTP long-poll fallback).
    pub(crate) async fn poll_raw(
        &self,
        stream_body: &Value,
        http_body: Option<&Value>,
        wait_secs: u64,
        wants_client_kinds: bool,
        auth: &Auth,
    ) -> Result<PollBatch> {
        self.run_cancellable(async {
            let auth_header = auth.header_value()?;
            let http_timeout = Duration::from_secs(wait_secs.saturating_add(30));

            let access_token = self.access_token();
            let raw = Box::pin(self.carrier.carry(
                &self.address,
                auth,
                access_token.as_ref(),
                #[cfg(not(target_arch = "wasm32"))]
                self.transport.tls_config(),
                StreamOp::Poll,
                stream_body,
                wait_secs,
                |force_refresh| async move {
                    if force_refresh {
                        self.refresh_capabilities().await
                    } else {
                        self.capabilities().await
                    }
                },
                || {
                    let auth_header = auth_header.clone();
                    async move {
                        let mut ser = form_urlencoded::Serializer::new(String::new());
                        ser.append_pair("wait", &wait_secs.to_string());
                        if wants_client_kinds {
                            ser.append_pair("client_kinds", "1");
                        }
                        let url = self.address.join(&format!("/api/poll?{}", ser.finish()));
                        let mut req = self
                            .transport
                            .client()
                            .post(url)
                            .header("X-Org-Auth", auth_header)
                            .timeout(http_timeout);
                        if let Some(b) = http_body {
                            req = req.json(self.receive_body(b).await?.as_ref());
                        }
                        let val: Value = self.transport.execute_json(req).await?;
                        let ver = val.get("version").and_then(Value::as_str).map(str::to_string);
                        Ok((val, ver))
                    }
                },
            ))
            .await?;
            let batch: PollBatch = serde_json::from_value(raw)
                .map_err(|e| Error::NotAHub(format!("invalid /api/poll response: {e}")))?;
            self.observe_version(batch.version.as_deref()).await;
            Ok(batch)
        })
        .await
    }

    /// Create a cursor-managed [`SyncSession`] (`POST /api/sync` over WS `/api/stream` + HTTP fallback).
    pub fn sync_stream(&self, config: SyncConfig) -> SyncSession {
        SyncSession::new(self.clone(), config)
    }

    /// Create a multiplexed [`PollSession`] (`POST /api/poll` over WS `/api/stream` + HTTP fallback + `ack`).
    pub fn poll_stream(&self, config: PollConfig) -> PollSession {
        PollSession::new(self.clone(), config)
    }
}
