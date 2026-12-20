//! Unified `/api/stream` WebSocket carrier with automatic HTTP long-poll fallback
//! (Mail hub 2.5.0+ stream spec sections 9.1–9.4).
//!
//! Carries BOTH `sync` (Hubchat / single-identity connectors) and `poll` (Orgtree multiplexed
//! multi-identity pollers) over one WebSocket when the hub advertises `"stream"` in `/healthz`,
//! seamlessly falling back to HTTP long polling when unavailable, rate-limited, unstable, or
//! disabled.

use std::future::Future;
use std::time::Duration;

#[cfg(feature = "stream")]
use rand::Rng;
use serde::{Deserialize, Serialize};
#[cfg(feature = "stream")]
use serde_json::json;
use serde_json::Value;
use tokio::sync::Mutex;

use crate::address::HubAddress;
use crate::auth::{Auth, Secret};
use crate::capabilities::Capabilities;
#[cfg(feature = "stream")]
use crate::error::{classify_error, hub_token_error_from_code, Error};
use crate::error::Result;
#[cfg(feature = "stream")]
use crate::rt::Instant;
use crate::rt;
#[cfg(all(feature = "stream", not(target_arch = "wasm32")))]
use crate::transport::decode_error_body;
#[cfg(feature = "stream")]
use sha2::{Digest, Sha256};

#[cfg(all(feature = "stream", not(target_arch = "wasm32")))]
use crate::stream_native::WsSocket;
#[cfg(all(feature = "stream", target_arch = "wasm32"))]
use crate::stream_web::WsSocket;

#[cfg(feature = "stream")]
pub(crate) const STREAM_PROTOCOL: &str = "orgtree-hub-stream.1";
#[cfg(all(feature = "stream", target_arch = "wasm32"))]
pub(crate) const WS_TOKEN_PROTO_PREFIX: &str = "orgtree-hub-token.";
#[cfg(all(feature = "stream", not(target_arch = "wasm32")))]
pub(crate) const MAX_ANSWER_BYTES: usize = 64 * 1024 * 1024;

const DEFAULT_OPEN_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_ANSWER_SLACK: Duration = Duration::from_secs(15);
#[cfg(feature = "stream")]
const SHORT_SESSION: Duration = Duration::from_secs(30);
#[cfg(feature = "stream")]
const SHORT_SESSIONS_UNUSABLE: u32 = 3;
#[cfg(feature = "stream")]
const PROBE_MINUTES: [u64; 4] = [1, 5, 15, 60];
#[cfg(feature = "stream")]
const RECONNECT_SECS: [f64; 6] = [1.0, 2.0, 4.0, 8.0, 16.0, 30.0];
#[cfg(feature = "stream")]
const REPROBE_INTERVAL: Duration = Duration::from_secs(30 * 60);

/// Active transport mode reported in [`TransportStatus`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransportKind {
    Stream,
    #[default]
    LongPoll,
}

impl TransportKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            TransportKind::Stream => "stream",
            TransportKind::LongPoll => "long poll",
        }
    }
}

/// Snapshot of how continuous sync/poll requests are currently carried.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct TransportStatus {
    pub transport: TransportKind,
    /// Unix ms of the last transport transition.
    pub transport_since_ms: Option<u64>,
    /// Why HTTP long polling is active (`no_feature`, `handshake_<code>`, `unstable`, `limit`, `protocol_<code>`, `stream_disabled`).
    pub fallback_reason: Option<String>,
    /// Unix ms when the carrier will next probe `/api/stream`, if scheduled.
    pub next_probe_ms: Option<u64>,
}

/// Tunable stream timing configuration (useful for accelerating backoff timers in unit tests).
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct StreamConfig {
    /// Divide backoff/probe/short-session timers by this factor (minimum 1).
    pub time_divisor: u32,
    pub open_timeout: Duration,
    pub answer_slack: Duration,
    /// Force HTTP long polling even when the hub advertises `stream`.
    pub force_http_long_poll: bool,
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            time_divisor: 1,
            open_timeout: DEFAULT_OPEN_TIMEOUT,
            answer_slack: DEFAULT_ANSWER_SLACK,
            force_http_long_poll: false,
        }
    }
}

impl StreamConfig {
    pub fn time_divisor(mut self, div: u32) -> Self {
        self.time_divisor = div.max(1);
        self
    }

    pub fn open_timeout(mut self, timeout: Duration) -> Self {
        self.open_timeout = timeout;
        self
    }

    pub fn answer_slack(mut self, slack: Duration) -> Self {
        self.answer_slack = slack;
        self
    }

    pub fn force_http_long_poll(mut self, force: bool) -> Self {
        self.force_http_long_poll = force;
        self
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StreamOp {
    Sync,
    Poll,
}

impl StreamOp {
    #[cfg(feature = "stream")]
    fn as_str(&self) -> &'static str {
        match self {
            StreamOp::Sync => "sync",
            StreamOp::Poll => "poll",
        }
    }
}

#[cfg(feature = "stream")]
pub(crate) struct WelcomeInfo {
    pub(crate) version: Option<String>,
    max_request: usize,
}

#[cfg(feature = "stream")]
impl WelcomeInfo {
    pub(crate) fn parse(v: &Value) -> Self {
        Self {
            version: v.get("version").and_then(Value::as_str).map(str::to_string),
            max_request: match v.get("max_request") {
                None => 65536,
                Some(n) => n.as_u64().unwrap_or(0).min(65536) as usize,
            },
        }
    }
}

#[cfg(feature = "stream")]
pub(crate) enum OpenError {
    #[cfg(not(target_arch = "wasm32"))]
    HttpStatus {
        code: u16,
        empty_body: bool,
        body: Vec<u8>,
        retry_after: Option<String>,
    },
    Closed {
        code: u16,
        reason: String,
    },
    Failed(String),
}

#[cfg(feature = "stream")]
pub(crate) enum WsEvent {
    Text(String),
    Closed { code: Option<u16>, reason: String },
}

#[cfg(feature = "stream")]
struct Conn {
    ws: WsSocket,
    welcome: WelcomeInfo,
    auth_fp: String,
    token_fp: String,
    opened: Instant,
    answered: bool,
}

#[cfg(feature = "stream")]
enum Opening {
    Unauthorized(Error),
    HubToken(Error),
    #[cfg(not(target_arch = "wasm32"))]
    Downgraded,
    Failed(String, Option<Duration>),
}

#[cfg(feature = "stream")]
fn token_fingerprint(tok: Option<&Secret>) -> String {
    match tok {
        Some(t) => hex::encode(Sha256::digest(t.as_str().as_bytes())),
        None => String::new(),
    }
}

#[cfg(feature = "stream")]
fn ws_close_4403_error(reason: &str) -> Error {
    let code = match reason.trim() {
        c if c.starts_with("hub_token_") || c == "hub_config_invalid" => c,
        _ => "hub_token_revoked",
    };
    let detail = match code {
        "hub_token_required" => "This hub requires an access token.",
        "hub_token_expired" => "This access token has expired.",
        "hub_token_invalid" => "Invalid access token.",
        "hub_token_scope" => "This endpoint requires a member access token.",
        "hub_config_invalid" => "hub security configuration is invalid",
        _ => "This access token has been revoked.",
    };
    Error::HubToken(hub_token_error_from_code(code, detail, None))
}

#[cfg(feature = "stream")]
enum Trip {
    Answer(u16, Value),
    OverBudget,
    Retry,
    Fail(Error),
}

#[derive(Default)]
struct Inner {
    #[cfg(feature = "stream")]
    probed: bool,
    #[cfg(feature = "stream")]
    listed: bool,
    #[cfg(feature = "stream")]
    version: Option<String>,
    #[cfg(feature = "stream")]
    probed_at: Option<Instant>,
    #[cfg(feature = "stream")]
    conn: Option<Conn>,
    #[cfg(feature = "stream")]
    next_id: u64,
    #[cfg(feature = "stream")]
    next_attempt: Option<Instant>,
    #[cfg(feature = "stream")]
    probe_step: usize,
    #[cfg(feature = "stream")]
    reconnect_step: usize,
    #[cfg(feature = "stream")]
    short_sessions: u32,
    #[cfg(feature = "stream")]
    off_for_good: bool,
    #[cfg(feature = "stream")]
    unauthorized_once: bool,
    #[cfg(feature = "stream")]
    pause_next: bool,
}

pub(crate) struct StreamCarrier {
    inner: Mutex<Inner>,
    status: std::sync::Mutex<TransportStatus>,
    #[cfg(feature = "stream")]
    cfg: StreamConfig,
    #[cfg(feature = "stream")]
    client_label: Option<String>,
}

impl StreamCarrier {
    pub(crate) fn new(cfg: StreamConfig, client_label: Option<String>) -> Self {
        #[cfg(not(feature = "stream"))]
        let _ = (cfg, client_label);
        Self {
            inner: Mutex::new(Inner::default()),
            status: std::sync::Mutex::new(TransportStatus::default()),
            #[cfg(feature = "stream")]
            cfg,
            #[cfg(feature = "stream")]
            client_label,
        }
    }

    pub(crate) fn status(&self) -> TransportStatus {
        self.status.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Close any open WebSocket cleanly (sending close code 1000 via Drop).
    pub(crate) async fn close(&self) {
        let mut g = self.inner.lock().await;
        #[cfg(feature = "stream")]
        {
            g.conn = None;
        }
        let _ = &mut g;
    }

    #[cfg(feature = "stream")]
    fn scaled(&self, d: Duration) -> Duration {
        d / self.cfg.time_divisor.max(1)
    }

    fn set_transport(&self, transport: TransportKind, reason: Option<String>) {
        let mut st = self.status.lock().unwrap_or_else(|e| e.into_inner());
        if st.transport != transport
            || st.fallback_reason != reason
            || st.transport_since_ms.is_none()
        {
            tracing::debug!(
                transport = transport.as_str(),
                reason = reason.as_deref().unwrap_or(""),
                "hub stream transport state"
            );
            st.transport = transport;
            st.transport_since_ms = Some(rt::unix_ms());
            st.fallback_reason = reason;
        }
    }

    #[cfg(feature = "stream")]
    fn set_next_probe_ms(&self, next_probe_ms: Option<u64>) {
        let mut st = self.status.lock().unwrap_or_else(|e| e.into_inner());
        st.next_probe_ms = next_probe_ms;
    }

    #[cfg(feature = "stream")]
    fn use_stream(&self, g: &Inner) -> bool {
        !self.cfg.force_http_long_poll
            && g.listed
            && !g.off_for_good
            && g.next_attempt.is_none_or(|t| Instant::now() >= t)
    }

    #[cfg(feature = "stream")]
    fn fall_back(&self, g: &mut Inner, reason: &str, minutes: u64) {
        let after = self.scaled(Duration::from_secs(minutes * 60));
        self.fall_back_for(g, reason, Some(after));
        g.probe_step = 1;
    }

    #[cfg(feature = "stream")]
    fn fall_back_for(&self, g: &mut Inner, reason: &str, after: Option<Duration>) {
        let wait = match after {
            Some(d) => d,
            None => {
                let m = PROBE_MINUTES[g.probe_step.min(PROBE_MINUTES.len() - 1)];
                g.probe_step = (g.probe_step + 1).min(PROBE_MINUTES.len() - 1);
                self.scaled(Duration::from_secs(m * 60))
            }
        };
        g.conn = None;
        g.next_attempt = Some(Instant::now() + wait);
        self.set_next_probe_ms(Some(rt::unix_ms().saturating_add(wait.as_millis() as u64)));
        self.set_transport(TransportKind::LongPoll, Some(reason.into()));
    }

    #[cfg(feature = "stream")]
    async fn pause(&self, g: &mut Inner) {
        let secs = RECONNECT_SECS[g.reconnect_step.min(RECONNECT_SECS.len() - 1)];
        g.reconnect_step += 1;
        let jittered = secs * rand::thread_rng().gen_range(0.8..1.2);
        rt::sleep(self.scaled(Duration::from_secs_f64(jittered))).await;
    }

    #[cfg(feature = "stream")]
    fn unauthorized(&self, g: &mut Inner) -> Opening {
        if g.unauthorized_once {
            return Opening::Failed("handshake_401".into(), None);
        }
        g.unauthorized_once = true;
        Opening::Unauthorized(Error::Unauthorized {
            detail: "no valid org credentials".into(),
        })
    }

    #[cfg(feature = "stream")]
    async fn open(
        &self,
        address: &HubAddress,
        auth: &Auth,
        access_token: Option<&Secret>,
        #[cfg(not(target_arch = "wasm32"))] tls: std::sync::Arc<rustls::ClientConfig>,
        g: &mut Inner,
    ) -> std::result::Result<(), Opening> {
        let url = address.stream_url();
        let auth_header = auth
            .header_value()
            .map_err(|_| Opening::Failed("bad_auth".into(), None))?;
        let auth_fp = auth.auth_fingerprint();
        let token_fp = token_fingerprint(access_token);

        #[cfg(not(target_arch = "wasm32"))]
        let res = WsSocket::connect(
            &url,
            &auth_header,
            access_token,
            self.client_label.as_deref(),
            tls,
            self.cfg.open_timeout,
        )
        .await;

        #[cfg(target_arch = "wasm32")]
        let res = WsSocket::connect(
            &url,
            &auth_header,
            access_token,
            self.client_label.as_deref(),
            self.cfg.open_timeout,
        )
        .await;

        match res {
            Ok((ws, welcome)) => {
                if welcome.version.is_some() && welcome.version != g.version {
                    g.version = welcome.version.clone();
                }
                g.conn = Some(Conn {
                    ws,
                    welcome,
                    auth_fp,
                    token_fp,
                    opened: Instant::now(),
                    answered: false,
                });
                g.next_id = 0;
                g.unauthorized_once = false;
                g.probe_step = 0;
                g.next_attempt = None;
                self.set_next_probe_ms(None);
                self.set_transport(TransportKind::Stream, None);
                Ok(())
            }
            #[cfg(not(target_arch = "wasm32"))]
            Err(OpenError::HttpStatus {
                code: 403,
                empty_body: true,
                ..
            }) => Err(Opening::Downgraded),
            #[cfg(not(target_arch = "wasm32"))]
            Err(OpenError::HttpStatus {
                code: 403,
                empty_body: false,
                body,
                retry_after,
            }) => match decode_error_body(403, retry_after.as_deref(), &body) {
                err @ Error::HubToken(_) => Err(Opening::HubToken(err)),
                _ => Err(Opening::Failed("handshake_403".into(), None)),
            },
            #[cfg(not(target_arch = "wasm32"))]
            Err(OpenError::HttpStatus {
                code: 429,
                body,
                retry_after,
                ..
            }) => Err(Opening::HubToken(decode_error_body(
                429,
                retry_after.as_deref(),
                &body,
            ))),
            #[cfg(not(target_arch = "wasm32"))]
            Err(OpenError::HttpStatus { code: 401, .. }) => Err(self.unauthorized(g)),
            #[cfg(not(target_arch = "wasm32"))]
            Err(OpenError::HttpStatus {
                code: 503,
                body,
                retry_after,
                ..
            }) => match decode_error_body(503, retry_after.as_deref(), &body) {
                err @ Error::HubToken(_) => Err(Opening::HubToken(err)),
                _ => Err(Opening::Failed(
                    "handshake_503".into(),
                    Some(self.scaled(Duration::from_secs(30))),
                )),
            },
            #[cfg(not(target_arch = "wasm32"))]
            Err(OpenError::HttpStatus { code, .. }) => {
                Err(Opening::Failed(format!("handshake_{code}"), None))
            }
            Err(OpenError::Closed { code: 4401, .. }) => Err(self.unauthorized(g)),
            Err(OpenError::Closed { code: 4403, reason }) => {
                Err(Opening::HubToken(ws_close_4403_error(&reason)))
            }
            Err(OpenError::Closed { code: 4429, .. }) => Err(Opening::Failed(
                "limit".into(),
                Some(self.scaled(Duration::from_secs(15 * 60))),
            )),
            Err(OpenError::Closed {
                code: c @ (1009 | 4400),
                ..
            }) => {
                g.off_for_good = true;
                Err(Opening::Failed(
                    format!("protocol_{c}"),
                    Some(self.scaled(Duration::from_secs(60 * 60))),
                ))
            }
            Err(OpenError::Closed { code, .. }) => {
                Err(Opening::Failed(format!("closed_{code}"), None))
            }
            Err(OpenError::Failed(reason)) => Err(Opening::Failed(reason, None)),
        }
    }

    #[cfg(feature = "stream")]
    async fn trip(&self, g: &mut Inner, op: StreamOp, body: &Value, wait_secs: u64) -> Trip {
        let id = g.next_id + 1;
        let frame = json!({
            "type": op.as_str(),
            "id": id,
            "body": body,
        }).to_string();
        if frame.len() > g.conn.as_ref().expect("open stream").welcome.max_request {
            return Trip::OverBudget;
        }
        g.next_id = id;
        let deadline = Duration::from_secs(wait_secs) + self.cfg.answer_slack;
        let outcome = {
            let conn = g.conn.as_mut().expect("open stream");
            match conn.ws.send_text(frame).await {
                Err(code) => Err((code, String::new())),
                Ok(()) => match rt::timeout(deadline, async {
                    loop {
                        match conn.ws.recv_event().await {
                            WsEvent::Text(t) => {
                                let Ok(v) = serde_json::from_str::<Value>(&t) else {
                                    continue;
                                };
                                if v.get("type").and_then(Value::as_str) == Some("answer")
                                    && v.get("id").and_then(Value::as_u64) == Some(id)
                                {
                                    let status =
                                        v.get("status").and_then(Value::as_u64).unwrap_or(500) as u16;
                                    return Ok((status, v.get("body").cloned().unwrap_or(Value::Null)));
                                }
                            }
                            WsEvent::Closed { code, reason } => return Err((code, reason)),
                        }
                    }
                })
                .await
                {
                    Ok(res) => res,
                    Err(()) => Err((None, String::new())),
                },
            }
        };
        match outcome {
            Ok((status, answer)) => {
                if let Some(c) = g.conn.as_mut() {
                    c.answered = true;
                }
                g.reconnect_step = 0;
                g.short_sessions = 0;
                Trip::Answer(status, answer)
            }
            Err((code, reason)) => self.dropped(g, code, &reason),
        }
    }

    #[cfg(feature = "stream")]
    fn dropped(&self, g: &mut Inner, code: Option<u16>, reason: &str) -> Trip {
        let conn = g.conn.take();
        match code {
            Some(4401) => match self.unauthorized(g) {
                Opening::Unauthorized(e) => return Trip::Fail(e),
                _ => {
                    self.fall_back(g, "handshake_401", PROBE_MINUTES[0]);
                    return Trip::Retry;
                }
            },
            Some(4403) => {
                return Trip::Fail(ws_close_4403_error(reason));
            }
            Some(4429) => {
                self.fall_back_for(g, "limit", Some(self.scaled(Duration::from_secs(15 * 60))));
                return Trip::Retry;
            }
            Some(c @ (1009 | 4400)) => {
                g.off_for_good = true;
                self.fall_back_for(
                    g,
                    &format!("protocol_{c}"),
                    Some(self.scaled(Duration::from_secs(60 * 60))),
                );
                return Trip::Retry;
            }
            _ => {}
        }
        if let Some(c) = &conn {
            if !c.answered && c.opened.elapsed() < self.scaled(SHORT_SESSION) {
                g.short_sessions += 1;
                if g.short_sessions >= SHORT_SESSIONS_UNUSABLE {
                    g.short_sessions = 0;
                    self.fall_back_for(g, "unstable", None);
                    return Trip::Retry;
                }
            }
        }
        if code == Some(1012) && g.reconnect_step < 1 {
            g.reconnect_step = 1;
        }
        g.pause_next = true;
        Trip::Retry
    }

    /// Carry one `sync` or `poll` request via `/api/stream` (when healthy and supported) or
    /// transparently via the supplied HTTP long-poll fallback.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn carry<P, PFut, H, HFut>(
        &self,
        address: &HubAddress,
        auth: &Auth,
        access_token: Option<&Secret>,
        #[cfg(not(target_arch = "wasm32"))] tls: std::sync::Arc<rustls::ClientConfig>,
        op: StreamOp,
        body: &Value,
        wait_secs: u64,
        mut probe_caps: P,
        mut http_fallback: H,
    ) -> Result<Value>
    where
        P: FnMut(bool) -> PFut,
        PFut: Future<Output = Result<Capabilities>>,
        H: FnMut() -> HFut,
        HFut: Future<Output = Result<(Value, Option<String>)>>,
    {
        #[cfg(not(feature = "stream"))]
        {
            let _ = (address, auth, access_token, op, body, wait_secs, &mut probe_caps);
            #[cfg(not(target_arch = "wasm32"))]
            let _ = tls;
            self.set_transport(TransportKind::LongPoll, Some("stream_disabled".into()));
            let (val, _ver) = http_fallback().await?;
            return Ok(val);
        }

        #[cfg(feature = "stream")]
        {
            let mut g = self.inner.lock().await;
            if self.cfg.force_http_long_poll {
                g.conn = None;
                self.set_transport(TransportKind::LongPoll, Some("forced_http".into()));
                drop(g);
                let (val, _ver) = http_fallback().await?;
                return Ok(val);
            }

            #[cfg(not(target_arch = "wasm32"))]
            let mut handshake_403 = false;
            loop {
                if !g.probed
                    || (!g.listed
                        && g.probed_at
                            .is_some_and(|t| t.elapsed() >= self.scaled(REPROBE_INTERVAL)))
                {
                    #[cfg(not(target_arch = "wasm32"))]
                    let force = handshake_403;
                    #[cfg(target_arch = "wasm32")]
                    let force = false;
                    let caps = Box::pin(probe_caps(force)).await?;
                    g.probed = true;
                    g.probed_at = Some(Instant::now());
                    g.listed = caps.stream;
                    g.version = caps.version().map(str::to_string);
                    if g.listed {
                        if self.status().transport != TransportKind::Stream && g.next_attempt.is_none() {
                            self.set_transport(TransportKind::Stream, None);
                        }
                    } else {
                        g.conn = None;
                        g.next_attempt = None;
                        self.set_next_probe_ms(None);
                        self.set_transport(TransportKind::LongPoll, Some("no_feature".into()));
                    }
                }

                if !self.use_stream(&g) {
                    let (val, observed_ver) = Box::pin(http_fallback()).await?;
                    if observed_ver.is_some() && observed_ver != g.version {
                        g.probed = false;
                    }
                    return Ok(val);
                }

                // If multiplexed auth credentials or hub access token changed since
                // the socket opened, recycle cleanly.
                let want_fp = auth.auth_fingerprint();
                let want_token_fp = token_fingerprint(access_token);
                if g.conn
                    .as_ref()
                    .is_some_and(|c| c.auth_fp != want_fp || c.token_fp != want_token_fp)
                {
                    g.conn = None;
                }

                if g.conn.is_none() {
                    #[cfg(not(target_arch = "wasm32"))]
                    let opened = Box::pin(self.open(address, auth, access_token, tls.clone(), &mut g)).await;
                    #[cfg(target_arch = "wasm32")]
                    let opened = Box::pin(self.open(address, auth, access_token, &mut g)).await;

                    match opened {
                        Ok(()) => {}
                        Err(Opening::Unauthorized(e)) | Err(Opening::HubToken(e)) => return Err(e),
                        #[cfg(not(target_arch = "wasm32"))]
                        Err(Opening::Downgraded) if !handshake_403 => {
                            handshake_403 = true;
                            g.probed = false;
                            continue;
                        }
                        #[cfg(not(target_arch = "wasm32"))]
                        Err(Opening::Downgraded) => {
                            self.fall_back(&mut g, "handshake_403", PROBE_MINUTES[0]);
                        }
                        Err(Opening::Failed(reason, after)) => {
                            self.fall_back_for(&mut g, &reason, after);
                        }
                    }
                    continue;
                }

                // Never write a frozen set of private fields after opening
                // a socket to a different version or re-probing a 403.
                let payload = if crate::route_exchange::extended(body) {
                    let version = g.conn.as_ref().expect("open stream").welcome.version.as_deref();
                    let mut caps = Box::pin(probe_caps(false)).await?;
                    if version != caps.version() {
                        caps = Box::pin(probe_caps(true)).await?;
                    }
                    if !caps.stream {
                        g.conn = None;
                        g.probed = false;
                        continue;
                    }
                    crate::route_exchange::negotiated(body,
                        (version.is_some() && version == caps.version()).then_some(&caps))
                } else {
                    std::borrow::Cow::Borrowed(body)
                };
                match Box::pin(self.trip(&mut g, op, &payload, wait_secs)).await {
                    Trip::OverBudget => {
                        // Nothing was sent. Preserve this socket for smaller requests.
                        let (val, observed_ver) = Box::pin(http_fallback()).await?;
                        if observed_ver.is_some() && observed_ver != g.version {
                            g.probed = false;
                        }
                        return Ok(val);
                    }
                    Trip::Answer(status, answer) => {
                        if (200..300).contains(&status) {
                            return Ok(answer);
                        }
                        return Err(classify_error(status, None, answer));
                    }
                    Trip::Retry => {
                        if std::mem::take(&mut g.pause_next) {
                            self.pause(&mut g).await;
                        }
                        continue;
                    }
                    Trip::Fail(e) => return Err(e),
                }
            }
        }
    }
}
