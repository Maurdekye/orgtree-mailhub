//! Secure hubs (v2.10.0, schema 26, feature `secure_hubs`): optional per-hub
//! admission tokens (`member` and read-only `operator`), short-lived invite
//! redemption (`POST /api/tokens/redeem`), in-memory token authority synced via
//! PostgreSQL `LISTEN mailhub_tokens` + periodic reconciliation, live
//! cancellation on revoke / natural expiry / runtime `secure` flip, and an
//! invalid-presented-credential-only per-IP rate limiter.
//!
//! Raw tokens (`mht1_...`) and invite codes (`mhi1_...`) are NEVER stored,
//! logged, or derived in `Debug`. Only SHA-256 hashes live in PostgreSQL and
//! in memory.

use std::collections::{HashMap, VecDeque};
use std::io::Write;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::{DateTime, Utc};
use http::{header, HeaderMap, HeaderValue, StatusCode};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;
use tokio_postgres::{AsyncMessage, NoTls};
use tokio_util::sync::CancellationToken;

use crate::api::{json as json_resp, refuse, ApiError, ApiResult, Hub, Req};
use crate::clock;
use crate::config::Config;
use crate::db::{self, Db};

// Dormant private diagnostic. No route or startup caller.
#[cfg(all(
    feature = "receiver-read",
    not(any(
        feature = "route-test",
        feature = "copy-test",
        feature = "push-test",
        feature = "test-clock",
        feature = "translate-test"
    ))
))]
#[cfg_attr(not(test), allow(dead_code))]
mod discovery;

pub const HEADER_NAME: &str = "x-hub-token";
pub const WS_TOKEN_PROTO_PREFIX: &str = "orgtree-hub-token.";
pub const NOTIFY_CHANNEL: &str = "mailhub_tokens";

pub const INVITE_FILE_FORMAT: &str = "orgtree-mailhub-invite";
pub const INVITE_FILE_VERSION: u32 = 1;
pub const INVITE_FILE_MAX_HUBS: usize = 8;
pub const INVITE_FILE_MAX_URL_LEN: usize = 255;

const LABEL_MAX_CHARS: usize = 120;
const LAST_USED_DEBOUNCE: Duration = Duration::from_secs(60);
const RATE_WINDOW: Duration = Duration::from_secs(60);
const RATE_MAX_BAD: usize = 10;
const RATE_BLOCK_DURATION: Duration = Duration::from_secs(60);
const RATE_MAX_IPS: usize = 10_000;

/// Token privilege level (v2.10.0: two kinds only; invites only mint `Member`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenKind {
    Member,
    Operator,
}

impl TokenKind {
    pub fn as_str(self) -> &'static str {
        match self {
            TokenKind::Member => "member",
            TokenKind::Operator => "operator",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "member" => Some(TokenKind::Member),
            "operator" => Some(TokenKind::Operator),
            _ => None,
        }
    }
}

/// Effective `secure` switch state combining `HUB_SECURE` and
/// `HUB_RUNTIME_CONFIG_FILE`. Invalid runtime files fail CLOSED (`503`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SecureState {
    Enabled { source: &'static str },
    Disabled { source: &'static str },
    Invalid,
}

impl SecureState {
    pub fn is_enabled(self) -> bool {
        matches!(self, SecureState::Enabled { .. })
    }

    pub fn source(self) -> Option<&'static str> {
        match self {
            SecureState::Enabled { source } | SecureState::Disabled { source } => Some(source),
            SecureState::Invalid => None,
        }
    }
}

/// Read the effective `secure` mode: `HUB_RUNTIME_CONFIG_FILE`'s `"secure"`
/// boolean wins when present; missing file or omitted key falls back to
/// `cfg.secure`; unreadable, malformed JSON, or non-bool `"secure"` fails
/// closed (`SecureState::Invalid` -> `503 hub_config_invalid`).
pub fn effective_secure(cfg: &Config) -> SecureState {
    let from_env = || {
        if cfg.secure {
            SecureState::Enabled { source: "env" }
        } else {
            SecureState::Disabled { source: "env" }
        }
    };
    let Some(path) = &cfg.runtime_config_file else {
        return from_env();
    };
    let text = match std::fs::read(path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return from_env(),
        Err(_) => return SecureState::Invalid,
    };
    let Ok(Value::Object(obj)) = serde_json::from_slice::<Value>(&text) else {
        return SecureState::Invalid;
    };
    match obj.get("secure") {
        None => from_env(),
        Some(Value::Bool(true)) => SecureState::Enabled { source: "runtime_file" },
        Some(Value::Bool(false)) => SecureState::Disabled { source: "runtime_file" },
        Some(_) => SecureState::Invalid,
    }
}

/// Verified active hub access token metadata carried on a request (no secret).
#[derive(Clone, Debug)]
pub struct AdmittedToken {
    pub id: String,
    pub kind: TokenKind,
    pub label: String,
    pub cancel: CancellationToken,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TokenStatus {
    Active,
    Revoked,
    Expired,
}

#[derive(Clone)]
struct TokenRecord {
    id: String,
    kind: TokenKind,
    label: String,
    expires_at: Option<DateTime<Utc>>,
    revoked_at: Option<DateTime<Utc>>,
}

impl TokenRecord {
    fn status(&self, now: DateTime<Utc>) -> TokenStatus {
        if self.revoked_at.is_some() {
            TokenStatus::Revoked
        } else if self.expires_at.is_some_and(|e| e <= now) {
            TokenStatus::Expired
        } else {
            TokenStatus::Active
        }
    }
}

struct TokenState {
    by_hash: HashMap<[u8; 32], TokenRecord>,
    by_id: HashMap<String, TokenRecord>,
    cancels: HashMap<String, CancellationToken>,
    /// Cancelled whenever effective `secure` transitions `false -> true`,
    /// replaced with a fresh token whenever it transitions `true -> false`.
    secure_on: CancellationToken,
    last_secure: bool,
}

impl Default for TokenState {
    fn default() -> Self {
        Self {
            by_hash: HashMap::new(),
            by_id: HashMap::new(),
            cancels: HashMap::new(),
            secure_on: CancellationToken::new(),
            last_secure: false,
        }
    }
}

#[derive(Default)]
struct IpBucket {
    bad: VecDeque<Instant>,
    blocked_until: Option<Instant>,
}

#[derive(Default)]
struct RateLimiter {
    entries: HashMap<IpAddr, IpBucket>,
}

impl RateLimiter {
    /// Record an invalid presented credential for `ip`. Returns `Some(retry_after_secs)`
    /// if the peer IP is currently blocked (or crosses the 10-per-60s threshold).
    fn check_and_record_bad(&mut self, ip: IpAddr, now: Instant) -> Option<i64> {
        if !self.entries.contains_key(&ip) && self.entries.len() >= RATE_MAX_IPS {
            self.prune(now);
            if self.entries.len() >= RATE_MAX_IPS {
                if let Some(evict) = self.entries.keys().next().copied() {
                    self.entries.remove(&evict);
                }
            }
        }
        let bucket = self.entries.entry(ip).or_default();
        if let Some(until) = bucket.blocked_until {
            if now < until {
                let rem = until.saturating_duration_since(now).as_secs().max(1) as i64;
                return Some(rem);
            }
            bucket.blocked_until = None;
            bucket.bad.clear();
        }
        while bucket.bad.front().is_some_and(|t| now.saturating_duration_since(*t) >= RATE_WINDOW) {
            bucket.bad.pop_front();
        }
        bucket.bad.push_back(now);
        if bucket.bad.len() > RATE_MAX_BAD {
            bucket.blocked_until = Some(now + RATE_BLOCK_DURATION);
            return Some(RATE_BLOCK_DURATION.as_secs() as i64);
        }
        None
    }

    fn prune(&mut self, now: Instant) {
        self.entries.retain(|_, b| {
            if let Some(until) = b.blocked_until {
                if now < until {
                    return true;
                }
                b.blocked_until = None;
            }
            while b.bad.front().is_some_and(|t| now.saturating_duration_since(*t) >= RATE_WINDOW) {
                b.bad.pop_front();
            }
            !b.bad.is_empty()
        });
    }
}

struct TouchState {
    last_flushed: HashMap<String, Instant>,
    dirty: HashMap<String, DateTime<Utc>>,
}

impl Default for TouchState {
    fn default() -> Self {
        Self {
            last_flushed: HashMap::new(),
            dirty: HashMap::new(),
        }
    }
}

/// Structured HTTP refusal for hub access token checks.
#[derive(Clone, Debug)]
pub struct TokenRefusal {
    pub status: StatusCode,
    pub code: &'static str,
    pub detail: &'static str,
    pub retry_after: Option<i64>,
}

impl TokenRefusal {
    pub fn into_api_error(self) -> ApiError {
        let body = json!({ "detail": self.detail, "code": self.code });
        match self.retry_after {
            Some(secs) if self.status == StatusCode::TOO_MANY_REQUESTS => ApiError::Retry(body, secs),
            _ => ApiError::Body(self.status, body),
        }
    }
}

pub enum TokenCheck {
    Allowed(Option<AdmittedToken>),
    Refused(TokenRefusal),
}

enum VerifyOutcome {
    Active(AdmittedToken),
    Revoked,
    Expired,
    Invalid,
}

/// Live cancellation guard for parked HTTP calls (`poll`, `sync`, `link/take`)
/// and WebSocket streams (`/api/stream`).
#[derive(Clone)]
pub struct TokenGuard {
    inner: GuardInner,
}

#[derive(Clone)]
enum GuardInner {
    Admitted {
        id: String,
        cancel: CancellationToken,
        expires_at: Option<DateTime<Utc>>,
    },
    OpenHub {
        secure_on: CancellationToken,
    },
}

impl TokenGuard {
    pub(crate) fn route_id(&self) -> Option<&str> {
        match &self.inner {
            GuardInner::Admitted { id, .. } => Some(id),
            GuardInner::OpenHub { .. } => None,
        }
    }

    /// Synchronous check before answering a parked call.
    pub fn check_now(&self, hub: &Hub) -> Result<(), TokenRefusal> {
        match effective_secure(&hub.cfg) {
            SecureState::Invalid => Err(config_invalid_refusal()),
            SecureState::Disabled { .. } => Ok(()),
            SecureState::Enabled { .. } => match &self.inner {
                GuardInner::OpenHub { .. } => Err(TokenRefusal {
                    status: StatusCode::FORBIDDEN,
                    code: "hub_token_required",
                    detail: "This hub requires an access token.",
                    retry_after: None,
                }),
                GuardInner::Admitted { id, expires_at, .. } => {
                    let now = clock::now();
                    if expires_at.is_some_and(|e| e <= now) {
                        return Err(TokenRefusal {
                            status: StatusCode::FORBIDDEN,
                            code: "hub_token_expired",
                            detail: "This access token has expired.",
                            retry_after: None,
                        });
                    }
                    match hub.tokens.status_of_id(id, now) {
                        TokenStatus::Active => Ok(()),
                        TokenStatus::Revoked => Err(TokenRefusal {
                            status: StatusCode::FORBIDDEN,
                            code: "hub_token_revoked",
                            detail: "This access token has been revoked.",
                            retry_after: None,
                        }),
                        TokenStatus::Expired => Err(TokenRefusal {
                            status: StatusCode::FORBIDDEN,
                            code: "hub_token_expired",
                            detail: "This access token has expired.",
                            retry_after: None,
                        }),
                    }
                }
            },
        }
    }

    /// Resolves as soon as this connection's admission ends (revoked, naturally
    /// expired, or hub flipped `secure: false -> true`). Returns `(code, detail)`.
    pub async fn terminated(&self, hub: &Hub) -> (&'static str, &'static str) {
        match &self.inner {
            GuardInner::OpenHub { secure_on } => {
                secure_on.cancelled().await;
                ("hub_token_required", "This hub requires an access token.")
            }
            GuardInner::Admitted { id, cancel, expires_at } => loop {
                let expiry_wait = async {
                    match expires_at {
                        Some(exp) => {
                            let rem = (*exp - clock::now()).to_std().unwrap_or(Duration::ZERO);
                            tokio::time::sleep(rem).await;
                        }
                        None => std::future::pending::<()>().await,
                    }
                };
                let cancel_wait = async {
                    if cancel.is_cancelled() {
                        std::future::pending::<()>().await;
                    } else {
                        cancel.cancelled().await;
                    }
                };
                tokio::select! {
                    _ = cancel_wait => {
                        let st = effective_secure(&hub.cfg);
                        if !matches!(st, SecureState::Disabled { .. }) {
                            return match hub.tokens.status_of_id(id, clock::now()) {
                                TokenStatus::Expired => ("hub_token_expired", "This access token has expired."),
                                _ => ("hub_token_revoked", "This access token has been revoked."),
                            };
                        }
                        // Hub is currently open; wait until secure flips ON.
                        let open_tok = hub.tokens.secure_on_token();
                        open_tok.cancelled().await;
                        return match hub.tokens.status_of_id(id, clock::now()) {
                            TokenStatus::Expired => ("hub_token_expired", "This access token has expired."),
                            _ => ("hub_token_revoked", "This access token has been revoked."),
                        };
                    }
                    _ = expiry_wait => {
                        let st = effective_secure(&hub.cfg);
                        if !matches!(st, SecureState::Disabled { .. }) {
                            return ("hub_token_expired", "This access token has expired.");
                        }
                        let open_tok = hub.tokens.secure_on_token();
                        open_tok.cancelled().await;
                        return ("hub_token_expired", "This access token has expired.");
                    }
                }
            },
        }
    }
}

/// Read-only snapshot of an already-cached access token by hash, without
/// mutating `state`, `touches`, or `rate`. `cancel` is `Some` only when
/// `st.cancels` currently holds an active cancellation token for `rec.id`
/// (never synthesized for a cached-inactive record).
#[cfg(feature = "account-observe")]
#[derive(Clone)]
pub(crate) struct CachedTokenObservation {
    pub(crate) id: String,
    pub(crate) expires_at: Option<DateTime<Utc>>,
    pub(crate) cancel: Option<CancellationToken>,
}

/// Authoritative in-memory token table + rate limiter owned by `Hub`.
pub struct Tokens {
    state: RwLock<TokenState>,
    rate: Mutex<RateLimiter>,
    touches: Mutex<TouchState>,
}

impl Default for Tokens {
    fn default() -> Self {
        Self {
            state: RwLock::new(TokenState::default()),
            rate: Mutex::new(RateLimiter::default()),
            touches: Mutex::new(TouchState::default()),
        }
    }
}

fn config_invalid_refusal() -> TokenRefusal {
    TokenRefusal {
        status: StatusCode::SERVICE_UNAVAILABLE,
        code: "hub_config_invalid",
        detail: "hub security configuration is invalid",
        retry_after: None,
    }
}

fn sha256_bytes(s: &str) -> [u8; 32] {
    let d = Sha256::digest(s.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(&d);
    out
}

fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let mut buf = [0u8; N];
    getrandom::getrandom(&mut buf).map_err(|e| anyhow!("OS CSPRNG unavailable: {e}"))?;
    Ok(buf)
}

fn mint_token_material() -> Result<(String, String, String, [u8; 32])> {
    let id_bytes = random_bytes::<8>()?;
    let id = format!("tok_{}", hex::encode(id_bytes));
    let secret_bytes = random_bytes::<32>()?;
    let b64 = URL_SAFE_NO_PAD.encode(secret_bytes);
    let raw = format!("mht1_{b64}");
    let hint = format!("mht1_{}", &b64[..4]);
    let hash = sha256_bytes(&raw);
    Ok((id, raw, hint, hash))
}

fn mint_invite_material() -> Result<(String, String, [u8; 32])> {
    let id_bytes = random_bytes::<8>()?;
    let id = format!("inv_{}", hex::encode(id_bytes));
    let secret_bytes = random_bytes::<16>()?;
    let b64 = URL_SAFE_NO_PAD.encode(secret_bytes);
    let raw = format!("mhi1_{b64}");
    let hash = sha256_bytes(&raw);
    Ok((id, raw, hash))
}

pub fn validate_label(raw: &str) -> Result<String, &'static str> {
    let clean: String = raw.replace('\0', "").trim().to_string();
    if clean.is_empty() {
        return Err("label is required (1-120 printable characters)");
    }
    let chars = clean.chars().count();
    if chars > LABEL_MAX_CHARS {
        return Err("label must be at most 120 characters");
    }
    if clean.chars().any(|c| c.is_control()) {
        return Err("label must contain printable characters only");
    }
    Ok(clean)
}

/// Extract optional `X-Hub-Token` header value. Absent returns `None`; present
/// empty/non-ASCII returns `Some("")` so it fails as invalid rather than missing.
pub fn header_token(headers: &HeaderMap) -> Option<&str> {
    headers.get(HEADER_NAME).map(|v| v.to_str().map(str::trim).unwrap_or(""))
}

/// Extract an optional `orgtree-hub-token.<tok>` entry from `Sec-WebSocket-Protocol`.
/// Returns `Err` if more than one token subprotocol was sent.
pub fn ws_protocol_token(headers: &HeaderMap) -> Result<Option<String>, &'static str> {
    let mut found: Option<String> = None;
    for hv in headers.get_all(header::SEC_WEBSOCKET_PROTOCOL) {
        let Ok(text) = hv.to_str() else { continue };
        for item in text.split(',') {
            let trimmed = item.trim();
            if let Some(tok) = trimmed.strip_prefix(WS_TOKEN_PROTO_PREFIX) {
                if found.is_some() {
                    return Err("send credentials once");
                }
                found = Some(tok.to_string());
            }
        }
    }
    Ok(found)
}

impl Tokens {
    /// Load the initial token snapshot and sync the `secure_on` latch.
    pub async fn load_initial(&self, cfg: &Config, db: &Db) -> Result<()> {
        self.reload(db).await?;
        self.sync_secure_state(effective_secure(cfg));
        Ok(())
    }

    /// Reload all token rows from PostgreSQL and cancel any tokens that were
    /// revoked, deleted, or naturally expired since the previous snapshot.
    pub async fn reload(&self, db: &Db) -> Result<()> {
        let c = db.get().await?;
        let rows = db::query(
            &c,
            "SELECT id, token_hash, label, kind, expires_at, revoked_at FROM access_tokens",
            &[],
        )
        .await?;
        let now = clock::now();
        let mut by_hash = HashMap::with_capacity(rows.len());
        let mut by_id = HashMap::with_capacity(rows.len());
        for r in rows {
            let id: String = r.get(0);
            let hash_vec: Vec<u8> = r.get(1);
            let Ok(hash): Result<[u8; 32], _> = hash_vec.try_into() else { continue };
            let label: String = r.get(2);
            let kind_str: String = r.get(3);
            let Some(kind) = TokenKind::parse(&kind_str) else { continue };
            let expires_at: Option<DateTime<Utc>> = r.get(4);
            let revoked_at: Option<DateTime<Utc>> = r.get(5);
            let rec = TokenRecord { id: id.clone(), kind, label, expires_at, revoked_at };
            by_hash.insert(hash, rec.clone());
            by_id.insert(id, rec);
        }

        let mut to_cancel = Vec::new();
        {
            let mut st = self.state.write().unwrap_or_else(|e| e.into_inner());
            st.cancels.retain(|id, ct| {
                let keep = by_id.get(id).is_some_and(|rec| rec.status(now) == TokenStatus::Active);
                if !keep {
                    to_cancel.push(ct.clone());
                }
                keep
            });
            for rec in by_id.values() {
                if rec.status(now) == TokenStatus::Active {
                    st.cancels.entry(rec.id.clone()).or_insert_with(CancellationToken::new);
                }
            }
            st.by_hash = by_hash;
            st.by_id = by_id;
        }
        for ct in to_cancel {
            ct.cancel();
        }
        Ok(())
    }

    /// Insert a freshly redeemed token into memory immediately after commit.
    fn insert_live(&self, hash: [u8; 32], rec: TokenRecord) {
        let mut st = self.state.write().unwrap_or_else(|e| e.into_inner());
        st.cancels.entry(rec.id.clone()).or_insert_with(CancellationToken::new);
        st.by_id.insert(rec.id.clone(), rec.clone());
        st.by_hash.insert(hash, rec);
    }

    /// Check natural expiry on in-memory active tokens and sync runtime `secure`
    /// state (cancelling `secure_on` if `secure` flipped `false -> true`).
    pub fn reconcile_memory(&self, cfg: &Config) {
        let now = clock::now();
        let mut to_cancel = Vec::new();
        {
            let mut guard = self.state.write().unwrap_or_else(|e| e.into_inner());
            let TokenState { by_id, cancels, .. } = &mut *guard;
            cancels.retain(|id, ct| {
                let keep = by_id.get(id).is_some_and(|rec| rec.status(now) == TokenStatus::Active);
                if !keep {
                    to_cancel.push(ct.clone());
                }
                keep
            });
        }
        for ct in to_cancel {
            ct.cancel();
        }
        self.sync_secure_state(effective_secure(cfg));
    }

    fn sync_secure_state(&self, state: SecureState) {
        let now_enforcing = !matches!(state, SecureState::Disabled { .. });
        let fire = {
            let mut st = self.state.write().unwrap_or_else(|e| e.into_inner());
            if now_enforcing && !st.last_secure {
                st.last_secure = true;
                Some(st.secure_on.clone())
            } else if !now_enforcing && st.last_secure {
                st.last_secure = false;
                st.secure_on = CancellationToken::new();
                None
            } else {
                None
            }
        };
        if let Some(ct) = fire {
            ct.cancel();
        }
    }

    pub fn secure_on_token(&self) -> CancellationToken {
        let st = self.state.read().unwrap_or_else(|e| e.into_inner());
        st.secure_on.clone()
    }

    pub fn guard(&self, admitted: Option<&AdmittedToken>) -> TokenGuard {
        match admitted {
            Some(tok) => TokenGuard {
                inner: GuardInner::Admitted {
                    id: tok.id.clone(),
                    cancel: tok.cancel.clone(),
                    expires_at: tok.expires_at,
                },
            },
            None => TokenGuard {
                inner: GuardInner::OpenHub {
                    secure_on: self.secure_on_token(),
                },
            },
        }
    }

    fn status_of_id(&self, id: &str, now: DateTime<Utc>) -> TokenStatus {
        let st = self.state.read().unwrap_or_else(|e| e.into_inner());
        match st.by_id.get(id) {
            Some(rec) => rec.status(now),
            None => TokenStatus::Revoked,
        }
    }

    /// True if `id` is a currently active, unexpired, unrevoked `member` token.
    /// Used by the outbound push worker when `secure` is enabled.
    pub fn is_active_member_id(&self, id: &str) -> bool {
        let now = clock::now();
        let st = self.state.read().unwrap_or_else(|e| e.into_inner());
        st.by_id
            .get(id)
            .is_some_and(|rec| rec.kind == TokenKind::Member && rec.status(now) == TokenStatus::Active)
    }

    fn verify_raw(&self, raw: &str, now: DateTime<Utc>) -> VerifyOutcome {
        if raw.is_empty() {
            return VerifyOutcome::Invalid;
        }
        let hash = sha256_bytes(raw);
        let st = self.state.read().unwrap_or_else(|e| e.into_inner());
        let Some(rec) = st.by_hash.get(&hash) else {
            return VerifyOutcome::Invalid;
        };
        match rec.status(now) {
            TokenStatus::Revoked => VerifyOutcome::Revoked,
            TokenStatus::Expired => VerifyOutcome::Expired,
            TokenStatus::Active => {
                let cancel = st
                    .cancels
                    .get(&rec.id)
                    .cloned()
                    .unwrap_or_else(CancellationToken::new);
                VerifyOutcome::Active(AdmittedToken {
                    id: rec.id.clone(),
                    kind: rec.kind,
                    label: rec.label.clone(),
                    cancel,
                    expires_at: rec.expires_at,
                })
            }
        }
    }

    fn touch_last_used(&self, id: &str) {
        let now_mono = Instant::now();
        let mut g = self.touches.lock().unwrap_or_else(|e| e.into_inner());
        if g.last_flushed
            .get(id)
            .is_some_and(|t| now_mono.saturating_duration_since(*t) < LAST_USED_DEBOUNCE)
        {
            return;
        }
        g.last_flushed.insert(id.to_string(), now_mono);
        g.dirty.insert(id.to_string(), clock::now());
    }

    pub async fn flush_last_used(&self, db: &Db) {
        let batch: Vec<(String, DateTime<Utc>)> = {
            let mut g = self.touches.lock().unwrap_or_else(|e| e.into_inner());
            g.dirty.drain().collect()
        };
        if batch.is_empty() {
            return;
        }
        let Ok(c) = db.get().await else { return };
        for (id, ts) in batch {
            let _ = db::execute(
                &c,
                "UPDATE access_tokens SET last_used_at = GREATEST(COALESCE(last_used_at, $2), $2) WHERE id = $1",
                &[&id, &ts],
            )
            .await;
        }
    }

    pub fn sweep_rate_limiter(&self) {
        let mut g = self.rate.lock().unwrap_or_else(|e| e.into_inner());
        g.prune(Instant::now());
    }

    fn check_rate_limit(&self, peer_ip: Option<IpAddr>) -> Option<i64> {
        let ip = peer_ip?;
        let mut g = self.rate.lock().unwrap_or_else(|e| e.into_inner());
        g.check_and_record_bad(ip, Instant::now())
    }

    /// Read-only peek of an already-cached token by hash without mutating
    /// `state`, `touches`, or `rate`. `cancel` is `Some` only when `st.cancels`
    /// currently holds an entry for `rec.id` (never synthesized).
    #[cfg(feature = "account-observe")]
    pub(crate) fn peek_cached_by_hash(&self, hash: &[u8; 32]) -> Option<CachedTokenObservation> {
        let st = self.state.read().unwrap_or_else(|e| e.into_inner());
        let rec = st.by_hash.get(hash)?;
        let cancel = st.cancels.get(&rec.id).cloned();
        Some(CachedTokenObservation {
            id: rec.id.clone(),
            expires_at: rec.expires_at,
            cancel,
        })
    }

    /// Record a rejected syntactically-valid hub token against `peer_ip`
    /// (called only after releasing any database transaction/connection).
    #[cfg(feature = "account-observe")]
    pub(crate) fn record_bad_token_ip(&self, peer_ip: Option<IpAddr>) -> Option<i64> {
        self.check_rate_limit(peer_ip)
    }

    #[cfg(all(test, feature = "account-observe"))]
    pub(crate) fn test_snapshot_counts(&self) -> (usize, usize, usize, usize) {
        let st = self.state.read().unwrap_or_else(|e| e.into_inner());
        let touches = self.touches.lock().unwrap_or_else(|e| e.into_inner());
        let rate = self.rate.lock().unwrap_or_else(|e| e.into_inner());
        (
            st.by_hash.len(),
            touches.dirty.len(),
            touches.last_flushed.len(),
            rate.entries.len(),
        )
    }

    #[cfg(all(test, feature = "account-observe"))]
    pub(crate) fn test_seed_cached_token(
        &self,
        hash: [u8; 32],
        id: &str,
        kind: TokenKind,
        expires_at: Option<DateTime<Utc>>,
        revoked_at: Option<DateTime<Utc>>,
        cancel: Option<CancellationToken>,
    ) {
        let rec = TokenRecord {
            id: id.to_string(),
            kind,
            label: "test".to_string(),
            expires_at,
            revoked_at,
        };
        let mut st = self.state.write().unwrap_or_else(|e| e.into_inner());
        st.by_hash.insert(hash, rec.clone());
        st.by_id.insert(rec.id.clone(), rec);
        match cancel {
            Some(ct) => {
                st.cancels.insert(id.to_string(), ct);
            }
            None => {
                st.cancels.remove(id);
            }
        }
    }

    fn looks_like_token(raw: &str) -> bool {
        raw.starts_with("mht1_")
            && raw.len() == 48
            && raw[5..]
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    }

    async fn verify_raw_with_db(&self, db: &Db, raw: &str, now: DateTime<Utc>) -> VerifyOutcome {
        let fast = self.verify_raw(raw, now);
        if !matches!(fast, VerifyOutcome::Invalid) || !Self::looks_like_token(raw) {
            return fast;
        }
        let hash = sha256_bytes(raw);
        let Ok(c) = db.get().await else {
            return VerifyOutcome::Invalid;
        };
        let row = match db::query_opt(
            &c,
            "SELECT id, label, kind, expires_at, revoked_at FROM access_tokens WHERE token_hash = $1",
            &[&&hash[..]],
        )
        .await
        {
            Ok(Some(r)) => r,
            _ => return VerifyOutcome::Invalid,
        };
        let id: String = row.get(0);
        let label: String = row.get(1);
        let kind_str: String = row.get(2);
        let Some(kind) = TokenKind::parse(&kind_str) else {
            return VerifyOutcome::Invalid;
        };
        let expires_at: Option<DateTime<Utc>> = row.get(3);
        let revoked_at: Option<DateTime<Utc>> = row.get(4);
        let rec = TokenRecord { id: id.clone(), kind, label, expires_at, revoked_at };
        let status = rec.status(now);
        let cancel = {
            let mut st = self.state.write().unwrap_or_else(|e| e.into_inner());
            let ct = if status == TokenStatus::Active {
                st.cancels
                    .entry(rec.id.clone())
                    .or_insert_with(CancellationToken::new)
                    .clone()
            } else {
                CancellationToken::new()
            };
            st.by_id.insert(rec.id.clone(), rec.clone());
            st.by_hash.insert(hash, rec.clone());
            ct
        };
        match status {
            TokenStatus::Revoked => VerifyOutcome::Revoked,
            TokenStatus::Expired => VerifyOutcome::Expired,
            TokenStatus::Active => VerifyOutcome::Active(AdmittedToken {
                id: rec.id,
                kind: rec.kind,
                label: rec.label,
                cancel,
                expires_at: rec.expires_at,
            }),
        }
    }

    /// Enforce hub admission for an HTTP request or WebSocket upgrade.
    pub async fn authorize(
        &self,
        cfg: &Config,
        db: &Db,
        presented: Option<&str>,
        required_kind: TokenKind,
        peer_ip: Option<IpAddr>,
    ) -> TokenCheck {
        let sec = effective_secure(cfg);
        self.sync_secure_state(sec);
        match sec {
            SecureState::Invalid => TokenCheck::Refused(config_invalid_refusal()),
            SecureState::Disabled { .. } => {
                // When open, ignore absent/stale/invalid tokens, but if a valid
                // matching token IS presented, attach it so staged push/register
                // calls record provenance before `secure` flips ON (P1).
                if let Some(raw) = presented {
                    if let VerifyOutcome::Active(tok) =
                        self.verify_raw_with_db(db, raw, clock::now()).await
                    {
                        if tok.kind == required_kind {
                            self.touch_last_used(&tok.id);
                            return TokenCheck::Allowed(Some(tok));
                        }
                    }
                }
                TokenCheck::Allowed(None)
            }
            SecureState::Enabled { .. } => match presented {
                None => TokenCheck::Refused(TokenRefusal {
                    status: StatusCode::FORBIDDEN,
                    code: "hub_token_required",
                    detail: match required_kind {
                        TokenKind::Member => "This hub requires an access token.",
                        TokenKind::Operator => "This hub requires an operator access token.",
                    },
                    retry_after: None,
                }),
                Some(raw) => match self.verify_raw_with_db(db, raw, clock::now()).await {
                    VerifyOutcome::Active(tok) => {
                        // Valid active tokens ALWAYS bypass peer-IP blocks.
                        if tok.kind != required_kind {
                            return TokenCheck::Refused(TokenRefusal {
                                status: StatusCode::FORBIDDEN,
                                code: "hub_token_scope",
                                detail: match required_kind {
                                    TokenKind::Member => "This endpoint requires a member access token.",
                                    TokenKind::Operator => "This endpoint requires an operator access token.",
                                },
                                retry_after: None,
                            });
                        }
                        self.touch_last_used(&tok.id);
                        TokenCheck::Allowed(Some(tok))
                    }
                    bad => {
                        if let Some(retry_after) = self.check_rate_limit(peer_ip) {
                            return TokenCheck::Refused(TokenRefusal {
                                status: StatusCode::TOO_MANY_REQUESTS,
                                code: "hub_token_rate_limited",
                                detail: "too many invalid access tokens; retry later",
                                retry_after: Some(retry_after),
                            });
                        }
                        let (code, detail) = match bad {
                            VerifyOutcome::Revoked => ("hub_token_revoked", "This access token has been revoked."),
                            VerifyOutcome::Expired => ("hub_token_expired", "This access token has expired."),
                            _ => ("hub_token_invalid", "Invalid access token."),
                        };
                        TokenCheck::Refused(TokenRefusal {
                            status: StatusCode::FORBIDDEN,
                            code,
                            detail,
                            retry_after: None,
                        })
                    }
                },
            },
        }
    }

    /// Optional `X-Hub-Token` validation for `GET /healthz`: never rejects the
    /// `/healthz` request itself, returning `(Option<AdmittedToken>, token_json)`.
    pub async fn probe_health_token(
        &self,
        db: &Db,
        raw: &str,
        peer_ip: Option<IpAddr>,
    ) -> (Option<AdmittedToken>, Value) {
        match self.verify_raw_with_db(db, raw, clock::now()).await {
            VerifyOutcome::Active(tok) => {
                self.touch_last_used(&tok.id);
                let info = json!({
                    "valid": true,
                    "kind": tok.kind.as_str(),
                    "id": tok.id,
                    "label": tok.label,
                });
                (Some(tok), info)
            }
            bad => {
                if self.check_rate_limit(peer_ip).is_some() {
                    return (None, json!({ "valid": false, "code": "hub_token_rate_limited" }));
                }
                let code = match bad {
                    VerifyOutcome::Revoked => "hub_token_revoked",
                    VerifyOutcome::Expired => "hub_token_expired",
                    _ => "hub_token_invalid",
                };
                (None, json!({ "valid": false, "code": code }))
            }
        }
    }
}

/// Ensure a stable non-secret `hub_id` UUID exists in `hub_meta` and return it.
pub async fn ensure_hub_id(db: &Db) -> Result<String> {
    let c = db.get().await?;
    let generated = uuid::Uuid::new_v4().to_string();
    db::execute(
        &c,
        "INSERT INTO hub_meta (k, v) VALUES ('hub_id', to_jsonb($1::text)) ON CONFLICT (k) DO NOTHING",
        &[&generated],
    )
    .await?;
    let row = db::query_one(&c, "SELECT v #>> '{}' FROM hub_meta WHERE k = 'hub_id'", &[]).await?;
    Ok(row.get(0))
}

/// Background PostgreSQL `LISTEN mailhub_tokens` + periodic reconciliation loop.
/// Holds only a `Weak<Hub>` + `stop` token so dropping `Hub` terminates the loop
/// and closes its dedicated PostgreSQL connection immediately.
pub fn spawn_watch_loop(
    hub: &Arc<Hub>,
    stop: CancellationToken,
) -> oneshot::Receiver<()> {
    let (ready_tx, ready_rx) = oneshot::channel();
    let weak = Arc::downgrade(hub);
    let cfg = hub.cfg.clone();
    let shutdown = hub.shutdown.clone();
    tokio::spawn(async move {
        watch_loop(weak, cfg, stop, shutdown, Some(ready_tx)).await;
    });
    ready_rx
}

async fn watch_loop(
    weak: Weak<Hub>,
    cfg: Config,
    stop: CancellationToken,
    shutdown: CancellationToken,
    mut ready: Option<oneshot::Sender<()>>,
) {
    let reconcile_every = Duration::from_millis(cfg.token_reconcile_ms.max(50));
    loop {
        if stop.is_cancelled() || shutdown.is_cancelled() || weak.upgrade().is_none() {
            if let Some(tx) = ready.take() {
                let _ = tx.send(());
            }
            return;
        }
        let pg_cfg = match Db::config_for(&cfg) {
            Ok(c) => c,
            Err(_) => {
                if let Some(tx) = ready.take() {
                    let _ = tx.send(());
                }
                return;
            }
        };
        match pg_cfg.connect(NoTls).await {
            Ok((client, mut conn)) => {
                let (ntx, mut nrx) = tokio::sync::mpsc::unbounded_channel::<()>();
                let conn_stop = stop.clone();
                let conn_shut = shutdown.clone();
                let conn_task = tokio::spawn(async move {
                    let mut stream = futures::stream::poll_fn(|cx| conn.poll_message(cx));
                    loop {
                        tokio::select! {
                            _ = conn_stop.cancelled() => break,
                            _ = conn_shut.cancelled() => break,
                            msg = futures::StreamExt::next(&mut stream) => match msg {
                                Some(Ok(AsyncMessage::Notification(_))) => {
                                    let _ = ntx.send(());
                                }
                                Some(Ok(_)) => {}
                                Some(Err(_)) | None => break,
                            }
                        }
                    }
                });

                // Strictly LISTEN BEFORE snapshot reload (PG docs ordering).
                let listen_ok = client
                    .batch_execute(&format!("LISTEN {NOTIFY_CHANNEL}"))
                    .await
                    .is_ok();
                if listen_ok {
                    if let Some(hub) = weak.upgrade() {
                        let _ = hub.tokens.reload(&hub.db).await;
                        hub.tokens.reconcile_memory(&hub.cfg);
                    } else {
                        conn_task.abort();
                        return;
                    }
                    if let Some(tx) = ready.take() {
                        let _ = tx.send(());
                    }

                    let mut tick = tokio::time::interval(reconcile_every);
                    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    tick.tick().await; // consume immediate first tick
                    loop {
                        tokio::select! {
                            _ = stop.cancelled() => {
                                conn_task.abort();
                                return;
                            }
                            _ = shutdown.cancelled() => {
                                conn_task.abort();
                                return;
                            }
                            notif = nrx.recv() => match notif {
                                Some(()) => {
                                    // Coalesce burst notifications.
                                    while nrx.try_recv().is_ok() {}
                                    let Some(hub) = weak.upgrade() else {
                                        conn_task.abort();
                                        return;
                                    };
                                    let _ = hub.tokens.reload(&hub.db).await;
                                    hub.tokens.reconcile_memory(&hub.cfg);
                                    hub.routes.signal();
                                }
                                None => break, // PG LISTEN connection dropped; reconnect
                            },
                            _ = tick.tick() => {
                                let Some(hub) = weak.upgrade() else {
                                    conn_task.abort();
                                    return;
                                };
                                let _ = hub.tokens.reload(&hub.db).await;
                                hub.tokens.reconcile_memory(&hub.cfg);
                                hub.tokens.flush_last_used(&hub.db).await;
                            }
                        }
                    }
                }
                conn_task.abort();
                drop(client);
            }
            Err(_) => {
                if let Some(tx) = ready.take() {
                    let _ = tx.send(());
                }
                // Even if PG is temporarily unavailable, keep reconciling memory/runtime file.
                if let Some(hub) = weak.upgrade() {
                    hub.tokens.reconcile_memory(&hub.cfg);
                } else {
                    return;
                }
            }
        }
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
        }
    }
}

// ------------------------------------------------------------ HTTP redeem route

/// `POST /api/tokens/redeem {invite, label?}`: exchange a short-lived invite
/// code (`mhi1_...`) for a fresh, individually labeled `member` token (`mht1_...`).
/// Works both when `secure=true` and while `secure=false` (pre-enablement staging).
/// Looks up the invite hash BEFORE consulting the peer-IP rate-limit block so a
/// valid unspent invite bypasses shared-IP 429 blocks just like a valid token (P2).
pub async fn redeem_route(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    if matches!(effective_secure(&hub.cfg), SecureState::Invalid) {
        return Err(config_invalid_refusal().into_api_error());
    }
    let body = req.json_object_strict_max(4096).await?;
    let invite_raw = match body.get("invite").and_then(Value::as_str).map(str::trim) {
        Some(s) if !s.is_empty() && s.len() <= 256 && s.bytes().all(|b| (0x21..=0x7e).contains(&b)) => s,
        _ => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "invite code is required"),
    };
    let custom_label = match body.get("label") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.trim().is_empty() => None,
        Some(Value::String(s)) => match validate_label(s) {
            Ok(clean) => Some(clean),
            Err(why) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, why),
        },
        Some(_) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "label must be a string"),
    };

    let code_hash = sha256_bytes(invite_raw);
    let now = clock::now();
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    let claimed = db::query_opt(
        &tx,
        "UPDATE access_invites
            SET uses = uses + 1
          WHERE code_hash = $1
            AND revoked_at IS NULL
            AND expires_at > $2
            AND uses < max_uses
          RETURNING id, label, token_ttl_secs",
        &[&&code_hash[..], &now],
    )
    .await?;

    if let Some(inv) = claimed {
        let invite_id: String = inv.get(0);
        let invite_label: String = inv.get(1);
        let ttl_secs: Option<i64> = inv.get(2);
        let final_label = custom_label.unwrap_or(invite_label);
        let expires_at = ttl_secs.and_then(|s| now.checked_add_signed(chrono::Duration::seconds(s)));
        let (tok_id, raw_tok, hint, tok_hash) = mint_token_material().map_err(ApiError::Internal)?;

        db::execute(
            &tx,
            "INSERT INTO access_tokens (id, token_hash, token_hint, label, kind, invite_id, created_at, expires_at)
             VALUES ($1, $2, $3, $4, 'member', $5, $6, $7)",
            &[&tok_id, &&tok_hash[..], &hint, &final_label, &invite_id, &now, &expires_at],
        )
        .await?;
        db::execute(&tx, "SELECT pg_notify($1, 'changed')", &[&NOTIFY_CHANNEL]).await?;
        tx.commit().await?;

        // Populate in-memory cache immediately so the very next call succeeds without LISTEN lag.
        hub.tokens.insert_live(
            tok_hash,
            TokenRecord {
                id: tok_id.clone(),
                kind: TokenKind::Member,
                label: final_label.clone(),
                expires_at,
                revoked_at: None,
            },
        );

        let mut resp = json_resp(
            StatusCode::CREATED,
            &json!({
                "id": tok_id,
                "token": raw_tok,
                "token_hint": hint,
                "label": final_label,
                "kind": "member",
                "expires_at": expires_at.map(clock::iso),
            }),
        );
        resp.headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        return Ok(resp);
    }

    // Invite did not claim an active slot. Drop transaction and apply peer-IP
    // invalid-credential rate limiter BEFORE returning 403/429.
    drop(tx);
    if let Some(retry_after) = hub.tokens.check_rate_limit(req.peer_ip) {
        return Err(TokenRefusal {
            status: StatusCode::TOO_MANY_REQUESTS,
            code: "hub_token_rate_limited",
            detail: "too many invalid credentials; retry later",
            retry_after: Some(retry_after),
        }
        .into_api_error());
    }

    let existing = db::query_opt(
        &c,
        "SELECT revoked_at, expires_at, uses, max_uses FROM access_invites WHERE code_hash = $1",
        &[&&code_hash[..]],
    )
    .await?;
    let (code, detail) = match existing {
        Some(row) => {
            let revoked: Option<DateTime<Utc>> = row.get(0);
            let expires: DateTime<Utc> = row.get(1);
            let uses: i32 = row.get(2);
            let max_uses: i32 = row.get(3);
            if revoked.is_some() {
                ("invite_invalid", "Invalid invite code.")
            } else if uses >= max_uses {
                ("invite_used", "This invite code has already been used.")
            } else if expires <= now {
                ("invite_expired", "This invite code has expired.")
            } else {
                ("invite_invalid", "Invalid invite code.")
            }
        }
        None => ("invite_invalid", "Invalid invite code."),
    };
    Err(TokenRefusal {
        status: StatusCode::FORBIDDEN,
        code,
        detail,
        retry_after: None,
    }
    .into_api_error())
}

// ------------------------------------------------------------------ CLI admin

/// Parse a relative duration (`10s`, `15m`, `24h`, `90d`) into positive seconds.
pub fn parse_duration_secs(raw: &str) -> Result<i64> {
    let s = raw.trim();
    if s.len() < 2 {
        bail!("invalid duration {raw:?} (expected e.g. 10m, 24h, 30d)");
    }
    let (num_str, unit) = s.split_at(s.len() - 1);
    let n: i64 = num_str
        .parse()
        .with_context(|| format!("invalid duration {raw:?} (expected e.g. 10m, 24h, 30d)"))?;
    if n <= 0 {
        bail!("duration must be positive, got {raw:?}");
    }
    let mult: i64 = match unit {
        "s" | "S" => 1,
        "m" | "M" => 60,
        "h" | "H" => 3600,
        "d" | "D" => 86_400,
        _ => bail!("duration unit must be s, m, h, or d, got {raw:?}"),
    };
    n.checked_mul(mult)
        .ok_or_else(|| anyhow!("duration {raw:?} overflows"))
}

/// Parse either a relative duration (`10m`, `30d`) or an RFC3339 timestamp (`2026-12-31T00:00:00Z`).
pub fn parse_expiry(raw: &str, now: DateTime<Utc>) -> Result<DateTime<Utc>> {
    if let Ok(secs) = parse_duration_secs(raw) {
        return now
            .checked_add_signed(chrono::Duration::seconds(secs))
            .ok_or_else(|| anyhow!("expiry {raw:?} out of range"));
    }
    if let Some(ts) = clock::parse(raw.trim()) {
        if ts <= now {
            bail!("expiry timestamp {raw:?} is already in the past");
        }
        return Ok(ts);
    }
    bail!("invalid expiry {raw:?} (use a duration like 10m, 24h, 30d or an ISO-8601 timestamp)")
}

pub async fn cli_token(db: &Db, args: &[String]) -> Result<()> {
    let sub = args.first().map(String::as_str).unwrap_or("");
    let rest = if args.len() > 1 { &args[1..] } else { &[] };
    match sub {
        "create" => cli_token_create(db, rest).await,
        "list" => cli_token_list(db, rest).await,
        "revoke" => cli_token_revoke(db, rest).await,
        _ => bail!("usage: orgtree-mailhub token <create --label LABEL [--kind member|operator] [--expires DUR|ISO] [--json] | list [--all] [--json] | revoke ID [--json]>"),
    }
}

pub async fn cli_invite(db: &Db, cfg: &Config, args: &[String]) -> Result<()> {
    let sub = args.first().map(String::as_str).unwrap_or("");
    let rest = if args.len() > 1 { &args[1..] } else { &[] };
    match sub {
        "create" => cli_invite_create(db, cfg, rest).await,
        "list" => cli_invite_list(db, rest).await,
        "revoke" => cli_invite_revoke(db, rest).await,
        _ => bail!("usage: orgtree-mailhub invite <create --label LABEL [--hub URL]... [--no-hub] [--out PATH|-] [--force] [--uses N] [--expires DUR|ISO] [--token-ttl DUR] [--json] | list [--all] [--json] | revoke ID [--json]>"),
    }
}

async fn cli_token_create(db: &Db, args: &[String]) -> Result<()> {
    let mut label: Option<String> = None;
    let mut kind = TokenKind::Member;
    let mut expires_raw: Option<String> = None;
    let mut as_json = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--label" => {
                i += 1;
                label = Some(args.get(i).ok_or_else(|| anyhow!("--label requires a value"))?.clone());
            }
            "--kind" => {
                i += 1;
                let k = args.get(i).ok_or_else(|| anyhow!("--kind requires member or operator"))?;
                kind = TokenKind::parse(k).ok_or_else(|| anyhow!("--kind must be member or operator, got {k:?}"))?;
            }
            "--expires" => {
                i += 1;
                expires_raw = Some(args.get(i).ok_or_else(|| anyhow!("--expires requires a value"))?.clone());
            }
            "--json" => as_json = true,
            other => bail!("unknown option {other:?} for token create"),
        }
        i += 1;
    }
    let label = validate_label(label.as_deref().ok_or_else(|| anyhow!("--label is required"))?)
        .map_err(|e| anyhow!("{e}"))?;
    let now = clock::now();
    let expires_at = match expires_raw {
        Some(ref e) => Some(parse_expiry(e, now)?),
        None => None,
    };
    let (id, raw_tok, hint, hash) = mint_token_material()?;

    let mut c = db.get().await?;
    let tx = c.transaction().await?;
    db::execute(
        &tx,
        "INSERT INTO access_tokens (id, token_hash, token_hint, label, kind, created_at, expires_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
        &[&id, &&hash[..], &hint, &label, &kind.as_str(), &now, &expires_at],
    )
    .await?;
    db::execute(&tx, "SELECT pg_notify($1, 'changed')", &[&NOTIFY_CHANNEL]).await?;
    tx.commit().await?;

    if as_json {
        println!(
            "{}",
            json!({
                "id": id,
                "token": raw_tok,
                "token_hint": hint,
                "label": label,
                "kind": kind.as_str(),
                "created_at": clock::iso(now),
                "expires_at": expires_at.map(clock::iso),
            })
        );
    } else {
        println!("id:         {id}");
        println!("kind:       {}", kind.as_str());
        println!("label:      {label}");
        println!("expires_at: {}", expires_at.map(clock::iso).unwrap_or_else(|| "never".into()));
        println!("token:      {raw_tok}");
    }
    Ok(())
}

async fn cli_token_list(db: &Db, args: &[String]) -> Result<()> {
    let mut all = false;
    let mut as_json = false;
    for a in args {
        match a.as_str() {
            "--all" => all = true,
            "--json" => as_json = true,
            other => bail!("unknown option {other:?} for token list"),
        }
    }
    let c = db.get().await?;
    let sql = if all {
        "SELECT id, token_hint, label, kind, invite_id, created_at, expires_at, last_used_at, revoked_at
           FROM access_tokens ORDER BY created_at DESC, id"
    } else {
        "SELECT id, token_hint, label, kind, invite_id, created_at, expires_at, last_used_at, revoked_at
           FROM access_tokens WHERE revoked_at IS NULL ORDER BY created_at DESC, id"
    };
    let rows = db::query(&c, sql, &[]).await?;
    let now = clock::now();
    let items: Vec<Value> = rows
        .iter()
        .map(|r| {
            let created: DateTime<Utc> = r.get(5);
            let expires: Option<DateTime<Utc>> = r.get(6);
            let last_used: Option<DateTime<Utc>> = r.get(7);
            let revoked: Option<DateTime<Utc>> = r.get(8);
            let active = revoked.is_none() && expires.is_none_or(|e| e > now);
            json!({
                "id": r.get::<_, String>(0),
                "token_hint": r.get::<_, String>(1),
                "label": r.get::<_, String>(2),
                "kind": r.get::<_, String>(3),
                "invite_id": r.get::<_, Option<String>>(4),
                "created_at": clock::iso(created),
                "expires_at": expires.map(clock::iso),
                "last_used_at": last_used.map(clock::iso),
                "revoked_at": revoked.map(clock::iso),
                "active": active,
            })
        })
        .collect();
    if as_json {
        println!("{}", json!({ "tokens": items }));
    } else if items.is_empty() {
        println!("(no tokens)");
    } else {
        for it in &items {
            println!(
                "{}  {}  [{}]  {}  active={}",
                it["id"].as_str().unwrap_or(""),
                it["token_hint"].as_str().unwrap_or(""),
                it["kind"].as_str().unwrap_or(""),
                it["label"].as_str().unwrap_or(""),
                it["active"].as_bool().unwrap_or(false),
            );
        }
    }
    Ok(())
}

async fn cli_token_revoke(db: &Db, args: &[String]) -> Result<()> {
    let mut id: Option<String> = None;
    let mut as_json = false;
    for a in args {
        match a.as_str() {
            "--json" => as_json = true,
            s if s.starts_with("--") => bail!("unknown option {s:?} for token revoke"),
            s => {
                if id.is_some() {
                    bail!("unexpected extra argument {s:?}");
                }
                id = Some(s.to_string());
            }
        }
    }
    let id = id.ok_or_else(|| anyhow!("token id is required (e.g. tok_...)"))?;
    let now = clock::now();
    let mut c = db.get().await?;
    let tx = c.transaction().await?;
    let Some(row) = db::query_opt(
        &tx,
        "UPDATE access_tokens SET revoked_at = COALESCE(revoked_at, $2) WHERE id = $1 RETURNING revoked_at",
        &[&id, &now],
    )
    .await?
    else {
        bail!("no access token with id {id:?}");
    };
    let revoked_at: DateTime<Utc> = row.get(0);
    let push_dropped = db::execute(
        &tx,
        "DELETE FROM device_push WHERE admitted_by_token_id = $1",
        &[&id],
    )
    .await?;
    let created_rows = db::query(
        &tx,
        "SELECT slug FROM identities WHERE created_by_token_id = $1 ORDER BY slug",
        &[&id],
    )
    .await?;
    let created_identities: Vec<String> = created_rows.iter().map(|r| r.get(0)).collect();
    let payload = format!("revoke:{id}");
    db::execute(&tx, "SELECT pg_notify($1, $2)", &[&NOTIFY_CHANNEL, &payload]).await?;
    tx.commit().await?;

    if as_json {
        println!(
            "{}",
            json!({
                "id": id,
                "revoked_at": clock::iso(revoked_at),
                "push_dropped": push_dropped,
                "created_identities": created_identities,
            })
        );
    } else {
        println!("revoked {id} at {} (push subscriptions dropped: {push_dropped})", clock::iso(revoked_at));
        if !created_identities.is_empty() {
            println!("identities created under this token: {}", created_identities.join(", "));
        }
    }
    Ok(())
}

fn validate_invite_hub_url(raw: &str, allow_bare_host_port: bool) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("hub URL cannot be empty");
    }
    if trimmed.len() > INVITE_FILE_MAX_URL_LEN {
        bail!("hub URL must be at most {INVITE_FILE_MAX_URL_LEN} characters");
    }
    if trimmed.bytes().any(|b| b.is_ascii_whitespace() || b.is_ascii_control()) {
        bail!("hub URL must not contain whitespace or control characters");
    }
    let candidate = if trimmed.contains("://") {
        trimmed.to_string()
    } else if allow_bare_host_port {
        format!("http://{trimmed}")
    } else {
        bail!("--hub URL must start with http:// or https://, got {trimmed:?}");
    };
    let parsed = reqwest::Url::parse(&candidate)
        .with_context(|| format!("invalid hub URL {trimmed:?}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        bail!("hub URL scheme must be http or https, got {:?}", parsed.scheme());
    }
    if parsed.host_str().is_none_or(str::is_empty) {
        bail!("hub URL has no host: {trimmed:?}");
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        bail!("hub URL must not contain embedded credentials");
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        bail!("hub URL must not contain a query string or fragment");
    }
    let normalized = parsed.as_str().trim_end_matches('/').to_string();
    if normalized.len() > INVITE_FILE_MAX_URL_LEN {
        bail!("hub URL must be at most {INVITE_FILE_MAX_URL_LEN} characters");
    }
    Ok(normalized)
}

fn default_invite_filename(label: &str, id: &str) -> PathBuf {
    let mut slug = String::new();
    let mut prev_dash = false;
    for ch in label.chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            prev_dash = false;
        } else if !slug.is_empty() && !prev_dash {
            slug.push('-');
            prev_dash = true;
        }
        if slug.len() >= 40 {
            break;
        }
    }
    let slug = slug.trim_matches('-');
    let short_id = &id[..id.len().min(12)];
    if slug.is_empty() {
        PathBuf::from(format!("{short_id}.mailhub-invite"))
    } else {
        PathBuf::from(format!("{slug}-{short_id}.mailhub-invite"))
    }
}

fn write_secret_invite_file(path: &Path, bytes: &[u8], force: bool) -> Result<()> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true);
    if force {
        opts.create(true).truncate(true);
    } else {
        opts.create_new(true);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts
        .open(path)
        .with_context(|| format!("could not write invite file {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = f.set_permissions(std::fs::Permissions::from_mode(0o600));
    }
    f.write_all(bytes)
        .and_then(|()| f.flush())
        .with_context(|| format!("could not write invite file {}", path.display()))?;
    Ok(())
}

async fn cli_invite_create(db: &Db, cfg: &Config, args: &[String]) -> Result<()> {
    let mut label: Option<String> = None;
    let mut max_uses: i32 = 1;
    let mut expires_raw: Option<String> = None;
    let mut token_ttl_raw: Option<String> = None;
    let mut raw_hubs: Vec<String> = Vec::new();
    let mut no_hub = false;
    let mut out_arg: Option<String> = None;
    let mut force = false;
    let mut as_json = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--label" => {
                i += 1;
                label = Some(args.get(i).ok_or_else(|| anyhow!("--label requires a value"))?.clone());
            }
            "--uses" => {
                i += 1;
                let v = args.get(i).ok_or_else(|| anyhow!("--uses requires a positive integer"))?;
                max_uses = v.parse().with_context(|| format!("--uses must be a positive integer, got {v:?}"))?;
                if max_uses < 1 {
                    bail!("--uses must be >= 1");
                }
            }
            "--expires" => {
                i += 1;
                expires_raw = Some(args.get(i).ok_or_else(|| anyhow!("--expires requires a value"))?.clone());
            }
            "--token-ttl" => {
                i += 1;
                token_ttl_raw = Some(args.get(i).ok_or_else(|| anyhow!("--token-ttl requires a duration"))?.clone());
            }
            "--hub" => {
                i += 1;
                raw_hubs.push(args.get(i).ok_or_else(|| anyhow!("--hub requires a URL"))?.clone());
            }
            "--no-hub" => no_hub = true,
            "--out" => {
                i += 1;
                out_arg = Some(args.get(i).ok_or_else(|| anyhow!("--out requires a file path or '-'"))?.clone());
            }
            "--force" => force = true,
            "--json" => as_json = true,
            other => bail!("unknown option {other:?} for invite create"),
        }
        i += 1;
    }
    if no_hub && !raw_hubs.is_empty() {
        bail!("--hub and --no-hub cannot be combined");
    }
    if as_json && out_arg.as_deref() == Some("-") {
        bail!("--json and --out - cannot both write to stdout");
    }
    let label = validate_label(label.as_deref().ok_or_else(|| anyhow!("--label is required"))?)
        .map_err(|e| anyhow!("{e}"))?;
    let now = clock::now();
    let expires_at = match expires_raw {
        Some(ref e) => parse_expiry(e, now)?,
        None => now + chrono::Duration::hours(24),
    };
    let token_ttl_secs = match token_ttl_raw {
        Some(ref d) => Some(parse_duration_secs(d)?),
        None => None,
    };

    let mut hubs: Vec<String> = Vec::new();
    for raw in &raw_hubs {
        let u = validate_invite_hub_url(raw, false)?;
        if !hubs.contains(&u) {
            if hubs.len() >= INVITE_FILE_MAX_HUBS {
                bail!("at most {INVITE_FILE_MAX_HUBS} --hub URLs are allowed");
            }
            hubs.push(u);
        }
    }
    if hubs.is_empty() && !no_hub {
        if let Some(adv) = cfg.public_advertise.as_deref() {
            hubs.push(validate_invite_hub_url(adv, true)?);
        }
    }

    let (id, raw_invite, hash) = mint_invite_material()?;

    // Determine output destination & validate before writing to PostgreSQL so
    // bad paths or existing files without --force never leave orphan invites.
    enum OutputMode {
        JsonOnly,
        StdoutInviteFile,
        File { path: PathBuf, also_json: bool },
    }
    let mode = match out_arg.as_deref() {
        Some("-") => OutputMode::StdoutInviteFile,
        Some(p) => {
            if p.is_empty() {
                bail!("--out path cannot be empty");
            }
            OutputMode::File { path: PathBuf::from(p), also_json: as_json }
        }
        None if as_json => OutputMode::JsonOnly,
        None => OutputMode::File { path: default_invite_filename(&label, &id), also_json: false },
    };

    if let OutputMode::File { ref path, .. } = mode {
        if path.is_dir() {
            bail!("{} is a directory; pass a file path to --out", path.display());
        }
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() && !parent.exists() {
                bail!("parent directory {} does not exist", parent.display());
            }
        }
        if !force && path.exists() {
            bail!("{} already exists (pass --force to overwrite)", path.display());
        }
    }

    let invite_file_bytes = match mode {
        OutputMode::JsonOnly => None,
        OutputMode::StdoutInviteFile | OutputMode::File { .. } => {
            let hub_id = ensure_hub_id(db).await?;
            let mut obj = serde_json::Map::new();
            obj.insert("format".into(), json!(INVITE_FILE_FORMAT));
            obj.insert("version".into(), json!(INVITE_FILE_VERSION));
            if !hubs.is_empty() {
                obj.insert("hubs".into(), json!(hubs));
            }
            obj.insert("invite".into(), json!(raw_invite));
            if cfg.hub_name_explicit {
                obj.insert("hub_name".into(), json!(cfg.hub_name));
            }
            obj.insert("hub_id".into(), json!(hub_id));
            obj.insert("label".into(), json!(label));
            obj.insert("expires_at".into(), json!(clock::iso(expires_at)));
            let mut s = serde_json::to_string_pretty(&Value::Object(obj))?;
            s.push('\n');
            Some(s)
        }
    };

    let mut c = db.get().await?;
    let tx = c.transaction().await?;
    db::execute(
        &tx,
        "INSERT INTO access_invites (id, code_hash, label, kind, max_uses, uses, token_ttl_secs, created_at, expires_at)
         VALUES ($1, $2, $3, 'member', $4, 0, $5, $6, $7)",
        &[&id, &&hash[..], &label, &max_uses, &token_ttl_secs, &now, &expires_at],
    )
    .await?;
    db::execute(&tx, "SELECT pg_notify($1, 'changed')", &[&NOTIFY_CHANNEL]).await?;

    let mut created_path: Option<PathBuf> = None;
    if let OutputMode::File { ref path, .. } = mode {
        let existed = path.exists();
        if let Err(e) = write_secret_invite_file(path, invite_file_bytes.as_deref().unwrap_or("").as_bytes(), force) {
            drop(tx);
            return Err(e);
        }
        if !existed {
            created_path = Some(path.clone());
        }
    }

    if let Err(e) = tx.commit().await {
        if let Some(p) = created_path {
            let _ = std::fs::remove_file(p);
        }
        return Err(e.into());
    }

    match mode {
        OutputMode::StdoutInviteFile => {
            print!("{}", invite_file_bytes.as_deref().unwrap_or(""));
        }
        OutputMode::JsonOnly => {
            println!(
                "{}",
                json!({
                    "id": id,
                    "invite": raw_invite,
                    "label": label,
                    "kind": "member",
                    "max_uses": max_uses,
                    "uses": 0,
                    "token_ttl_secs": token_ttl_secs,
                    "created_at": clock::iso(now),
                    "expires_at": clock::iso(expires_at),
                })
            );
        }
        OutputMode::File { path, also_json } => {
            if also_json {
                println!(
                    "{}",
                    json!({
                        "id": id,
                        "invite": raw_invite,
                        "label": label,
                        "kind": "member",
                        "max_uses": max_uses,
                        "uses": 0,
                        "token_ttl_secs": token_ttl_secs,
                        "created_at": clock::iso(now),
                        "expires_at": clock::iso(expires_at),
                        "file": path.display().to_string(),
                    })
                );
            } else {
                println!("wrote:      {}", path.display());
                println!("id:         {id}");
                println!("label:      {label}");
                println!("uses:       0/{max_uses}");
                println!("expires_at: {}", clock::iso(expires_at));
                if hubs.is_empty() {
                    println!("hubs:       (none — recipient enters the hub address when opening)");
                } else {
                    println!("hubs:       {}", hubs.join(", "));
                }
            }
        }
    }
    Ok(())
}

async fn cli_invite_list(db: &Db, args: &[String]) -> Result<()> {
    let mut all = false;
    let mut as_json = false;
    for a in args {
        match a.as_str() {
            "--all" => all = true,
            "--json" => as_json = true,
            other => bail!("unknown option {other:?} for invite list"),
        }
    }
    let c = db.get().await?;
    let sql = if all {
        "SELECT id, label, kind, max_uses, uses, token_ttl_secs, created_at, expires_at, revoked_at
           FROM access_invites ORDER BY created_at DESC, id"
    } else {
        "SELECT id, label, kind, max_uses, uses, token_ttl_secs, created_at, expires_at, revoked_at
           FROM access_invites WHERE revoked_at IS NULL ORDER BY created_at DESC, id"
    };
    let rows = db::query(&c, sql, &[]).await?;
    let now = clock::now();
    let items: Vec<Value> = rows
        .iter()
        .map(|r| {
            let max_uses: i32 = r.get(3);
            let uses: i32 = r.get(4);
            let created: DateTime<Utc> = r.get(6);
            let expires: DateTime<Utc> = r.get(7);
            let revoked: Option<DateTime<Utc>> = r.get(8);
            let active = revoked.is_none() && expires > now && uses < max_uses;
            json!({
                "id": r.get::<_, String>(0),
                "label": r.get::<_, String>(1),
                "kind": r.get::<_, String>(2),
                "max_uses": max_uses,
                "uses": uses,
                "token_ttl_secs": r.get::<_, Option<i64>>(5),
                "created_at": clock::iso(created),
                "expires_at": clock::iso(expires),
                "revoked_at": revoked.map(clock::iso),
                "active": active,
            })
        })
        .collect();
    if as_json {
        println!("{}", json!({ "invites": items }));
    } else if items.is_empty() {
        println!("(no invites)");
    } else {
        for it in &items {
            println!(
                "{}  {}/{}  {}  active={}",
                it["id"].as_str().unwrap_or(""),
                it["uses"].as_i64().unwrap_or(0),
                it["max_uses"].as_i64().unwrap_or(0),
                it["label"].as_str().unwrap_or(""),
                it["active"].as_bool().unwrap_or(false),
            );
        }
    }
    Ok(())
}

async fn cli_invite_revoke(db: &Db, args: &[String]) -> Result<()> {
    let mut id: Option<String> = None;
    let mut as_json = false;
    for a in args {
        match a.as_str() {
            "--json" => as_json = true,
            s if s.starts_with("--") => bail!("unknown option {s:?} for invite revoke"),
            s => {
                if id.is_some() {
                    bail!("unexpected extra argument {s:?}");
                }
                id = Some(s.to_string());
            }
        }
    }
    let id = id.ok_or_else(|| anyhow!("invite id is required (e.g. inv_...)"))?;
    let now = clock::now();
    let mut c = db.get().await?;
    let tx = c.transaction().await?;
    let Some(row) = db::query_opt(
        &tx,
        "UPDATE access_invites SET revoked_at = COALESCE(revoked_at, $2) WHERE id = $1 RETURNING revoked_at",
        &[&id, &now],
    )
    .await?
    else {
        bail!("no access invite with id {id:?}");
    };
    let revoked_at: DateTime<Utc> = row.get(0);
    db::execute(&tx, "SELECT pg_notify($1, 'changed')", &[&NOTIFY_CHANNEL]).await?;
    tx.commit().await?;

    if as_json {
        println!("{}", json!({ "id": id, "revoked_at": clock::iso(revoked_at) }));
    } else {
        println!("revoked invite {id} at {}", clock::iso(revoked_at));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_and_invite_formats_match_spec() {
        let (id, raw, hint, hash) = mint_token_material().unwrap();
        assert!(id.starts_with("tok_") && id.len() == 20);
        assert!(raw.starts_with("mht1_") && raw.len() == 48);
        assert_eq!(hint, &raw[..9]);
        assert_eq!(hash, sha256_bytes(&raw));
        // RFC 9110 tchar check so browser WS Sec-WebSocket-Protocol is always valid
        let proto = format!("{WS_TOKEN_PROTO_PREFIX}{raw}");
        assert!(proto.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')));

        let (iid, iraw, ihash) = mint_invite_material().unwrap();
        assert!(iid.starts_with("inv_") && iid.len() == 20);
        assert!(iraw.starts_with("mhi1_") && iraw.len() == 27);
        assert_eq!(ihash, sha256_bytes(&iraw));
    }

    #[test]
    fn duration_parsing() {
        assert_eq!(parse_duration_secs("10s").unwrap(), 10);
        assert_eq!(parse_duration_secs("15m").unwrap(), 900);
        assert_eq!(parse_duration_secs("24h").unwrap(), 86400);
        assert_eq!(parse_duration_secs("30d").unwrap(), 30 * 86400);
        assert!(parse_duration_secs("0m").is_err());
        assert!(parse_duration_secs("-5m").is_err());
        assert!(parse_duration_secs("10w").is_err());
    }
}
