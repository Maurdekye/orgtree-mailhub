//! Typed errors and structured Mail hub refusal variants.

use std::time::Duration;

use serde_json::Value;

use crate::types::threads::Thread;

/// Crate result alias.
pub type Result<T> = std::result::Result<T, Error>;

/// Reason a `POST /api/messages/{id}/cancel` request was refused (HTTP 409).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CancelRejectReason {
    AlreadyRead,
    AlreadyDelivered,
    Other(String),
}

/// Machine-readable reason a secure hub refused admission or invite redemption (v2.10.0).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum HubTokenErrorKind {
    Required,
    Invalid,
    Revoked,
    Expired,
    Scope,
    RateLimited,
    ConfigInvalid,
    InviteInvalid,
    InviteExpired,
    InviteUsed,
    Other,
}

/// Structured secure-hub admission refusal (`403`/`503` JSON `code` or WS close `4403`).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{detail} ({code})")]
#[non_exhaustive]
pub struct HubTokenError {
    pub code: String,
    pub kind: HubTokenErrorKind,
    pub detail: String,
    pub retry_after: Option<Duration>,
}

/// Map a secure-hub `code` string (from HTTP JSON `code` or WS close `4403` reason) into a [`HubTokenError`].
pub fn hub_token_error_from_code(
    code: &str,
    detail: impl Into<String>,
    retry_after: Option<Duration>,
) -> HubTokenError {
    let kind = match code {
        "hub_token_required" => HubTokenErrorKind::Required,
        "hub_token_invalid" => HubTokenErrorKind::Invalid,
        "hub_token_revoked" => HubTokenErrorKind::Revoked,
        "hub_token_expired" => HubTokenErrorKind::Expired,
        "hub_token_scope" => HubTokenErrorKind::Scope,
        "hub_token_rate_limited" => HubTokenErrorKind::RateLimited,
        "hub_config_invalid" => HubTokenErrorKind::ConfigInvalid,
        "invite_invalid" => HubTokenErrorKind::InviteInvalid,
        "invite_expired" => HubTokenErrorKind::InviteExpired,
        "invite_used" => HubTokenErrorKind::InviteUsed,
        _ => HubTokenErrorKind::Other,
    };
    HubTokenError {
        code: code.to_string(),
        kind,
        detail: detail.into(),
        retry_after,
    }
}

/// Machine-readable class of a feed refusal (`code` of feeds-client-contract.md A7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FeedErrorKind {
    /// 400 `feed_malformed`
    Malformed,
    /// 403 `feed_forbidden`
    Forbidden,
    /// 404 `feed_not_found`
    NotFound,
    /// 405 `method_not_allowed`
    MethodNotAllowed,
    /// 409 `feed_conflict` (see [`FeedRefusal::reason`])
    Conflict,
    /// 410 `feed_gone`
    Gone,
    /// 413 `feed_too_large`
    TooLarge,
    /// 416 `feed_range`
    Range,
    /// 422 `feed_invalid`
    Invalid,
    /// 503 `feed_unavailable`
    Unavailable,
    /// A `feed_*` code from a newer hub.
    Other,
}

impl FeedErrorKind {
    /// Map an A7 `code` string to its kind.
    pub fn from_code(code: &str) -> Self {
        match code {
            "feed_malformed" => FeedErrorKind::Malformed,
            "feed_forbidden" => FeedErrorKind::Forbidden,
            "feed_not_found" => FeedErrorKind::NotFound,
            "method_not_allowed" => FeedErrorKind::MethodNotAllowed,
            "feed_conflict" => FeedErrorKind::Conflict,
            "feed_gone" => FeedErrorKind::Gone,
            "feed_too_large" => FeedErrorKind::TooLarge,
            "feed_range" => FeedErrorKind::Range,
            "feed_invalid" => FeedErrorKind::Invalid,
            "feed_unavailable" => FeedErrorKind::Unavailable,
            _ => FeedErrorKind::Other,
        }
    }
}

/// Why a hub refused a direct copy or its route facts (docs/multi-hub-v1.md).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CopyErrorKind {
    /// 409: the id already has other content, or the facts contradict what is recorded.
    CopyConflict,
    /// 409: a newer plan generation exists.
    StaleGeneration,
    /// 409: the thread was removed or made again.
    ThreadChanged,
    /// 409: an address has another owner now. Never resend to the new one.
    OwnerChanged,
    /// 422: malformed copy, or the digest doesn't match the content.
    InvalidCopy,
    /// 422: malformed route facts.
    InvalidFacts,
}

impl CopyErrorKind {
    fn from_code(status: u16, code: &str) -> Option<Self> {
        Some(match (status, code) {
            (409, "copy_conflict") => Self::CopyConflict,
            (409, "stale_generation") => Self::StaleGeneration,
            (409, "thread_changed") => Self::ThreadChanged,
            (409, "owner_changed") => Self::OwnerChanged,
            (422, "invalid_copy") => Self::InvalidCopy,
            (422, "invalid_facts") => Self::InvalidFacts,
            _ => return None,
        })
    }
}

/// Structured refusal from a feed route (`{"code":"feed_conflict","detail":"..."}`).
#[derive(Clone, Debug, PartialEq, thiserror::Error)]
#[error("{detail} ({code}, HTTP {status})")]
#[non_exhaustive]
pub struct FeedRefusal {
    pub status: u16,
    pub code: String,
    pub kind: FeedErrorKind,
    pub detail: String,
    /// 409 reason: `hub`, `scope`, `revision`, `upload` or `operation`.
    pub reason: Option<String>,
    /// The current revision a 409 may carry (decimal string as sent).
    pub rev: Option<String>,
    /// 413: the hub's `max_message_bytes` when sent.
    pub max_bytes: Option<u64>,
    /// The full error body.
    pub raw: Value,
}

/// Top-level error returned by `mailhub_client`.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("network/transport error: {0}")]
    Transport(#[source] reqwest::Error),
    #[error("browser fetch transport error: {0}")]
    Fetch(String),
    #[error("hub returned HTTP redirect ({status}); redirects are refused")]
    RedirectRefused { status: u16 },
    #[error("not a mail hub: {0}")]
    NotAHub(String),
    #[error("authentication refused (401): {detail}")]
    Unauthorized { detail: String },
    #[error("hub access token error: {0}")]
    HubToken(#[from] HubTokenError),
    #[error("rate limited; retry after {retry_after:?}: {detail}")]
    RateLimited { retry_after: Duration, detail: String },
    #[error("hub lacks required feature `{feature}` (hub version: {hub_version:?})")]
    UnsupportedFeature {
        feature: &'static str,
        hub_version: Option<String>,
    },
    #[error("hub refused request: {0}")]
    Refused(Refusal),
    /// The hub at this address is not the hub the caller expected (`hub_id` differs from `/healthz`).
    #[error("hub id mismatch: expected {expected}, the hub at this address is {actual}")]
    HubIdMismatch { expected: String, actual: String },
    #[error("invalid client input: {0}")]
    InvalidInput(String),
    #[error("response exceeded byte limit ({limit} bytes)")]
    SizeLimitExceeded { limit: u64 },
    #[error("stream closed/protocol error: {0}")]
    Stream(String),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("cancelled")]
    Cancelled,
}

impl Error {
    /// True for transient errors where retrying after a backoff is generally safe.
    pub fn is_retryable(&self) -> bool {
        match self {
            Error::Transport(_)
            | Error::Fetch(_)
            | Error::RateLimited { .. }
            | Error::Stream(_) => true,
            Error::HubToken(e) => matches!(
                e.kind,
                HubTokenErrorKind::RateLimited | HubTokenErrorKind::ConfigInvalid
            ),
            Error::Refused(Refusal::ServerError { .. }) => true,
            _ => false,
        }
    }
}

/// Structured, non-2xx Mail hub refusal parsed from HTTP or `/api/stream` answer bodies.
///
/// [`Refusal::Feed`] carries its [`FeedRefusal`] boxed, so that every `Result` of the crate
/// stays small; fields read through the box as usual.
#[derive(Clone, Debug, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum Refusal {
    #[error("blocked by @{peer}: {detail}")]
    BlockedBy { peer: String, detail: String },
    #[error("you blocked @{peer}: {detail}")]
    Blocking { peer: String, detail: String },
    #[error("@{peer} is in lockdown: {detail}")]
    Locked { peer: String, detail: String },
    #[error("slug owned by another identity: {detail}")]
    SlugOwnedByAnother { detail: String },
    #[error("forbidden (403): {detail}")]
    Forbidden { detail: String },
    #[error("payload too large (max={max_bytes:?}): {detail}")]
    PayloadTooLarge {
        max_bytes: Option<u64>,
        detail: String,
    },
    #[error("unknown thread '{thread}': {detail}")]
    UnknownThread { thread: String, detail: String },
    #[error("thread limit reached (max={max_per_pair}): {detail}")]
    ThreadLimitReached { max_per_pair: u64, detail: String },
    #[error("thread conflict: {detail}")]
    ThreadConflict { current: Box<Thread>, detail: String },
    #[error("lockdown revision conflict (current rev {current_rev}): {detail}")]
    LockdownConflict { current_rev: i64, detail: String },
    #[error("upload offset conflict (offset={offset:?}): {detail}")]
    UploadOffsetMismatch { offset: Option<u64>, detail: String },
    #[error("upload sha256 mismatch; restart from offset 0: {detail}")]
    UploadHashMismatch { detail: String },
    #[error("cancel rejected ({reason:?}): {detail}")]
    CancelRejected {
        reason: CancelRejectReason,
        detail: String,
    },
    #[error("duplicate message id conflict: {detail}")]
    DuplicateIdConflict { detail: String },
    #[error("message was unsent: {detail}")]
    MessageUnsent { detail: String },
    #[error("picture revision conflict: {detail}")]
    PictureRevisionConflict { detail: String },
    #[error("not found (404): {detail}")]
    NotFound { detail: String },
    #[error("resource expired/gone (410): {detail}")]
    Gone { detail: String },
    #[error("validation error: {detail}")]
    Validation { detail: String },
    #[error("hub server error ({status}): {detail}")]
    ServerError { status: u16, detail: String },
    /// A feed route's structured refusal (Mail hub 2.11.0 `feeds`).
    #[error("feed refusal: {0}")]
    Feed(Box<FeedRefusal>),
    /// A direct copy or its route facts were refused (`message_copies_v1`).
    #[error("copy refused ({kind:?}): {detail}")]
    Copy {
        status: u16,
        kind: CopyErrorKind,
        detail: String,
    },
    #[error("hub error ({status}): {detail}")]
    Other {
        status: u16,
        detail: String,
        raw: Value,
    },
}

fn detail_of(status: u16, body: &Value) -> String {
    match body.get("detail") {
        Some(Value::String(s)) if !s.is_empty() => s.clone(),
        Some(other) if !other.is_null() => other.to_string(),
        _ => match body {
            Value::String(s) if !s.is_empty() => s.clone(),
            _ => format!("HTTP {status}"),
        },
    }
}

fn parse_retry_after(header: Option<&str>, body: &Value) -> Duration {
    if let Some(h) = header {
        if let Ok(secs) = h.trim().parse::<u64>() {
            return Duration::from_secs(secs);
        }
    }
    if let Some(secs) = body.get("retry_after").and_then(Value::as_u64) {
        return Duration::from_secs(secs);
    }
    if let Some(secs) = body.get("retry_after").and_then(Value::as_f64) {
        if secs.is_finite() && secs >= 0.0 {
            return Duration::from_secs_f64(secs);
        }
    }
    Duration::from_secs(5)
}

/// Classify a non-2xx HTTP status + optional `Retry-After` header + parsed JSON body into a typed [`Error`].
pub fn classify_error(status: u16, retry_after_header: Option<&str>, body: Value) -> Error {
    let detail = detail_of(status, &body);
    // Feed routes answer with an A7 `code`. 401, 429 and the secure-hub admission codes keep
    // their existing classification below, so auth loss never reads as a feed answer.
    if !matches!(status, 401 | 429) {
        if let Some(code) = body.get("code").and_then(Value::as_str) {
            if code.starts_with("feed_") || code == "method_not_allowed" {
                let reason = body.get("reason").and_then(Value::as_str).map(str::to_string);
                let rev = match body.get("rev") {
                    Some(Value::String(s)) => Some(s.clone()),
                    Some(Value::Number(n)) => Some(n.to_string()),
                    _ => None,
                };
                let max_bytes = body.get("max_message_bytes").and_then(Value::as_u64);
                return Error::Refused(Refusal::Feed(Box::new(FeedRefusal {
                    status,
                    code: code.to_string(),
                    kind: FeedErrorKind::from_code(code),
                    detail,
                    reason,
                    rev,
                    max_bytes,
                    raw: body,
                })));
            }
        }
    }
    if let Some(kind) = body
        .get("code")
        .and_then(Value::as_str)
        .and_then(|c| CopyErrorKind::from_code(status, c))
    {
        return Error::Refused(Refusal::Copy { status, kind, detail });
    }
    match status {
        401 => Error::Unauthorized { detail },
        429 => Error::RateLimited {
            retry_after: parse_retry_after(retry_after_header, &body),
            detail,
        },
        403 => {
            if let Some(code) = body.get("code").and_then(Value::as_str) {
                if code.starts_with("hub_token_") || code.starts_with("invite_") {
                    return Error::HubToken(hub_token_error_from_code(code, detail, None));
                }
            }
            if let Some(peer) = body.get("blocked_by").and_then(Value::as_str) {
                return Error::Refused(Refusal::BlockedBy {
                    peer: peer.to_string(),
                    detail,
                });
            }
            if let Some(peer) = body.get("blocking").and_then(Value::as_str) {
                return Error::Refused(Refusal::Blocking {
                    peer: peer.to_string(),
                    detail,
                });
            }
            if let Some(peer) = body.get("locked").and_then(Value::as_str) {
                return Error::Refused(Refusal::Locked {
                    peer: peer.to_string(),
                    detail,
                });
            }
            if detail.contains("owned by another identity") {
                return Error::Refused(Refusal::SlugOwnedByAnother { detail });
            }
            Error::Refused(Refusal::Forbidden { detail })
        }
        404 => Error::Refused(Refusal::NotFound { detail }),
        410 => Error::Refused(Refusal::Gone { detail }),
        413 => {
            let max_bytes = body
                .get("max_message_bytes")
                .and_then(Value::as_u64)
                .or_else(|| body.get("max_attachment_bytes").and_then(Value::as_u64));
            Error::Refused(Refusal::PayloadTooLarge { max_bytes, detail })
        }
        422 => {
            if let Some(thread) = body.get("unknown_thread").and_then(Value::as_str) {
                return Error::Refused(Refusal::UnknownThread {
                    thread: thread.to_string(),
                    detail,
                });
            }
            if let Some(max_per_pair) = body.get("max_threads_per_pair").and_then(Value::as_u64) {
                return Error::Refused(Refusal::ThreadLimitReached {
                    max_per_pair,
                    detail,
                });
            }
            if body.get("offset").and_then(Value::as_u64) == Some(0) && detail.contains("sha256") {
                return Error::Refused(Refusal::UploadHashMismatch { detail });
            }
            Error::Refused(Refusal::Validation { detail })
        }
        409 => {
            if let Some(thread_val) = body.get("thread") {
                if let Ok(current) = serde_json::from_value::<Thread>(thread_val.clone()) {
                    return Error::Refused(Refusal::ThreadConflict {
                        current: Box::new(current),
                        detail,
                    });
                }
            }
            if let Some(current_rev) = body.get("rev").and_then(Value::as_i64) {
                return Error::Refused(Refusal::LockdownConflict {
                    current_rev,
                    detail,
                });
            }
            if let Some(offset) = body.get("offset").and_then(Value::as_u64) {
                return Error::Refused(Refusal::UploadOffsetMismatch {
                    offset: Some(offset),
                    detail,
                });
            }
            if detail.contains("another request is writing to this upload") {
                return Error::Refused(Refusal::UploadOffsetMismatch {
                    offset: None,
                    detail,
                });
            }
            if let Some(reason_str) = body.get("reason").and_then(Value::as_str) {
                let reason = match reason_str {
                    "already_read" => CancelRejectReason::AlreadyRead,
                    "already_delivered" => CancelRejectReason::AlreadyDelivered,
                    other => CancelRejectReason::Other(other.to_string()),
                };
                return Error::Refused(Refusal::CancelRejected { reason, detail });
            }
            if detail.contains("already used by another message") {
                return Error::Refused(Refusal::DuplicateIdConflict { detail });
            }
            if detail.contains("was unsent") {
                return Error::Refused(Refusal::MessageUnsent { detail });
            }
            if detail.contains("picture revision already has different content") {
                return Error::Refused(Refusal::PictureRevisionConflict { detail });
            }
            Error::Refused(Refusal::Other {
                status,
                detail,
                raw: body,
            })
        }
        400 => Error::Refused(Refusal::Validation { detail }),
        503 if body.get("code").and_then(Value::as_str) == Some("hub_config_invalid") => {
            Error::HubToken(hub_token_error_from_code("hub_config_invalid", detail, None))
        }
        500..=599 => Error::Refused(Refusal::ServerError { status, detail }),
        _ => Error::Refused(Refusal::Other {
            status,
            detail,
            raw: body,
        }),
    }
}
