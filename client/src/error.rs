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

/// Top-level error returned by `mailhub_client`.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("network/transport error: {0}")]
    Transport(#[source] reqwest::Error),
    #[error("hub returned HTTP redirect ({status}); redirects are refused")]
    RedirectRefused { status: u16 },
    #[error("not a mail hub: {0}")]
    NotAHub(String),
    #[error("authentication refused (401): {detail}")]
    Unauthorized { detail: String },
    #[error("rate limited; retry after {retry_after:?}: {detail}")]
    RateLimited { retry_after: Duration, detail: String },
    #[error("hub lacks required feature `{feature}` (hub version: {hub_version:?})")]
    UnsupportedFeature {
        feature: &'static str,
        hub_version: Option<String>,
    },
    #[error("hub refused request: {0}")]
    Refused(Refusal),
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
            Error::Transport(_) | Error::RateLimited { .. } | Error::Stream(_) => true,
            Error::Refused(Refusal::ServerError { .. }) => true,
            _ => false,
        }
    }
}

/// Structured, non-2xx Mail hub refusal parsed from HTTP or `/api/stream` answer bodies.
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
    #[error("hub error ({status}): {detail}")]
    Other {
        status: u16,
        detail: String,
        raw: Value,
    },
}

/// Classify a non-2xx HTTP status + optional `Retry-After` header + parsed JSON body into a typed [`Error`].
pub fn classify_error(_status: u16, _retry_after_header: Option<&str>, _body: Value) -> Error {
    todo!("implement classify_error")
}
