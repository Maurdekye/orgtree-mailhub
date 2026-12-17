//! The feed error envelope (contract A7): `{"code": "...", "detail": "..."}`
//! with optional fields such as `reason` (on 409) or `max_message_bytes`
//! (on 413). Every feed route answers its refusals in this shape; the
//! admission refusals that run before any route (`hub_token_*`,
//! `hub_config_invalid`) keep their own codes, as do the 429s of the shared
//! limiters.

use http::StatusCode;
use serde_json::{json, Map, Value};

use crate::api::ApiError;

/// The default code for an HTTP status (A7).
pub fn default_code(status: StatusCode) -> &'static str {
    match status.as_u16() {
        400 => "feed_malformed",
        401 => "identity_required",
        403 => "feed_forbidden",
        404 => "feed_not_found",
        405 => "method_not_allowed",
        409 => "feed_conflict",
        410 => "feed_gone",
        413 => "feed_too_large",
        416 => "feed_range",
        422 => "feed_invalid",
        501 => "not_implemented",
        503 => "feed_unavailable",
        _ => "feed_error",
    }
}

/// Why a 409 is a conflict (A7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Conflict {
    /// the request named another hub (`hub_id`)
    Hub,
    /// a cursor or continuation from another scope (account, feed, query,
    /// visibility)
    Scope,
    /// a stale revision (`if_rev`)
    Revision,
    /// a staged upload that does not fit
    Upload,
    /// the same retry key with other arguments
    Operation,
}

impl Conflict {
    pub fn as_str(self) -> &'static str {
        match self {
            Conflict::Hub => "hub",
            Conflict::Scope => "scope",
            Conflict::Revision => "revision",
            Conflict::Upload => "upload",
            Conflict::Operation => "operation",
        }
    }
}

/// A feed refusal: status, code, detail and any extra fields.
#[derive(Debug)]
pub struct FeedError {
    pub status: StatusCode,
    pub code: &'static str,
    pub detail: String,
    pub extra: Map<String, Value>,
}

impl FeedError {
    pub fn new(status: StatusCode, detail: impl Into<String>) -> FeedError {
        FeedError { status, code: default_code(status), detail: detail.into(), extra: Map::new() }
    }

    pub fn with(mut self, key: &str, v: Value) -> FeedError {
        self.extra.insert(key.to_string(), v);
        self
    }

    pub fn invalid(detail: impl Into<String>) -> FeedError {
        FeedError::new(StatusCode::UNPROCESSABLE_ENTITY, detail)
    }

    pub fn malformed(detail: impl Into<String>) -> FeedError {
        FeedError::new(StatusCode::BAD_REQUEST, detail)
    }

    pub fn not_found(detail: impl Into<String>) -> FeedError {
        FeedError::new(StatusCode::NOT_FOUND, detail)
    }

    pub fn gone(detail: impl Into<String>) -> FeedError {
        FeedError::new(StatusCode::GONE, detail)
    }

    pub fn forbidden(detail: impl Into<String>) -> FeedError {
        FeedError::new(StatusCode::FORBIDDEN, detail)
    }

    pub fn conflict(reason: Conflict, detail: impl Into<String>) -> FeedError {
        FeedError::new(StatusCode::CONFLICT, detail).with("reason", json!(reason.as_str()))
    }

    pub fn unavailable(detail: impl Into<String>) -> FeedError {
        FeedError::new(StatusCode::SERVICE_UNAVAILABLE, detail)
    }

    /// An operation another piece has not built yet (removed when every piece
    /// has landed).
    pub fn not_implemented(what: &str, piece: &str) -> FeedError {
        FeedError::new(StatusCode::NOT_IMPLEMENTED, format!("{what} is not implemented yet (feeds piece {piece})"))
    }

    pub fn body(&self) -> Value {
        let mut m = Map::new();
        m.insert("code".into(), json!(self.code));
        m.insert("detail".into(), json!(self.detail));
        for (k, v) in &self.extra {
            m.insert(k.clone(), v.clone());
        }
        Value::Object(m)
    }
}

impl From<FeedError> for ApiError {
    fn from(e: FeedError) -> ApiError {
        let body = e.body();
        ApiError::Body(e.status, body)
    }
}

/// Feed handlers return `ApiResult`, so a `FeedError` and an internal error
/// both travel as `ApiError`; this keeps the feed shape on the 4xx the
/// shared code (`refuse`) produces in feed routes.
pub fn reshape(e: ApiError) -> ApiError {
    match e {
        ApiError::Http(status, detail) if status.is_client_error() || status == StatusCode::SERVICE_UNAVAILABLE => {
            FeedError::new(status, detail).into()
        }
        ApiError::Body(status, Value::Object(mut m)) if !m.contains_key("code") && (status.is_client_error() || status == StatusCode::SERVICE_UNAVAILABLE) => {
            let detail = match m.remove("detail") {
                Some(Value::String(d)) => d,
                Some(other) => other.to_string(),
                None => String::new(),
            };
            let mut fe = FeedError::new(status, detail);
            fe.extra = m;
            fe.into()
        }
        other => other,
    }
}
