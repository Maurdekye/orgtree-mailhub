//! Threads and thread pictures wire types (Mail hub 2.7.0 `threads` + 2.9.0 `thread_pictures`).

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::types::mail::Envelope;
use crate::types::profile::{PictureMeta, PictureRecord};

/// Maximum thread name length.
pub const THREAD_NAME_MAX: usize = 64;

/// Validate a hub thread name: `^[a-z0-9]+(-[a-z0-9]+)*$`, 1..=64 ASCII chars.
pub fn valid_thread_name(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && b.len() <= THREAD_NAME_MAX
        && b[0] != b'-'
        && b[b.len() - 1] != b'-'
        && b.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
        && !s.contains("--")
}

/// Lifecycle state of a thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ThreadState {
    Open,
    Closed,
}

impl ThreadState {
    pub fn as_str(&self) -> &'static str {
        match self {
            ThreadState::Open => "open",
            ThreadState::Closed => "closed",
        }
    }
}

/// Filter for `GET /api/threads?state=...`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ThreadStateFilter {
    #[default]
    All,
    Open,
    Closed,
}

impl ThreadStateFilter {
    pub fn as_str(&self) -> &'static str {
        match self {
            ThreadStateFilter::All => "all",
            ThreadStateFilter::Open => "open",
            ThreadStateFilter::Closed => "closed",
        }
    }
}

/// One hub thread record.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Thread {
    pub id: String,
    pub with: String,
    #[serde(default)]
    pub peer_owner: Option<String>,
    pub thread: String,
    pub state: ThreadState,
    pub rev: i64,
    pub created_by: String,
    pub created_at: String,
    pub state_by: String,
    pub state_at: String,
    #[serde(default)]
    pub active_at: Option<String>,
    /// Additive thread picture metadata without raw bytes (2.9.0 `thread_pictures`).
    #[serde(default)]
    pub picture: Option<PictureMeta>,
    /// Present on `GET /api/threads` rows: whether peer is currently active in this thread.
    #[serde(default)]
    pub active: Option<bool>,
    /// Present on `GET /api/threads` rows: unread count in this thread.
    #[serde(default)]
    pub unread: Option<u64>,
    /// Present on `GET /api/threads` rows: newest message in this thread.
    #[serde(default)]
    pub last: Option<Envelope>,
}

/// Removal tombstone delivered in `threads.changes` when a thread was swept or its peer turned over.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ThreadGone {
    pub id: String,
    pub with: String,
    pub thread: String,
}

/// One entry in `threads.changes` from `/api/sync` or `/api/poll`.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[non_exhaustive]
pub enum ThreadChange {
    Updated(Box<Thread>),
    Gone(ThreadGone),
}

impl<'de> Deserialize<'de> for ThreadChange {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        if value.get("gone").and_then(Value::as_bool) == Some(true) {
            let gone: ThreadGone = serde_json::from_value(value).map_err(serde::de::Error::custom)?;
            Ok(ThreadChange::Gone(gone))
        } else {
            let thread: Thread = serde_json::from_value(value).map_err(serde::de::Error::custom)?;
            Ok(ThreadChange::Updated(Box::new(thread)))
        }
    }
}

/// Thread change feed returned in `/api/sync` and `/api/poll`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ThreadNews {
    pub cursor: String,
    #[serde(default)]
    pub changes: Vec<ThreadChange>,
    #[serde(default)]
    pub more: bool,
    #[serde(default)]
    pub reset: bool,
}

/// Query parameters for `GET /api/threads`.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct ThreadListQuery {
    pub slug: Option<String>,
    pub with: Option<String>,
    pub state: ThreadStateFilter,
    pub q: Option<String>,
    pub after: Option<String>,
    pub limit: Option<u32>,
}

impl ThreadListQuery {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn slug(mut self, slug: impl Into<String>) -> Self {
        self.slug = Some(slug.into());
        self
    }

    pub fn with_peer(mut self, peer: impl Into<String>) -> Self {
        self.with = Some(peer.into());
        self
    }

    pub fn state(mut self, state: ThreadStateFilter) -> Self {
        self.state = state;
        self
    }

    pub fn query(mut self, q: impl Into<String>) -> Self {
        self.q = Some(q.into());
        self
    }

    pub fn after(mut self, cursor: impl Into<String>) -> Self {
        self.after = Some(cursor.into());
        self
    }

    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }
}

/// Response from `GET /api/threads`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ThreadListResponse {
    pub slug: String,
    #[serde(default)]
    pub threads: Vec<Thread>,
    #[serde(default)]
    pub after: Option<String>,
}

/// Request payload for `POST /api/threads`.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct CreateThreadRequest {
    pub with: String,
    pub thread: String,
    pub op: Option<String>,
    pub slug: Option<String>,
}

impl CreateThreadRequest {
    pub fn new(with: impl Into<String>, thread: impl Into<String>) -> Self {
        Self {
            with: with.into(),
            thread: thread.into(),
            op: None,
            slug: None,
        }
    }

    pub fn op(mut self, op: impl Into<String>) -> Self {
        self.op = Some(op.into());
        self
    }

    pub fn slug(mut self, slug: impl Into<String>) -> Self {
        self.slug = Some(slug.into());
        self
    }
}

/// Outcome of `POST /api/threads`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum CreateThreadOutcome {
    /// Newly created (or idempotent retry with matching `op`, `duplicate == true`).
    Created { thread: Thread, duplicate: bool },
    /// A thread of that name already existed (HTTP 409 carrying the existing thread).
    Exists(Thread),
}

/// Request payload for `POST /api/threads/state`.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ThreadStateRequest {
    pub with: String,
    pub thread: String,
    pub state: ThreadState,
    pub if_rev: Option<i64>,
    pub thread_ref: Option<String>,
    pub slug: Option<String>,
}

impl ThreadStateRequest {
    pub fn new(with: impl Into<String>, thread: impl Into<String>, state: ThreadState) -> Self {
        Self {
            with: with.into(),
            thread: thread.into(),
            state,
            if_rev: None,
            thread_ref: None,
            slug: None,
        }
    }

    pub fn if_rev(mut self, rev: i64) -> Self {
        self.if_rev = Some(rev);
        self
    }

    pub fn thread_ref(mut self, thread_ref: impl Into<String>) -> Self {
        self.thread_ref = Some(thread_ref.into());
        self
    }

    pub fn slug(mut self, slug: impl Into<String>) -> Self {
        self.slug = Some(slug.into());
        self
    }
}

/// Response from `POST /api/threads/state`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ThreadStateResponse {
    pub thread: Thread,
}

/// Query parameters for `GET /api/threads/picture` (2.9.0 `thread_pictures`).
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct GetThreadPictureRequest {
    pub with: String,
    pub thread: String,
    pub thread_ref: Option<String>,
    pub slug: Option<String>,
}

impl GetThreadPictureRequest {
    pub fn new(with: impl Into<String>, thread: impl Into<String>) -> Self {
        Self {
            with: with.into(),
            thread: thread.into(),
            thread_ref: None,
            slug: None,
        }
    }

    pub fn thread_ref(mut self, thread_ref: impl Into<String>) -> Self {
        self.thread_ref = Some(thread_ref.into());
        self
    }

    pub fn slug(mut self, slug: impl Into<String>) -> Self {
        self.slug = Some(slug.into());
        self
    }
}

/// Response from `GET /api/threads/picture`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ThreadPictureResponse {
    pub id: String,
    pub with: String,
    pub peer_owner: String,
    pub thread: String,
    #[serde(default)]
    pub picture: Option<PictureRecord>,
}

/// Request payload for `POST /api/threads/picture` (2.9.0 `thread_pictures`).
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct SetThreadPictureRequest {
    pub with: String,
    pub thread: String,
    pub picture: PictureRecord,
    pub thread_ref: Option<String>,
    pub slug: Option<String>,
}

impl SetThreadPictureRequest {
    pub fn new(with: impl Into<String>, thread: impl Into<String>, picture: PictureRecord) -> Self {
        Self {
            with: with.into(),
            thread: thread.into(),
            picture,
            thread_ref: None,
            slug: None,
        }
    }

    pub fn thread_ref(mut self, thread_ref: impl Into<String>) -> Self {
        self.thread_ref = Some(thread_ref.into());
        self
    }

    pub fn slug(mut self, slug: impl Into<String>) -> Self {
        self.slug = Some(slug.into());
        self
    }
}

/// Response from `POST /api/threads/picture`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SetThreadPictureResponse {
    pub changed: bool,
    pub id: String,
    pub with: String,
    pub peer_owner: String,
    pub thread: Thread,
    pub picture: PictureRecord,
}
