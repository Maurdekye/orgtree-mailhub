//! Presence, chosen status, active devices, and typing heartbeat wire types.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Chosen visibility/availability status (`POST /api/status`, symmetric across all client kinds in 2.8.0+).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Auto,
    Online,
    Busy,
    Dnd,
    Invisible,
}

impl Status {
    pub fn as_str(&self) -> &'static str {
        match self {
            Status::Auto => "auto",
            Status::Online => "online",
            Status::Busy => "busy",
            Status::Dnd => "dnd",
            Status::Invisible => "invisible",
        }
    }
}

/// Per-thread activity entry sent in `POST /api/presence { thread_active }`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ThreadActiveReport {
    pub active: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_ref: Option<String>,
}

impl ThreadActiveReport {
    pub fn new(active: bool) -> Self {
        Self {
            active,
            active_at: None,
            thread_ref: None,
        }
    }

    pub fn active_at(mut self, rfc3339: impl Into<String>) -> Self {
        self.active_at = Some(rfc3339.into());
        self
    }

    pub fn thread_ref(mut self, thread_ref: impl Into<String>) -> Self {
        self.thread_ref = Some(thread_ref.into());
        self
    }
}

/// How `thread_active` is encoded in `POST /api/presence`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ThreadActivePatch {
    /// Omit field (keep previously declared per-thread active set).
    #[default]
    Keep,
    /// Send `null` (clear declared per-thread active set).
    Clear,
    /// Replace with explicit `{ peer: { thread: report } }`.
    Set(BTreeMap<String, BTreeMap<String, ThreadActiveReport>>),
}

/// Request payload for `POST /api/presence`.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct PresenceUpdate {
    pub busy: bool,
    pub dnd: Option<bool>,
    pub active: Option<bool>,
    /// `Some(Some(rfc3339))` sets `active_at`, `Some(None)` sends explicit `null`, `None` omits it.
    pub active_at: Option<Option<String>>,
    pub now: Option<String>,
    pub thread_active: ThreadActivePatch,
    pub slug: Option<String>,
}

impl PresenceUpdate {
    pub fn new(busy: bool) -> Self {
        Self {
            busy,
            dnd: None,
            active: None,
            active_at: None,
            now: None,
            thread_active: ThreadActivePatch::Keep,
            slug: None,
        }
    }

    pub fn dnd(mut self, dnd: bool) -> Self {
        self.dnd = Some(dnd);
        self
    }

    pub fn active(mut self, active: bool) -> Self {
        self.active = Some(active);
        self
    }

    pub fn active_at(mut self, rfc3339: Option<String>) -> Self {
        self.active_at = Some(rfc3339);
        self
    }

    pub fn now(mut self, rfc3339: impl Into<String>) -> Self {
        self.now = Some(rfc3339.into());
        self
    }

    pub fn thread_active(mut self, patch: ThreadActivePatch) -> Self {
        self.thread_active = patch;
        self
    }

    pub fn slug(mut self, slug: impl Into<String>) -> Self {
        self.slug = Some(slug.into());
        self
    }
}

/// Summary echoed in `POST /api/presence` when `thread_active` was set.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ThreadActiveAck {
    pub active: usize,
    pub threads: usize,
}

/// Response from `POST /api/presence`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PresenceResponse {
    pub slug: String,
    pub busy: bool,
    #[serde(default)]
    pub dnd: bool,
    #[serde(default)]
    pub active: Option<bool>,
    #[serde(default)]
    pub active_at: Option<String>,
    #[serde(default)]
    pub thread_active: Option<ThreadActiveAck>,
}

/// Response from `POST /api/status`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct StatusResponse {
    pub slug: String,
    pub status: Status,
}

/// Foreground thread target reported via `POST /api/devices/active`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct DeviceThreadTarget {
    pub with: String,
    pub thread: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_ref: Option<String>,
}

impl DeviceThreadTarget {
    pub fn new(with: impl Into<String>, thread: impl Into<String>) -> Self {
        Self {
            with: with.into(),
            thread: thread.into(),
            thread_ref: None,
        }
    }

    pub fn thread_ref(mut self, thread_ref: impl Into<String>) -> Self {
        self.thread_ref = Some(thread_ref.into());
        self
    }
}

/// Request payload for `POST /api/devices/active`.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct DeviceActiveRequest {
    pub device_id: String,
    pub active: bool,
    pub thread: Option<DeviceThreadTarget>,
    pub slug: Option<String>,
}

impl DeviceActiveRequest {
    pub fn new(device_id: impl Into<String>, active: bool) -> Self {
        Self {
            device_id: device_id.into(),
            active,
            thread: None,
            slug: None,
        }
    }

    pub fn thread(mut self, target: DeviceThreadTarget) -> Self {
        self.thread = Some(target);
        self
    }

    pub fn slug(mut self, slug: impl Into<String>) -> Self {
        self.slug = Some(slug.into());
        self
    }
}

/// Response from `POST /api/devices/active`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct DeviceActiveResponse {
    pub slug: String,
    pub device_id: String,
    pub active: bool,
    #[serde(default)]
    pub active_until: Option<String>,
}

/// Request payload for `POST /api/typing`.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct TypingRequest {
    pub to: Vec<String>,
    pub thread: Option<String>,
    pub slug: Option<String>,
}

impl TypingRequest {
    pub fn new(to: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            to: to.into_iter().map(Into::into).collect(),
            thread: None,
            slug: None,
        }
    }

    pub fn thread(mut self, thread: impl Into<String>) -> Self {
        self.thread = Some(thread.into());
        self
    }

    pub fn slug(mut self, slug: impl Into<String>) -> Self {
        self.slug = Some(slug.into());
        self
    }
}

/// Response from `POST /api/typing`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct TypingResponse {
    pub ok: bool,
    pub counted: usize,
}

/// Incoming typing indicator relayed in `/api/sync`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct TypingNotice {
    pub from: String,
    #[serde(default)]
    pub thread: Option<String>,
}
