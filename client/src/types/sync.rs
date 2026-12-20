//! Sync (`/api/sync`) and multiplexed poll (`/api/poll`, `/api/ack`) wire types.

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::types::feeds::FeedNews;
use crate::types::mail::{Envelope, RosterEntry};
use crate::types::presence::{Status, TypingNotice};
use crate::types::safety::{LockView, LockdownSummary};
use crate::types::threads::ThreadNews;

/// One item in `SyncBatch::changes`.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[non_exhaustive]
pub enum SyncChange {
    /// A new message, receipt update, or translation update.
    Message(Box<Envelope>),
    /// A message deleted by this identity or unsent (`cancel_send`) by its sender.
    Deleted {
        id: String,
        #[serde(default)]
        from: Option<String>,
        #[serde(default)]
        thread: Option<String>,
    },
    /// Forward-compatible unknown change event from a newer hub.
    Other(Value),
}

impl<'de> Deserialize<'de> for SyncChange {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        match value.get("type").and_then(Value::as_str) {
            Some("message") => {
                let msg_val = value
                    .get("message")
                    .cloned()
                    .ok_or_else(|| serde::de::Error::missing_field("message"))?;
                let env: Envelope = serde_json::from_value(msg_val).map_err(serde::de::Error::custom)?;
                Ok(SyncChange::Message(Box::new(env)))
            }
            Some("deleted") => {
                let id = value
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| serde::de::Error::missing_field("id"))?
                    .to_string();
                let from = value.get("from").and_then(Value::as_str).map(str::to_string);
                let thread = value.get("thread").and_then(Value::as_str).map(str::to_string);
                Ok(SyncChange::Deleted { id, from, thread })
            }
            _ => Ok(SyncChange::Other(value)),
        }
    }
}

/// Configuration for a `SyncSession` (`POST /api/sync` over WS `/api/stream` or HTTP long-poll).
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct SyncConfig {
    pub device_id: String,
    pub device_name: Option<String>,
    pub cursor: Option<String>,
    pub start_now_if_empty: bool,
    pub wait_secs: u64,
    pub threads: bool,
    pub threads_cursor: Option<String>,
    pub include_typing: bool,
    pub slug: Option<String>,
    /// Reserved forward-compatibility hook for 2.9.0+ reactions cursor.
    pub reactions_cursor: Option<String>,
    /// Feed news cursor (2.11.0 `feeds`): `Some("")` starts with a personal-state snapshot,
    /// `None` sends exactly the pre-feeds request. Left out on a hub without `feeds`.
    pub feeds_cursor: Option<String>,
}

impl SyncConfig {
    pub fn new(device_id: impl Into<String>) -> Self {
        Self {
            device_id: device_id.into(),
            device_name: None,
            cursor: None,
            start_now_if_empty: false,
            wait_secs: 55,
            threads: true,
            threads_cursor: None,
            include_typing: false,
            slug: None,
            reactions_cursor: None,
            feeds_cursor: None,
        }
    }

    pub fn device_name(mut self, name: impl Into<String>) -> Self {
        self.device_name = Some(name.into());
        self
    }

    pub fn cursor(mut self, cursor: Option<String>) -> Self {
        self.cursor = cursor;
        self
    }

    pub fn start_now_if_empty(mut self, start_now: bool) -> Self {
        self.start_now_if_empty = start_now;
        self
    }

    pub fn wait_secs(mut self, secs: u64) -> Self {
        self.wait_secs = secs;
        self
    }

    pub fn threads(mut self, enabled: bool) -> Self {
        self.threads = enabled;
        self
    }

    pub fn threads_cursor(mut self, cursor: Option<String>) -> Self {
        self.threads_cursor = cursor;
        self
    }

    pub fn include_typing(mut self, enabled: bool) -> Self {
        self.include_typing = enabled;
        self
    }

    pub fn slug(mut self, slug: impl Into<String>) -> Self {
        self.slug = Some(slug.into());
        self
    }

    pub fn reactions_cursor(mut self, cursor: Option<String>) -> Self {
        self.reactions_cursor = cursor;
        self
    }

    /// Ask for feed news from this cursor (`""` = start).
    pub fn feeds_cursor(mut self, cursor: Option<String>) -> Self {
        self.feeds_cursor = cursor;
        self
    }
}

/// One batch returned by `POST /api/sync`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SyncBatch {
    pub name: String,
    #[serde(default)]
    pub version: Option<String>,
    pub cursor: String,
    #[serde(default)]
    pub changes: Vec<SyncChange>,
    #[serde(default)]
    pub roster: Vec<RosterEntry>,
    #[serde(default)]
    pub roster_removed: Vec<String>,
    #[serde(default)]
    pub more: bool,
    #[serde(default)]
    pub reset: bool,
    #[serde(default)]
    pub start: Option<String>,
    #[serde(default)]
    pub identity_key_version: i32,
    /// Caller's OTHER devices currently in use.
    #[serde(default)]
    pub active: Vec<String>,
    #[serde(default)]
    pub status: Option<Status>,
    #[serde(default)]
    pub language: Option<String>,
    #[serde(default)]
    pub language_at: Option<i64>,
    #[serde(default)]
    pub now: Option<i64>,
    #[serde(default)]
    pub online: Option<Vec<String>>,
    #[serde(default)]
    pub busy: Option<Vec<String>>,
    #[serde(default)]
    pub dnd: Option<Vec<String>>,
    #[serde(default)]
    pub active_now: Option<Vec<String>>,
    #[serde(default)]
    pub blocks: Option<Vec<String>>,
    #[serde(default)]
    pub blocked_by: Option<Vec<String>>,
    #[serde(default)]
    pub locked: Option<BTreeMap<String, LockView>>,
    #[serde(default)]
    pub lockdown: Option<LockdownSummary>,
    #[serde(default)]
    pub threads: Option<ThreadNews>,
    #[serde(default)]
    pub thread_active: Option<BTreeMap<String, Vec<String>>>,
    #[serde(default)]
    pub typing: Option<Vec<TypingNotice>>,
    #[serde(default)]
    pub typing_seq: Option<u64>,
    #[serde(default)]
    pub typing_only: bool,
    /// Reserved forward-compatibility hook for 2.9.0+ reactions news.
    #[serde(default)]
    pub reactions: Option<Value>,
    /// Feed news when a feeds cursor was sent (2.11.0 `feeds`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feeds: Option<FeedNews>,
    /// Private observations, omitted on reserialization and redacted in Debug.
    #[serde(default, skip_serializing)]
    pub routes: Option<crate::route_exchange::PrivatePage>,
    /// Browser push selection is independent of routing activity.
    #[serde(default, skip_serializing)]
    pub push_dedup: Option<crate::route_exchange::PrivatePage>,
    /// Caller-managed route facts replay. Decode separately so malformed
    /// optional metadata cannot invalidate an otherwise usable mail batch.
    #[serde(default, skip_serializing)]
    pub route_updates: Option<crate::route_exchange::PrivatePage>,
}

/// One pushed receipt row returned by `POST /api/poll`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PollReceipt {
    pub id: String,
    pub state: String,
    #[serde(default)]
    pub fetched_at: Option<String>,
    #[serde(default)]
    pub delivered_at: Option<String>,
    #[serde(default)]
    pub read_at: Option<String>,
}

/// Per-identity block summary returned in `POST /api/poll` under `blocking.<slug>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PollBlocking {
    #[serde(default)]
    pub blocks: Vec<String>,
    #[serde(default)]
    pub blocked_by: Vec<String>,
}

/// Configuration for a multiplexed `PollSession` (`POST /api/poll` + `POST /api/ack`).
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct PollConfig {
    pub wait_secs: u64,
    /// Enable thread news for all authenticated slugs (or override cursors via `thread_cursors`).
    pub threads: bool,
    /// Per-slug thread cursors (`""` starts from the beginning).
    pub thread_cursors: BTreeMap<String, String>,
    /// Reserved forward-compatibility hook for 2.9.0+ reactions.
    pub reactions: Option<Value>,
    /// Per-identity feed news cursors (2.11.0 `feeds`; `""` = start). `None` sends exactly
    /// the pre-feeds request; entries for identities not in the current auth are left out.
    pub feeds_cursors: Option<BTreeMap<String, String>>,
}

impl Default for PollConfig {
    fn default() -> Self {
        Self {
            wait_secs: 55,
            threads: true,
            thread_cursors: BTreeMap::new(),
            reactions: None,
            feeds_cursors: None,
        }
    }
}

impl PollConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn wait_secs(mut self, secs: u64) -> Self {
        self.wait_secs = secs;
        self
    }

    pub fn threads(mut self, enabled: bool) -> Self {
        self.threads = enabled;
        self
    }

    pub fn thread_cursor(mut self, slug: impl Into<String>, cursor: impl Into<String>) -> Self {
        self.thread_cursors.insert(slug.into(), cursor.into());
        self
    }

    pub fn thread_cursors(mut self, cursors: BTreeMap<String, String>) -> Self {
        self.thread_cursors = cursors;
        self
    }

    /// Ask for feed news per identity (`""` = start).
    pub fn feeds_cursors(mut self, cursors: Option<BTreeMap<String, String>>) -> Self {
        self.feeds_cursors = cursors;
        self
    }
}

/// One batch returned by `POST /api/poll` (single- or multi-identity multiplexed).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PollBatch {
    pub name: String,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub now: Option<i64>,
    #[serde(default)]
    pub messages: Vec<Envelope>,
    #[serde(default)]
    pub receipts: Vec<PollReceipt>,
    #[serde(default)]
    pub roster: Vec<RosterEntry>,
    /// Per-polling-slug map of addresses in lockdown as that slug sees them.
    #[serde(default)]
    pub locked: Option<BTreeMap<String, BTreeMap<String, LockView>>>,
    /// Per-polling-slug map of each polling slug's own lockdown when active.
    #[serde(default)]
    pub lockdown: Option<BTreeMap<String, LockdownSummary>>,
    /// Per-polling-slug block lists when non-empty.
    #[serde(default)]
    pub blocking: Option<BTreeMap<String, PollBlocking>>,
    /// Per-polling-slug thread news when threads were requested.
    #[serde(default)]
    pub threads: Option<BTreeMap<String, ThreadNews>>,
    /// Per-polling-slug live per-thread active peers when threads were requested.
    #[serde(default)]
    pub thread_active: Option<BTreeMap<String, BTreeMap<String, Vec<String>>>>,
    /// Reserved forward-compatibility hook for 2.9.0+ reactions.
    #[serde(default)]
    pub reactions: Option<Value>,
    /// Per-polling-slug feed news when feeds cursors were sent (2.11.0 `feeds`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feeds: Option<BTreeMap<String, FeedNews>>,
    /// Private observations, omitted on reserialization and redacted in Debug.
    #[serde(default, skip_serializing)]
    pub routes: Option<crate::route_exchange::PrivatePage>,
    /// Browser push selection is independent of routing activity.
    #[serde(default, skip_serializing)]
    pub push_dedup: Option<crate::route_exchange::PrivatePage>,
    /// Caller-managed per-slug replay, independent of mail delivery.
    #[serde(default, skip_serializing)]
    pub route_updates: Option<crate::route_exchange::PrivatePage>,
}

/// Response from `POST /api/ack`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct AckResponse {
    pub acked: usize,
}
