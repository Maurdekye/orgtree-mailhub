//! `/healthz` response model, typed capability flags, and clock-offset estimation.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Assumed attachment cap for legacy hubs that omit `max_attachment_bytes` (25 MiB).
pub const LEGACY_MAX_ATTACHMENT_BYTES: u64 = 25 * 1024 * 1024;

/// Relay-only public door descriptor returned on the main port's `/healthz`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct DoorInfo {
    pub port: u16,
    pub bind: String,
    #[serde(default)]
    pub advertise: Option<String>,
}

/// Optional `X-Hub-Token` validation result returned in `/healthz` (Mail hub 2.10.0+).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct TokenProbe {
    pub valid: bool,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub code: Option<String>,
}

/// Raw `/healthz` JSON payload from a Mail hub.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Health {
    pub ok: bool,
    pub name: String,
    #[serde(default)]
    pub hub_id: Option<String>,
    /// The hub's short name in feed mentions (2.14.0); `None`: an older hub.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slug: Option<String>,
    /// Its earlier short names, the latest first. A secure hub tells them to admitted callers only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub former_slugs: Vec<String>,
    #[serde(default)]
    pub secure: bool,
    #[serde(default)]
    pub door_redacted: bool,
    #[serde(default)]
    pub secure_source: Option<String>,
    #[serde(default)]
    pub token: Option<TokenProbe>,
    #[serde(default)]
    pub orgs: Option<u64>,
    #[serde(default)]
    pub queued: Option<u64>,
    #[serde(default)]
    pub retention_days: Option<i64>,
    #[serde(default)]
    pub max_attachment_bytes: Option<u64>,
    #[serde(default)]
    pub max_message_bytes: Option<u64>,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub features: Vec<String>,
    #[serde(default)]
    pub max_threads_per_pair: Option<u64>,
    /// Hub cap on posts per feed page (`read`, subscribe, `return_unread`; 2.11.0 `feeds`).
    /// `None` is unknown: never substitute a built-in number.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_feed_history: Option<u32>,
    #[serde(default)]
    pub now: Option<i64>,
    #[serde(default)]
    pub door: Option<DoorInfo>,
    #[serde(default)]
    pub translation: Option<Value>,
    /// The key this hub signs route facts with now (`message_copies_v1`). Pin it from this
    /// signed-in connection only; never from a message or another hub.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_key: Option<RouteKey>,
    /// Every key so far, oldest first, ending with [`Health::route_key`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub route_keys: Vec<RouteKey>,
}

/// One Ed25519 key of a hub (unpadded base64url). `endorsement` is the previous key's
/// signature over `["mailhub/rotation/v1", hub_id, previous, version, public_key]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RouteKey {
    pub version: String,
    pub public_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endorsement: Option<String>,
}

impl Health {
    /// This hub as feed mentions name it ([`crate::feed_mention`], [`crate::resolve_hub`]);
    /// `None` when it reports no id.
    pub fn hub_name(&self) -> Option<crate::HubName> {
        let hub_id = self.hub_id.as_deref().map(str::trim).filter(|s| !s.is_empty())?;
        Some(crate::HubName {
            hub_id: hub_id.into(),
            slug: self.slug.clone().filter(|s| crate::valid_hub_slug(s)),
            former: self.former_slugs.iter().filter(|s| crate::valid_hub_slug(s)).cloned().collect(),
            unknown: false,
        })
    }
}

/// Parsed hub feature flags, version, limits, and estimated clock offset from `/healthz`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Capabilities {
    pub health: Health,
    pub features: BTreeSet<String>,
    /// Estimated `hub_now_ms - local_midpoint_ms`, if `/healthz` returned `now`.
    pub clock_offset_ms: Option<i64>,
    pub person: bool,
    pub profile: bool,
    pub profile_pictures: bool,
    pub reply_to: bool,
    pub sync: bool,
    pub devices: bool,
    pub history: bool,
    pub delete: bool,
    pub long_messages: bool,
    pub message_limit: bool,
    pub directory: bool,
    pub uploads: bool,
    pub link: bool,
    pub device_keys: bool,
    pub active: bool,
    pub lazy_history: bool,
    pub door: bool,
    pub unifiedpush: bool,
    pub meta: bool,
    pub typing: bool,
    pub busy: bool,
    pub dnd: bool,
    pub status: bool,
    pub invisible: bool,
    pub translate: bool,
    pub webpush: bool,
    pub last_active: bool,
    pub blocking: bool,
    pub lockdown: bool,
    pub profile_at: bool,
    pub attachment_copy: bool,
    pub threads: bool,
    pub private_read: bool,
    pub client_kinds: bool,
    pub cancel_send: bool,
    pub thread_pictures: bool,
    pub stream: bool,
    /// Reserved forward-compatibility flag for Mail hub 2.9.0+ reactions.
    pub reactions: bool,
    /// Mail hub 2.10.0+ optional per-hub access tokens (`secure_hubs`).
    pub secure_hubs: bool,
    /// Mail hub 2.11.0+ open feeds (`feeds`).
    pub feeds: bool,
    /// Mail hub feeds 5b: the reference mark on posts and `references_only`
    /// (`feed_references`).
    pub feed_references: bool,
    /// Multi-hub delivery (docs/multi-hub-v1.md): private device observations.
    pub device_routes_v1: bool,
    /// Multi-hub delivery: idempotent direct copies ([`crate::CopyExtension`]).
    pub message_copies_v1: bool,
    /// Multi-hub delivery: signed facts and their journal.
    pub route_facts_v1: bool,
    /// Multi-hub delivery: browser alerts assigned per registration.
    pub push_ids_v1: bool,
}

impl Capabilities {
    /// Build typed [`Capabilities`] from a `/healthz` payload and local probe timestamps (`asked_ms`, `answered_ms`).
    pub fn from_health(health: Health, asked_ms: i64, answered_ms: i64) -> Self {
        let features: BTreeSet<String> = health.features.iter().cloned().collect();
        let has = |k: &str| features.contains(k);
        let midpoint = asked_ms.saturating_add(answered_ms.saturating_sub(asked_ms) / 2);
        let clock_offset_ms = health.now.map(|hub_now| hub_now.saturating_sub(midpoint));

        Self {
            person: has("person"),
            profile: has("profile"),
            profile_pictures: has("profile_pictures"),
            reply_to: has("reply_to"),
            sync: has("sync"),
            devices: has("devices"),
            history: has("history"),
            delete: has("delete"),
            long_messages: has("long_messages"),
            message_limit: has("message_limit"),
            directory: has("directory"),
            uploads: has("uploads"),
            link: has("link"),
            device_keys: has("device_keys"),
            active: has("active"),
            lazy_history: has("lazy_history"),
            door: has("door"),
            unifiedpush: has("unifiedpush"),
            meta: has("meta"),
            typing: has("typing"),
            busy: has("busy"),
            dnd: has("dnd"),
            status: has("status"),
            invisible: has("invisible"),
            translate: has("translate"),
            webpush: has("webpush"),
            last_active: has("last_active"),
            blocking: has("blocking"),
            lockdown: has("lockdown"),
            profile_at: has("profile_at"),
            attachment_copy: has("attachment-copy"),
            threads: has("threads"),
            private_read: has("private_read"),
            client_kinds: has("client_kinds"),
            cancel_send: has("cancel_send"),
            thread_pictures: has("thread_pictures"),
            stream: has("stream"),
            reactions: has("reactions"),
            secure_hubs: has("secure_hubs"),
            feeds: has("feeds"),
            feed_references: has("feed_references"),
            device_routes_v1: has("device_routes_v1"),
            message_copies_v1: has("message_copies_v1"),
            route_facts_v1: has("route_facts_v1"),
            push_ids_v1: has("push_ids_v1"),
            health,
            features,
            clock_offset_ms,
        }
    }

    /// Forward-compatible check for any feature flag string advertised in `/healthz`.
    pub fn has(&self, feature: &str) -> bool {
        self.features.contains(feature)
    }

    pub fn version(&self) -> Option<&str> {
        self.health.version.as_deref()
    }

    pub fn max_attachment_bytes(&self) -> u64 {
        self.health
            .max_attachment_bytes
            .unwrap_or(LEGACY_MAX_ATTACHMENT_BYTES)
    }

    pub fn max_message_bytes(&self) -> u64 {
        self.health
            .max_message_bytes
            .or(self.health.max_attachment_bytes)
            .unwrap_or(LEGACY_MAX_ATTACHMENT_BYTES)
    }

    /// The hub's advertised feed page cap (`Health.max_feed_history`); `None` is unknown.
    pub fn max_feed_history(&self) -> Option<u32> {
        self.health.max_feed_history
    }

    pub fn clock_offset_ms(&self) -> Option<i64> {
        self.clock_offset_ms
    }
}
