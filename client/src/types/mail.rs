//! Messaging, lifecycle, roster, directory, receipts, conversations, and history wire types.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{Error, Result};
use crate::kind::ClientKind;
use crate::types::profile::PictureMeta;
use crate::types::safety::{LockView, LockdownPolicy, LockdownState};

/// Client-minted idempotent message identifier (non-empty, no NUL bytes).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MessageId(String);

impl MessageId {
    /// Validate an existing message id string.
    pub fn new(id: impl Into<String>) -> Result<Self> {
        let s = id.into();
        if s.is_empty() || s.contains('\0') {
            return Err(Error::InvalidInput("message id must be non-empty and contain no NUL bytes".into()));
        }
        Ok(Self(s))
    }

    /// Generate a random UUID v4 hex message id.
    pub fn random() -> Self {
        Self(uuid::Uuid::new_v4().simple().to_string())
    }

    /// Derive a deterministic idempotency key from a connector namespace and source message id.
    ///
    /// Useful for bots and bridges so crash-retries never send duplicate replies.
    pub fn deterministic(namespace: &str, source_id: &str) -> Self {
        use sha2::{Digest, Sha256};
        let digest = Sha256::digest(
            format!("orgtree-mailhub-msgid-v1\0{namespace}\0{source_id}").as_bytes(),
        );
        Self(hex::encode(&digest[..16]))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for MessageId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<MessageId> for String {
    fn from(id: MessageId) -> Self {
        id.0
    }
}

/// Metadata for a file attached to a message.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct AttachmentMeta {
    pub id: String,
    pub name: String,
    pub bytes: u64,
    /// Optional hub-reported file hash. Legacy or malformed values are absent.
    #[serde(
        default,
        deserialize_with = "super::transfers::optional_hash",
        skip_serializing_if = "Option::is_none"
    )]
    pub sha256: Option<String>,
}

impl AttachmentMeta {
    /// Input to the signed content comparison. The locator stays hub-local.
    /// A descriptor alone does not verify the signed fact or downloaded bytes.
    pub fn file_digest(&self) -> Option<crate::routing::wire::FileDigest<'_>> {
        super::transfers::descriptor(&self.name, self.bytes, self.sha256.as_deref())
    }
}

/// Automatic translation metadata delivered to a message's recipient (Mail hub 2.4.0+).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Translation {
    pub lang: String,
    #[serde(default)]
    pub source_lang: Option<String>,
    pub status: String,
    #[serde(default)]
    pub body: Option<String>,
}

/// One mail envelope returned by `/api/sync`, `/api/poll`, `/api/history`, `/api/conversations`, and `/api/threads`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Envelope {
    pub id: String,
    pub from: String,
    pub to: String,
    pub body: String,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub thread_id: Option<String>,
    /// Canonical thread name when filed in a hub thread (`POST /api/threads/send`) and requested.
    #[serde(default)]
    pub thread: Option<String>,
    #[serde(default)]
    pub sent_at: Option<String>,
    pub received_at: String,
    #[serde(default)]
    pub attachments: Vec<AttachmentMeta>,
    #[serde(default)]
    pub reply_to: Option<String>,
    /// Full body byte length when stored externally (`GET /api/messages/{id}/body`).
    #[serde(default)]
    pub body_bytes: Option<u64>,
    #[serde(default)]
    pub meta: Option<Value>,
    #[serde(default)]
    pub delivered_at: Option<String>,
    #[serde(default)]
    pub read_at: Option<String>,
    /// Private read timestamp visible only to the recipient's own devices (2.8.0+).
    #[serde(default)]
    pub seen_at: Option<String>,
    /// Translation delivered only to the recipient (2.4.0+).
    #[serde(default)]
    pub translation: Option<Translation>,
    /// Forward-compatibility hook reserved for 2.9.0+ reactions.
    #[serde(default)]
    pub reactions: Option<Value>,
    /// On a copy: `main` or `thread:<name>` (docs/multi-hub-v1.md).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation: Option<String>,
    /// On a copy in a thread: this hub's id of the thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_ref: Option<String>,
    /// On a copy: the hash of the logical message, the same on every hub.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_digest: Option<String>,
    /// On a copy: the hubs known to hold it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_facts: Option<super::RouteFacts>,
}

impl Envelope {
    /// Hash the inline body or the full bytes fetched from this holder for
    /// a preview. A length match alone cannot verify a signed message. Compare
    /// the resulting content digest with the authenticated fact separately.
    pub fn body_sha256(&self, fetched: Option<&[u8]>) -> Option<String> {
        let bytes = match (self.body_bytes, fetched) {
            (None, None) => self.body.as_bytes(),
            (Some(n), Some(bytes)) if bytes.len() as u64 == n => bytes,
            _ => return None,
        };
        if bytes.contains(&0) || std::str::from_utf8(bytes).is_err() {
            return None;
        }
        Some(crate::routing::wire::sha256(bytes))
    }
}

/// Request parameters for `POST /api/register`.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct RegisterRequest {
    /// Target slug when using multiplexed auth; defaults to the single identity's slug.
    pub slug: Option<String>,
    pub name: String,
    pub username: String,
    pub about: String,
    pub kind: Option<ClientKind>,
    pub name_at: Option<i64>,
    pub about_at: Option<i64>,
    pub kind_at: Option<i64>,
    pub lockdown: Option<LockdownPolicy>,
    /// If true, downgrade non-legacy kinds on pre-2.8 hubs instead of returning `UnsupportedFeature`.
    pub allow_legacy_fallback: bool,
}

impl RegisterRequest {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            slug: None,
            name: name.into(),
            username: String::new(),
            about: String::new(),
            kind: None,
            name_at: None,
            about_at: None,
            kind_at: None,
            lockdown: None,
            allow_legacy_fallback: false,
        }
    }

    pub fn slug(mut self, slug: impl Into<String>) -> Self {
        self.slug = Some(slug.into());
        self
    }

    pub fn username(mut self, username: impl Into<String>) -> Self {
        self.username = username.into();
        self
    }

    pub fn about(mut self, about: impl Into<String>) -> Self {
        self.about = about.into();
        self
    }

    pub fn kind(mut self, kind: ClientKind) -> Self {
        self.kind = Some(kind);
        self
    }

    pub fn name_at(mut self, ms: i64) -> Self {
        self.name_at = Some(ms);
        self
    }

    pub fn about_at(mut self, ms: i64) -> Self {
        self.about_at = Some(ms);
        self
    }

    pub fn kind_at(mut self, ms: i64) -> Self {
        self.kind_at = Some(ms);
        self
    }

    pub fn lockdown(mut self, policy: LockdownPolicy) -> Self {
        self.lockdown = Some(policy);
        self
    }

    pub fn allow_legacy_fallback(mut self, allow: bool) -> Self {
        self.allow_legacy_fallback = allow;
        self
    }
}

/// One registered address in the hub's roster or directory.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RosterEntry {
    pub slug: String,
    #[serde(default)]
    pub org_name: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub blurb: String,
    #[serde(default)]
    pub online: bool,
    #[serde(default)]
    pub busy: bool,
    #[serde(default)]
    pub dnd: bool,
    #[serde(default)]
    pub last_seen: Option<String>,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub active: bool,
    #[serde(default)]
    pub active_at: Option<String>,
    #[serde(default)]
    pub picture: Option<PictureMeta>,
    #[serde(default)]
    pub picture_owner: Option<String>,
    #[serde(default)]
    pub language: Option<String>,
    #[serde(default)]
    pub name_at: Option<i64>,
    #[serde(default)]
    pub about_at: Option<i64>,
    #[serde(default)]
    pub kind_at: Option<i64>,
    #[serde(default)]
    pub locked: Option<LockView>,
}

/// Response from `POST /api/register`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RegisterResponse {
    pub ok: bool,
    pub name: String,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub retention_days: Option<i64>,
    #[serde(default)]
    pub roster: Vec<RosterEntry>,
    #[serde(default)]
    pub lockdown: Option<LockdownState>,
}

/// Response from `POST /api/unregister`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct UnregisterResponse {
    pub unregistered: Vec<String>,
}

/// Response from `GET /api/roster`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RosterResponse {
    pub name: String,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub roster: Vec<RosterEntry>,
}

/// Query parameters for `GET /api/directory`.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct DirectoryQuery {
    pub q: Option<String>,
    pub after: Option<String>,
    pub limit: Option<u32>,
}

impl DirectoryQuery {
    pub fn new() -> Self {
        Self::default()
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

/// Response from `GET /api/directory`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct DirectoryResponse {
    pub name: String,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub entries: Vec<RosterEntry>,
    #[serde(default)]
    pub after: Option<String>,
}

/// Request payload for `POST /api/send` (main conversation).
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct SendRequest {
    pub to: String,
    pub from: Option<String>,
    pub id: Option<MessageId>,
    pub body: Option<String>,
    pub body_part: Option<String>,
    pub kind: Option<String>,
    /// Opaque `thread_id` text (does NOT file into a hub thread; use `send_in_thread` for hub threads).
    pub thread_id: Option<String>,
    pub sent_at: Option<String>,
    pub attachments: Vec<String>,
    pub reply_to: Option<String>,
    pub meta: Option<Value>,
    /// Set with [`SendRequest::copy`].
    pub copy: Option<super::CopyExtension>,
}

impl SendRequest {
    pub fn new(to: impl Into<String>, body: impl Into<String>) -> Self {
        Self {
            to: to.into(),
            from: None,
            id: None,
            body: Some(body.into()),
            body_part: None,
            kind: None,
            thread_id: None,
            sent_at: None,
            attachments: Vec::new(),
            reply_to: None,
            meta: None,
            copy: None,
        }
    }

    pub fn with_body_part(to: impl Into<String>, body_part: impl Into<String>) -> Self {
        Self {
            to: to.into(),
            from: None,
            id: None,
            body: None,
            body_part: Some(body_part.into()),
            kind: None,
            thread_id: None,
            sent_at: None,
            attachments: Vec::new(),
            reply_to: None,
            meta: None,
            copy: None,
        }
    }

    pub fn from_slug(mut self, from: impl Into<String>) -> Self {
        self.from = Some(from.into());
        self
    }

    pub fn id(mut self, id: MessageId) -> Self {
        self.id = Some(id);
        self
    }

    pub fn kind(mut self, kind: impl Into<String>) -> Self {
        self.kind = Some(kind.into());
        self
    }

    pub fn thread_id(mut self, thread_id: impl Into<String>) -> Self {
        self.thread_id = Some(thread_id.into());
        self
    }

    pub fn sent_at(mut self, sent_at: impl Into<String>) -> Self {
        self.sent_at = Some(sent_at.into());
        self
    }

    pub fn attachments(mut self, ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.attachments = ids.into_iter().map(Into::into).collect();
        self
    }

    pub fn reply_to(mut self, message_id: impl Into<String>) -> Self {
        self.reply_to = Some(message_id.into());
        self
    }

    pub fn meta(mut self, meta: Value) -> Self {
        self.meta = Some(meta);
        self
    }
}

/// Request payload for `POST /api/threads/send` (named hub thread).
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ThreadSendRequest {
    pub to: String,
    pub thread: String,
    pub thread_ref: Option<String>,
    pub from: Option<String>,
    pub id: Option<MessageId>,
    pub body: Option<String>,
    pub body_part: Option<String>,
    pub kind: Option<String>,
    pub sent_at: Option<String>,
    pub attachments: Vec<String>,
    pub reply_to: Option<String>,
    pub meta: Option<Value>,
    /// Set with [`ThreadSendRequest::copy`].
    pub copy: Option<super::CopyExtension>,
}

impl ThreadSendRequest {
    pub fn new(to: impl Into<String>, thread: impl Into<String>, body: impl Into<String>) -> Self {
        Self {
            to: to.into(),
            thread: thread.into(),
            thread_ref: None,
            from: None,
            id: None,
            body: Some(body.into()),
            body_part: None,
            kind: None,
            sent_at: None,
            attachments: Vec::new(),
            reply_to: None,
            meta: None,
            copy: None,
        }
    }

    pub fn with_body_part(to: impl Into<String>, thread: impl Into<String>, body_part: impl Into<String>) -> Self {
        Self {
            to: to.into(),
            thread: thread.into(),
            thread_ref: None,
            from: None,
            id: None,
            body: None,
            body_part: Some(body_part.into()),
            kind: None,
            sent_at: None,
            attachments: Vec::new(),
            reply_to: None,
            meta: None,
            copy: None,
        }
    }

    pub fn thread_ref(mut self, thread_ref: impl Into<String>) -> Self {
        self.thread_ref = Some(thread_ref.into());
        self
    }

    pub fn from_slug(mut self, from: impl Into<String>) -> Self {
        self.from = Some(from.into());
        self
    }

    pub fn id(mut self, id: MessageId) -> Self {
        self.id = Some(id);
        self
    }

    pub fn kind(mut self, kind: impl Into<String>) -> Self {
        self.kind = Some(kind.into());
        self
    }

    pub fn sent_at(mut self, sent_at: impl Into<String>) -> Self {
        self.sent_at = Some(sent_at.into());
        self
    }

    pub fn attachments(mut self, ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.attachments = ids.into_iter().map(Into::into).collect();
        self
    }

    pub fn reply_to(mut self, message_id: impl Into<String>) -> Self {
        self.reply_to = Some(message_id.into());
        self
    }

    pub fn meta(mut self, meta: Value) -> Self {
        self.meta = Some(meta);
        self
    }
}

/// Response from `POST /api/send` and `POST /api/threads/send`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SendOutcome {
    pub id: String,
    pub received_at: String,
    #[serde(default)]
    pub duplicate: bool,
    /// The rest is present for a copy ([`crate::CopyExtension`]) only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_ref: Option<String>,
    /// This hub's own signed fact, or all it knows on a retry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_facts: Option<super::RouteFacts>,
}

/// Receipt state in `POST /api/receipts`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReceiptState {
    Delivered,
    Read,
    Seen,
}

/// One receipt entry sent to `POST /api/receipts`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ReceiptItem {
    pub id: String,
    pub state: ReceiptState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
    /// Optional flag on `delivered` receipts (2.9.0 `cancel_send`): set `Some(false)` when read receipts are off.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_receipts: Option<bool>,
}

/// Batch of receipts for `POST /api/receipts`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReceiptBatch {
    pub receipts: Vec<ReceiptItem>,
}

impl ReceiptBatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn delivered(mut self, ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        for id in ids {
            self.receipts.push(ReceiptItem {
                id: id.into(),
                state: ReceiptState::Delivered,
                at: None,
                read_receipts: None,
            });
        }
        self
    }

    pub fn delivered_with_read_receipts(
        mut self,
        ids: impl IntoIterator<Item = impl Into<String>>,
        read_receipts: bool,
    ) -> Self {
        for id in ids {
            self.receipts.push(ReceiptItem {
                id: id.into(),
                state: ReceiptState::Delivered,
                at: None,
                read_receipts: Some(read_receipts),
            });
        }
        self
    }

    pub fn read(mut self, ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        for id in ids {
            self.receipts.push(ReceiptItem {
                id: id.into(),
                state: ReceiptState::Read,
                at: None,
                read_receipts: None,
            });
        }
        self
    }

    pub fn seen(mut self, ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        for id in ids {
            self.receipts.push(ReceiptItem {
                id: id.into(),
                state: ReceiptState::Seen,
                at: None,
                read_receipts: None,
            });
        }
        self
    }

    pub fn push(mut self, item: ReceiptItem) -> Self {
        self.receipts.push(item);
        self
    }

    pub fn is_empty(&self) -> bool {
        self.receipts.is_empty()
    }
}

/// Response from `POST /api/receipts`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ReceiptsResponse {
    pub recorded: usize,
}

/// Response from `DELETE /api/messages/{id}` and `DELETE /api/conversations/{with}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct DeleteResponse {
    pub deleted: usize,
}

/// Response from `POST /api/messages/{id}/cancel` (2.9.0 `cancel_send`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CancelOutcome {
    pub cancelled: bool,
    #[serde(default)]
    pub already_cancelled: bool,
}

/// Conversation scope filter for `GET /api/conversations`, `GET /api/history`, and `DELETE /api/conversations/{with}`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ConversationScope {
    /// Whole pair (main + threads).
    #[default]
    Pair,
    /// Main conversation only (`main=1`).
    MainOnly,
    /// Named hub thread only (`thread=<name>`).
    Thread(String),
}

/// Query parameters for `GET /api/conversations`.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct ConversationsQuery {
    pub slug: Option<String>,
    pub scope: ConversationScope,
    pub include_threads: bool,
}

impl ConversationsQuery {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn slug(mut self, slug: impl Into<String>) -> Self {
        self.slug = Some(slug.into());
        self
    }

    pub fn scope(mut self, scope: ConversationScope) -> Self {
        self.scope = scope;
        self
    }

    pub fn include_threads(mut self, include: bool) -> Self {
        self.include_threads = include;
        self
    }
}

/// One row in `GET /api/conversations`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ConversationSummary {
    pub with: String,
    #[serde(default)]
    pub unread: u64,
    #[serde(default)]
    pub last: Option<Envelope>,
}

/// Response from `GET /api/conversations`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ConversationsResponse {
    pub slug: String,
    #[serde(default)]
    pub conversations: Vec<ConversationSummary>,
}

/// Query parameters for `GET /api/history`.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct HistoryQuery {
    pub with: String,
    pub slug: Option<String>,
    pub before: Option<String>,
    pub limit: Option<u32>,
    pub scope: ConversationScope,
    pub include_threads: bool,
}

impl HistoryQuery {
    pub fn new(with: impl Into<String>) -> Self {
        Self {
            with: with.into(),
            slug: None,
            before: None,
            limit: None,
            scope: ConversationScope::Pair,
            include_threads: false,
        }
    }

    pub fn slug(mut self, slug: impl Into<String>) -> Self {
        self.slug = Some(slug.into());
        self
    }

    pub fn before(mut self, cursor: impl Into<String>) -> Self {
        self.before = Some(cursor.into());
        self
    }

    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn scope(mut self, scope: ConversationScope) -> Self {
        self.scope = scope;
        self
    }

    pub fn include_threads(mut self, include: bool) -> Self {
        self.include_threads = include;
        self
    }
}

/// Response from `GET /api/history`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct HistoryResponse {
    pub slug: String,
    pub with: String,
    #[serde(default)]
    pub messages: Vec<Envelope>,
    #[serde(default)]
    pub before: Option<String>,
}
