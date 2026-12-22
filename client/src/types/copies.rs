//! Direct copies of one message to several hubs, and what each hub answers
//! (docs/multi-hub-v1.md sections 4 and 5; hub feature `message_copies_v1`).
//!
//! The caller picks the hubs with [`crate::routing::Planner`], stores what it owes each
//! of them, and sends the same id, `sent_at` and content to every one with
//! [`SendRequest::copy`]. This crate never retries, stores or settles by itself.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};
use crate::routing::observations::Selectors;
use crate::routing::wire::{sha256, valid_route_id, Content, FileDigest};
use crate::types::mail::{MessageId, SendRequest, ThreadSendRequest};

/// The opaque owner of an address (`picture_owner` on the wire): the same on every hub for
/// one identity. `fingerprint` is [`crate::Identity::fingerprint`].
pub fn owner_token(slug: &str, fingerprint: &str) -> String {
    hex::encode(Sha256::digest(
        format!("orgtree-picture-owner-v1\0{slug}\0{fingerprint}").as_bytes(),
    ))
}

/// The `copy` member of a send. The conversation is filled in from the request.
#[derive(Clone)]
#[non_exhaustive]
pub struct CopyExtension {
    pub from_owner: String,
    /// The recipient's owner as this sender last verified it; a hub refuses a changed one.
    pub to_owner: String,
    /// From [`SendRequest::content_digest`]: the same on every hub.
    pub content_digest: String,
    pub generation: NonZeroU64,
    /// All hubs of the plan. Never lowered on a retry.
    pub intended_legs: NonZeroU64,
    /// This hub's part of [`crate::routing::observations::assign_browser_push`]. Required
    /// with several legs (empty lists: no browser alert from this hub).
    pub push_selectors: Option<Selectors>,
    /// How long ago the message was written, by this device's clock at this attempt. With it
    /// a copy that arrives late doesn't reopen a thread closed in the meantime.
    pub age: Option<std::time::Duration>,
}

impl std::fmt::Debug for CopyExtension {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CopyExtension")
            .field("generation", &self.generation)
            .field("intended_legs", &self.intended_legs)
            .field("push_selectors", &self.push_selectors.as_ref().map(|_| "[REDACTED]"))
            .finish_non_exhaustive()
    }
}

impl CopyExtension {
    pub fn new(
        from_owner: impl Into<String>,
        to_owner: impl Into<String>,
        content_digest: impl Into<String>,
        generation: NonZeroU64,
        intended_legs: NonZeroU64,
    ) -> Self {
        Self {
            from_owner: from_owner.into(),
            to_owner: to_owner.into(),
            content_digest: content_digest.into(),
            generation,
            intended_legs,
            push_selectors: None,
            age: None,
        }
    }

    pub fn push_selectors(mut self, selectors: Selectors) -> Self {
        self.push_selectors = Some(selectors);
        self
    }

    pub fn age(mut self, age: std::time::Duration) -> Self {
        self.age = Some(age);
        self
    }

    /// The wire member, or why the hub would refuse it.
    pub(crate) fn body(
        &self,
        id: Option<&MessageId>,
        sent_at: Option<&str>,
        conversation: String,
    ) -> Result<Value> {
        let bad = |why: &str| Err(Error::InvalidInput(format!("message copy: {why}")));
        if !id.is_some_and(|id| valid_route_id(id.as_str())) {
            return bad("give an id of 1 to 128 characters from A-Z a-z 0-9 - . _ ~");
        }
        if sent_at.is_none_or(str::is_empty) {
            return bad("give the original sent_at");
        }
        if self.push_selectors.is_none() && self.intended_legs.get() > 1 {
            return bad("several legs need push_selectors (empty lists for no browser alert)");
        }
        let mut out = json!({
            "v": 1,
            "from_owner": self.from_owner,
            "to_owner": self.to_owner,
            "conversation": conversation,
            "content_digest": self.content_digest,
            "generation": self.generation.to_string(),
            "intended_legs": self.intended_legs,
        });
        if let Some(s) = &self.push_selectors {
            out["push_selectors"] = json!({"to": s.to, "from": s.from});
        }
        if let Some(age) = self.age {
            out["age_ms"] = json!((age.as_millis() as u64).min(1 << 53));
        }
        Ok(out)
    }
}

struct Parts<'a> {
    id: Option<&'a MessageId>,
    sent_at: Option<&'a str>,
    body: Option<&'a str>,
    uploaded: bool,
    kind: Option<&'a str>,
    thread_id: Option<&'a str>,
    reply_to: Option<&'a str>,
    meta: Option<&'a Value>,
}

fn digest(
    p: Parts<'_>,
    conversation: &str,
    from_owner: &str,
    to_owner: &str,
    body_sha256: Option<&str>,
    files: &[FileDigest<'_>],
) -> Result<String> {
    let bad = |why: &str| Error::InvalidInput(format!("message copy: {why}"));
    let inline;
    let body_sha256 = match (body_sha256, p.uploaded) {
        (Some(h), _) => h,
        (None, true) => return Err(bad("an uploaded body needs the sha256 of its full text")),
        (None, false) => {
            inline = sha256(p.body.unwrap_or_default().as_bytes());
            &inline
        }
    };
    if p.body.is_some_and(|b| b.contains('\0')) {
        return Err(bad("the text contains a NUL byte"));
    }
    Content {
        from_owner,
        to_owner,
        conversation,
        id: p.id.map(MessageId::as_str).unwrap_or_default(),
        kind: p.kind,
        sent_at: p.sent_at.unwrap_or_default(),
        thread_id: p.thread_id,
        reply_to: p.reply_to,
        meta: p.meta.unwrap_or(&Value::Null),
        body_sha256,
        files,
    }
    .digest()
    .map_err(|e| bad(&format!("the content can't be hashed ({e:?}): id, sent_at, owners and hashes must be set")))
}

impl SendRequest {
    /// Hash the logical message once, before the first send. `files` in attachment order;
    /// `body_sha256` only for an uploaded body (`body_part`).
    pub fn content_digest(
        &self,
        from_owner: &str,
        to_owner: &str,
        body_sha256: Option<&str>,
        files: &[FileDigest<'_>],
    ) -> Result<String> {
        let parts = Parts {
            id: self.id.as_ref(),
            sent_at: self.sent_at.as_deref(),
            body: self.body.as_deref(),
            uploaded: self.body_part.is_some(),
            kind: self.kind.as_deref(),
            thread_id: self.thread_id.as_deref(),
            reply_to: self.reply_to.as_deref(),
            meta: self.meta.as_ref(),
        };
        digest(parts, "main", from_owner, to_owner, body_sha256, files)
    }

    /// Send as one copy of a message that may go to several hubs.
    pub fn copy(mut self, copy: CopyExtension) -> Self {
        self.copy = Some(copy);
        self
    }
}

impl ThreadSendRequest {
    /// As [`SendRequest::content_digest`]. The digest binds the thread's name; `thread_ref`
    /// is each hub's own.
    pub fn content_digest(
        &self,
        from_owner: &str,
        to_owner: &str,
        body_sha256: Option<&str>,
        files: &[FileDigest<'_>],
    ) -> Result<String> {
        let parts = Parts {
            id: self.id.as_ref(),
            sent_at: self.sent_at.as_deref(),
            body: self.body.as_deref(),
            uploaded: self.body_part.is_some(),
            kind: self.kind.as_deref(),
            thread_id: None,
            reply_to: self.reply_to.as_deref(),
            meta: self.meta.as_ref(),
        };
        let conversation = format!("thread:{}", self.thread);
        digest(parts, &conversation, from_owner, to_owner, body_sha256, files)
    }

    /// Send as one copy of a message that may go to several hubs. Needs this hub's `thread_ref`.
    pub fn copy(mut self, copy: CopyExtension) -> Self {
        self.copy = Some(copy);
        self
    }
}

/// One hub's signed statement that it accepted the message. Only a fact whose signature
/// verifies against a key this client pinned proves anything; otherwise it is a report.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RouteFact {
    pub hub_id: String,
    pub name: String,
    pub id: String,
    pub from_owner: String,
    pub to_owner: String,
    pub content_digest: String,
    pub accepted_at: String,
    pub key_version: String,
    pub signature: String,
}

impl RouteFact {
    /// The bytes the hub's Ed25519 key signed.
    pub fn signed_bytes(&self) -> Result<Vec<u8>> {
        crate::routing::wire::canonical(&json!([
            "mailhub/fact/v1",
            self.hub_id,
            self.name,
            self.id,
            self.from_owner,
            self.to_owner,
            self.content_digest,
            self.accepted_at,
            self.key_version
        ]))
        .map_err(|e| Error::InvalidInput(format!("route fact: {e:?}")))
    }
}

/// How a hub's copy ended after an unsend: `pending`, `cancelled` or `refused`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RouteOutcome {
    pub hub_id: String,
    pub state: String,
}

/// Every hub known to hold the message (`route_facts` on sends, envelopes and routes).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RouteFacts {
    pub generation: String,
    /// The list of hubs is final: no further copy may be sent.
    pub settled: bool,
    pub facts: Vec<RouteFact>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outcomes: Vec<RouteOutcome>,
}

impl RouteFacts {
    /// The facts of all accepted copies, by hub, for [`crate::HubClient::publish_message_routes`].
    /// Set `settled` only when no send is open or uncertain. Refuses two different
    /// statements by one hub, and settling without any.
    pub fn union(generation: NonZeroU64, parts: &[&RouteFacts], settled: bool) -> Result<Self> {
        let mut by_hub = BTreeMap::new();
        for f in parts.iter().flat_map(|p| &p.facts) {
            if by_hub.insert(f.hub_id.as_str(), f).is_some_and(|old| old != f) {
                return Err(Error::InvalidInput("route facts: one hub gave two different facts".into()));
            }
        }
        if settled && by_hub.is_empty() {
            return Err(Error::InvalidInput("route facts: nothing was accepted, so nothing can be settled".into()));
        }
        Ok(Self {
            generation: generation.to_string(),
            settled,
            facts: by_hub.into_values().cloned().collect(),
            outcomes: Vec::new(),
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct MessageRoutes {
    pub(crate) route_facts: RouteFacts,
}

/// Insert the `copy` member into a send body, for the hub features `caps` has.
pub(crate) fn insert(
    body: &mut Map<String, Value>,
    copy: Option<&CopyExtension>,
    caps: &crate::Capabilities,
    id: Option<&MessageId>,
    sent_at: Option<&str>,
    conversation: String,
) -> Result<()> {
    let Some(copy) = copy else { return Ok(()) };
    let member = copy.body(id, sent_at, conversation)?;
    if !caps.message_copies_v1 {
        return Err(Error::UnsupportedFeature {
            feature: "message_copies_v1",
            hub_version: caps.version().map(str::to_string),
        });
    }
    body.insert("copy".into(), member);
    Ok(())
}
