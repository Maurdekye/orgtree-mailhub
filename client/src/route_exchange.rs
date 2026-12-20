//! Opt-in background route exchange. The caller must already reconcile
//! duplicates before advertising. Nothing is enabled by default.
use crate::{Auth, Capabilities, Error, Identity, Refusal};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::num::NonZeroU64;

#[derive(Clone, PartialEq, Deserialize)]
#[serde(transparent)]
pub struct PrivatePage(Value);
impl std::fmt::Debug for PrivatePage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PrivatePage([REDACTED])")
    }
}
impl PrivatePage {
    /// For a SyncBatch this is one page. For a PollBatch first select
    /// the viewer's section with for_slug. Never log or persist these values.
    pub fn value(&self) -> &Value {
        &self.0
    }
    pub fn for_slug(&self, slug: &str) -> Option<&Value> {
        self.0.get(slug)
    }
}

pub enum Cursor<'a> {
    Reset,
    Revision(&'a str),
    Continue(&'a str),
}

fn request(epoch: u64, cursor: &Cursor<'_>) -> Value {
    let mut v = json!({"epoch":epoch,"want":true});
    match cursor {
        Cursor::Reset => {}
        Cursor::Revision(r) => v["rev"] = json!(r),
        Cursor::Continue(n) => v["next"] = json!(n),
    }
    v
}

/// One caller's ephemeral request, bound to an exact identity, including
/// secret. An observation-only viewer does not advertise deduplication.
pub struct Exchange<'a> {
    viewer: &'a Identity,
    epoch: u64,
    safe: bool,
    advertising: Option<(&'a [u8; 16], NonZeroU64)>,
    suspend: bool,
    routes: Option<Cursor<'a>>,
    push: Option<Cursor<'a>>,
    updates: Option<&'a str>,
}

impl<'a> Exchange<'a> {
    pub fn new(viewer: &'a Identity, epoch: u64) -> Self {
        Self {
            viewer,
            epoch,
            safe: false,
            advertising: None,
            suspend: false,
            routes: None,
            push: None,
            updates: None,
        }
    }
    /// Promise receiver_dedup_v1 even without publishing any alias.
    pub fn duplicate_safe(mut self) -> Self {
        self.safe = true;
        self
    }
    /// Also promises receiver_dedup_v1. Use a fresh random nonce per installation/account.
    pub fn advertise(mut self, nonce: &'a [u8; 16], generation: NonZeroU64) -> Self {
        self.safe = true;
        self.advertising = Some((nonce, generation));
        self.suspend = false;
        self
    }
    /// End this generation's live lease with a zero-wait receive. The caller
    /// must still handle any returned mail. Use a higher generation to resume.
    /// An unavailable extension leaves ordinary disconnect/expiry in force.
    pub fn suspend(self, nonce: &'a [u8; 16], generation: NonZeroU64) -> Self {
        let mut exchange = self.advertise(nonce, generation);
        exchange.suspend = true;
        exchange
    }
    /// Pass "" for recovery or the last *durably applied* cursor. The session
    /// never commits this cursor itself. On reset reconcile retained messages
    /// before saving the returned high water. Independent of presence.
    pub fn route_updates(mut self, cursor: &'a str) -> Self {
        self.updates = Some(cursor);
        self
    }
    pub fn routes(mut self, cursor: Cursor<'a>) -> Self {
        self.routes = Some(cursor);
        self
    }
    pub fn push(mut self, cursor: Cursor<'a>) -> Self {
        self.push = Some(cursor);
        self
    }
    pub(crate) fn suspends(&self, auth: &Auth) -> bool {
        self.suspend && self.matches(auth)
    }
    fn matches(&self, auth: &Auth) -> bool {
        match auth {
            Auth::Shared(id) => id == self.viewer,
            Auth::Multiplex(ids) => ids.contains(self.viewer),
        }
    }
    fn fields(&self, caps: &Capabilities) -> Map<String, Value> {
        let mut fields = Map::new();
        if caps.has("device_routes_v1") {
            if self.safe {
                fields.insert("receiver_dedup_v1".into(), Value::Bool(true));
            }
            let mut r = self.routes.as_ref().map(|c| request(self.epoch, c));
            if let Some((nonce, generation)) = self.advertising {
                let body = r.get_or_insert_with(|| json!({}));
                body["advertise"] = json!(URL_SAFE_NO_PAD.encode(nonce));
                body["generation"] = json!(generation.to_string());
                if self.suspend {
                    body["suspend"] = Value::Bool(true);
                }
            }
            if let Some(body) = r {
                fields.insert("routes".into(), body);
            }
        }
        if caps.has("push_ids_v1") {
            if let Some(ref c) = self.push {
                fields.insert("push_dedup".into(), request(self.epoch, c));
            }
        }
        if caps.has("route_facts_v1") {
            if let Some(cursor) = self.updates {
                fields.insert("route_updates".into(), json!(cursor));
            }
        }
        fields
    }

    pub(crate) fn is_viewer(&self, auth: &Auth, slug: Option<&str>) -> bool {
        self.matches(auth) && slug.or_else(|| auth.sole_slug()) == Some(self.viewer.slug())
    }

    pub(crate) fn sync(
        &self,
        auth: &Auth,
        slug: Option<&str>,
        caps: &Capabilities,
    ) -> Map<String, Value> {
        if !self.is_viewer(auth, slug) {
            return Map::new();
        }
        self.fields(caps)
    }
}

pub(crate) fn poll(
    requests: &[Exchange<'_>],
    auth: &Auth,
    caps: &Capabilities,
) -> Map<String, Value> {
    let mut map = Map::new();
    for req in requests.iter().filter(|r| r.matches(auth)) {
        for (name, v) in req.fields(caps) {
            map.entry(name).or_insert_with(|| json!({}))[req.viewer.slug()] = v;
        }
    }
    map
}

pub(crate) fn optional_rejection(err: &Error) -> bool {
    matches!(
        err,
        Error::Refused(Refusal::Validation { .. } | Refusal::PayloadTooLarge { .. })
    )
}

// Reserve enough space for the largest possible u64 request ID. Defer
// optional hints rather than invalidating a working legacy long poll.
pub(crate) fn fits(body: &Map<String, Value>, op: &str) -> bool {
    serde_json::to_vec(&json!({"type":op,"id":u64::MAX,"body":body}))
        .is_ok_and(|b| b.len() <= 65536)
}
