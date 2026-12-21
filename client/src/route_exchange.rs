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

/// The `routes` member that names this installation, for a caller that builds its own
/// receive body. The same promise as [`Exchange::advertise`]: send it only together with
/// `receiver_dedup_v1`, to a hub with `device_routes_v1`. Never log the nonce.
pub fn advertisement(nonce: &[u8; 16], generation: NonZeroU64) -> Value {
    json!({"advertise": URL_SAFE_NO_PAD.encode(nonce), "generation": generation.to_string()})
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
                if let (Value::Object(b), Value::Object(ad)) = (&mut *body, advertisement(nonce, generation)) {
                    b.extend(ad);
                }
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
    ordinary: &Map<String, Value>,
    start: usize,
) -> Map<String, Value> {
    let mut map = Map::new();
    if requests.is_empty() {
        return map;
    }
    // Pack for the HTTP fallback. The carrier independently measures the
    // complete stream frame. Keep each viewer atomic (nonce + safety flag).
    // Account for JSON escaping and punctuation without serializing the
    // accumulated map once per viewer.
    let mut used = serde_json::to_vec(ordinary).unwrap().len();
    let mut seen = std::collections::HashSet::new();
    let (left, right) = requests.split_at(start % requests.len());
    for req in right.iter().chain(left).filter(|r| r.matches(auth)) {
        let slug = req.viewer.slug();
        if !seen.insert(slug) {
            continue;
        }
        let fields = req.fields(caps);
        let key_len = serde_json::to_vec(slug).unwrap().len();
        let mut nonempty = !ordinary.is_empty() || !map.is_empty();
        let mut cost = 0;
        for (name, v) in &fields {
            // "slug":value and either a comma or a new "section":{...}.
            cost += key_len + 1 + serde_json::to_vec(v).unwrap().len();
            if map.contains_key(name) {
                cost += 1;
            } else {
                cost += name.len() + 5 + usize::from(nonempty);
                nonempty = true;
            }
        }
        if used + cost > 256 * 1024 {
            continue;
        }
        used += cost;
        for (name, v) in fields {
            map.entry(name).or_insert_with(|| json!({}))[slug] = v;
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

const PRIVATE: [(&str, &str); 4] = [
    ("routes", "device_routes_v1"),
    ("receiver_dedup_v1", "device_routes_v1"),
    ("push_dedup", "push_ids_v1"),
    ("route_updates", "route_facts_v1"),
];

pub(crate) fn extended(body: &Value) -> bool {
    PRIVATE.iter().any(|(field, _)| body.get(*field).is_some())
}

/// Recheck just before dispatch. Never add fields that were absent when
/// the caller authorized this receive, even after a capability upgrade.
pub(crate) fn negotiated<'a>(
    body: &'a Value,
    caps: Option<&Capabilities>,
) -> std::borrow::Cow<'a, Value> {
    let mut current = std::borrow::Cow::Borrowed(body);
    for (field, feature) in PRIVATE {
        if body.get(field).is_some() && !caps.is_some_and(|c| c.has(feature)) {
            current.to_mut().as_object_mut().unwrap().remove(field);
        }
    }
    current
}
