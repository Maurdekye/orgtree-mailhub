//! Direct-copy acceptance for the isolated receiver fixtures. Keep the key,
//! request and per-registration selectors out of tracing and operator output.
use super::{pictures::owner_token, ApiError, ApiResult, Hub};
use crate::{auth::Caller, clock, db};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use deadpool_postgres::GenericClient;
use ed25519_dalek::Signer;
use http::StatusCode;
use orgtree_mailhub_routing::wire::{canonical, parse_unique, valid_route_id, Content};
use serde_json::{json, Map, Value};

pub(super) fn health(hub: &Hub, out: &mut Value) {
    let Some(signer) = &hub.route_key else { return };
    let history = &signer.history;
    out["route_keys"] = json!(history);
    out["route_key"] = json!({"version":signer.version,
        "public_key":URL_SAFE_NO_PAD.encode(signer.key.verifying_key().as_bytes())});
}
pub(super) fn invalid() -> ApiError {
    ApiError::Body(
        StatusCode::UNPROCESSABLE_ENTITY,
        json!({"code":"invalid_copy","detail":"invalid direct copy"}),
    )
}
pub(super) fn conflict(code: &str) -> ApiError {
    ApiError::Body(
        StatusCode::CONFLICT,
        json!({"code":code,"detail":"conflicting direct copy"}),
    )
}
pub(super) fn validate_raw(raw: &[u8]) -> ApiResult<()> {
    let v = parse_unique(raw).map_err(|_| invalid())?;
    canonical(&v).map_err(|_| invalid())?;
    Ok(())
}
fn positive(s: &str) -> bool {
    !s.starts_with('0') && s.bytes().all(|b| b.is_ascii_digit()) && s.parse::<u64>().is_ok()
}
fn public_name(hub: &Hub) -> &str {
    let name = hub.cfg.hub_name.trim();
    if !hub.cfg.hub_name_explicit
        || name.is_empty()
        || name.contains(['/', '\\', ':', '@', '.'])
        || name.chars().any(char::is_control)
    {
        return "Mail hub";
    }
    let end = name
        .char_indices()
        .map(|(i, _)| i)
        .take_while(|i| *i <= 128)
        .last()
        .unwrap_or(0);
    if name.len() <= 128 {
        name
    } else {
        &name[..end]
    }
}
pub(super) struct Request<'a> {
    pub(super) payload: super::payload::Payload<'a>,
    id: &'a str,
    pub(super) from: &'a str,
    pub(super) to: &'a str,
    conversation: &'a str,
    thread_ref: Option<&'a str>,
    digest: String,
    generation: &'a str,
    legs: u64,
    pub(super) selectors: Option<&'a Value>,
    age: Option<i64>,
}
impl<'a> Request<'a> {
    pub(super) fn plan(&self) -> Value {
        json!([self.generation, self.legs])
    }
    /// When the sender wrote this, by this hub's clock at `now`, if it said how long ago.
    pub(super) fn written_at(&self, now: chrono::DateTime<chrono::Utc>) -> Option<chrono::DateTime<chrono::Utc>> {
        self.age.map(|age| super::threads::ago(now, age))
    }
    /// The sender wrote this before `at`, by both clocks' own differences: how long ago by
    /// the sender's, and since `at` by this hub's. Without an age it counts as written now.
    pub(super) fn written_before(&self, at: chrono::DateTime<chrono::Utc>, now: chrono::DateTime<chrono::Utc>) -> bool {
        self.age.is_some_and(|age| age > (now - at).num_milliseconds())
    }
    pub(super) async fn parse(
        hub: &Hub,
        sender: &Caller,
        body: &'a Map<String, Value>,
        named: bool,
    ) -> ApiResult<Option<Self>> {
        let Some(copy) = body.get("copy") else {
            return Ok(None);
        };
        let text = |key: &str| body.get(key).and_then(Value::as_str).ok_or_else(invalid);
        let attr = |key: &str| copy.get(key).and_then(Value::as_str).ok_or_else(invalid);
        let opt = |key: &str| match body.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(v)) => Ok(Some(v.as_str())),
            _ => Err(invalid()),
        };
        let id = text("id")?;
        let generation = attr("generation")?;
        let conversation = attr("conversation")?;
        let expected = if named {
            format!("thread:{}", text("thread_id")?)
        } else {
            String::from("main")
        };
        let legs = copy["intended_legs"]
            .as_u64()
            .filter(|n| *n > 0)
            .ok_or_else(invalid)?;
        // not part of the content or the plan: every attempt gives its own
        let age = match copy.get("age_ms") {
            None => None,
            Some(v) => Some(v.as_i64().ok_or_else(invalid)?),
        };
        let selectors = copy.get("push_selectors");
        match selectors {
            None if legs == 1 => {}
            Some(s)
                if ["from", "to"].iter().all(|&side| {
                    s[side].as_array().is_some_and(|entries| {
                        entries.len() <= 100 && entries.iter().all(Value::is_string)
                    })
                }) => {}
            _ => return Err(invalid()),
        }
        if !valid_route_id(id)
            || copy["v"].as_u64() != Some(1)
            || !positive(generation)
            || conversation != expected
            || text("to")?.trim() != text("to")?
            || opt("from")?.is_some_and(str::is_empty)
            || body
                .get("meta")
                .is_some_and(|m| !m.is_null() && !m.is_object())
        {
            return Err(invalid());
        }
        let thread_ref = opt("thread_ref")?;
        if named != thread_ref.is_some() {
            return Err(invalid());
        }
        let from = attr("from_owner")?;
        let to = attr("to_owner")?;
        let payload = super::payload::Payload::inspect(
            hub,
            sender,
            id,
            opt("body_part")?,
            opt("body")?.unwrap_or_default(),
            body.get("attachments"),
        )
        .await?;
        let digest = Content {
            id,
            from_owner: from,
            to_owner: to,
            conversation,
            sent_at: text("sent_at")?,
            kind: opt("kind")?,
            thread_id: if named { None } else { opt("thread_id")? },
            reply_to: opt("reply_to")?,
            meta: body.get("meta").unwrap_or(&Value::Null),
            body_sha256: &payload.body_hash,
            files: &payload.files(),
        }
        .digest()
        .map_err(|_| invalid())?;
        if digest != attr("content_digest")? {
            return Err(invalid());
        }
        Ok(Some(Self {
            payload,
            id,
            from,
            to,
            conversation,
            thread_ref,
            digest,
            generation,
            legs,
            selectors,
            age,
        }))
    }

    // Both identity rows and the thread (if any) are already locked.
    pub(super) async fn verify(
        &self,
        tx: &impl GenericClient,
        caller: &Caller,
        recipient: &str,
        thread: Option<i64>,
    ) -> ApiResult<()> {
        if thread.map(crate::threads::id_of).as_deref() != self.thread_ref {
            return Err(conflict("thread_changed"));
        }
        if owner_token(&caller.slug, &caller.fingerprint) != self.from {
            return Err(conflict("owner_changed"));
        }
        for (slug, expected) in [(caller.slug.as_str(), self.from), (recipient, self.to)] {
            let row = db::query_one(
                tx,
                "SELECT fingerprint FROM identities WHERE slug=$1",
                &[&slug],
            )
            .await?;
            if owner_token(slug, row.get(0)) != expected {
                return Err(conflict("owner_changed"));
            }
        }
        Ok(())
    }
    pub(super) fn receipt(
        &self,
        h: &Hub,
        received: chrono::DateTime<chrono::Utc>,
    ) -> ApiResult<Value> {
        let signer = h.route_key.as_ref().ok_or_else(invalid)?;
        let name = public_name(h);
        let at = clock::iso(received);
        let input = canonical(&json!([
            "mailhub/fact/v1",
            h.hub_id,
            name,
            self.id,
            self.from,
            self.to,
            self.digest,
            at,
            signer.version
        ]))
        .map_err(|_| invalid())?;
        let signature = URL_SAFE_NO_PAD.encode(signer.key.sign(&input).to_bytes());
        let mut out = json!({"content_digest": self.digest,"conversation":self.conversation,
        "route_facts":{"generation":self.generation,"settled":self.legs==1,"facts":[{
            "hub_id":h.hub_id,"name":name,"id":self.id,"from_owner":self.from,
            "to_owner":self.to,"content_digest":self.digest,"accepted_at":at,
            "key_version":signer.version,"signature":signature
        }]}});
        if let Some(r) = self.thread_ref {
            out["thread_ref"] = json!(r);
            out["thread"] = json!(&self.conversation["thread:".len()..]);
        }
        Ok(out)
    }
}
pub(super) fn replay(
    copy: Option<&Request<'_>>,
    stored: Option<Value>,
    plan: Option<Value>,
) -> ApiResult<Option<Value>> {
    match (copy, stored) {
        (None, None) => Ok(None),
        (Some(c), Some(v))
            if plan == Some(c.plan())
                && v["content_digest"] == c.digest
                && v.get("thread_ref").and_then(Value::as_str) == c.thread_ref =>
        {
            Ok(Some(v))
        }
        _ => Err(conflict("copy_conflict")),
    }
}
