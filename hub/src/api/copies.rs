//! Direct-copy acceptance for the isolated receiver fixtures. Keep the key,
//! request and per-registration selectors out of tracing and operator output.
use super::{pictures::owner_token, ApiError, ApiResult, Hub};
use crate::{auth::Caller, clock, db};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use deadpool_postgres::GenericClient;
use ed25519_dalek::{Signer, SigningKey};
use http::StatusCode;
use orgtree_mailhub_routing::wire::{canonical, parse_unique, sha256, valid_route_id, Content};
use serde_json::{json, Map, Value};

fn seed_parameter(seed: &[u8; 32]) -> impl tokio_postgres::types::ToSql + Sync + '_ {
    db::SecretParam(&seed[..])
}

#[test]
fn signing_seed_parameter_redacts_driver_debug_and_preserves_bytea() {
    use tokio_postgres::types::{IsNull, ToSql, Type};
    // Never create or format a real key in this test. Keep even the synthetic
    // input out of failure diagnostics.
    let synthetic = [0x5au8; 32];
    let param = seed_parameter(&synthetic);
    let args: &db::Params<'_> = &[&param];
    assert!(
        format!("{args:?}") == "[[redacted]]",
        "unredacted SQL argument"
    );
    let mut wire = bytes::BytesMut::new();
    assert!(matches!(
        param.to_sql_checked(&Type::BYTEA, &mut wire),
        Ok(IsNull::No)
    ));
    assert!(wire[..] == synthetic);
}

pub(crate) async fn signing_key(db: &db::Db, id: &str) -> anyhow::Result<SigningKey> {
    let c = db.get().await?;
    let sql = "SELECT seed FROM route_signing WHERE hub_id=$1";
    let row = match db::query_opt(&c, sql, &[&id]).await? {
        Some(r) => r,
        None => {
            let mut seed = [0; 32];
            getrandom::getrandom(&mut seed)
                .map_err(|_| anyhow::anyhow!("route key unavailable"))?;
            db::execute(
                &c,
                "INSERT INTO route_signing(hub_id,seed) VALUES($1,$2) ON CONFLICT DO NOTHING",
                &[&id, &seed_parameter(&seed)],
            )
            .await?;
            db::query_one(&c, sql, &[&id]).await?
        }
    };
    let bytes: &[u8] = row.get(0);
    Ok(SigningKey::from_bytes(bytes.try_into()?))
}

pub(super) fn health(hub: &Hub, out: &mut Value) {
    let key = json!({"version":"1","public_key":URL_SAFE_NO_PAD.encode(hub.route_key.verifying_key().as_bytes())});
    out["route_keys"] = json!([key]);
    out["route_key"] = key;
}
fn invalid() -> ApiError {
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
    id: &'a str,
    pub(super) from: &'a str,
    pub(super) to: &'a str,
    conversation: &'a str,
    thread_ref: Option<&'a str>,
    digest: String,
    generation: &'a str,
    legs: u64,
    pub(super) selectors: Option<&'a Value>,
}
impl<'a> Request<'a> {
    pub(super) fn plan(&self) -> Value {
        json!([self.generation, self.legs])
    }
    pub(super) fn parse(body: &'a Map<String, Value>, named: bool) -> ApiResult<Option<Self>> {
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
        if !valid_route_id(id) || copy["v"].as_u64()!=Some(1) || !positive(generation)
            || conversation!=expected || text("to")?.trim()!=text("to")?
            || opt("from")?.is_some_and(str::is_empty)
            // File verification belongs to the next isolated slice.
            || opt("body_part")?.is_some()
            || body.get("attachments").is_some_and(|a| !a.is_null() && a != &json!([]))
            || body.get("meta").is_some_and(|m| !m.is_null() && !m.is_object())
        {
            return Err(invalid());
        }
        let thread_ref = opt("thread_ref")?;
        if named != thread_ref.is_some() {
            return Err(invalid());
        }
        let from = attr("from_owner")?;
        let to = attr("to_owner")?;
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
            body_sha256: &sha256(opt("body")?.unwrap_or_default().as_bytes()),
            files: &[],
        }
        .digest()
        .map_err(|_| invalid())?;
        if digest != attr("content_digest")? {
            return Err(invalid());
        }
        Ok(Some(Self {
            id,
            from,
            to,
            conversation,
            thread_ref,
            digest,
            generation,
            legs,
            selectors,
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
            "1"
        ]))
        .map_err(|_| invalid())?;
        let signature = URL_SAFE_NO_PAD.encode(h.route_key.sign(&input).to_bytes());
        let mut out = json!({"content_digest": self.digest,"conversation":self.conversation,
        "route_facts":{"generation":self.generation,"settled":self.legs==1,"facts":[{
            "hub_id":h.hub_id,"name":name,"id":self.id,"from_owner":self.from,
            "to_owner":self.to,"content_digest":self.digest,"accepted_at":at,
            "key_version":"1","signature":signature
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
