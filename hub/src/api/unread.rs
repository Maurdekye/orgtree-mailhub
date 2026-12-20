//! Read-only unread membership for the private multi-hub fixture. Each
//! page is one MVCC snapshot. No sync, presence or delivery side effects.
use super::{mail::valid_slug, ok, pictures::owner_token, refuse, ApiError, ApiResult, Hub, Req};
use crate::{auth, clock, db, threads};
use aes_gcm::{
    aead::{Aead, Payload},
    Aes256Gcm, KeyInit, Nonce,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use http::StatusCode;
use orgtree_mailhub_routing::wire::{parse_unique, valid_route_id};
use serde_json::{json, Value};
use std::sync::OnceLock;

const RESPONSE: usize = 64 * 1024;
const TTL: i64 = 120_000;
fn bad() -> ApiError {
    ApiError::Http(
        StatusCode::UNPROCESSABLE_ENTITY,
        "invalid unread membership request".into(),
    )
}
fn reset() -> ApiError {
    ApiError::Body(StatusCode::CONFLICT, json!({"reset":true}))
}
fn hex64(v: &Value) -> bool {
    v.as_str().is_some_and(|s| {
        s.len() == 64
            && s.bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    })
}

// Row numbers reveal traffic across unrelated accounts. Keep them opaque,
// use a separate process key and make a process restart a safe reset.
fn cipher() -> ApiResult<&'static Aes256Gcm> {
    static KEY: OnceLock<Option<Aes256Gcm>> = OnceLock::new();
    KEY.get_or_init(|| {
        let mut bytes = [0; 32];
        getrandom::getrandom(&mut bytes).ok()?;
        Aes256Gcm::new_from_slice(&bytes).ok()
    })
    .as_ref()
    .ok_or_else(reset)
}
fn seal(scope: &[u8], n: i64, expiry: i64) -> ApiResult<String> {
    let mut nonce = [0; 12];
    getrandom::getrandom(&mut nonce).map_err(|_| reset())?;
    let plain = [n.to_be_bytes(), expiry.to_be_bytes()].concat();
    let data = cipher()?
        .encrypt(
            &Nonce::from(nonce),
            Payload {
                msg: &plain,
                aad: scope,
            },
        )
        .map_err(|_| reset())?;
    Ok(B64.encode([nonce.as_slice(), data.as_slice()].concat()))
}
fn resume(scope: &[u8], after: &Value, now: i64) -> ApiResult<(i64, i64)> {
    if after.is_null() {
        return Ok((0, now + TTL));
    }
    let raw = after.as_str().filter(|s| s.len() <= 2048).ok_or_else(bad)?;
    let bytes = B64.decode(raw).map_err(|_| bad())?;
    if bytes.len() != 44 {
        return Err(bad());
    }
    let nonce: [u8; 12] = bytes[..12].try_into().map_err(|_| bad())?;
    let plain = cipher()?
        .decrypt(
            &Nonce::from(nonce),
            Payload {
                msg: &bytes[12..],
                aad: scope,
            },
        )
        .map_err(|_| reset())?;
    let n = i64::from_be_bytes(plain[..8].try_into().map_err(|_| bad())?);
    let expiry = i64::from_be_bytes(plain[8..].try_into().map_err(|_| bad())?);
    if expiry <= now || expiry > now + TTL || n <= 0 {
        return Err(reset());
    }
    Ok((n, expiry))
}

fn validate(q: &Value) -> ApiResult<(usize, i64)> {
    let fields = [
        "hub_id",
        "slug",
        "to_owner",
        "with",
        "from_owner",
        "thread",
        "thread_ref",
        "sync_cursor",
        "limit",
        "after",
    ];
    if q.as_object().map(|o| o.len()) != Some(fields.len())
        || fields.iter().any(|k| q.get(*k).is_none())
        || !q["slug"].as_str().is_some_and(valid_slug)
        || !q["with"].as_str().is_some_and(valid_slug)
        || !hex64(&q["to_owner"])
        || !hex64(&q["from_owner"])
        || !q["hub_id"]
            .as_str()
            .is_some_and(|s| uuid::Uuid::parse_str(s).is_ok())
        || !q["sync_cursor"].is_string()
    {
        return Err(bad());
    }
    if !q["thread"].is_null() || !q["thread_ref"].is_null() {
        if !q["thread"].as_str().is_some_and(threads::valid_name)
            || !q["thread_ref"]
                .as_str()
                .is_some_and(|s| s.parse::<i64>().is_ok_and(|n| n > 0 && n.to_string() == s))
        {
            return Err(bad());
        }
    }
    let limit = q["limit"]
        .as_u64()
        .filter(|n| (1..=200).contains(n))
        .ok_or_else(bad)?;
    Ok((
        limit as usize,
        super::sync::membership_head(&q["sync_cursor"])?,
    ))
}

// The local fact was verified and signed at acceptance. Never use an
// imported holder's claim, or turn inconsistent evidence into a legacy ID.
fn routed(hub: &Hub, q: &Value, id: &str, envelope: &Value) -> ApiResult<Value> {
    let expected = q["thread"]
        .as_str()
        .map(|name| format!("thread:{name}"))
        .unwrap_or_else(|| "main".to_owned());
    let facts = envelope["route_facts"]["facts"]
        .as_array()
        .ok_or_else(reset)?;
    let mut local = facts.iter().filter(|f| f["hub_id"] == hub.hub_id);
    let f = local.next().ok_or_else(reset)?;
    if local.next().is_some()
        || !valid_route_id(id)
        || f["id"] != id
        || f["from_owner"] != q["from_owner"]
        || f["to_owner"] != q["to_owner"]
        || envelope["conversation"] != expected
        || envelope["thread_ref"] != q["thread_ref"]
        || envelope["thread"] != q["thread"]
        || !hex64(&f["content_digest"])
        || f["content_digest"] != envelope["content_digest"]
    {
        return Err(reset());
    }
    Ok(json!({"id":id,"content_digest":f["content_digest"]}))
}

pub(super) async fn page(hub: &Hub, req: &mut Req) -> ApiResult {
    let bytes = super::read_limited(std::mem::take(&mut req.body), 8192).await?;
    let q = parse_unique(&bytes).map_err(|_| bad())?;
    let (limit, head) = validate(&q)?;
    let mut c = hub.db.get().await?;
    let tx = c
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;
    let callers = auth::authenticate_callers(&tx, &auth::pairs(req.auth_header())).await?;
    let Some(me) = callers.first() else {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    };
    if callers.iter().any(|a| a.slug != me.slug) {
        return Err(bad());
    }
    let peer = q["with"].as_str().ok_or_else(bad)?;
    if q["hub_id"] != hub.hub_id
        || q["slug"] != me.slug
        || q["to_owner"] != owner_token(&me.slug, &me.fingerprint)
    {
        return Err(reset());
    }
    let state = db::query_opt(
        &tx,
        "SELECT fingerprint,
        COALESCE((SELECT seq FROM mailbox_heads WHERE slug=$1),0),
        COALESCE((SELECT epoch FROM unread_epochs WHERE slug=$1),0)
        FROM identities WHERE slug=$2",
        &[&me.slug, &peer],
    )
    .await?
    .ok_or_else(reset)?;
    let peer_fp: &str = state.get(0);
    let epoch: i64 = state.get(2);
    if head != state.get::<_, i64>(1) || q["from_owner"] != owner_token(peer, peer_fp) {
        return Err(reset());
    }
    let thread = if let Some(name) = q["thread"].as_str() {
        let t = threads::find(&tx, &me.slug, peer, name, false)
            .await?
            .ok_or_else(reset)?;
        if q["thread_ref"] != t.id() || t.peer_fp(&me.slug) != peer_fp {
            return Err(reset());
        }
        Some(t.n)
    } else {
        None
    };
    let mut out = json!({"hub_id":hub.hub_id,"slug":me.slug,"to_owner":q["to_owner"],"with":peer,"from_owner":q["from_owner"],
        "thread":q["thread"],"thread_ref":q["thread_ref"],"sync_cursor":q["sync_cursor"],"mail_seq":head.to_string(),
        "retention_epoch":epoch.to_string(),"routed":[],"legacy_ids":[],"after":null});
    let aad = serde_json::to_vec(&json!(["unread-v1", &out, limit])).map_err(|_| bad())?;
    let (after, expires) = resume(&aad, &q["after"], clock::now().timestamp_millis())?;
    let condition = if thread.is_some() {
        "thread_n=$5"
    } else {
        "thread_n IS NULL"
    };
    let count = limit as i64 + 1;
    let mut params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> =
        vec![&me.slug, &peer, &after, &count];
    if thread.is_some() {
        params.push(&thread);
    }
    let rows=db::query(&tx,&format!("SELECT n,CASE WHEN octet_length(id)<=65536 THEN id END,copy_envelope
        FROM messages WHERE to_slug=$1 AND from_slug=$2 AND {condition} AND n>$3
        AND read_at IS NULL AND seen_at IS NULL AND recipient_deleted_at IS NULL ORDER BY n LIMIT $4"),&params).await?;
    tx.commit().await?;
    // Reserve the maximum encoded continuation even on byte-truncated pages.
    let mut used = serde_json::to_vec(&out).map_err(|_| reset())?.len() + 64;
    let mut last = None;
    for (i, r) in rows.iter().take(limit).enumerate() {
        let id = r.get::<_, Option<&str>>(1).ok_or_else(reset)?;
        let (field, item) = match r.get::<_, Option<Value>>(2) {
            Some(env) => ("routed", routed(hub, &q, id, &env)?),
            None => ("legacy_ids", json!(id)),
        };
        used += serde_json::to_vec(&item).map_err(|_| reset())?.len() + 1;
        if used > RESPONSE {
            if i == 0 {
                return Err(reset());
            }
            break;
        }
        out[field].as_array_mut().unwrap().push(item);
        last = Some((i + 1, r.get::<_, i64>(0)));
    }
    if let Some((n, key)) = last.filter(|(n, _)| *n < rows.len()) {
        debug_assert!(n > 0);
        out["after"] = json!(seal(&aad, key, expires)?);
    }
    ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn membership_expiry_is_fixed_across_pages() {
        let first = seal(b"owner-a", 17, 120001).unwrap();
        let (_, end) = resume(b"owner-a", &json!(first), 110000).unwrap();
        let second = json!(seal(b"owner-a", 18, end).unwrap());
        assert_eq!(resume(b"owner-a", &second, 120000).unwrap(), (18, 120001));
        assert!(resume(b"owner-a", &second, 120001).is_err());
        assert!(resume(b"owner-b", &second, 120000).is_err());
    }
}
