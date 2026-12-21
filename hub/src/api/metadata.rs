//! Sender reports are metadata, never authority for another holder. The
//! authenticated outbox is responsible for resolving attempts before sealing.
use super::{
    copies::conflict, mail::caller_with_owner, ok, read_limited, refuse, retention, ApiError,
    ApiResult, Hub, Req,
};
use crate::{clock, db};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use http::StatusCode;
use orgtree_mailhub_routing::wire::parse_unique;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

// A full manifest is repeated in ordinary envelopes, up to POLL_BATCH
// times. Keep the private fixture within one inline-body allowance and
// leave room for the hub's own cancellation even at the boundary.
const MANIFEST_MAX: usize = super::mail::INLINE_BODY_MAX;

fn invalid() -> ApiError {
    ApiError::Body(
        StatusCode::UNPROCESSABLE_ENTITY,
        json!({"code":"invalid_facts","detail":"invalid route facts"}),
    )
}
fn mismatch() -> ApiError {
    conflict("copy_conflict")
}
fn positive(v: &Value) -> ApiResult<u64> {
    let s = v.as_str().ok_or_else(invalid)?;
    s.parse::<u64>()
        .ok()
        .filter(|n| *n != 0 && n.to_string() == s)
        .ok_or_else(invalid)
}

fn holder(f: &Value) -> ApiResult<&str> {
    let id = f["hub_id"].as_str().ok_or_else(invalid)?;
    if !uuid::Uuid::parse_str(id).is_ok_and(|u| u.to_string() == id) {
        return Err(invalid());
    }
    Ok(id)
}

fn check(f: &Value, local: &Value) -> ApiResult<()> {
    if f.as_object().map(|m| m.len()) != Some(9) {
        return Err(invalid());
    }
    positive(&f["key_version"])?;
    let name = f["name"].as_str().ok_or_else(invalid)?;
    let at = f["accepted_at"].as_str().ok_or_else(invalid)?;
    let sig = f["signature"].as_str().ok_or_else(invalid)?;
    if name.trim().is_empty()
        || name.len() > 128
        || name.chars().any(char::is_control)
        || name.contains(['/', '\\', ':', '@', '.'])
        || at.len() != 24
        || !clock::parse(at).is_some_and(|t| clock::iso(t) == at)
        || sig.len() != 86
        || !B64
            .decode(sig)
            .is_ok_and(|b| b.len() == 64 && B64.encode(b) == sig)
    {
        return Err(invalid());
    }
    for field in ["id", "from_owner", "to_owner", "content_digest"] {
        if !f[field].is_string() {
            return Err(invalid());
        }
        if f[field] != local[field] {
            return Err(mismatch());
        }
    }
    Ok(())
}

fn merge(old: &Value, input: &Value, hub_id: &str, tombstone: bool) -> ApiResult<Value> {
    let object = input.as_object().ok_or_else(invalid)?;
    if object
        .keys()
        .any(|k| !matches!(k.as_str(), "generation" | "settled" | "facts" | "outcomes"))
    {
        return Err(invalid());
    }
    let generation = positive(&input["generation"])?;
    let current = positive(&old["generation"])?;
    if generation < current {
        return Err(conflict("stale_generation"));
    }
    let seal = input["settled"].as_bool().ok_or_else(invalid)?;
    let sealed = old["settled"].as_bool().ok_or_else(mismatch)?;
    if sealed && !seal {
        return Err(mismatch());
    }
    let facts = old["facts"].as_array().ok_or_else(mismatch)?;
    let local = facts
        .iter()
        .find(|f| f["hub_id"] == hub_id)
        .ok_or_else(mismatch)?;
    let mut next = facts.clone();
    let mut index = HashMap::new();
    for f in facts {
        index.insert(holder(f)?, f);
    }
    let mut seen = HashSet::new();
    for f in input["facts"].as_array().ok_or_else(invalid)? {
        let id = holder(f)?;
        if !seen.insert(id) {
            return Err(invalid());
        }
        check(f, local)?;
        match index.get(id) {
            Some(prev) if *prev == f => (),
            Some(_) => return Err(mismatch()),
            None if sealed => return Err(mismatch()),
            None => next.push(f.clone()),
        }
    }
    // The immutable local receipt anchors every publication. A seal must
    // explicitly cover every previously reported holder, in any order.
    if !seen.contains(hub_id) || seal && seen.len() != next.len() {
        return Err(mismatch());
    }
    let mut outcomes = old
        .get("outcomes")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if let Some(updates) = input.get("outcomes") {
        let mut changed = HashSet::new();
        let positions: HashMap<String, usize> = outcomes
            .iter()
            .enumerate()
            .map(|(i, f)| Ok((holder(f)?.to_owned(), i)))
            .collect::<ApiResult<_>>()?;
        for report in updates.as_array().ok_or_else(invalid)? {
            let id = holder(report)?;
            let state = report["state"].as_str().ok_or_else(invalid)?;
            if report.as_object().map(|m| m.len()) != Some(2)
                || !changed.insert(id)
                || !(seen.contains(id) || index.contains_key(id))
                || !matches!(state, "pending" | "cancelled" | "refused")
            {
                return Err(invalid());
            }
            // For this holder a terminal report can only echo the
            // result of /cancel. Never let publication act as an oracle
            // for whether another device has privately seen the message.
            if id == hub_id && state != "pending" {
                let expected = if tombstone { "cancelled" } else { "refused" };
                if state != expected
                    || !positions
                        .get(id)
                        .is_some_and(|&i| outcomes[i]["state"] == state)
                {
                    return Err(mismatch());
                }
            }
            if let Some(&i) = positions.get(id) {
                match (outcomes[i]["state"].as_str(), state) {
                    (Some(s), t) if s == t => continue,
                    (Some("cancelled"), "pending") => continue,
                    (Some("cancelled"), _) => return Err(mismatch()),
                    (Some("refused"), "pending") if generation == current => continue,
                    (Some("refused"), _) if generation == current => return Err(mismatch()),
                    _ => outcomes[i] = report.clone(),
                }
            } else {
                outcomes.push(report.clone())
            }
        }
    }
    let mut out = json!({"settled":seal,"generation":generation.to_string(),"facts":next});
    // Size the largest local replacement in the merged document. A prior
    // refusal already occupies the slot, including its UUID and delimiters.
    // This projection is only for sizing and never changes a terminal state.
    let mut projected = outcomes.clone();
    if !tombstone {
        if let Some(local) = projected.iter_mut().find(|o| o["hub_id"] == hub_id) {
            local["state"] = json!("cancelled");
        } else {
            projected.push(json!({"hub_id":hub_id,"state":"cancelled"}));
        }
    }
    out["outcomes"] = Value::Array(projected);
    if serde_json::to_vec(&out).map_err(|_| invalid())?.len() > MANIFEST_MAX {
        return Err(invalid());
    }
    if outcomes.is_empty() {
        out.as_object_mut().unwrap().remove("outcomes");
    } else {
        out["outcomes"] = Value::Array(outcomes);
    }
    Ok(out)
}

/// Both publication and an actual refusal write through the same locked
/// row. Keep the receipt and its journal pointers in one transaction.
pub(super) async fn write_live(
    tx: &impl deadpool_postgres::GenericClient,
    hub: &Hub,
    id: &str,
    next: &Value,
) -> ApiResult<()> {
    db::execute(
        tx,
        "UPDATE messages SET copy_envelope=jsonb_set(copy_envelope,'{route_facts}',$2) WHERE id=$1",
        &[&id, next],
    )
    .await?;
    super::route_news::append(tx, hub, id, next).await
}

pub(super) async fn publish(hub: &Hub, req: &mut Req, id: &str) -> ApiResult {
    let caller = caller_with_owner(hub, req).await?;
    let bytes = read_limited(std::mem::take(&mut req.body), MANIFEST_MAX).await?;
    let input = parse_unique(&bytes).map_err(|_| invalid())?;
    let mut c = hub.db.get().await?;
    let tx = c.transaction().await?;
    let me = &caller.slug;
    if db::query_opt(
        &tx,
        "SELECT 1 FROM identities WHERE slug=$1 AND fingerprint=$2 FOR SHARE",
        &[me, &caller.fingerprint],
    )
    .await?
    .is_none()
    {
        return refuse(StatusCode::NOT_FOUND, "no such message");
    }
    // Lock the same live row as cancel. After waiting for a delete, a new
    // READ COMMITTED statement sees the cancellation tombstone.
    let live = db::query_opt(
        &tx,
        "SELECT copy_envelope->'route_facts', to_slug FROM messages
         WHERE id=$1 AND from_slug=$2 AND sender_deleted_at IS NULL
           AND copy_envelope IS NOT NULL FOR UPDATE",
        &[&id, me],
    )
    .await?;
    let tombstone = live.is_none();
    let row = match live {
        Some(r) => r,
        None => match db::query_opt(
            &tx,
            "SELECT route_facts,to_slug FROM cancelled_messages
          WHERE id=$1 AND from_slug=$2 AND route_facts IS NOT NULL FOR UPDATE",
            &[&id, me],
        )
        .await?
        {
            Some(r) => r,
            None => return refuse(StatusCode::NOT_FOUND, "no such message"),
        },
    };
    let old: Value = row.get::<_, Option<Value>>(0).ok_or_else(mismatch)?;
    if !retention::owns(&old, hub, id, me, &caller.fingerprint, true) {
        return refuse(StatusCode::NOT_FOUND, "no such message");
    }
    let next = merge(&old, &input, &hub.hub_id, tombstone)?;
    if next != old {
        if tombstone {
            db::execute(
                &tx,
                "UPDATE cancelled_messages SET route_facts=$2 WHERE id=$1",
                &[&id, &next],
            )
            .await?;
            super::route_news::append(&tx, hub, id, &next).await?;
        } else {
            write_live(&tx, hub, id, &next).await?;
        }
    }
    tx.commit().await?;
    if next != old {
        hub.presence.wake([me.as_str(), row.get(1)]);
    }
    ok(json!({"route_facts":next}))
}
