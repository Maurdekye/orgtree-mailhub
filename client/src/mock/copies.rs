//! Multi-hub copies on the mock (docs/multi-hub-v1.md), after `MockHub::enable_multihub`.
//! Inline text in the main conversation only. The signature is a well-formed placeholder:
//! nothing here can test signature checks.

use std::collections::BTreeMap;

use http::StatusCode;
use serde_json::{json, Value};

use super::{MockHub, MockState, StoredMessage};
use crate::routing::wire::{sha256, Content};
use crate::types::owner_token;

const FEATURES: [&str; 4] = [
    "device_routes_v1",
    "message_copies_v1",
    "route_facts_v1",
    "push_ids_v1",
];

type Refused = (StatusCode, Value);

fn refuse(status: StatusCode, code: &str) -> Refused {
    (status, json!({"code": code, "detail": "refused by the mock hub"}))
}

impl MockHub {
    /// Serve multi-hub delivery as the hub `hub_id` (a lowercase hyphenated UUID).
    pub fn enable_multihub(&self, hub_id: &str) {
        self.set_hub_id(hub_id);
        let mut s = self.state.lock().unwrap();
        for f in FEATURES {
            if !s.features.iter().any(|x| x == f) {
                s.features.push(f.into());
            }
        }
    }

    /// Whether every copy or message with this id was acknowledged by its recipient.
    pub fn acked(&self, id: &str) -> bool {
        let s = self.state.lock().unwrap();
        let mut found = s.messages.iter().filter(|m| m.id == id).peekable();
        found.peek().is_some() && found.all(|m| m.acked)
    }

    /// Every receipt received, in order (`{"id", "state"}`).
    pub fn receipts(&self) -> Vec<Value> {
        self.state.lock().unwrap().receipts.clone()
    }
}

pub(super) fn on(s: &MockState) -> bool {
    s.features.iter().any(|f| f == "message_copies_v1")
}

pub(super) fn health(s: &MockState, out: &mut Value) {
    if on(s) {
        let key = json!({"version": "1", "public_key": "A".repeat(43)});
        out["hub_id"] = json!(s.feeds.hub_id);
        out["route_keys"] = json!([key]);
        out["route_key"] = key;
    }
}

/// The accepted copy's envelope members, or the refusal. `None`: an ordinary send.
pub(super) fn accept(
    s: &MockState,
    body: &Value,
    from: &str,
    to: &str,
    received_at: &str,
) -> Result<Option<Value>, Refused> {
    let Some(copy) = body.get("copy") else { return Ok(None) };
    let invalid = || refuse(StatusCode::UNPROCESSABLE_ENTITY, "invalid_copy");
    if !on(s) {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            json!({"detail": "direct copy sends disabled"}),
        ));
    }
    let text = |v: &Value, k: &str| v[k].as_str().map(str::to_string);
    let (Some(id), Some(sent_at), Some(from_owner), Some(to_owner)) = (
        text(body, "id"),
        text(body, "sent_at"),
        text(copy, "from_owner"),
        text(copy, "to_owner"),
    ) else {
        return Err(invalid());
    };
    let digest = Content {
        from_owner: &from_owner,
        to_owner: &to_owner,
        conversation: "main",
        id: &id,
        kind: body["kind"].as_str(),
        sent_at: &sent_at,
        thread_id: body["thread_id"].as_str(),
        reply_to: body["reply_to"].as_str(),
        meta: &body["meta"],
        body_sha256: &sha256(body["body"].as_str().unwrap_or("").as_bytes()),
        files: &[],
    }
    .digest()
    .map_err(|_| invalid())?;
    let legs = copy["intended_legs"].as_u64().unwrap_or(0);
    if copy["v"] != 1
        || copy["conversation"] != "main"
        || copy["content_digest"] != digest.as_str()
        || legs == 0
        || (legs > 1 && !copy["push_selectors"].is_object())
    {
        return Err(invalid());
    }
    for (slug, owner) in [(from, &from_owner), (to, &to_owner)] {
        let now = s.identities.get(slug).map(|r| owner_token(slug, &r.secret_fp));
        if now.as_ref() != Some(owner) {
            return Err(refuse(StatusCode::CONFLICT, "owner_changed"));
        }
    }
    Ok(Some(json!({
        "conversation": "main",
        "content_digest": digest,
        "route_facts": {
            "generation": copy["generation"],
            "settled": legs == 1,
            "facts": [{
                "hub_id": s.feeds.hub_id, "name": "Mail hub", "id": id,
                "from_owner": from_owner, "to_owner": to_owner, "content_digest": digest,
                "accepted_at": received_at, "key_version": "1", "signature": "A".repeat(86),
            }],
        },
    })))
}

/// A send of an id this hub already has.
pub(super) fn replay(prev: &StoredMessage, copy: Option<&Value>) -> Result<(), Refused> {
    let digest = |v: Option<&Value>| v.map(|v| v["content_digest"].clone());
    if digest(prev.copy.as_ref()) == digest(copy) {
        Ok(())
    } else {
        Err(refuse(StatusCode::CONFLICT, "copy_conflict"))
    }
}

pub(super) fn extend(v: &mut Value, copy: Option<&Value>) {
    if let (Some(out), Some(Value::Object(copy))) = (v.as_object_mut(), copy) {
        out.extend(copy.clone());
    }
}

/// `GET` (no body) and `POST /api/messages/{id}/routes`.
pub(super) fn routes(s: &mut MockState, slugs: &[String], id: &str, input: Option<&Value>) -> Refused {
    let missing = (StatusCode::NOT_FOUND, json!({"detail": "no such message"}));
    let Some(m) = s.messages.iter_mut().find(|m| {
        m.id == id && (slugs.contains(&m.from) || input.is_none() && slugs.contains(&m.to))
    }) else {
        return missing;
    };
    let Some(copy) = m.copy.as_mut() else { return missing };
    let old = copy["route_facts"].clone();
    let Some(input) = input else {
        return (StatusCode::OK, json!({"route_facts": old}));
    };
    let generation = |v: &Value| v["generation"].as_str().and_then(|g| g.parse::<u64>().ok());
    let (Some(new), Some(current)) = (generation(input), generation(&old)) else {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, "invalid_facts");
    };
    if new < current {
        return refuse(StatusCode::CONFLICT, "stale_generation");
    }
    let facts = |v: &Value| -> BTreeMap<String, Value> {
        v["facts"].as_array().into_iter().flatten()
            .map(|f| (f["hub_id"].as_str().unwrap_or("").to_string(), f.clone()))
            .collect()
    };
    let mut merged = facts(&old);
    let sealed = old["settled"] == true;
    for (hub, f) in facts(input) {
        match merged.get(&hub) {
            Some(prev) if *prev != f => return refuse(StatusCode::CONFLICT, "copy_conflict"),
            None if sealed => return refuse(StatusCode::CONFLICT, "copy_conflict"),
            _ => merged.insert(hub, f),
        };
    }
    let next = json!({
        "generation": input["generation"],
        "settled": sealed || input["settled"] == true,
        "facts": merged.into_values().collect::<Vec<_>>(),
    });
    copy["route_facts"] = next.clone();
    (StatusCode::OK, json!({"route_facts": next}))
}
