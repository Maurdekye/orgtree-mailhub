//! A cancelled copy has no message envelope. Its original sender can
//! still recover the signed acceptance while the cancellation is retained.
use super::{pictures::owner_token, Hub};
use serde_json::{json, Value};

/// Only the hub's own immutable fact can establish ownership. A report
/// from a different holder must never grant access to local metadata.
pub(super) fn owns(facts: &Value, hub: &Hub, id: &str, slug: &str, fp: &str, sent: bool) -> bool {
    let role = if sent { "from_owner" } else { "to_owner" };
    let owner = owner_token(slug, fp);
    local(facts, hub, id).is_some_and(|f| f[role] == owner)
}

pub(super) fn local<'a>(facts: &'a Value, hub: &Hub, _id: &str) -> Option<&'a Value> {
    let mut rows = facts["facts"]
        .as_array()?
        .iter()
        .filter(|f| f["hub_id"] == hub.hub_id);
    let f = rows.next()?;
    #[cfg(feature = "receiver-read")]
    if rows.next().is_some() {
        return None;
    }
    #[cfg(all(feature = "receiver-read", not(feature = "copy-test")))]
    if !crate::route_history::public::verified(&hub.route_keys, _id, f) {
        return None;
    }
    Some(f)
}

pub(super) enum Terminal {
    Cancelled,
    #[cfg(feature = "copy-test")]
    Refused,
}

/// Caller holds the live message lock. Only publication of a new
/// generation can reopen a refusal as pending. An outcome transition
/// never advances the generation or settles the plan.
pub(super) fn record_terminal(
    facts: &mut Value,
    hub: &Hub,
    terminal: Terminal,
) -> super::ApiResult<bool> {
    let state = match terminal {
        Terminal::Cancelled => "cancelled",
        #[cfg(feature = "copy-test")]
        Terminal::Refused => "refused",
    };
    if facts.get("outcomes").is_none() {
        facts["outcomes"] = json!([]);
    }
    let conflict = || {
        super::ApiError::Body(
            http::StatusCode::CONFLICT,
            json!({"code":"copy_conflict","detail":"conflicting direct copy"}),
        )
    };
    let outcomes = facts["outcomes"].as_array_mut().ok_or_else(conflict)?;
    if let Some(local) = outcomes.iter_mut().find(|o| o["hub_id"] == hub.hub_id) {
        if local["state"] == state {
            return Ok(false);
        }
        if local["state"] != "pending" {
            return Err(conflict());
        }
        local["state"] = json!(state);
    } else {
        outcomes.push(json!({"hub_id":hub.hub_id,"state":state}));
    }
    Ok(true)
}

/// A single snapshot sees the live copy or its tombstone even when
/// cancellation commits concurrently. Never fetch the body or mark it seen.
#[cfg(feature = "receiver-read")]
pub(super) async fn get(hub: &Hub, req: &mut super::Req, id: &str) -> super::ApiResult {
    use super::{mail::caller_with_owner, ok, refuse};
    use http::StatusCode;
    let caller = caller_with_owner(hub, req).await?;
    let c = hub.db.get().await?;
    let row = crate::db::query_opt(
        &c,
        "SELECT m.copy_envelope -> 'route_facts', m.from_slug = $2
           FROM messages m JOIN identities i ON i.slug = $2 AND i.fingerprint = $3
          WHERE m.id = $1 AND m.copy_envelope IS NOT NULL
            AND ((m.from_slug = $2 AND m.sender_deleted_at IS NULL)
              OR (m.to_slug = $2 AND m.recipient_deleted_at IS NULL))
         UNION ALL
         SELECT cm.route_facts, true
           FROM cancelled_messages cm JOIN identities i ON i.slug = $2 AND i.fingerprint = $3
          WHERE cm.id = $1 AND cm.from_slug = $2 AND cm.route_facts IS NOT NULL",
        &[&id, &caller.slug, &caller.fingerprint],
    )
    .await?;
    if let Some(row) = row {
        if let Some(facts) = row.get::<_, Option<Value>>(0) {
            if owns(
                &facts,
                hub,
                id,
                &caller.slug,
                &caller.fingerprint,
                row.get(1),
            ) {
                return ok(json!({"route_facts":facts}));
            }
        }
    }
    refuse(StatusCode::NOT_FOUND, "no such message")
}
