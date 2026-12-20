//! A cancelled copy has no message envelope. Its original sender can
//! still recover the signed acceptance while the cancellation is retained.
use super::{pictures::owner_token, Hub};
use serde_json::{json, Value};

/// Only the hub's own immutable fact can establish ownership. A report
/// from a different holder must never grant access to local metadata.
pub(super) fn owns(facts: &Value, hub: &Hub, slug: &str, fp: &str, sent: bool) -> bool {
    let role = if sent { "from_owner" } else { "to_owner" };
    let owner = owner_token(slug, fp);
    facts["facts"]
        .as_array()
        .and_then(|rows| rows.iter().find(|f| f["hub_id"] == hub.hub_id))
        .is_some_and(|f| f[role] == owner)
}

/// Update just this holder's outcome. In particular, local cancellation
/// provides no evidence that an incomplete plan has settled.
pub(super) fn cancelled(facts: &mut Value, hub: &Hub) {
    let mut outcomes = facts["outcomes"]
        .take()
        .as_array()
        .cloned()
        .unwrap_or_default();
    outcomes.retain(|o| o["hub_id"] != hub.hub_id);
    outcomes.push(json!({"hub_id":hub.hub_id, "state":"cancelled"}));
    facts["outcomes"] = Value::Array(outcomes);
}

/// A single snapshot sees the live copy or its tombstone even when
/// cancellation commits concurrently. Never fetch the body or mark it seen.
#[cfg(feature = "copy-test")]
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
            if owns(&facts, hub, &caller.slug, &caller.fingerprint, row.get(1)) {
                return ok(json!({"route_facts":facts}));
            }
        }
    }
    refuse(StatusCode::NOT_FOUND, "no such message")
}
