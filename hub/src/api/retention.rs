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
    #[cfg(feature = "receiver-read")]
    if !cfg!(feature = "copy-test") && !crate::route_history::public::verified(&hub.route_keys, _id, f) {
        return None;
    }
    Some(f)
}

/// A new owner of either address removes the old owner's threads and files
/// their mail as main mail (`threads::owner_changed`): `thread_n` goes, the
/// name stays. That is a changed filing, not damaged evidence.
#[cfg(feature = "receiver-read")]
pub(super) fn refiled(env: &Value, thread: Option<i64>, thread_id: Option<&str>) -> bool {
    thread.is_none()
        && thread_id.is_some_and(|name| {
            crate::threads::valid_name(name)
                && env["thread"] == name
                && env["conversation"] == format!("thread:{name}")
        })
        && env["thread_ref"]
            .as_str()
            .is_some_and(|r| r.parse::<i64>().is_ok_and(|n| n > 0 && n.to_string() == r))
}

/// Check the envelope against the verified local fact and stored filing.
/// A main message's opaque thread_id is never a named thread reference.
/// Clients still verify the complete content and each remote report.
#[cfg(feature = "receiver-read")]
pub(super) fn matches_envelope(
    env: &Value,
    fact: &Value,
    thread: Option<i64>,
    thread_id: Option<&str>,
    stored: &Value,
) -> bool {
    if !super::unread::hex64(&fact["content_digest"])
        || fact["content_digest"] != env["content_digest"]
    {
        return false;
    }
    // The signed extension may add only an observed checksum to each
    // existing local descriptor. Order and repeated handles matter.
    let Some(files) = stored.as_array() else {
        return false;
    };
    match env.get("attachments") {
        None if files.is_empty() => {}
        Some(Value::Array(items))
            if items.len() == files.len()
                && items.iter().zip(files).all(|(item, file)| {
                    item.as_object().is_some_and(|o| o.len() == 4)
                        && item["id"].is_string()
                        && item["id"] == file["id"]
                        && item["name"].is_string()
                        && item["name"] == file["name"]
                        && item["bytes"].is_u64()
                        && item["bytes"] == file["bytes"]
                        && super::unread::hex64(&item["sha256"])
                }) => {}
        _ => return false,
    }
    match thread {
        None => {
            (env["conversation"] == "main" && env["thread"].is_null() && env["thread_ref"].is_null())
                || refiled(env, thread, thread_id)
        }
        Some(n) => thread_id.is_some_and(|name| {
            crate::threads::valid_name(name)
                && env["thread"] == name
                && env["thread_ref"] == crate::threads::id_of(n)
                && env["conversation"] == format!("thread:{name}")
        }),
    }
}

// Keep exactly the original candidate order, lock order and cancellation
// boundary. Only stamp rows that survived projection under those same locks.
#[cfg(feature = "receiver-read")]
pub(super) async fn poll(
    hub: &Hub,
    c: &mut deadpool_postgres::Object,
    slugs: &[String],
    owners: &std::collections::HashMap<String, String>,
    cancel_aware: &[String],
    thread_col: &str,
) -> super::ApiResult<Vec<Value>> {
    use super::mail::{envelope, put_thread_for, Projection, ENVELOPE_COLS, POLL_BATCH};
    use crate::{clock, db};
    let tx = c.transaction().await?;
    let rows = db::query(
        &tx,
        &format!(
            "WITH due AS (
            SELECT n FROM messages WHERE state='queued' AND to_slug=ANY($1)
             ORDER BY received_at,n LIMIT {POLL_BATCH}),
          locked AS (
            SELECT {ENVELOPE_COLS}{thread_col} FROM messages
             WHERE n IN (SELECT n FROM due) AND state='queued' ORDER BY n FOR UPDATE)
         SELECT * FROM locked ORDER BY received_at,n"
        ),
        &[&slugs],
    )
    .await?;
    let mut stamp: Vec<i64> = Vec::new();
    let mut messages = Vec::new();
    for r in &rows {
        let to: &str = r.get("to_slug");
        let Some(fp) = owners.get(to) else { continue };
        let mut m = envelope(r);
        if put_thread_for(&mut m, r, hub, to, fp) == Projection::Visible {
            stamp.push(r.get("n"));
            messages.push(Value::Object(m));
        }
    }
    if !stamp.is_empty() {
        db::execute(
            &tx,
            "UPDATE messages SET polled_at=$2 WHERE n=ANY($1)
            AND polled_at IS NULL AND NOT (to_slug=ANY($3))",
            &[&stamp, &clock::now(), &cancel_aware],
        )
        .await?;
    }
    tx.commit().await?;
    Ok(messages)
}

#[cfg(feature = "receiver-read")]
pub(super) enum Claim<'a> {
    Sync(&'a str, i64, i64),
    Ack(&'a [String], &'a [String], bool),
}

/// A stale ACK can name withheld mail. A cursor can cover rows hidden from
/// a replacement owner. Never infer current eligibility from either. Check
/// the same projection under the existing ordered locks, without bodies.
/// Page the reads to bound proof memory and keep sync's SKIP LOCKED.
#[cfg(feature = "receiver-read")]
pub(super) async fn claim(
    hub: &Hub,
    c: &mut deadpool_postgres::Object,
    callers: &[crate::auth::Caller],
    claim: Claim<'_>,
) -> super::ApiResult<Vec<tokio_postgres::Row>> {
    use super::mail::{classify, Projection};
    use crate::{clock, db};
    const PAGE: usize = 128;
    const COLS: &str = "n,id,from_slug,to_slug,thread_n,thread_id,attachments,copy_envelope,
        (copy_plan IS NOT NULL OR copy_targets IS NOT NULL) AS copy_reserved";
    let (sql, cancel_aware) = match claim {
        Claim::Sync(_, upto, base) if upto <= base => return Ok(Vec::new()),
        Claim::Sync(..) => (format!("SELECT {COLS} FROM messages m WHERE n>$1 AND state='queued'
            AND to_slug=$2 AND $3<=COALESCE((SELECT seq FROM mailbox_heads WHERE slug=$2),0)
            AND EXISTS (SELECT FROM mailbox_log l WHERE l.slug=$2 AND l.message_n=m.n AND l.seq<=$3 AND l.seq>$4)
            ORDER BY n LIMIT {PAGE} FOR UPDATE SKIP LOCKED"),true),
        Claim::Ack(_,_,aware) => (format!("SELECT {COLS} FROM messages WHERE n>$1 AND state='queued'
            AND to_slug=ANY($2) AND id=ANY($3) ORDER BY n LIMIT {PAGE} FOR UPDATE"),aware),
    };
    let tx = c.transaction().await?;
    let now = clock::now();
    let mut after = i64::MIN;
    let mut out = Vec::new();
    loop {
        let rows = match claim {
            Claim::Sync(slug, upto, base) => {
                db::query(&tx, &sql, &[&after, &slug, &upto, &base]).await?
            }
            Claim::Ack(slugs, ids, _) => db::query(&tx, &sql, &[&after, &slugs, &ids]).await?,
        };
        let mut due: Vec<i64> = Vec::new();
        for row in &rows {
            after = row.get("n");
            let to: &str = row.get("to_slug");
            if let Some(who) = callers.iter().find(|who| who.slug == to) {
                if classify(row, hub, to, &who.fingerprint).0 == Projection::Visible {
                    due.push(after);
                }
            }
        }
        if !due.is_empty() {
            out.extend(
                db::query(
                    &tx,
                    "UPDATE messages SET state='fetched', fetched_at=$2, receipts_pushed=false,
                polled_at=CASE WHEN $3 THEN polled_at ELSE COALESCE(polled_at,$2) END
                WHERE n=ANY($1) AND state='queued' RETURNING from_slug",
                    &[&due, &now, &cancel_aware],
                )
                .await?,
            );
        }
        if rows.len() < PAGE {
            break;
        }
    }
    tx.commit().await?;
    Ok(out)
}

pub(super) enum Terminal {
    Cancelled,
    #[cfg(mh_copies)]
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
        #[cfg(mh_copies)]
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
