//! `POST /api/reactions` (feature `reactions`, v2.9.0, schema 22): add or
//! remove a single Unicode emoji reaction on a message the caller participates
//! in. Pure reaction state only — never creates synthetic messages, never
//! touches unread counts or closed thread state, and respects blocking,
//! lockdown, invisible status, and per-side copy deletion.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use http::StatusCode;
use serde_json::{json, Value};

use super::mail::{authed_callers, mark_seen, one_address};
use super::{ok, refuse, sync, ApiError, ApiResult, Hub, Req};
use crate::reactions::{canonical_emoji, MAX_PER_ACTOR, MAX_PER_MESSAGE};
use crate::{auth, clock, db};

const MAX_REACTION_BODY: usize = 4096;

/// `POST /api/reactions {message_id, emoji, op: "add" | "remove", slug?}`.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
pub async fn react(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let body = req.json_object_strict_max(MAX_REACTION_BODY).await?;
    let callers = authed_callers(hub, req).await?;
    if callers.is_empty() {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }
    let slugs: Vec<String> = callers.iter().map(|c| c.slug.clone()).collect();
    let slug = one_address(&slugs, body.get("slug"))?;
    let Some(caller_fp) = callers.iter().find(|c| c.slug == slug).map(|c| c.fingerprint.clone()) else {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    };

    let message_id = match body.get("message_id") {
        Some(Value::String(s)) if !s.is_empty() && !s.contains('\0') && s.len() <= 512 => s.clone(),
        _ => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "message_id is required"),
    };
    let op = match body.get("op") {
        Some(Value::String(s)) if s == "add" || s == "remove" => s.as_str(),
        _ => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "op must be \"add\" or \"remove\""),
    };
    let emoji = match body.get("emoji") {
        Some(Value::String(raw)) => match canonical_emoji(raw) {
            Ok(canon) => canon,
            Err(why) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, why),
        },
        _ => return refuse(StatusCode::UNPROCESSABLE_ENTITY, "emoji must be a single valid Unicode emoji"),
    };

    if let Err(retry_after) = hub.reactions_rate.check_and_record(&slug, Instant::now()) {
        return Err(ApiError::Retry(
            json!({
                "detail": "too many reactions; slow down",
                "retry_after": retry_after,
            }),
            retry_after,
        ));
    }

    let mut c = hub.db.get().await?;
    // Non-locking read to discover the message's participants before acquiring
    // row locks in global lock order (`identities` sorted -> `messages` ->
    // `device_push` -> `mailbox_heads` sorted). Re-verified under locks below.
    let Some(peek) = db::query_opt(&c, "SELECT from_slug, to_slug FROM messages WHERE id = $1", &[&message_id]).await? else {
        return refuse(StatusCode::NOT_FOUND, "no such message");
    };
    let (peek_from, peek_to): (String, String) = (peek.get(0), peek.get(1));
    if peek_from != slug && peek_to != slug {
        return refuse(StatusCode::NOT_FOUND, "no such message");
    }

    let mut lock_slugs = vec![peek_from, peek_to];
    lock_slugs.sort();
    lock_slugs.dedup();

    let tx = c.transaction().await?;
    // 1. Lock participating identities in sorted slug order.
    let id_rows = db::query(
        &tx,
        "SELECT slug, fingerprint FROM identities WHERE slug = ANY($1) ORDER BY slug FOR UPDATE",
        &[&lock_slugs],
    )
    .await?;
    let mut fps: HashMap<String, String> = HashMap::with_capacity(id_rows.len());
    for r in id_rows {
        fps.insert(r.get(0), r.get(1));
    }
    if !fps.get(&slug).is_some_and(|fp| auth::ct_eq(fp.as_bytes(), caller_fp.as_bytes())) {
        return refuse(StatusCode::UNAUTHORIZED, "no valid org credentials");
    }

    // 2. Lock the target message row and re-verify participation + live copy.
    let Some(msg) = db::query_opt(
        &tx,
        "SELECT n, from_slug, to_slug, sender_deleted_at, recipient_deleted_at
           FROM messages WHERE id = $1 FOR UPDATE",
        &[&message_id],
    )
    .await?
    else {
        return refuse(StatusCode::NOT_FOUND, "no such message");
    };
    let message_n: i64 = msg.get(0);
    let from_slug: String = msg.get(1);
    let to_slug: String = msg.get(2);
    let sender_deleted: bool = msg.get::<_, Option<chrono::DateTime<chrono::Utc>>>(3).is_some();
    let recipient_deleted: bool = msg.get::<_, Option<chrono::DateTime<chrono::Utc>>>(4).is_some();

    let caller_alive = (from_slug == slug && !sender_deleted) || (to_slug == slug && !recipient_deleted);
    if !caller_alive {
        return refuse(StatusCode::NOT_FOUND, "no such message");
    }

    let peer = if from_slug == slug { &to_slug } else { &from_slug };
    if peer != &slug {
        if let Some(b) = crate::blocks::refusal(&tx, &slug, peer).await? {
            return Err(ApiError::Body(StatusCode::FORBIDDEN, b));
        }
        if let Some(b) = crate::lockdown::refusal(&tx, &slug, peer).await? {
            return Err(ApiError::Body(StatusCode::FORBIDDEN, b));
        }
    }

    // 3. Apply idempotent add/remove with per-actor and per-message caps.
    let changed = if op == "add" {
        let already = db::query_opt(
            &tx,
            "SELECT 1 FROM message_reactions WHERE message_n = $1 AND actor_slug = $2 AND emoji = $3",
            &[&message_n, &slug, &emoji],
        )
        .await?
        .is_some();
        if already {
            false
        } else {
            let counts = db::query_one(
                &tx,
                "SELECT count(*) FILTER (WHERE actor_slug = $2),
                        count(DISTINCT emoji),
                        COALESCE(bool_or(emoji = $3), false)
                   FROM message_reactions WHERE message_n = $1",
                &[&message_n, &slug, &emoji],
            )
            .await?;
            let actor_count: i64 = counts.get(0);
            let distinct_count: i64 = counts.get(1);
            let emoji_exists: bool = counts.get(2);
            if actor_count >= MAX_PER_ACTOR || (!emoji_exists && distinct_count >= MAX_PER_MESSAGE) {
                return Err(ApiError::Body(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    json!({
                        "detail": "reaction limit reached",
                        "max_reactions": MAX_PER_MESSAGE,
                    }),
                ));
            }
            let n = db::execute(
                &tx,
                "INSERT INTO message_reactions (message_n, actor_slug, emoji, at)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT (message_n, actor_slug, emoji) DO NOTHING",
                &[&message_n, &slug, &emoji, &clock::now()],
            )
            .await?;
            n == 1
        }
    } else {
        let n = db::execute(
            &tx,
            "DELETE FROM message_reactions WHERE message_n = $1 AND actor_slug = $2 AND emoji = $3",
            &[&message_n, &slug, &emoji],
        )
        .await?;
        n == 1
    };

    let snapshot = crate::reactions::list_for_message(&tx, message_n).await?;

    let mut wake_slugs: Vec<String> = Vec::new();
    if changed {
        let mut log_entries: Vec<(String, i64, String, String)> = Vec::new();
        if !sender_deleted {
            if let Some(fp) = fps.get(&from_slug) {
                log_entries.push((from_slug.clone(), message_n, message_id.clone(), fp.clone()));
                wake_slugs.push(from_slug.clone());
            }
        }
        if !recipient_deleted && to_slug != from_slug {
            if let Some(fp) = fps.get(&to_slug) {
                log_entries.push((to_slug.clone(), message_n, message_id.clone(), fp.clone()));
                wake_slugs.push(to_slug.clone());
            }
        }
        // 4. Optional per-device push wake (before mailbox_heads locks): peer
        // add only, only when peer copy is live, only for push_reactions=true.
        let peer_alive = (from_slug == *peer && !sender_deleted) || (to_slug == *peer && !recipient_deleted);
        if op == "add" && peer != &slug && peer_alive && fps.contains_key(peer) {
            crate::push::queue_reaction(&tx, peer, message_n).await?;
        }
        // 5. Lock mailbox_heads in sorted slug order and log reaction changes LAST.
        if !log_entries.is_empty() {
            wake_slugs.sort();
            wake_slugs.dedup();
            sync::lock_heads(&tx, wake_slugs.clone()).await?;
            crate::reactions::log_changes(&tx, log_entries).await?;
        }
    }

    tx.commit().await?;
    // `mark_seen` keeps Invisible masked and never touches `active_at`.
    mark_seen(hub, &c, std::slice::from_ref(&slug)).await?;
    if !wake_slugs.is_empty() {
        hub.presence.wake(wake_slugs.iter().map(String::as_str));
    }

    ok(json!({
        "ok": true,
        "message_id": message_id,
        "changed": changed,
        "reactions": snapshot,
    }))
}
