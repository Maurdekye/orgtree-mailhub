//! Retry receipts for every feed mutation (contract A1; `feed_ops`). A
//! mutation names its retry key (`op` in the body; the `Idempotency-Key`
//! header for read and subscribe). The receipt is scoped by the
//! authenticated owner (address + fingerprint) and the key; the route and a
//! digest of the canonical arguments decide between a replay (the same) and
//! 409 `operation` (different). Receipts are kept 30 days, beyond the 7-day
//! automatic retry horizon.
//!
//! Look the key up AFTER taking the feed head lock (or, for a reader, its
//! account row), so two copies of one request are ordered and the second
//! sees the first's receipt.

use chrono::{DateTime, Utc};
use deadpool_postgres::GenericClient;
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::admission::Account;
use super::error::{Conflict, FeedError};
use crate::db;

/// How long a receipt is kept.
pub const KEEP_DAYS: i64 = 30;

/// A retry key: 1 to 64 ASCII letters, digits, hyphens or underscores.
pub fn valid_key(k: &str) -> bool {
    (1..=64).contains(&k.len()) && k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// `op` from a JSON body: required and well formed.
pub fn op_of(body: &serde_json::Map<String, Value>) -> Result<String, FeedError> {
    match body.get("op") {
        Some(Value::String(o)) if valid_key(o) => Ok(o.clone()),
        _ => Err(FeedError::invalid("op must be 1 to 64 ASCII letters, digits, hyphens or underscores")),
    }
}

/// The `Idempotency-Key` header: required and well formed (clarification
/// K16, as corrected).
pub fn idempotency_key(headers: &http::HeaderMap) -> Result<String, FeedError> {
    match headers.get("idempotency-key").map(|v| v.to_str()) {
        Some(Ok(k)) if valid_key(k) => Ok(k.to_string()),
        _ => Err(FeedError::invalid("Idempotency-Key must be 1 to 64 ASCII letters, digits, hyphens or underscores")),
    }
}

/// The digest of a call's canonical arguments. `canonical` must be built
/// the same way every time (fixed key order, absent fields as null).
pub fn digest(route: &str, canonical: &Value) -> Vec<u8> {
    let mut h = Sha256::new();
    h.update(b"orgtree-feed-op-v1\0");
    h.update(route.as_bytes());
    h.update(b"\0");
    h.update(serde_json::to_vec(canonical).unwrap_or_default());
    h.finalize().to_vec()
}

/// The receipt an earlier call with this key left: its answer for the same
/// route and arguments, 409 `operation` for different ones, None for none.
pub async fn prior(c: &impl GenericClient, me: &Account, op: &str, route: &str, args: &[u8]) -> Result<Option<Value>, FeedError> {
    let row = db::query_opt(c, "SELECT route, args, receipt FROM feed_ops WHERE slug = $1 AND owner_fp = $2 AND op = $3", &[&me.slug, &me.fp, &op])
        .await
        .map_err(super::store::internal)?;
    let Some(row) = row else { return Ok(None) };
    let (r, a): (String, Vec<u8>) = (row.get(0), row.get(1));
    if r != route || a != args {
        return Err(FeedError::conflict(Conflict::Operation, "this op was already used for a different request"));
    }
    Ok(Some(row.get(2)))
}

/// Keep `receipt` for this key, inside the mutation's transaction. The
/// same key used at the same moment for another feed passed `prior` under
/// that feed's head lock: whichever keeps second answers 409 `operation`.
pub async fn keep(tx: &impl GenericClient, me: &Account, op: &str, route: &str, feed: &str, args: &[u8], receipt: &Value, at: DateTime<Utc>) -> Result<(), FeedError> {
    if !keep_raw(tx, me, op, route, feed, args, receipt, at).await.map_err(super::store::internal)? {
        return Err(FeedError::conflict(Conflict::Operation, "this op was already used for a different request"));
    }
    Ok(())
}

/// `keep` for a REPEATABLE READ caller (`read`): false when the key was
/// kept meanwhile; a database error (a serialization failure among them)
/// is passed on so the caller can retry.
#[allow(clippy::too_many_arguments)]
pub async fn keep_raw(tx: &impl GenericClient, me: &Account, op: &str, route: &str, feed: &str, args: &[u8], receipt: &Value, at: DateTime<Utc>) -> Result<bool, tokio_postgres::Error> {
    let n = db::execute(
        tx,
        "INSERT INTO feed_ops (slug, owner_fp, op, route, feed, args, receipt, at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
         ON CONFLICT (slug, owner_fp, op) DO NOTHING",
        &[&me.slug, &me.fp, &op, &route, &feed, &args, receipt, &at],
    )
    .await?;
    Ok(n == 1)
}

/// The sweep: receipts older than `KEEP_DAYS`, in batches.
pub async fn prune(c: &impl GenericClient, now: DateTime<Utc>) -> Result<u64, tokio_postgres::Error> {
    let cut = now - chrono::Duration::days(KEEP_DAYS);
    let mut gone = 0;
    loop {
        let n = db::execute(
            c,
            "DELETE FROM feed_ops WHERE (slug, owner_fp, op) IN (SELECT slug, owner_fp, op FROM feed_ops WHERE at < $1 ORDER BY at LIMIT 1000)",
            &[&cut],
        )
        .await?;
        gone += n;
        if n < 1000 {
            return Ok(gone);
        }
    }
}
