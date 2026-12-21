//! Private borrowed-transaction public history check for F4 only.
//! No checkout, transaction boundary, cache, startup, health or signer access.
//! Returns only a local match or refusal; database failures propagate to the
//! transaction owner. Never grants read authority on its own.
use super::{
    canonical_uuid, canonical_version, expected_marker, fits, verify_history, Row, MAX_KEYS,
};
use crate::{db, Hub};
use deadpool_postgres::Transaction;
use serde_json::Value;

// Fixed read 1: verify complete unfiltered base-table visibility for the
// current role (ordinary uninherited base tables with no enabled or active RLS
// on either relation) and compare the two C-collated hub_meta keys inside
// conservative PG18 compression and size guards without returning or casting
// stored JSONB.
const METADATA: &str = "SELECT
    COALESCE((
        SELECT count(*) = 2
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'mailhub'
          AND c.relname IN ('hub_meta', 'route_public_keys')
          AND c.relkind = 'r'
          AND NOT c.relhassubclass
          AND NOT c.relrowsecurity
          AND NOT c.relforcerowsecurity
          AND NOT pg_catalog.row_security_active(c.oid)
    ), false),
    COALESCE((
        SELECT CASE
            WHEN pg_catalog.pg_column_compression(v) IS NULL
             AND pg_catalog.pg_column_size(v) <= 512
            THEN v = pg_catalog.to_jsonb($1::text)
            ELSE false
        END
        FROM mailhub.hub_meta
        WHERE k = 'hub_id'
    ), false),
    COALESCE((
        SELECT CASE
            WHEN pg_catalog.pg_column_compression(v) IS NULL
             AND pg_catalog.pg_column_size(v) <= 512
            THEN v = $2::jsonb
            ELSE false
        END
        FROM mailhub.hub_meta
        WHERE k = 'route_signer_initialized'
    ), false)";

// Shared bounded shape-and-mask SQL projection macro. Takes only a literal
// source relation so both the real unfiltered base-table query and synthetic
// test rows share the exact same compile-time static SQL projection.
// Read directly from mailhub.route_public_keys without WHERE, JOIN, DISTINCT,
// aggregate or ORDER BY, capped at 65 rows (64 max valid + 1 overflow witness).
// Payload ceiling per valid row: 36 + 20 + 32 + 20 + 64 + 1 = 173 bytes.
macro_rules! row_mask_sql {
    ($source:literal) => {
        concat!(
            "SELECT
    s.shape,
    CASE WHEN s.shape THEN s.hub_id END,
    CASE WHEN s.shape THEN s.version END,
    CASE WHEN s.shape THEN s.public_key END,
    CASE WHEN s.shape THEN s.previous END,
    CASE WHEN s.shape THEN s.endorsement END,
    CASE WHEN s.shape THEN s.is_current END
FROM (
    SELECT
        hub_id, version, public_key, previous, endorsement, is_current,
        COALESCE(
            hub_id IS NOT NULL
            AND pg_catalog.octet_length(hub_id) = 36
            AND version IS NOT NULL
            AND (pg_catalog.octet_length(version) BETWEEN 1 AND 20)
            AND public_key IS NOT NULL
            AND pg_catalog.octet_length(public_key) = 32
            AND is_current IS NOT NULL
            AND (
                (previous IS NULL AND endorsement IS NULL)
                OR (
                    previous IS NOT NULL
                    AND (pg_catalog.octet_length(previous) BETWEEN 1 AND 20)
                    AND endorsement IS NOT NULL
                    AND pg_catalog.octet_length(endorsement) = 64
                )
            ),
            false
        ) AS shape
    FROM ",
            $source,
            ") s"
        )
    };
}

const KEYS: &str = row_mask_sql!("mailhub.route_public_keys LIMIT 65");

#[derive(Clone, Copy)]
struct RawRow<'a> {
    shape: bool,
    instance: Option<&'a str>,
    version: Option<&'a str>,
    key: Option<&'a [u8]>,
    previous: Option<&'a str>,
    endorsement: Option<&'a [u8]>,
    current: Option<bool>,
}

// Reject 0 or 65 rows before decoding any column from PostgreSQL.
fn decode_raw_rows<'a>(
    raw_rows: &'a [tokio_postgres::Row],
    mut still_valid: impl FnMut() -> bool,
) -> Option<Vec<RawRow<'a>>> {
    if !still_valid() || raw_rows.is_empty() || raw_rows.len() > MAX_KEYS {
        return None;
    }
    let mut out = Vec::with_capacity(raw_rows.len());
    for row in raw_rows {
        if !still_valid() {
            return None;
        }
        let shape: bool = row.try_get(0).ok()?;
        if !shape {
            return None;
        }
        out.push(RawRow {
            shape,
            instance: row.try_get(1).ok()?,
            version: row.try_get(2).ok()?,
            key: row.try_get(3).ok()?,
            previous: row.try_get(4).ok()?,
            endorsement: row.try_get(5).ok()?,
            current: row.try_get(6).ok()?,
        });
    }
    still_valid().then_some(out)
}

// Validate row shape, lengths and optional pair invariant, parse positive
// canonical decimal u64 versions, sort numerically after the 64-row cap, and
// reject any duplicate version ties.
fn order_rows<'a>(
    raw_rows: &[RawRow<'a>],
    mut still_valid: impl FnMut() -> bool,
) -> Option<Vec<Row<'a>>> {
    if !still_valid() || raw_rows.is_empty() || raw_rows.len() > MAX_KEYS {
        return None;
    }
    let mut keyed: Vec<(u64, Row<'a>)> = Vec::with_capacity(raw_rows.len());
    for raw in raw_rows {
        if !still_valid() || !raw.shape {
            return None;
        }
        let instance = raw.instance?;
        let version = raw.version?;
        let key = raw.key?;
        let current = raw.current?;
        if instance.len() != 36 || !instance.is_ascii() || key.len() != 32 {
            return None;
        }
        match (raw.previous, raw.endorsement) {
            (None, None) => {}
            (Some(prev), Some(sig)) if (1..=20).contains(&prev.len()) && sig.len() == 64 => {}
            _ => return None,
        }
        let n = canonical_version(version)?;
        keyed.push((
            n,
            Row {
                instance,
                version,
                key,
                previous: raw.previous,
                endorsement: raw.endorsement,
                current,
            },
        ));
    }
    if !still_valid() {
        return None;
    }
    keyed.sort_unstable_by_key(|(n, _)| *n);
    if keyed.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return None;
    }
    still_valid().then(|| keyed.into_iter().map(|(_, row)| row).collect())
}

// Borrow the caller's existing transaction, exact Hub, immutable final answer
// and remaining-time/current-authority predicate. Propagate PostgreSQL/driver
// query failures to the transaction owner; return only local match or refusal.
async fn check(
    tx: &Transaction<'_>,
    hub: &Hub,
    answer: &Value,
    current: impl Fn() -> bool,
    #[cfg(test)] audit: &tests::Audit<'_>,
) -> Result<bool, tokio_postgres::Error> {
    if !current() || !canonical_uuid(&hub.hub_id) {
        return Ok(false);
    }
    let Some(shown) = answer.get("route_keys").and_then(Value::as_array) else {
        return Ok(false);
    };
    if shown.len() != hub.route_keys.len() {
        return Ok(false);
    }
    let Some(marker) = expected_marker(&hub.hub_id, &hub.route_keys) else {
        return Ok(false);
    };
    if answer.get("hub_id").and_then(Value::as_str) != Some(hub.hub_id.as_str()) {
        return Ok(false);
    }
    if !current() {
        return Ok(false);
    }

    #[cfg(test)]
    audit.before_meta(tx).await;
    let meta = db::query_one(tx, METADATA, &[&hub.hub_id, &marker]).await?;
    let Ok(visible) = meta.try_get::<_, bool>(0) else {
        return Ok(false);
    };
    let Ok(hub_id_ok) = meta.try_get::<_, bool>(1) else {
        return Ok(false);
    };
    let Ok(marker_ok) = meta.try_get::<_, bool>(2) else {
        return Ok(false);
    };
    #[cfg(test)]
    audit.after_meta(tx, visible, hub_id_ok, marker_ok).await;
    if !current() || !visible || !hub_id_ok || !marker_ok {
        return Ok(false);
    }

    let raw_rows = db::query(tx, KEYS, &[]).await?;
    #[cfg(test)]
    audit.after_keys(tx, &raw_rows).await;
    if !current() || raw_rows.is_empty() || raw_rows.len() > MAX_KEYS {
        return Ok(false);
    }
    let Some(decoded) = decode_raw_rows(&raw_rows, &current) else {
        return Ok(false);
    };
    let Some(ordered) = order_rows(&decoded, &current) else {
        return Ok(false);
    };
    if verify_history(&hub.hub_id, &ordered, &hub.route_keys, answer, &current).is_none() {
        return Ok(false);
    }
    if !current() || !fits(answer) {
        return Ok(false);
    }
    #[cfg(test)]
    audit.before_return().await;
    Ok(current())
}

#[cfg(test)]
#[path = "../../../tests/support/mod.rs"]
mod support;

#[cfg(test)]
mod tests;
