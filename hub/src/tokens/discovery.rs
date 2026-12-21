//! One internal observation, never a credential or an action permit.
//! Inputs come from the caller. No DB, clock read, cache update, health
//! mutation, signing material or I/O. Neither health nor startup calls this.
use super::{
    sha256_bytes, AdmittedToken, TokenKind, TokenRecord, TokenStatus, Tokens, HEADER_NAME,
};
use crate::{db::SecretParam, route_history::public::Entry};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use chrono::{DateTime, Utc};
use ed25519_dalek::Signature;
use http::{header, HeaderMap};
use orgtree_mailhub_routing::wire::{canonical, sha256};
use serde_json::{json, Value};
use std::io::{self, Write};
use uuid::Uuid;

const MAX_KEYS: usize = 64;
const MAX_BYTES: usize = 65_536;

// HeaderMap has already passed through the HTTP parser. No trimming or
// first-value fallback. Keep the digest redacted even in driver Debug.
fn candidate(headers: &HeaderMap) -> Option<SecretParam<[u8; 32]>> {
    let fields = headers.get_all(HEADER_NAME);
    let mut values = fields.iter();
    let raw = values.next()?.to_str().ok()?;
    if values.next().is_some()
        || headers.contains_key(header::SEC_WEBSOCKET_PROTOCOL)
        || !Tokens::looks_like_token(raw)
    {
        return None;
    }
    // Also reject nonzero unused bits in the final base64url symbol.
    let mut bytes = [0; 32];
    if B64
        .decode_slice(raw.strip_prefix("mht1_")?, &mut bytes)
        .ok()?
        != bytes.len()
    {
        return None;
    }
    Some(SecretParam(sha256_bytes(raw)))
}

struct Remaining(usize);

impl Write for Remaining {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(buf.len())
            .ok_or(io::ErrorKind::WriteZero)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// Count the complete compact JSON used by api::json, including escaping.
// Failure only denies this diagnostic. Never return a partial serialization.
fn fits(answer: &Value) -> bool {
    serde_json::to_writer(Remaining(MAX_BYTES), answer).is_ok()
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Scope<'a> {
    request: Uuid,
    policy_generation: u64,
    fixed_secure: bool,
    instance: &'a str,
}

// Supplied in version order. The supplier must retain every row including
// foreign entries and the overflow witness. A filtered listing is insufficient.
#[derive(Clone, Copy)]
struct Row<'a> {
    instance: &'a str,
    version: &'a str,
    key: &'a [u8],
    previous: Option<&'a str>,
    endorsement: Option<&'a [u8]>,
    current: bool,
}

struct Current<'a> {
    scope: Scope<'a>,
    hash: SecretParam<[u8; 32]>,
    member: &'a TokenRecord,
    marker: &'a Value,
    rows: &'a [Row<'a>],
}

fn bounded(rows: &[Row<'_>], loaded: usize, shown: usize) -> bool {
    (1..=MAX_KEYS).contains(&rows.len()) && loaded == rows.len() && shown == rows.len()
}

// Compare independently supplied rows to both the immutable startup keys
// and the exact projected list. Recheck each link with the previous key.
fn history(now: &Current<'_>, loaded: &[Entry], answer: &Value) -> Option<()> {
    let id = now.scope.instance;
    let rows = now.rows;
    let shown = answer.get("route_keys")?.as_array()?;
    if !bounded(rows, loaded.len(), shown.len())
        || id.len() != 36
        || Uuid::parse_str(id).ok()?.to_string() != id
        || answer["hub_id"] != id
        || now.marker != &json!({"hub_id":id,"root":sha256(loaded[0].key.as_bytes())})
    {
        return None;
    }
    let mut last = 0;
    for (i, row) in rows.iter().enumerate() {
        let entry = &loaded[i];
        if row.instance != id
            || row.version.len() > 20
            || row.version != entry.version
            || row.current != (i + 1 == rows.len())
            || row.key != entry.key.as_bytes()
            || entry.key.is_weak()
        {
            return None;
        }
        let n = row.version.parse::<u64>().ok()?;
        if n <= last || n.to_string() != row.version {
            return None;
        }
        let encoded = B64.encode(row.key);
        let mut wire = json!({"version":row.version, "public_key":encoded});
        if row.current && answer["route_key"] != wire {
            return None;
        }
        match (i, row.previous, row.endorsement) {
            (0, None, None) if n == 1 => {}
            (1.., Some(prev), Some(sig)) if prev == rows[i - 1].version => {
                let bytes = canonical(&json!([
                    "mailhub/rotation/v1",
                    id,
                    prev,
                    row.version,
                    encoded
                ]))
                .ok()?;
                loaded[i - 1]
                    .key
                    .verify_strict(&bytes, &Signature::from_slice(sig).ok()?)
                    .ok()?;
                wire["previous"] = json!(prev);
                wire["endorsement"] = json!(B64.encode(sig));
            }
            _ => return None,
        }
        if entry.wire != wire || shown[i] != wire {
            return None;
        }
        last = n;
    }
    Some(())
}

struct Probe<'a> {
    private_mode: bool,
    scope: Scope<'a>,
    headers: &'a HeaderMap,
    admitted: Option<&'a AdmittedToken>,
    loaded: &'a [Entry],
    shutdown: bool,
}

// None covers missing, ambiguous or unavailable current evidence. The
// adapter would have to take a fresh observation for each decision.
fn eligible(
    probe: &Probe<'_>,
    current: Option<&Current<'_>>,
    answer: &Value,
    at: DateTime<Utc>,
) -> bool {
    let (Some(admitted), Some(row)) = (probe.admitted, current) else {
        return false;
    };
    if !probe.private_mode
        || probe.shutdown
        || !probe.scope.fixed_secure
        || probe.scope.request.is_nil()
        || probe.scope != row.scope
        || admitted.cancel.is_cancelled()
        || admitted.kind != TokenKind::Member
        || admitted.id.is_empty()
        || row.member.id != admitted.id
        || row.member.kind != admitted.kind
        || row.member.expires_at != admitted.expires_at
        || row.member.status(at) != TokenStatus::Active
    {
        return false;
    }
    let Some(hash) = candidate(probe.headers) else {
        return false;
    };
    hash.0 == row.hash.0
        && fits(answer)
        && answer["ok"] == true
        && answer["secure"] == true
        && answer.get("door_redacted").is_none()
        && answer["token"]["valid"] == true
        && answer["token"]["kind"] == "member"
        && answer["token"]["id"] == admitted.id.as_str()
        && history(row, probe.loaded, answer).is_some()
}

mod member;

#[cfg(test)]
mod tests;
