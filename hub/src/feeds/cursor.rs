//! Opaque continuations (contract A7): bound to the account, the hub, the
//! feed (or the list query) and the reader's visibility scope. A cursor that
//! does not decode is 422; one made for another account, hub, feed, query or
//! view is 409 `scope`.
//!
//! The shape is `<kind letter><base64url JSON>`; clients never look inside.
//! A read cursor (`B`, the ordinary continuation, and `U`, the unread
//! shortcut) is one exclusive boundary: the page reads posts with a lower
//! seq. A caller may switch between ordinary and unread-only reading at any
//! read cursor.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine as _};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::admission::Account;
use super::error::{Conflict, FeedError};
use super::visibility::View;

/// The account and hub a cursor belongs to, as a short token (never the
/// fingerprint itself).
fn owner(hub_id: &str, me: &Account) -> String {
    let mut h = Sha256::new();
    h.update(b"orgtree-feed-cursor-owner-v1\0");
    h.update(hub_id.as_bytes());
    h.update(b"\0");
    h.update(me.slug.as_bytes());
    h.update(b"\0");
    h.update(me.fp.as_bytes());
    hex::encode(&h.finalize()[..8])
}

fn encode(kind: char, v: &Value) -> String {
    format!("{kind}{}", B64.encode(serde_json::to_vec(v).unwrap_or_default()))
}

fn decode(raw: &str, kinds: &[char]) -> Result<(char, serde_json::Map<String, Value>), FeedError> {
    let bad = || FeedError::invalid("malformed cursor");
    let mut chars = raw.chars();
    let kind = chars.next().ok_or_else(bad)?;
    if !kinds.contains(&kind) || raw.len() > 1024 {
        return Err(bad());
    }
    let bytes = B64.decode(chars.as_str()).map_err(|_| bad())?;
    match serde_json::from_slice::<Value>(&bytes) {
        Ok(Value::Object(m)) if m.get("v") == Some(&json!(1)) => Ok((kind, m)),
        _ => Err(bad()),
    }
}

fn scope_error() -> FeedError {
    FeedError::conflict(Conflict::Scope, "the cursor belongs to another account, feed, query or view: read again without it")
}

/// Which read continuation a cursor is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadKind {
    /// `before_cursor`
    Before,
    /// `unread_cursor`
    Unread,
}

/// A read cursor for `feed` with exclusive boundary `boundary`.
pub fn read_cursor(kind: ReadKind, hub_id: &str, me: &Account, feed: &str, view: &View, boundary: i64) -> String {
    let letter = if kind == ReadKind::Before { 'B' } else { 'U' };
    encode(letter, &json!({ "v": 1, "o": owner(hub_id, me), "f": feed, "s": view.scope(), "b": boundary }))
}

/// A read cursor's exclusive boundary, checked against its scope.
pub fn read_boundary(raw: &str, hub_id: &str, me: &Account, feed: &str, view: &View) -> Result<(ReadKind, i64), FeedError> {
    let (kind, m) = decode(raw, &['B', 'U'])?;
    let b = m.get("b").and_then(Value::as_i64).filter(|b| *b >= 1).ok_or_else(|| FeedError::invalid("malformed cursor"))?;
    let (Some(o), Some(f), Some(s)) = (m.get("o").and_then(Value::as_str), m.get("f").and_then(Value::as_str), m.get("s").and_then(Value::as_str)) else {
        return Err(FeedError::invalid("malformed cursor"));
    };
    if o != owner(hub_id, me) || f != feed || s != view.scope() {
        return Err(scope_error());
    }
    Ok((if kind == 'B' { ReadKind::Before } else { ReadKind::Unread }, b))
}

/// A list continuation: after slug `after`, for this query.
pub fn list_cursor(hub_id: &str, me: &Account, q: Option<&str>, mine: bool, view: &View, after: &str) -> String {
    encode('L', &json!({ "v": 1, "o": owner(hub_id, me), "q": q, "m": mine, "s": view.scope(), "k": after }))
}

/// The slug a list continuation resumes after, checked against its query.
pub fn list_after(raw: &str, hub_id: &str, me: &Account, q: Option<&str>, mine: bool, view: &View) -> Result<String, FeedError> {
    let (_, m) = decode(raw, &['L'])?;
    let (Some(o), Some(k), Some(s), Some(cm)) =
        (m.get("o").and_then(Value::as_str), m.get("k").and_then(Value::as_str), m.get("s").and_then(Value::as_str), m.get("m").and_then(Value::as_bool))
    else {
        return Err(FeedError::invalid("malformed cursor"));
    };
    let cq = match m.get("q") {
        Some(Value::String(s)) => Some(s.as_str()),
        Some(Value::Null) | None => None,
        Some(_) => return Err(FeedError::invalid("malformed cursor")),
    };
    if o != owner(hub_id, me) || cq != q || cm != mine || s != view.scope() {
        return Err(scope_error());
    }
    Ok(k.to_string())
}

/// The change position `resolve` reports (`changes`), in the delivery
/// cursor's form. Piece A2 owns that form and may change this function: a
/// cursor carrying the subscription epoch and the change seq.
pub fn changes_cursor(hub_id: &str, me: &Account, feed: &str, epoch: i64, change_seq: i64) -> String {
    encode('M', &json!({ "v": 1, "o": owner(hub_id, me), "f": feed, "e": epoch, "c": change_seq }))
}

/// A `read_state` continuation: after the run ending at `after_hi`, for the
/// marks at revision `rev` (clarification P7).
pub fn read_state_cursor(hub_id: &str, me: &Account, feed: &str, view: &View, rev: i64, after_hi: i64) -> String {
    encode('R', &json!({ "v": 1, "o": owner(hub_id, me), "f": feed, "s": view.scope(), "r": rev, "k": after_hi }))
}

/// A `read_state` continuation's revision and position, checked against
/// its scope (409 `scope`); the caller compares the revision (409 `revision`).
pub fn read_state_after(raw: &str, hub_id: &str, me: &Account, feed: &str, view: &View) -> Result<(i64, i64), FeedError> {
    let (_, m) = decode(raw, &['R'])?;
    let (Some(o), Some(f), Some(s), Some(r), Some(k)) = (
        m.get("o").and_then(Value::as_str),
        m.get("f").and_then(Value::as_str),
        m.get("s").and_then(Value::as_str),
        m.get("r").and_then(Value::as_i64),
        m.get("k").and_then(Value::as_i64),
    ) else {
        return Err(FeedError::invalid("malformed cursor"));
    };
    if o != owner(hub_id, me) || f != feed || s != view.scope() {
        return Err(scope_error());
    }
    Ok((r, k))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_cursors_round_trip_and_bind() {
        let me = Account { slug: "a".into(), fp: "f".into() };
        let other = Account { slug: "b".into(), fp: "f".into() };
        let v = View::unfiltered("a");
        let c = read_cursor(ReadKind::Before, "h", &me, "x", &v, 41);
        assert_eq!(read_boundary(&c, "h", &me, "x", &v).unwrap(), (ReadKind::Before, 41));
        assert_eq!(read_boundary(&c, "h", &other, "x", &View::unfiltered("b")).unwrap_err().status.as_u16(), 409);
        assert_eq!(read_boundary(&c, "h", &me, "y", &v).unwrap_err().status.as_u16(), 409);
        assert_eq!(read_boundary(&c, "h2", &me, "x", &v).unwrap_err().status.as_u16(), 409);
        for bad in ["", "B", "Bzz", "X123", "B!!!"] {
            assert_eq!(read_boundary(bad, "h", &me, "x", &v).unwrap_err().status.as_u16(), 422, "{bad}");
        }
        let u = read_cursor(ReadKind::Unread, "h", &me, "x", &v, 38);
        assert_eq!(read_boundary(&u, "h", &me, "x", &v).unwrap(), (ReadKind::Unread, 38));
    }
}
