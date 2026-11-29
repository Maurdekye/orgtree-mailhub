//! Profile fields' set times (feature `profile_at`, v2.6.1, schema 18;
//! docs/v2-additions.md, "Profile times"). Each field of an identity's
//! profile (the name, the about line, a person's language) keeps the value
//! set LAST, by the time it was set, so a device that comes back with an old
//! profile never undoes a newer change made on another device, and every
//! device hears the winner with its time.
//!
//! The rule, field by field:
//! - A value with a time (unix milliseconds, a positive whole number) wins
//!   when the stored value has no time, or an older one. A time later than
//!   the hub's clock counts as the hub's clock, so a device whose clock runs
//!   ahead cannot lock its value in. An equal time keeps the stored value.
//! - A value with no time (a client before 2.6.1):
//!   - in a REGISTER it is of unknown time. Every device of a person
//!     registers again whenever it reconnects, carrying whatever profile it
//!     last knew, so for a person or a chat it only fills an empty field: it
//!     never blanks or replaces a stored value (this was the bug: an old
//!     device's empty or old name undid a newer one). An org keeps its old
//!     rule: one engine speaks for it, and Orgtree renames it by registering
//!     again, so its word stands (the field's time becomes unknown).
//!   - in a PROFILE CHANGE (`POST /api/profile`) it is an edit the person
//!     just made: it counts as made when the hub receives it (the G2
//!     contract older clients rename by).
//! - A field not sent is left alone.
//! - A REGISTER never blanks a person's or a chat's stored field, whatever
//!   its time: a device registering with an empty name has none set, it did
//!   not clear one (integ-sol-c's bounce m846468a4dc88). Clearing a field is
//!   a profile change.

use serde_json::Value;

/// A time given in a request, checked: `Ok(None)` when absent or null.
pub fn parse(v: Option<&Value>) -> Result<Option<i64>, String> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => match n.as_i64() {
            Some(t) if t > 0 && n.is_i64() => Ok(Some(t)),
            _ => Err("a time is a positive whole number of milliseconds".into()),
        },
        Some(_) => Err("a time is a positive whole number of milliseconds".into()),
    }
}

/// The hub's clock now, in unix milliseconds.
pub fn now_ms() -> i64 {
    crate::clock::now().timestamp_millis()
}

/// What happens to one field.
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Nothing was sent for it.
    Absent,
    /// The stored value stays: it is the same, or newer (`stale`: the sent
    /// value differed and lost).
    Kept { stale: bool },
    /// The sent value replaces it, with this time.
    Set(Option<i64>),
}

/// The time rule alone: a sent value with a time (clamped to `now`) wins
/// over no stored time or an older one.
fn by_time(stored: &str, stored_at: Option<i64>, sent: &str, t: i64, now: i64) -> Outcome {
    let t = t.min(now);
    if stored_at.is_none_or(|s| t > s) {
        Outcome::Set(Some(t))
    } else {
        Outcome::Kept { stale: sent != stored }
    }
}

/// Decide one field of a register. `org`: the identity is an org (its old rule).
pub fn decide(stored: &str, stored_at: Option<i64>, sent: Option<&str>, sent_at: Option<i64>, org: bool, now: i64) -> Outcome {
    let Some(sent) = sent else { return Outcome::Absent };
    if !org && sent.is_empty() && !stored.is_empty() {
        // a register never blanks a person's or a chat's field
        return Outcome::Kept { stale: true };
    }
    match sent_at {
        Some(t) => by_time(stored, stored_at, sent, t, now),
        None if org => {
            if sent == stored { Outcome::Kept { stale: false } } else { Outcome::Set(None) }
        }
        None => {
            if stored.is_empty() && !sent.is_empty() {
                Outcome::Set(None)
            } else {
                Outcome::Kept { stale: sent != stored }
            }
        }
    }
}

/// Decide one field of a profile change: a value without a time is an edit
/// made now.
pub fn decide_edit(stored: &str, stored_at: Option<i64>, sent: Option<&str>, sent_at: Option<i64>, now: i64) -> Outcome {
    match sent {
        None => Outcome::Absent,
        Some(sent) => by_time(stored, stored_at, sent, sent_at.unwrap_or(now), now),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_rule() {
        let now = 10_000;
        assert_eq!(decide("a", None, None, Some(5), false, now), Outcome::Absent);
        assert_eq!(decide("a", Some(5), Some("b"), Some(6), false, now), Outcome::Set(Some(6)));
        assert_eq!(decide("a", Some(5), Some("b"), Some(5), false, now), Outcome::Kept { stale: true }, "equal keeps");
        assert_eq!(decide("a", Some(5), Some("b"), Some(4), false, now), Outcome::Kept { stale: true });
        assert_eq!(decide("a", None, Some("b"), Some(1), false, now), Outcome::Set(Some(1)), "any time beats none");
        assert_eq!(decide("a", Some(5), Some("b"), Some(99_999), false, now), Outcome::Set(Some(now)), "clamped");
        assert_eq!(decide("a", Some(now), Some("b"), Some(99_999), false, now), Outcome::Kept { stale: true });
        assert_eq!(decide("a", Some(5), Some(""), None, false, now), Outcome::Kept { stale: true }, "never blanks");
        assert_eq!(decide("Ann Smith", Some(6000), Some(""), Some(7000), false, now), Outcome::Kept { stale: true }, "never blanks, even with a newer time");
        assert_eq!(decide("a", Some(5), Some(""), Some(7000), true, now), Outcome::Set(Some(7000)), "an org's word stands");
        assert_eq!(decide_edit("a", Some(5), Some(""), Some(7000), now), Outcome::Set(Some(7000)), "a profile change may clear a field");
        assert_eq!(decide("a", None, Some("b"), None, false, now), Outcome::Kept { stale: true }, "never replaces");
        assert_eq!(decide("", Some(5), Some("b"), None, false, now), Outcome::Set(None), "fills");
        assert_eq!(decide("a", Some(5), Some("a"), None, false, now), Outcome::Kept { stale: false });
        assert_eq!(decide("a", Some(5), Some("b"), None, true, now), Outcome::Set(None), "an org's word stands");
        assert_eq!(decide_edit("a", Some(5), Some("b"), None, now), Outcome::Set(Some(now)), "an edit without a time is made now");
        assert_eq!(decide_edit("a", Some(now), Some("b"), None, now), Outcome::Kept { stale: true }, "but not over one stamped the same instant");
        assert!(parse(Some(&serde_json::json!(1.5))).is_err());
        assert!(parse(Some(&serde_json::json!(-1))).is_err());
        assert!(parse(Some(&serde_json::json!(0))).is_err());
        assert!(parse(Some(&serde_json::json!("1"))).is_err());
        assert_eq!(parse(Some(&serde_json::json!(7))), Ok(Some(7)));
    }
}
