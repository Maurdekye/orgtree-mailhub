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
//!   - in a REGISTER it is of unknown time. For display fields (`org_name`,
//!     `blurb`), uniformly across all kinds (v2.8.0, feature `client_kinds`),
//!     an untimed register only fills an empty field: it never blanks or
//!     replaces a stored value. Edits go through `POST /api/profile` or a
//!     timed register.
//!   - for `kind` in a REGISTER, an untimed non-empty kind updates the stored
//!     kind only when no timed `kind_at` stands; once a timed edit exists, an
//!     untimed register leaves the newer timed value intact. Omitted/empty
//!     `kind` on re-registration leaves the stored kind alone.
//!   - in a PROFILE CHANGE (`POST /api/profile`) it is an edit just made: it
//!     counts as made when the hub receives it (the G2 contract older clients
//!     rename by).
//! - A field not sent is left alone.
//! - A REGISTER never blanks a stored display field, whatever its time: a
//!   device registering with an empty name has none set, it did not clear one
//!   (integ-sol-c's bounce m846468a4dc88). Clearing a field is a profile change.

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

/// Decide one display field (`org_name`, `blurb`) of a register: symmetric
/// across all kinds. An empty value on register never blanks a stored field;
/// an untimed register only fills an empty stored field; a timed register uses
/// last-write-wins.
pub fn decide(stored: &str, stored_at: Option<i64>, sent: Option<&str>, sent_at: Option<i64>, now: i64) -> Outcome {
    let Some(sent) = sent else { return Outcome::Absent };
    if sent.is_empty() && !stored.is_empty() {
        return Outcome::Kept { stale: true };
    }
    match sent_at {
        Some(t) => by_time(stored, stored_at, sent, t, now),
        None => {
            if stored.is_empty() && !sent.is_empty() {
                Outcome::Set(None)
            } else {
                Outcome::Kept { stale: sent != stored }
            }
        }
    }
}

/// Decide `kind` on a re-registration (`POST /api/register`):
/// - omitted/empty (`None`) keeps the stored kind;
/// - timed (`Some(t)`) uses last-write-wins against `stored_at`;
/// - untimed updates the stored kind when no timed `stored_at` stands, and
///   yields to an existing timed edit otherwise.
pub fn decide_kind(stored: &str, stored_at: Option<i64>, sent: Option<&str>, sent_at: Option<i64>, now: i64) -> Outcome {
    let Some(sent) = sent else { return Outcome::Absent };
    match sent_at {
        Some(t) => by_time(stored, stored_at, sent, t, now),
        None if stored_at.is_none() => {
            if sent == stored {
                Outcome::Kept { stale: false }
            } else {
                Outcome::Set(None)
            }
        }
        None => Outcome::Kept { stale: sent != stored },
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
        assert_eq!(decide("a", None, None, Some(5), now), Outcome::Absent);
        assert_eq!(decide("a", Some(5), Some("b"), Some(6), now), Outcome::Set(Some(6)));
        assert_eq!(decide("a", Some(5), Some("b"), Some(5), now), Outcome::Kept { stale: true }, "equal keeps");
        assert_eq!(decide("a", Some(5), Some("b"), Some(4), now), Outcome::Kept { stale: true });
        assert_eq!(decide("a", None, Some("b"), Some(1), now), Outcome::Set(Some(1)), "any time beats none");
        assert_eq!(decide("a", Some(5), Some("b"), Some(99_999), now), Outcome::Set(Some(now)), "clamped");
        assert_eq!(decide("a", Some(now), Some("b"), Some(99_999), now), Outcome::Kept { stale: true });
        assert_eq!(decide("a", Some(5), Some(""), None, now), Outcome::Kept { stale: true }, "never blanks");
        assert_eq!(decide("Ann Smith", Some(6000), Some(""), Some(7000), now), Outcome::Kept { stale: true }, "never blanks, even with a newer time");
        assert_eq!(decide_edit("a", Some(5), Some(""), Some(7000), now), Outcome::Set(Some(7000)), "a profile change may clear a field");
        assert_eq!(decide("a", None, Some("b"), None, now), Outcome::Kept { stale: true }, "never replaces untimed");
        assert_eq!(decide("", Some(5), Some("b"), None, now), Outcome::Set(None), "fills");
        assert_eq!(decide("a", Some(5), Some("a"), None, now), Outcome::Kept { stale: false });
        assert_eq!(decide_edit("a", Some(5), Some("b"), None, now), Outcome::Set(Some(now)), "an edit without a time is made now");
        assert_eq!(decide_edit("a", Some(now), Some("b"), None, now), Outcome::Kept { stale: true }, "but not over one stamped the same instant");
        // kind on register
        assert_eq!(decide_kind("agent", None, None, None, now), Outcome::Absent);
        assert_eq!(decide_kind("agent", None, Some("person"), None, now), Outcome::Set(None), "untimed updates untimed kind");
        assert_eq!(decide_kind("agent", None, Some("agent"), None, now), Outcome::Kept { stale: false });
        assert_eq!(decide_kind("person", Some(5), Some("agent"), None, now), Outcome::Kept { stale: true }, "untimed yields to timed kind");
        assert_eq!(decide_kind("person", Some(5), Some("agent/bot"), Some(6), now), Outcome::Set(Some(6)), "newer timed wins");
        assert!(parse(Some(&serde_json::json!(1.5))).is_err());
        assert!(parse(Some(&serde_json::json!(-1))).is_err());
        assert!(parse(Some(&serde_json::json!(0))).is_err());
        assert!(parse(Some(&serde_json::json!("1"))).is_err());
        assert_eq!(parse(Some(&serde_json::json!(7))), Ok(Some(7)));
    }
}
