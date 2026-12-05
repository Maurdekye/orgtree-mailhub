//! Client kinds (feature `client_kinds`, Mail hub 2.8.0, schema 21).
//!
//! Every registered address declares an informational `kind` string. As far as
//! the hub is concerned, all kinds have identical features; only translation's
//! `translate_agents` setting inspects whether an address has base `"agent"`.
//!
//! Canonical built-in hierarchy:
//! - `"person"` and `"person/<X>"`
//! - `"agent"` and `"agent/<X>"`
//! - `"agent/org"` and `"agent/org/<X>"`
//! - any other arbitrary single-line printable string (1..=64 Unicode scalar
//!   characters) as a custom type.
//!
//! Legacy API aliases are translated on write:
//! - `"chat"` -> `"agent"`, `"chat/<X>"` -> `"agent/<X>"`
//! - `"org"` -> `"agent/org"`, `"org/<X>"` -> `"agent/org/<X>"`
//! - empty / omitted on first registration -> `"agent/org"`

/// Maximum length of a kind string, in Unicode scalar characters.
pub const KIND_MAX_CHARS: usize = 64;

/// Default kind when first registering with an omitted or empty `kind`.
pub const DEFAULT_KIND: &str = "agent/org";

/// Bidi control and format characters rejected in a kind string.
fn is_forbidden_char(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{061C}'
                | '\u{200E}'
                | '\u{200F}'
                | '\u{202A}'..='\u{202E}'
                | '\u{2066}'..='\u{2069}'
                | '\u{FEFF}'
        )
}

/// Parse, validate, and canonicalize a client kind string.
///
/// Returns:
/// - `Ok(None)` when the input is empty or whitespace-only (omitted).
/// - `Ok(Some(canonical))` when valid (1..=64 printable single-line chars,
///   original case preserved for subtype/custom text, built-in bases/prefixes
///   matched case-insensitively, legacy `chat`/`org` aliases translated).
/// - `Err(detail)` for malformed values (422).
pub fn parse_kind(raw: &str) -> Result<Option<String>, String> {
    if raw.chars().any(is_forbidden_char) {
        return Err("kind must contain single-line printable characters without control or bidi characters".into());
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.chars().count() > KIND_MAX_CHARS {
        return Err(format!("kind is longer than {KIND_MAX_CHARS} characters"));
    }

    let canonical = match trimmed.split_once('/') {
        None => match trimmed.to_ascii_lowercase().as_str() {
            "person" => "person".to_string(),
            "agent" | "chat" => "agent".to_string(),
            "org" => "agent/org".to_string(),
            _ => trimmed.to_string(),
        },
        Some((head, rest)) => {
            let head_lc = head.to_ascii_lowercase();
            match head_lc.as_str() {
                "person" => {
                    let sub = rest.trim();
                    if sub.is_empty() {
                        return Err("kind subtype after 'person/' cannot be empty".into());
                    }
                    format!("person/{sub}")
                }
                "chat" => {
                    let sub = rest.trim();
                    if sub.is_empty() {
                        return Err("kind subtype after 'chat/' cannot be empty".into());
                    }
                    format!("agent/{sub}")
                }
                "org" => {
                    let sub = rest.trim();
                    if sub.is_empty() {
                        return Err("kind subtype after 'org/' cannot be empty".into());
                    }
                    format!("agent/org/{sub}")
                }
                "agent" => {
                    let sub = rest.trim();
                    if sub.is_empty() {
                        return Err("kind subtype after 'agent/' cannot be empty".into());
                    }
                    if sub.eq_ignore_ascii_case("org") {
                        "agent/org".to_string()
                    } else if let Some((sub_head, sub_rest)) = sub.split_once('/') {
                        if sub_head.eq_ignore_ascii_case("org") {
                            let inner = sub_rest.trim();
                            if inner.is_empty() {
                                return Err("kind subtype after 'agent/org/' cannot be empty".into());
                            }
                            format!("agent/org/{inner}")
                        } else {
                            format!("agent/{sub}")
                        }
                    } else {
                        format!("agent/{sub}")
                    }
                }
                _ => trimmed.to_string(),
            }
        }
    };

    if canonical.chars().count() > KIND_MAX_CHARS {
        return Err(format!("kind is longer than {KIND_MAX_CHARS} characters"));
    }
    Ok(Some(canonical))
}

/// Top-level built-in base kind (`"person"` or `"agent"`), or `None` for custom kinds.
/// `"agent/org"` and `"agent/org/*"` have base `"agent"`. Legacy `"chat"` and `"org"`
/// values are also recognized defensively as `"agent"`.
pub fn base_kind(kind: &str) -> Option<&'static str> {
    let trimmed = kind.trim();
    if trimmed.is_empty() {
        return Some("agent");
    }
    let head = trimmed.split_once('/').map(|(h, _)| h).unwrap_or(trimmed);
    match head.to_ascii_lowercase().as_str() {
        "person" => Some("person"),
        "agent" | "chat" | "org" => Some("agent"),
        _ => None,
    }
}

/// Best-effort normalization for imported/stored legacy values: falls back to
/// [`DEFAULT_KIND`] if empty or invalid.
pub fn normalize_stored(raw: &str) -> String {
    match parse_kind(raw) {
        Ok(Some(k)) => k,
        _ => DEFAULT_KIND.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_and_legacy_kinds() {
        assert_eq!(parse_kind("").unwrap(), None);
        assert_eq!(parse_kind("   ").unwrap(), None);
        assert_eq!(parse_kind("person").unwrap(), Some("person".into()));
        assert_eq!(parse_kind("PERSON").unwrap(), Some("person".into()));
        assert_eq!(parse_kind("agent").unwrap(), Some("agent".into()));
        assert_eq!(parse_kind("AGENT").unwrap(), Some("agent".into()));
        assert_eq!(parse_kind("chat").unwrap(), Some("agent".into()));
        assert_eq!(parse_kind("CHAT").unwrap(), Some("agent".into()));
        assert_eq!(parse_kind("org").unwrap(), Some("agent/org".into()));
        assert_eq!(parse_kind("ORG").unwrap(), Some("agent/org".into()));
        assert_eq!(parse_kind("agent/org").unwrap(), Some("agent/org".into()));
        assert_eq!(parse_kind("Agent/ORG").unwrap(), Some("agent/org".into()));
    }

    #[test]
    fn subtypes_preserve_case_and_nested_slashes() {
        assert_eq!(parse_kind("person/QA Lead").unwrap(), Some("person/QA Lead".into()));
        assert_eq!(parse_kind("PERSON/ops").unwrap(), Some("person/ops".into()));
        assert_eq!(parse_kind("agent/Claude/Opus").unwrap(), Some("agent/Claude/Opus".into()));
        assert_eq!(parse_kind("chat/Claude Code").unwrap(), Some("agent/Claude Code".into()));
        assert_eq!(parse_kind("chat/org").unwrap(), Some("agent/org".into()));
        assert_eq!(parse_kind("chat/ORG/Support").unwrap(), Some("agent/org/Support".into()));
        assert_eq!(parse_kind("org/Support Team").unwrap(), Some("agent/org/Support Team".into()));
        assert_eq!(parse_kind("Agent/Org/Support Team").unwrap(), Some("agent/org/Support Team".into()));
        assert_eq!(parse_kind("  Weather-Bot  ").unwrap(), Some("Weather-Bot".into()));
        assert_eq!(parse_kind("MCP Bridge").unwrap(), Some("MCP Bridge".into()));
        assert_eq!(parse_kind("ci/runner").unwrap(), Some("ci/runner".into()));
    }

    #[test]
    fn rejects_malformed_and_empty_subtypes() {
        for bad in [
            "person/",
            "person/   ",
            "agent/",
            "agent/org/",
            "AGENT/ORG/  ",
            "chat/",
            "chat/org/",
            "chat/ORG/  ",
            "org/",
            "foo\nbar",
            "foo\tbar",
            "foo\rbar",
            "foo\0bar",
            "foo\u{2028}bar",
            "foo\u{2029}bar",
            "foo\u{202E}bar",
            "foo\u{2066}bar",
            "foo\u{FEFF}bar",
            &"a".repeat(65),
            &format!("org/{}", "b".repeat(55)), // expands to agent/org/ + 55 = 65 > 64
        ] {
            assert!(parse_kind(bad).is_err(), "expected error for {bad:?}");
        }
        assert!(parse_kind(&"a".repeat(64)).is_ok());
        assert!(parse_kind(&format!("org/{}", "b".repeat(54))).is_ok()); // 10 + 54 = 64
    }

    #[test]
    fn base_kind_classification() {
        assert_eq!(base_kind("person"), Some("person"));
        assert_eq!(base_kind("person/qa"), Some("person"));
        assert_eq!(base_kind("agent"), Some("agent"));
        assert_eq!(base_kind("agent/claude"), Some("agent"));
        assert_eq!(base_kind("agent/org"), Some("agent"));
        assert_eq!(base_kind("agent/org/support"), Some("agent"));
        assert_eq!(base_kind("chat"), Some("agent"));
        assert_eq!(base_kind("org"), Some("agent"));
        assert_eq!(base_kind(""), Some("agent"));
        assert_eq!(base_kind("weather-bot"), None);
        assert_eq!(base_kind("ci/runner"), None);
    }
}
