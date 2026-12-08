//! Symmetric client kinds matching `hub/src/kinds.rs` plus the planned `system` base kind.

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::{Error, Result};

/// Maximum length of a client kind string in Unicode scalar characters.
pub const KIND_MAX_CHARS: usize = 64;

fn is_forbidden_char(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{061C}'
                | '\u{200E}'
                | '\u{200F}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202A}'..='\u{202E}'
                | '\u{2066}'..='\u{2069}'
                | '\u{FEFF}'
        )
}

/// Informational client kind registered on a Mail hub (symmetric capabilities across all kinds).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ClientKind {
    /// Human account: `"person"` or `"person/<subtype>"`.
    Person(Option<String>),
    /// Agent account: `"agent"` or `"agent/<subtype>"` (legacy alias `"chat"`).
    Agent(Option<String>),
    /// Organization agent account: `"agent/org"` or `"agent/org/<subtype>"` (legacy alias `"org"`).
    AgentOrg(Option<String>),
    /// Automated command/system connector: `"system"` or `"system/<subtype>"`.
    System(Option<String>),
    /// Custom informational kind (1..=64 single-line printable Unicode chars, no control/bidi chars).
    Custom(String),
}

impl ClientKind {
    /// Parse, validate, and canonicalize a kind string.
    pub fn parse(raw: &str) -> Result<Self> {
        if raw.chars().any(is_forbidden_char) {
            return Err(Error::InvalidInput(
                "kind must contain single-line printable characters without control or bidi characters".into(),
            ));
        }
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(Error::InvalidInput("kind cannot be empty".into()));
        }
        if trimmed.chars().count() > KIND_MAX_CHARS {
            return Err(Error::InvalidInput(format!(
                "kind is longer than {KIND_MAX_CHARS} characters"
            )));
        }

        let parsed = match trimmed.split_once('/') {
            None => match trimmed.to_ascii_lowercase().as_str() {
                "person" => ClientKind::Person(None),
                "agent" | "chat" => ClientKind::Agent(None),
                "org" => ClientKind::AgentOrg(None),
                "system" => ClientKind::System(None),
                _ => ClientKind::Custom(trimmed.to_string()),
            },
            Some((head, rest)) => {
                let head_lc = head.to_ascii_lowercase();
                match head_lc.as_str() {
                    "person" => {
                        let sub = rest.trim();
                        if sub.is_empty() {
                            return Err(Error::InvalidInput(
                                "kind subtype after 'person/' cannot be empty".into(),
                            ));
                        }
                        ClientKind::Person(Some(sub.to_string()))
                    }
                    "org" => {
                        let sub = rest.trim();
                        if sub.is_empty() {
                            return Err(Error::InvalidInput(
                                "kind subtype after 'org/' cannot be empty".into(),
                            ));
                        }
                        ClientKind::AgentOrg(Some(sub.to_string()))
                    }
                    "agent" | "chat" => {
                        let sub = rest.trim();
                        if sub.is_empty() {
                            return Err(Error::InvalidInput(format!(
                                "kind subtype after '{head_lc}/' cannot be empty"
                            )));
                        }
                        if sub.eq_ignore_ascii_case("org") {
                            ClientKind::AgentOrg(None)
                        } else if let Some((sub_head, sub_rest)) = sub.split_once('/') {
                            if sub_head.eq_ignore_ascii_case("org") {
                                let inner = sub_rest.trim();
                                if inner.is_empty() {
                                    return Err(Error::InvalidInput(format!(
                                        "kind subtype after '{head_lc}/org/' cannot be empty"
                                    )));
                                }
                                ClientKind::AgentOrg(Some(inner.to_string()))
                            } else {
                                ClientKind::Agent(Some(sub.to_string()))
                            }
                        } else {
                            ClientKind::Agent(Some(sub.to_string()))
                        }
                    }
                    "system" => {
                        let sub = rest.trim();
                        if sub.is_empty() {
                            return Err(Error::InvalidInput(
                                "kind subtype after 'system/' cannot be empty".into(),
                            ));
                        }
                        ClientKind::System(Some(sub.to_string()))
                    }
                    _ => ClientKind::Custom(trimmed.to_string()),
                }
            }
        };

        if parsed.as_canonical_str().chars().count() > KIND_MAX_CHARS {
            return Err(Error::InvalidInput(format!(
                "kind is longer than {KIND_MAX_CHARS} characters"
            )));
        }
        Ok(parsed)
    }

    /// Canonical wire string for Mail hub 2.8.0+ (`client_kinds` feature).
    pub fn as_canonical_str(&self) -> String {
        match self {
            ClientKind::Person(None) => "person".to_string(),
            ClientKind::Person(Some(s)) => format!("person/{s}"),
            ClientKind::Agent(None) => "agent".to_string(),
            ClientKind::Agent(Some(s)) => format!("agent/{s}"),
            ClientKind::AgentOrg(None) => "agent/org".to_string(),
            ClientKind::AgentOrg(Some(s)) => format!("agent/org/{s}"),
            ClientKind::System(None) => "system".to_string(),
            ClientKind::System(Some(s)) => format!("system/{s}"),
            ClientKind::Custom(s) => s.clone(),
        }
    }

    /// Validate that this constructed enum value also meets hub wire rules.
    pub fn validate(&self) -> Result<String> {
        let canonical = self.as_canonical_str();
        let reparsed = Self::parse(&canonical)?;
        Ok(reparsed.as_canonical_str())
    }

    /// Top-level built-in base (`"person"`, `"agent"`, `"system"`), or `None` for custom kinds.
    pub fn base_kind(&self) -> Option<&'static str> {
        match self {
            ClientKind::Person(_) => Some("person"),
            ClientKind::Agent(_) | ClientKind::AgentOrg(_) => Some("agent"),
            ClientKind::System(_) => Some("system"),
            ClientKind::Custom(_) => None,
        }
    }

    /// Negotiate the wire `kind` field value for a hub based on whether it advertises `client_kinds`.
    pub fn wire_for_hub(
        &self,
        supports_client_kinds: bool,
        allow_legacy_fallback: bool,
        hub_version: Option<String>,
    ) -> Result<Option<String>> {
        let canonical = self.validate()?;
        if supports_client_kinds {
            return Ok(Some(canonical));
        }
        match self {
            ClientKind::Person(None) => Ok(Some("person".to_string())),
            ClientKind::Agent(None) => Ok(Some("chat".to_string())),
            ClientKind::AgentOrg(None) => Ok(None),
            ClientKind::Person(Some(_)) if allow_legacy_fallback => Ok(Some("person".to_string())),
            ClientKind::Agent(Some(_)) if allow_legacy_fallback => Ok(Some("chat".to_string())),
            ClientKind::AgentOrg(Some(_)) | ClientKind::System(_) | ClientKind::Custom(_)
                if allow_legacy_fallback =>
            {
                Ok(None)
            }
            _ => Err(Error::UnsupportedFeature {
                feature: "client_kinds",
                hub_version,
            }),
        }
    }
}

impl std::fmt::Display for ClientKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.as_canonical_str())
    }
}

impl std::str::FromStr for ClientKind {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

impl Serialize for ClientKind {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.as_canonical_str())
    }
}

impl<'de> Deserialize<'de> for ClientKind {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}
