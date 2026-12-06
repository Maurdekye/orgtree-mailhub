//! Symmetric client kinds matching `hub/src/kinds.rs` plus the planned `system` base kind.

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::Result;

/// Maximum length of a client kind string in Unicode scalar characters.
pub const KIND_MAX_CHARS: usize = 64;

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
    pub fn parse(_raw: &str) -> Result<Self> {
        todo!("implement ClientKind::parse")
    }

    /// Canonical wire string for Mail hub 2.8.0+ (`client_kinds` feature).
    pub fn as_canonical_str(&self) -> String {
        todo!("implement ClientKind::as_canonical_str")
    }

    /// Top-level built-in base (`"person"`, `"agent"`, `"system"`), or `None` for custom kinds.
    pub fn base_kind(&self) -> Option<&'static str> {
        todo!("implement ClientKind::base_kind")
    }

    /// Negotiate the wire `kind` field value for a hub based on whether it advertises `client_kinds`.
    ///
    /// - When `supports_client_kinds` is `true`, always sends `Some(self.as_canonical_str())`.
    /// - When `false`:
    ///   - `Person(None)` -> `Ok(Some("person"))`
    ///   - `Agent(None)` -> `Ok(Some("chat"))`
    ///   - `AgentOrg(None)` -> `Ok(None)` (omitted; defaults to `"org"` on older hubs)
    ///   - Non-legacy kinds (`System`, `Custom`, or any subtype) return `Err(Error::UnsupportedFeature)`
    ///     unless `allow_legacy_fallback` is `true`, in which case they downgrade cleanly to their
    ///     legacy wire base (`"person"`, `"chat"`, or omitted for `AgentOrg`/`System`/`Custom`).
    pub fn wire_for_hub(
        &self,
        _supports_client_kinds: bool,
        _allow_legacy_fallback: bool,
        _hub_version: Option<String>,
    ) -> Result<Option<String>> {
        todo!("implement ClientKind::wire_for_hub")
    }
}

impl std::fmt::Display for ClientKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.as_canonical_str())
    }
}

impl std::str::FromStr for ClientKind {
    type Err = crate::error::Error;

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
