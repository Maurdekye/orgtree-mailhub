//! Normalized Mail hub address parsing, port discovery candidates, and WebSocket URL derivation.

use serde::{Deserialize, Serialize};

use crate::error::Result;

/// Default Mail hub port when an `http` URL specifies none.
pub const DEFAULT_PORT: u16 = 7370;

/// Discovery order for a bare host without scheme or port: main port, Docker door, native door.
pub const DISCOVERY_PORTS: [u16; 3] = [DEFAULT_PORT, 7378, 7371];

/// Normalized base URL of a Mail hub (`http://host:port` or `https://host[:port][/prefix]`).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct HubAddress(String);

impl HubAddress {
    /// Parse and normalize a hub URL or host string.
    pub fn parse(_input: &str) -> Result<Self> {
        todo!("implement HubAddress::parse")
    }

    /// Expand a bare host (no scheme, no port, no path) into discovery candidates:
    /// `http://<host>:7370`, `:7378`, `:7371`, and `https://<host>`.
    pub fn candidates(_input: &str) -> Result<Vec<Self>> {
        todo!("implement HubAddress::candidates")
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn join(&self, path: &str) -> String {
        format!("{}{}", self.0, path)
    }

    /// Derive the WebSocket stream endpoint (`http` -> `ws`, `https` -> `wss`, appending `/api/stream`).
    pub fn stream_url(&self) -> String {
        todo!("implement HubAddress::stream_url")
    }
}

impl std::fmt::Display for HubAddress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::str::FromStr for HubAddress {
    type Err = crate::error::Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}
