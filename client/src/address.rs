//! Normalized Mail hub address parsing, port discovery candidates, and WebSocket URL derivation.

use serde::{Deserialize, Serialize};
use url::Url;

use crate::error::{Error, Result};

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
    pub fn parse(input: &str) -> Result<Self> {
        let mut a = input.trim().trim_end_matches('/').to_owned();
        if a.is_empty() {
            return Err(Error::InvalidInput("hub address cannot be empty".into()));
        }
        if !a.contains("://") {
            a = format!("http://{a}");
        }
        let mut u = Url::parse(&a)
            .map_err(|e| Error::InvalidInput(format!("not a valid hub address: {e}")))?;
        match u.scheme() {
            "http" | "https" => {}
            s => {
                return Err(Error::InvalidInput(format!(
                    "unsupported hub URL scheme '{s}': use http or https"
                )));
            }
        }
        if u.host_str().is_none_or(str::is_empty) {
            return Err(Error::InvalidInput("hub address has no host".into()));
        }
        if !u.username().is_empty() || u.password().is_some() {
            return Err(Error::InvalidInput(
                "hub address must not embed credentials".into(),
            ));
        }
        if u.query().is_some() || u.fragment().is_some() {
            return Err(Error::InvalidInput(
                "hub address must not contain a query string or fragment".into(),
            ));
        }
        // Preserve explicit :80 (Url drops scheme default ports), otherwise default http to :7370.
        if u.scheme() == "http" && u.port().is_none() && !has_port(&a) {
            let _ = u.set_port(Some(DEFAULT_PORT));
        }
        Ok(Self(u.as_str().trim_end_matches('/').to_owned()))
    }

    /// Expand a bare host (no scheme, no port, no path) into discovery candidates:
    /// `http://<host>:7370`, `:7378`, `:7371`, and `https://<host>`.
    pub fn candidates(input: &str) -> Result<Vec<Self>> {
        let typed = Self::parse(input)?;
        let t = input.trim().trim_end_matches('/');
        let authority = t.split(['/', '?', '#']).next().unwrap_or("");
        if t.contains("://") || has_port(t) || authority.len() != t.len() {
            return Ok(vec![typed]);
        }
        let mut all: Vec<Self> = DISCOVERY_PORTS
            .iter()
            .map(|p| Self::parse(&format!("http://{authority}:{p}")))
            .collect::<Result<_>>()?;
        all.push(Self::parse(&format!("https://{authority}"))?);
        Ok(all)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn join(&self, path: &str) -> String {
        format!("{}{}", self.0, path)
    }

    /// Derive the WebSocket stream endpoint (`http` -> `ws`, `https` -> `wss`, appending `/api/stream`).
    pub fn stream_url(&self) -> String {
        let base = self.0.trim_end_matches('/');
        let swapped = if let Some(rest) = base.strip_prefix("https://") {
            format!("wss://{rest}")
        } else if let Some(rest) = base.strip_prefix("http://") {
            format!("ws://{rest}")
        } else {
            base.to_string()
        };
        format!("{swapped}/api/stream")
    }
}

/// True when `addr` explicitly names a port (`host:8000`, `http://[::1]:7371/x`).
fn has_port(addr: &str) -> bool {
    let rest = addr.split_once("://").map_or(addr, |(_, r)| r);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    authority.rsplit_once(':').is_some_and(|(h, p)| {
        !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()) && !h.ends_with(':')
    })
}

impl std::fmt::Display for HubAddress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::str::FromStr for HubAddress {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}
