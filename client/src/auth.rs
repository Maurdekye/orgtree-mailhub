//! Identities, redacted zeroizing secrets, slug validation, and single/multiplexed authentication.

use std::collections::HashSet;

use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zeroize::{Zeroize, ZeroizeOnDrop};

use crate::error::{Error, Result};

/// Validate a Mail hub address slug: `^[a-z0-9][a-z0-9._-]{0,127}$`.
pub fn valid_slug(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && b.len() <= 128
        && (b[0].is_ascii_lowercase() || b[0].is_ascii_digit())
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'.' | b'_' | b'-'))
}

/// Validated Mail hub address slug.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Slug(String);

impl Slug {
    pub fn parse(raw: impl Into<String>) -> Result<Self> {
        let s = raw.into();
        if !valid_slug(&s) {
            return Err(Error::InvalidInput(format!(
                "invalid hub slug '{s}': must match ^[a-z0-9][a-z0-9._-]{{0,127}}$"
            )));
        }
        Ok(Self(s))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for Slug {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for Slug {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Hub shared secret: redacted in `Debug`/`Display`, constant-time compared, and zeroed on drop.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct Secret(String);

impl Secret {
    pub fn new(raw: impl Into<String>) -> Result<Self> {
        let s = raw.into();
        if s.is_empty() {
            return Err(Error::InvalidInput("secret cannot be empty".into()));
        }
        if !s.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
            return Err(Error::InvalidInput(
                "secret must contain printable ASCII characters without spaces or control chars"
                    .into(),
            ));
        }
        Ok(Self(s))
    }

    /// Generate a cryptographically random 256-bit (64 lowercase hex char) secret.
    pub fn generate() -> Self {
        let mut bytes = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut bytes);
        let s = hex::encode(bytes);
        bytes.zeroize();
        Self(s)
    }

    /// Explicitly expose the raw secret for owner-only local persistence. Never log this value.
    pub fn expose_secret(&self) -> &str {
        &self.0
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

impl PartialEq for Secret {
    fn eq(&self, other: &Self) -> bool {
        ct_eq(self.0.as_bytes(), other.0.as_bytes())
    }
}

impl Eq for Secret {}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secret([REDACTED])")
    }
}

impl std::fmt::Display for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[REDACTED]")
    }
}

fn sanitize_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut prev_dash = false;
    for ch in raw.chars() {
        let c = ch.to_ascii_lowercase();
        if c.is_ascii_lowercase() || c.is_ascii_digit() {
            out.push(c);
            prev_dash = false;
        } else if !prev_dash && !out.is_empty() {
            out.push('-');
            prev_dash = true;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    out
}

/// One Mail hub identity: validated slug + shared secret.
#[derive(Clone, PartialEq, Eq)]
pub struct Identity {
    slug: Slug,
    secret: Secret,
}

impl Identity {
    /// Generate a fresh 256-bit secret and slug `<label>.<fp[..6]>` (or `<label>.<owner>.<fp[..6]>`).
    pub fn generate(label: &str, owner: Option<&str>) -> Result<Self> {
        let lbl = sanitize_segment(label);
        if lbl.is_empty() {
            return Err(Error::InvalidInput(
                "identity label must contain at least one ASCII letter or digit".into(),
            ));
        }
        let secret = Secret::generate();
        let fp = hex::encode(Sha256::digest(secret.as_str().as_bytes()));
        let suffix = &fp[..6];
        let raw_slug = match owner {
            Some(o) => {
                let own = sanitize_segment(o);
                if own.is_empty() {
                    return Err(Error::InvalidInput(
                        "identity owner must contain at least one ASCII letter or digit".into(),
                    ));
                }
                format!("{lbl}.{own}.{suffix}")
            }
            None => format!("{lbl}.{suffix}"),
        };
        let slug = Slug::parse(raw_slug)?;
        Ok(Self { slug, secret })
    }

    /// Construct an identity from an existing slug and shared secret.
    pub fn from_parts(slug: impl Into<String>, secret: impl Into<String>) -> Result<Self> {
        let slug = Slug::parse(slug)?;
        let secret = Secret::new(secret)?;
        Ok(Self { slug, secret })
    }

    pub fn slug(&self) -> &str {
        self.slug.as_str()
    }

    pub fn slug_typed(&self) -> &Slug {
        &self.slug
    }

    pub fn secret(&self) -> &Secret {
        &self.secret
    }

    /// Full 64-character lowercase hex SHA-256 fingerprint of the secret.
    pub fn fingerprint(&self) -> String {
        hex::encode(Sha256::digest(self.secret.as_str().as_bytes()))
    }

    /// Domain-separated opaque `picture_owner` token matching `hub/src/api/pictures.rs::owner_token`.
    pub fn picture_owner(&self) -> String {
        let fp = self.fingerprint();
        hex::encode(Sha256::digest(
            format!("orgtree-picture-owner-v1\0{}\0{fp}", self.slug.as_str()).as_bytes(),
        ))
    }

    pub(crate) fn auth_pair(&self) -> String {
        format!("{}:{}", self.slug.as_str(), self.secret.as_str())
    }
}

impl std::fmt::Debug for Identity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Identity")
            .field("slug", &self.slug.as_str())
            .field("secret", &"[REDACTED]")
            .finish()
    }
}

/// Authentication credentials presented in `X-Org-Auth`.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Auth {
    /// Single identity (`<slug>:<secret>`).
    Shared(Identity),
    /// Multiple identities multiplexed in one space-separated `X-Org-Auth` header (Orgtree multi-org).
    Multiplex(Vec<Identity>),
}

impl Auth {
    /// Validate and construct multiplexed multi-identity credentials (non-empty, distinct slugs).
    pub fn multiplex(identities: Vec<Identity>) -> Result<Self> {
        if identities.is_empty() {
            return Err(Error::InvalidInput(
                "multiplex auth requires at least one identity".into(),
            ));
        }
        let mut seen = HashSet::with_capacity(identities.len());
        for id in &identities {
            if !seen.insert(id.slug()) {
                return Err(Error::InvalidInput(format!(
                    "duplicate slug '{}' in multiplex auth",
                    id.slug()
                )));
            }
        }
        Ok(Self::Multiplex(identities))
    }

    /// Return all slugs represented by this credential set.
    pub fn slugs(&self) -> Vec<&str> {
        match self {
            Auth::Shared(id) => vec![id.slug()],
            Auth::Multiplex(ids) => ids.iter().map(Identity::slug).collect(),
        }
    }

    /// Return the sole slug if exactly one identity is configured.
    pub fn sole_slug(&self) -> Option<&str> {
        match self {
            Auth::Shared(id) => Some(id.slug()),
            Auth::Multiplex(ids) if ids.len() == 1 => Some(ids[0].slug()),
            Auth::Multiplex(_) => None,
        }
    }

    /// Render the raw `X-Org-Auth` header value (`<slug>:<secret>[ ...]`). Never log this string.
    pub fn header_value(&self) -> Result<String> {
        match self {
            Auth::Shared(id) => Ok(id.auth_pair()),
            Auth::Multiplex(ids) => {
                if ids.is_empty() {
                    return Err(Error::InvalidInput(
                        "multiplex auth contains no identities".into(),
                    ));
                }
                let mut parts = Vec::with_capacity(ids.len());
                for id in ids {
                    parts.push(id.auth_pair());
                }
                Ok(parts.join(" "))
            }
        }
    }

    /// Render the `X-Org-Auth` header for a single specific slug contained in this credential set.
    pub fn header_for_slug(&self, slug: &str) -> Result<String> {
        match self {
            Auth::Shared(id) if id.slug() == slug => Ok(id.auth_pair()),
            Auth::Multiplex(ids) => ids
                .iter()
                .find(|id| id.slug() == slug)
                .map(Identity::auth_pair)
                .ok_or_else(|| {
                    Error::InvalidInput(format!("slug '{slug}' is not present in auth credentials"))
                }),
            _ => Err(Error::InvalidInput(format!(
                "slug '{slug}' is not present in auth credentials"
            ))),
        }
    }

    /// Opaque SHA-256 digest of the active credentials, used to detect auth-set changes without storing raw secrets.
    pub fn auth_fingerprint(&self) -> String {
        let mut h = Sha256::new();
        h.update(b"orgtree-client-auth-v1\0");
        match self {
            Auth::Shared(id) => {
                h.update(id.slug().as_bytes());
                h.update(b":");
                h.update(id.fingerprint().as_bytes());
            }
            Auth::Multiplex(ids) => {
                let mut pairs: Vec<(&str, String)> =
                    ids.iter().map(|i| (i.slug(), i.fingerprint())).collect();
                pairs.sort_by(|a, b| a.0.cmp(b.0));
                for (slug, fp) in pairs {
                    h.update(slug.as_bytes());
                    h.update(b":");
                    h.update(fp.as_bytes());
                    h.update(b"\0");
                }
            }
        }
        hex::encode(h.finalize())
    }
}

impl std::fmt::Debug for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Auth::Shared(id) => f.debug_tuple("Auth::Shared").field(id).finish(),
            Auth::Multiplex(ids) => f.debug_tuple("Auth::Multiplex").field(ids).finish(),
        }
    }
}
