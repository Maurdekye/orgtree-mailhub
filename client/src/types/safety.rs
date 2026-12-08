//! Blocking and lockdown safety wire types (Mail hub 2.6.0+).

use serde::{Deserialize, Serialize};

/// Response from `GET /api/blocks` and `POST /api/blocks`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct BlocksResponse {
    #[serde(default)]
    pub blocked: Vec<String>,
}

/// How another address's lockdown appears to the viewer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LockView {
    Open,
    Closed,
}

/// An allow-list item sent in `POST /api/lockdown` or `POST /api/register { lockdown }`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LockdownAllowInput {
    /// Allow by hub address alone (follows the address through key/registration turnover).
    Address(String),
    /// Require `owner` (`picture_owner` token) to hold `address` at listing time.
    WithOwner { address: String, owner: String },
}

impl LockdownAllowInput {
    pub fn address(addr: impl Into<String>) -> Self {
        Self::Address(addr.into())
    }

    pub fn with_owner(addr: impl Into<String>, owner: impl Into<String>) -> Self {
        Self::WithOwner {
            address: addr.into(),
            owner: owner.into(),
        }
    }

    pub(crate) fn to_json(&self) -> serde_json::Value {
        match self {
            Self::Address(a) => serde_json::Value::String(a.clone()),
            Self::WithOwner { address, owner } => serde_json::json!({
                "address": address,
                "owner": owner,
            }),
        }
    }
}

/// Request payload for `POST /api/lockdown` (and optional `lockdown` on `POST /api/register`).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct LockdownPolicy {
    pub on: bool,
    /// `Some(list)` replaces the allow list; `None` preserves the existing allow list when `on == true`.
    pub allow: Option<Vec<LockdownAllowInput>>,
    pub rev: Option<i64>,
    pub slug: Option<String>,
}

impl LockdownPolicy {
    pub fn on() -> Self {
        Self {
            on: true,
            allow: None,
            rev: None,
            slug: None,
        }
    }

    pub fn off() -> Self {
        Self {
            on: false,
            allow: None,
            rev: None,
            slug: None,
        }
    }

    pub fn allow(mut self, entries: impl IntoIterator<Item = LockdownAllowInput>) -> Self {
        self.allow = Some(entries.into_iter().collect());
        self
    }

    pub fn rev(mut self, rev: i64) -> Self {
        self.rev = Some(rev);
        self
    }

    pub fn slug(mut self, slug: impl Into<String>) -> Self {
        self.slug = Some(slug.into());
        self
    }

    pub(crate) fn to_json_body(&self, include_slug: bool) -> serde_json::Map<String, serde_json::Value> {
        let mut map = serde_json::Map::new();
        map.insert("on".into(), serde_json::Value::Bool(self.on));
        if let Some(allow) = &self.allow {
            map.insert(
                "allow".into(),
                serde_json::Value::Array(allow.iter().map(LockdownAllowInput::to_json).collect()),
            );
        }
        if let Some(rev) = self.rev {
            map.insert("rev".into(), serde_json::Value::Number(rev.into()));
        }
        if include_slug {
            if let Some(slug) = &self.slug {
                map.insert("slug".into(), serde_json::Value::String(slug.clone()));
            }
        }
        map
    }
}

/// Full allow-list row returned by `GET /api/lockdown` and `POST /api/lockdown`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct LockdownAllowEntry {
    pub address: String,
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub counts: bool,
}

/// Full lockdown state returned by `GET /api/lockdown`, `POST /api/lockdown`, and `POST /api/register`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct LockdownState {
    pub on: bool,
    #[serde(default)]
    pub since: Option<String>,
    #[serde(default)]
    pub rev: Option<i64>,
    #[serde(default)]
    pub allow: Vec<LockdownAllowEntry>,
}

/// Compact lockdown mirror returned in `/api/sync` and `/api/poll`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct LockdownSummary {
    pub on: bool,
    #[serde(default)]
    pub since: Option<String>,
    #[serde(default)]
    pub rev: Option<i64>,
    #[serde(default)]
    pub allow: Vec<String>,
}
