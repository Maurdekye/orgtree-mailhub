//! Wire DTOs for Mail hub 2.10.0 (`secure_hubs`) invite redemption and
//! Mail hub 2.10.1 shareable `.mailhub-invite` files.

use serde_json::{json, Value};
use url::Url;

use crate::auth::Secret;
use crate::error::{Error, Result};

/// Canonical `format` identifier for `.mailhub-invite` v1 JSON files.
pub const INVITE_FILE_FORMAT: &str = "orgtree-mailhub-invite";
/// Supported `.mailhub-invite` schema version.
pub const INVITE_FILE_VERSION: u32 = 1;
/// Hard byte cap for an invite file (16 KiB).
pub const INVITE_FILE_MAX_BYTES: usize = 16 * 1024;
/// Maximum number of hub URLs carried in a single invite file.
pub const INVITE_FILE_MAX_HUBS: usize = 8;
/// Maximum length of a single hub URL in an invite file.
pub const INVITE_FILE_MAX_URL_LEN: usize = 255;
/// Maximum length of an `mhi1_...` invite code.
pub const INVITE_CODE_MAX_LEN: usize = 256;

/// Fresh `member` hub access token returned once by `POST /api/tokens/redeem`.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RedeemedToken {
    pub id: String,
    pub token: Secret,
    pub token_hint: String,
    pub label: String,
    pub kind: String,
    pub expires_at: Option<String>,
}

impl std::fmt::Debug for RedeemedToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedeemedToken")
            .field("id", &self.id)
            .field("token", &self.token)
            .field("token_hint", &self.token_hint)
            .field("label", &self.label)
            .field("kind", &self.kind)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Parsed shareable `.mailhub-invite` file (or legacy 2.10.0 `invite create --json` output).
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct InviteFile {
    /// Ordered hub URLs embedded by the operator; empty when created without an address.
    pub hubs: Vec<String>,
    /// Secret short-lived invite code (`mhi1_...`), redacted in `Debug` and zeroized on drop.
    pub invite: Secret,
    pub hub_name: Option<String>,
    pub hub_id: Option<String>,
    pub label: Option<String>,
    pub expires_at: Option<String>,
    /// True when parsed from raw `orgtree-mailhub invite create --json` admin output (no `format`).
    pub legacy_admin_json: bool,
}

impl std::fmt::Debug for InviteFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InviteFile")
            .field("hubs", &self.hubs)
            .field("invite", &self.invite)
            .field("hub_name", &self.hub_name)
            .field("hub_id", &self.hub_id)
            .field("label", &self.label)
            .field("expires_at", &self.expires_at)
            .field("legacy_admin_json", &self.legacy_admin_json)
            .finish()
    }
}

impl InviteFile {
    /// Build a validated canonical v1 `.mailhub-invite` value.
    pub fn new(
        invite: impl Into<String>,
        hubs: Vec<String>,
        hub_name: Option<String>,
        hub_id: Option<String>,
        label: Option<String>,
        expires_at: Option<String>,
    ) -> Result<Self> {
        let code = validate_invite_code(&invite.into())?;
        let mut clean_hubs = Vec::new();
        for raw in hubs {
            let u = validate_invite_hub_url(&raw)?;
            if !clean_hubs.contains(&u) {
                if clean_hubs.len() >= INVITE_FILE_MAX_HUBS {
                    return Err(Error::InvalidInput(format!(
                        "invite file may contain at most {INVITE_FILE_MAX_HUBS} hub addresses"
                    )));
                }
                clean_hubs.push(u);
            }
        }
        Ok(Self {
            hubs: clean_hubs,
            invite: Secret::new(code)?,
            hub_name: non_empty_trimmed(hub_name),
            hub_id: non_empty_trimmed(hub_id),
            label: non_empty_trimmed(label),
            expires_at: non_empty_trimmed(expires_at),
            legacy_admin_json: false,
        })
    }

    /// Parse a `.mailhub-invite` v1 JSON file (or legacy 2.10.0 `invite create --json` output).
    pub fn parse_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > INVITE_FILE_MAX_BYTES {
            return Err(Error::InvalidInput(format!(
                "invite file is too large (max {INVITE_FILE_MAX_BYTES} bytes)"
            )));
        }
        let text = std::str::from_utf8(bytes)
            .map_err(|_| Error::InvalidInput("invite file is not valid UTF-8".into()))?;
        let text = text.strip_prefix('\u{feff}').unwrap_or(text);
        let val: Value = serde_json::from_str(text)
            .map_err(|e| Error::InvalidInput(format!("invite file is not valid JSON: {e}")))?;
        let obj = val
            .as_object()
            .ok_or_else(|| Error::InvalidInput("invite file must be a JSON object".into()))?;

        let legacy_admin_json = match obj.get("format") {
            Some(Value::String(fmt)) => {
                if fmt != INVITE_FILE_FORMAT {
                    return Err(Error::InvalidInput(format!(
                        "unsupported invite file format {fmt:?}"
                    )));
                }
                let ver = obj
                    .get("version")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| Error::InvalidInput("invite file is missing numeric version".into()))?;
                if ver > u64::from(INVITE_FILE_VERSION) {
                    return Err(Error::InvalidInput(format!(
                        "this invite file uses newer version {ver} — update the app to open it"
                    )));
                }
                if ver < 1 {
                    return Err(Error::InvalidInput(format!(
                        "invalid invite file version {ver}"
                    )));
                }
                false
            }
            Some(_) => {
                return Err(Error::InvalidInput("invite file 'format' must be a string".into()));
            }
            None => {
                if obj.contains_key("version") {
                    return Err(Error::InvalidInput(
                        "invite file has 'version' without 'format'".into(),
                    ));
                }
                true
            }
        };

        let raw_invite = obj
            .get("invite")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::InvalidInput("invite file is missing 'invite' code".into()))?;
        let code = validate_invite_code(raw_invite)?;

        let mut hubs = Vec::new();
        if !legacy_admin_json {
            if let Some(hubs_val) = obj.get("hubs") {
                if !hubs_val.is_null() {
                    let arr = hubs_val.as_array().ok_or_else(|| {
                        Error::InvalidInput("invite file 'hubs' must be an array of URLs".into())
                    })?;
                    for item in arr {
                        let s = item.as_str().ok_or_else(|| {
                            Error::InvalidInput("each entry in 'hubs' must be a string URL".into())
                        })?;
                        let u = validate_invite_hub_url(s)?;
                        if !hubs.contains(&u) {
                            if hubs.len() >= INVITE_FILE_MAX_HUBS {
                                return Err(Error::InvalidInput(format!(
                                    "invite file may contain at most {INVITE_FILE_MAX_HUBS} hub addresses"
                                )));
                            }
                            hubs.push(u);
                        }
                    }
                }
            } else if let Some(single) = obj.get("hub").and_then(Value::as_str) {
                if !single.trim().is_empty() {
                    hubs.push(validate_invite_hub_url(single)?);
                }
            }
        }

        Ok(Self {
            hubs,
            invite: Secret::new(code)?,
            hub_name: if legacy_admin_json {
                None
            } else {
                opt_str(obj, "hub_name")?
            },
            hub_id: if legacy_admin_json {
                None
            } else {
                opt_str(obj, "hub_id")?
            },
            label: opt_str(obj, "label")?,
            expires_at: opt_str(obj, "expires_at")?,
            legacy_admin_json,
        })
    }

    /// Serialize as pretty-printed canonical v1 `.mailhub-invite` JSON.
    pub fn to_json_pretty(&self) -> Result<String> {
        let mut obj = serde_json::Map::new();
        obj.insert("format".into(), json!(INVITE_FILE_FORMAT));
        obj.insert("version".into(), json!(INVITE_FILE_VERSION));
        if !self.hubs.is_empty() {
            obj.insert("hubs".into(), json!(self.hubs));
        }
        obj.insert("invite".into(), json!(self.invite.expose_secret()));
        if let Some(ref name) = self.hub_name {
            obj.insert("hub_name".into(), json!(name));
        }
        if let Some(ref id) = self.hub_id {
            obj.insert("hub_id".into(), json!(id));
        }
        if let Some(ref label) = self.label {
            obj.insert("label".into(), json!(label));
        }
        if let Some(ref exp) = self.expires_at {
            obj.insert("expires_at".into(), json!(exp));
        }
        let mut s = serde_json::to_string_pretty(&Value::Object(obj))
            .map_err(|e| Error::InvalidInput(format!("failed to serialize invite file: {e}")))?;
        s.push('\n');
        Ok(s)
    }
}

fn non_empty_trimmed(v: Option<String>) -> Option<String> {
    v.and_then(|s| {
        let t = s.trim();
        (!t.is_empty()).then(|| t.to_string())
    })
}

fn opt_str(obj: &serde_json::Map<String, Value>, key: &str) -> Result<Option<String>> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            let t = s.trim();
            Ok((!t.is_empty()).then(|| t.to_string()))
        }
        Some(_) => Err(Error::InvalidInput(format!("invite file '{key}' must be a string"))),
    }
}

fn validate_invite_code(raw: &str) -> Result<String> {
    let s = raw.trim();
    if !s.starts_with("mhi1_")
        || s.len() <= "mhi1_".len()
        || s.len() > INVITE_CODE_MAX_LEN
        || !s.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err(Error::InvalidInput(
            "invite code must be a single-line printable mhi1_... value".into(),
        ));
    }
    Ok(s.to_string())
}

fn validate_invite_hub_url(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > INVITE_FILE_MAX_URL_LEN {
        return Err(Error::InvalidInput(format!(
            "hub URL must be 1-{INVITE_FILE_MAX_URL_LEN} characters"
        )));
    }
    if trimmed.bytes().any(|b| b.is_ascii_whitespace() || b.is_ascii_control()) {
        return Err(Error::InvalidInput(
            "hub URL must not contain whitespace or control characters".into(),
        ));
    }
    let u = Url::parse(trimmed)
        .map_err(|e| Error::InvalidInput(format!("invalid hub URL {trimmed:?}: {e}")))?;
    if !matches!(u.scheme(), "http" | "https") {
        return Err(Error::InvalidInput(format!(
            "hub URL must use http:// or https://, got {:?}",
            u.scheme()
        )));
    }
    if u.host_str().is_none_or(str::is_empty) {
        return Err(Error::InvalidInput("hub URL has no host".into()));
    }
    if !u.username().is_empty() || u.password().is_some() {
        return Err(Error::InvalidInput(
            "hub URL must not contain embedded credentials".into(),
        ));
    }
    if u.query().is_some() || u.fragment().is_some() {
        return Err(Error::InvalidInput(
            "hub URL must not contain a query string or fragment".into(),
        ));
    }
    let normalized = u.as_str().trim_end_matches('/').to_string();
    if normalized.len() > INVITE_FILE_MAX_URL_LEN {
        return Err(Error::InvalidInput(format!(
            "hub URL must be at most {INVITE_FILE_MAX_URL_LEN} characters"
        )));
    }
    Ok(normalized)
}
