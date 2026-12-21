//! Dormant pure ingress, parser, credential-verification, and wire codec
//! primitives for `mailhub.account_observation.v1` (Slice A).
//!
//! No endpoint registration, dispatch wiring, auth-cache mutation, database
//! I/O, or capability advertisement lives here. Every secret-bearing type
//! redacts its secret material in `Debug`, and every syntax/schema error stays
//! strictly `400`/`413` rather than `401`.

use std::fmt;
use std::io::{self, Write};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use ed25519_dalek::{Signature, VerifyingKey};
use http::{header, HeaderMap, Method, StatusCode};
use orgtree_mailhub_routing::wire::parse_unique;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::api::{mail::valid_slug, pictures::owner_token, sync::DEVICE_ID_MAX};
use crate::auth::{self, CALL_SKEW_MS};
use crate::db::SecretParam;
use crate::tokens::HEADER_NAME;

const SCHEMA_V1: &str = "mailhub.account_observation.v1";
const OBSERVE_PATH: &str = "/api/account/v1/observe";
const OBSERVE_PATH_TRAILING_SLASH: &str = "/api/account/v1/observe/";
const ORG_AUTH_HEADER: &str = "x-org-auth";
const MAX_REQUEST_BYTES: usize = 1_024;
const MAX_RESPONSE_BYTES: usize = 1_024;
const MAX_ORG_AUTH_BYTES: usize = 512;
const HUB_TOKEN_PREFIX: &str = "mht1_";
const HUB_TOKEN_LEN: usize = 48;
const MEMBER_ID_PREFIX: &str = "tok_";
const MEMBER_ID_LEN: usize = 20;
const DEVICE_PREFIX: &str = "dev1.";
const ED25519_PUBKEY_B64_LEN: usize = 43;
const ED25519_SIG_B64_LEN: usize = 86;
const HEX64_LEN: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Purpose {
    Register,
    Revalidate,
}

impl Purpose {
    fn as_str(self) -> &'static str {
        match self {
            Self::Register => "register",
            Self::Revalidate => "revalidate",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        match s {
            "register" => Some(Self::Register),
            "revalidate" => Some(Self::Revalidate),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AuthKind {
    SharedSecret,
    DeviceKey,
}

impl AuthKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::SharedSecret => "shared_secret",
            Self::DeviceKey => "device_key",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        match s {
            "shared_secret" => Some(Self::SharedSecret),
            "device_key" => Some(Self::DeviceKey),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IngressError {
    HubNotSecure,
    HubPolicyNotFixed,
    MethodNotAllowed,
    HubTokenRequired,
    InvalidHubTokenHeader,
    HubTokenInvalid,
    HubTokenRevoked,
    HubTokenExpired,
    HubTokenScope,
    HubTokenRateLimited,
    BodyTooLarge,
    InvalidRequest,
    AccountAuthFailed,
    HubBusyRetry,
    HubStateUnavailable,
}

impl IngressError {
    fn status(self) -> StatusCode {
        match self {
            Self::HubNotSecure
            | Self::HubTokenRequired
            | Self::HubTokenInvalid
            | Self::HubTokenRevoked
            | Self::HubTokenExpired
            | Self::HubTokenScope => StatusCode::FORBIDDEN,
            Self::HubPolicyNotFixed | Self::HubBusyRetry | Self::HubStateUnavailable => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            Self::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            Self::InvalidHubTokenHeader | Self::InvalidRequest => StatusCode::BAD_REQUEST,
            Self::HubTokenRateLimited => StatusCode::TOO_MANY_REQUESTS,
            Self::BodyTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::AccountAuthFailed => StatusCode::UNAUTHORIZED,
        }
    }

    fn code(self) -> &'static str {
        match self {
            Self::HubNotSecure => "hub_not_secure",
            Self::HubPolicyNotFixed => "hub_policy_not_fixed",
            Self::MethodNotAllowed => "method_not_allowed",
            Self::HubTokenRequired => "hub_token_required",
            Self::InvalidHubTokenHeader => "invalid_hub_token_header",
            Self::HubTokenInvalid => "hub_token_invalid",
            Self::HubTokenRevoked => "hub_token_revoked",
            Self::HubTokenExpired => "hub_token_expired",
            Self::HubTokenScope => "hub_token_scope",
            Self::HubTokenRateLimited => "hub_token_rate_limited",
            Self::BodyTooLarge => "body_too_large",
            Self::InvalidRequest => "invalid_request",
            Self::AccountAuthFailed => "account_auth_failed",
            Self::HubBusyRetry => "hub_busy_retry",
            Self::HubStateUnavailable => "hub_state_unavailable",
        }
    }

    fn detail(self) -> &'static str {
        match self {
            Self::HubNotSecure => "hub is not in secure mode",
            Self::HubPolicyNotFixed => "hub security policy is not fixed",
            Self::MethodNotAllowed => "Method Not Allowed",
            Self::HubTokenRequired => "hub access token required",
            Self::InvalidHubTokenHeader => "invalid X-Hub-Token header",
            Self::HubTokenInvalid => "invalid hub access token",
            Self::HubTokenRevoked => "hub access token revoked",
            Self::HubTokenExpired => "hub access token expired",
            Self::HubTokenScope => "member hub access token required",
            Self::HubTokenRateLimited => "too many invalid hub access tokens",
            Self::BodyTooLarge => "request body too large",
            Self::InvalidRequest => "invalid account observation request",
            Self::AccountAuthFailed => "invalid account credentials",
            Self::HubBusyRetry => "hub busy; retry later",
            Self::HubStateUnavailable => "hub state unavailable",
        }
    }

    fn error_json(self) -> Value {
        json!({
            "code": self.code(),
            "detail": self.detail(),
        })
    }

    fn allow_header(self) -> Option<&'static str> {
        matches!(self, Self::MethodNotAllowed).then_some("POST")
    }

    fn is_member_token_hold(self) -> bool {
        matches!(
            self,
            Self::HubTokenRequired
                | Self::HubTokenInvalid
                | Self::HubTokenRevoked
                | Self::HubTokenExpired
                | Self::HubTokenScope
        )
    }
}

#[derive(Clone, PartialEq, Eq)]
struct OrgAuthHeader {
    slug: String,
    secret: String,
}

impl OrgAuthHeader {
    fn slug(&self) -> &str {
        &self.slug
    }

    fn secret(&self) -> &str {
        &self.secret
    }
}

impl fmt::Debug for OrgAuthHeader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrgAuthHeader")
            .field("slug", &self.slug)
            .field("secret", &"[redacted]")
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ObserveRequest {
    request_id: String,
    purpose: Purpose,
    slug: String,
}

struct ParsedIngress {
    token_hash: SecretParam<[u8; 32]>,
    org_auth: OrgAuthHeader,
    request: ObserveRequest,
}

impl fmt::Debug for ParsedIngress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParsedIngress")
            .field("token_hash", &self.token_hash)
            .field("org_auth", &self.org_auth)
            .field("request", &self.request)
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ParsedDeviceAuth<'a> {
    device_id: &'a str,
    unix_ms: i64,
    signature: Signature,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct VerifiedAccount {
    auth_kind: AuthKind,
    device_id: Option<String>,
    owner: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ObservationV1 {
    request_id: String,
    purpose: Purpose,
    hub_id: String,
    member_id: String,
    slug: String,
    owner: String,
    account_incarnation: String,
    auth_kind: AuthKind,
    device_id: Option<String>,
}

struct Remaining(usize);

impl Write for Remaining {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(buf.len())
            .ok_or(io::ErrorKind::WriteZero)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn is_observe_path(path: &str) -> bool {
    path == OBSERVE_PATH
}

fn is_observe_trailing_slash_path(path: &str) -> bool {
    path == OBSERVE_PATH_TRAILING_SLASH
}

fn is_b64url_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'-' || b == b'_'
}

fn is_canonical_lower_hex(s: &str, len: usize) -> bool {
    s.len() == len
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn is_canonical_uuid_non_nil(s: &str) -> bool {
    s.len() == 36
        && s.is_ascii()
        && matches!(
            Uuid::parse_str(s),
            Ok(parsed) if !parsed.is_nil() && parsed.to_string() == s
        )
}

fn is_canonical_uuid_v4(s: &str) -> bool {
    if !is_canonical_uuid_non_nil(s) {
        return false;
    }
    let b = s.as_bytes();
    b[8] == b'-'
        && b[13] == b'-'
        && b[18] == b'-'
        && b[23] == b'-'
        && b[14] == b'4'
        && matches!(b[19], b'8' | b'9' | b'a' | b'b')
}

fn is_canonical_member_id(s: &str) -> bool {
    s.len() == MEMBER_ID_LEN
        && s.starts_with(MEMBER_ID_PREFIX)
        && is_canonical_lower_hex(&s[MEMBER_ID_PREFIX.len()..], 16)
}

/// Strict `device_id` validation matching `api/keys.rs:161` (`1..=64` printable
/// ASCII without spaces or control characters).
fn is_valid_device_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= DEVICE_ID_MAX && s.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

fn sha256_bytes(raw: &str) -> [u8; 32] {
    let d = Sha256::digest(raw.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(&d);
    out
}

fn check_fixed_secure(secure: bool, has_runtime_config_file: bool) -> Result<(), IngressError> {
    if has_runtime_config_file {
        return Err(IngressError::HubPolicyNotFixed);
    }
    if !secure {
        return Err(IngressError::HubNotSecure);
    }
    Ok(())
}

/// Strict `X-Hub-Token` ingress matching F3 `discovery.rs:candidate`:
/// - Any `Sec-WebSocket-Protocol` header -> `400 invalid_hub_token_header`.
/// - Absent `X-Hub-Token` -> `403 hub_token_required`.
/// - Duplicate, non-UTF-8, non-ASCII, whitespace, padding, wrong prefix/length,
///   or non-zero trailing base64url bits -> `400 invalid_hub_token_header`.
fn parse_hub_token_header(headers: &HeaderMap) -> Result<SecretParam<[u8; 32]>, IngressError> {
    if headers.contains_key(header::SEC_WEBSOCKET_PROTOCOL) {
        return Err(IngressError::InvalidHubTokenHeader);
    }
    let mut values = headers.get_all(HEADER_NAME).iter();
    let Some(first) = values.next() else {
        return Err(IngressError::HubTokenRequired);
    };
    if values.next().is_some() {
        return Err(IngressError::InvalidHubTokenHeader);
    }
    let raw = first
        .to_str()
        .map_err(|_| IngressError::InvalidHubTokenHeader)?;
    if raw.len() != HUB_TOKEN_LEN || !raw.starts_with(HUB_TOKEN_PREFIX) {
        return Err(IngressError::InvalidHubTokenHeader);
    }
    let payload = &raw[HUB_TOKEN_PREFIX.len()..];
    if !payload.bytes().all(is_b64url_char) {
        return Err(IngressError::InvalidHubTokenHeader);
    }
    let mut bytes = [0u8; 32];
    if B64.decode_slice(payload, &mut bytes).ok() != Some(bytes.len()) {
        return Err(IngressError::InvalidHubTokenHeader);
    }
    Ok(SecretParam(sha256_bytes(raw)))
}

fn parse_org_auth_bytes(raw: &[u8]) -> Result<OrgAuthHeader, IngressError> {
    if raw.is_empty() || raw.len() > MAX_ORG_AUTH_BYTES {
        return Err(IngressError::InvalidRequest);
    }
    // Printable ASCII only: forbids spaces/tabs/multiplexing, NUL/control bytes,
    // DEL, and latin-1 / non-ASCII bytes.
    if !raw.iter().all(|b| (0x21..=0x7e).contains(b)) {
        return Err(IngressError::InvalidRequest);
    }
    let text = std::str::from_utf8(raw).map_err(|_| IngressError::InvalidRequest)?;
    let (slug, secret) = text.split_once(':').ok_or(IngressError::InvalidRequest)?;
    if !valid_slug(slug) || secret.is_empty() {
        return Err(IngressError::InvalidRequest);
    }
    Ok(OrgAuthHeader {
        slug: slug.to_string(),
        secret: secret.to_string(),
    })
}

/// Strict single-credential `X-Org-Auth` ingress: every syntax, multiplexing,
/// encoding, length, or missing-header defect returns `400 invalid_request`
/// (never `401`).
fn parse_org_auth_header(headers: &HeaderMap) -> Result<OrgAuthHeader, IngressError> {
    let mut values = headers.get_all(ORG_AUTH_HEADER).iter();
    let Some(first) = values.next() else {
        return Err(IngressError::InvalidRequest);
    };
    if values.next().is_some() {
        return Err(IngressError::InvalidRequest);
    }
    parse_org_auth_bytes(first.as_bytes())
}

fn parse_observe_request(body: &[u8]) -> Result<ObserveRequest, IngressError> {
    if body.len() > MAX_REQUEST_BYTES {
        return Err(IngressError::BodyTooLarge);
    }
    let Value::Object(map) = parse_unique(body).map_err(|_| IngressError::InvalidRequest)? else {
        return Err(IngressError::InvalidRequest);
    };
    if map.len() != 3 {
        return Err(IngressError::InvalidRequest);
    }
    let request_id = map
        .get("request_id")
        .and_then(Value::as_str)
        .filter(|s| is_canonical_uuid_v4(s))
        .ok_or(IngressError::InvalidRequest)?;
    let purpose = map
        .get("purpose")
        .and_then(Value::as_str)
        .and_then(Purpose::parse)
        .ok_or(IngressError::InvalidRequest)?;
    let slug = map
        .get("slug")
        .and_then(Value::as_str)
        .filter(|s| valid_slug(s))
        .ok_or(IngressError::InvalidRequest)?;
    Ok(ObserveRequest {
        request_id: request_id.to_string(),
        purpose,
        slug: slug.to_string(),
    })
}

/// Fail-closed pre-DB ingress evaluation in exact r2 §1 order:
/// fixed-secure -> POST -> X-Hub-Token -> X-Org-Auth -> body -> slug match.
fn parse_ingress(
    method: &Method,
    secure: bool,
    has_runtime_config_file: bool,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<ParsedIngress, IngressError> {
    check_fixed_secure(secure, has_runtime_config_file)?;
    if method != Method::POST {
        return Err(IngressError::MethodNotAllowed);
    }
    let token_hash = parse_hub_token_header(headers)?;
    let org_auth = parse_org_auth_header(headers)?;
    let request = parse_observe_request(body)?;
    if org_auth.slug() != request.slug {
        return Err(IngressError::InvalidRequest);
    }
    Ok(ParsedIngress {
        token_hash,
        org_auth,
        request,
    })
}

/// Only post-validated `valid_slug` values reach request logs; untrusted raw
/// `X-Org-Auth` headers never pass through `auth::logged_slugs`.
fn safe_logged_slugs(ingress: Option<&ParsedIngress>) -> Vec<String> {
    match ingress {
        Some(parsed) => vec![parsed.request.slug.clone()],
        None => Vec::new(),
    }
}

/// Strict unpadded `dev1.<device_id>.<unix_ms>.<sig>` parser:
/// - `device_id`: 1..=64 printable ASCII `0x21..=0x7e` (dots allowed via right-split).
/// - `unix_ms`: canonical non-negative decimal `i64` (no leading zeros except `"0"`).
/// - `sig`: exact 86-char unpadded base64url encoding of 64 bytes (zero `=` padding,
///   zero non-zero trailing bits).
fn parse_device_auth_strict(secret: &str) -> Option<ParsedDeviceAuth<'_>> {
    let rest = secret.strip_prefix(DEVICE_PREFIX)?;
    let (head, sig_b64) = rest.rsplit_once('.')?;
    let (device_id, ms_str) = head.rsplit_once('.')?;
    if !is_valid_device_id(device_id) {
        return None;
    }
    if ms_str.is_empty() || ms_str.len() > 19 || !ms_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let unix_ms = ms_str.parse::<i64>().ok()?;
    if unix_ms.to_string() != ms_str {
        return None;
    }
    if sig_b64.len() != ED25519_SIG_B64_LEN || !sig_b64.bytes().all(is_b64url_char) {
        return None;
    }
    let mut sig_bytes = [0u8; 64];
    if B64.decode_slice(sig_b64, &mut sig_bytes).ok() != Some(sig_bytes.len()) {
        return None;
    }
    Some(ParsedDeviceAuth {
        device_id,
        unix_ms,
        signature: Signature::from_bytes(&sig_bytes),
    })
}

/// Strict unpadded 43-char base64url 32-byte Ed25519 public key decoder.
/// Rejects `=` padding and non-zero trailing bits.
fn parse_unpadded_verifying_key_strict(b64: &str) -> Option<VerifyingKey> {
    if b64.len() != ED25519_PUBKEY_B64_LEN || !b64.bytes().all(is_b64url_char) {
        return None;
    }
    let mut bytes = [0u8; 32];
    if B64.decode_slice(b64, &mut bytes).ok() != Some(bytes.len()) {
        return None;
    }
    VerifyingKey::from_bytes(&bytes).ok()
}

fn verify_device_auth_strict(
    slug: &str,
    parsed: &ParsedDeviceAuth<'_>,
    stored_public_key: &str,
    now_ms: i64,
) -> Result<(), IngressError> {
    // Corrupt or padded stored public key fails closed as 503 rather than
    // triggering a false 401 account registration clear.
    let key = parse_unpadded_verifying_key_strict(stored_public_key)
        .ok_or(IngressError::HubStateUnavailable)?;
    let within_skew = now_ms
        .checked_sub(parsed.unix_ms)
        .and_then(i64::checked_abs)
        .is_some_and(|delta| delta <= CALL_SKEW_MS);
    if !within_skew {
        return Err(IngressError::AccountAuthFailed);
    }
    let msg = auth::call_message(slug, parsed.device_id, parsed.unix_ms);
    key.verify_strict(msg.as_bytes(), &parsed.signature)
        .map_err(|_| IngressError::AccountAuthFailed)
}

/// Pure credential verification matching r2 §2 step 3 (`shared_secret` first,
/// then strict unpadded `dev1.`), failing closed with `503` on corrupt DB
/// fingerprint/public_key and uniform `401 account_auth_failed` on bad auth.
fn verify_account_credential_strict(
    slug: &str,
    presented_secret: &str,
    stored_fingerprint: &str,
    shared_key_enabled: bool,
    stored_device_public_key: Option<&str>,
    now_ms: i64,
) -> Result<VerifiedAccount, IngressError> {
    if !valid_slug(slug) || !is_canonical_lower_hex(stored_fingerprint, HEX64_LEN) {
        return Err(IngressError::HubStateUnavailable);
    }
    let presented_fp = auth::fingerprint(presented_secret);
    if shared_key_enabled && auth::ct_eq(stored_fingerprint.as_bytes(), presented_fp.as_bytes()) {
        return Ok(VerifiedAccount {
            auth_kind: AuthKind::SharedSecret,
            device_id: None,
            owner: owner_token(slug, stored_fingerprint),
        });
    }
    let Some(parsed) = parse_device_auth_strict(presented_secret) else {
        return Err(IngressError::AccountAuthFailed);
    };
    let Some(pub_key) = stored_device_public_key else {
        return Err(IngressError::AccountAuthFailed);
    };
    verify_device_auth_strict(slug, &parsed, pub_key, now_ms)?;
    Ok(VerifiedAccount {
        auth_kind: AuthKind::DeviceKey,
        device_id: Some(parsed.device_id.to_string()),
        owner: owner_token(slug, stored_fingerprint),
    })
}

fn validate_observation_v1(obs: &ObservationV1) -> bool {
    let device_ok = match (obs.auth_kind, obs.device_id.as_deref()) {
        (AuthKind::SharedSecret, None) => true,
        (AuthKind::DeviceKey, Some(id)) => is_valid_device_id(id),
        _ => false,
    };
    device_ok
        && is_canonical_uuid_v4(&obs.request_id)
        && is_canonical_uuid_non_nil(&obs.hub_id)
        && is_canonical_member_id(&obs.member_id)
        && valid_slug(&obs.slug)
        && is_canonical_lower_hex(&obs.owner, HEX64_LEN)
        && is_canonical_uuid_v4(&obs.account_incarnation)
}

fn encode_observation_v1(obs: &ObservationV1) -> Result<Vec<u8>, IngressError> {
    if !validate_observation_v1(obs) {
        return Err(IngressError::HubStateUnavailable);
    }
    let doc = json!({
        "schema": SCHEMA_V1,
        "request_id": obs.request_id,
        "purpose": obs.purpose.as_str(),
        "hub_id": obs.hub_id,
        "member_id": obs.member_id,
        "slug": obs.slug,
        "owner": obs.owner,
        "account_incarnation": obs.account_incarnation,
        "auth_kind": obs.auth_kind.as_str(),
        "device_id": obs.device_id,
    });
    if serde_json::to_writer(Remaining(MAX_RESPONSE_BYTES), &doc).is_err() {
        return Err(IngressError::HubStateUnavailable);
    }
    let bytes = serde_json::to_vec(&doc).map_err(|_| IngressError::HubStateUnavailable)?;
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(IngressError::HubStateUnavailable);
    }
    Ok(bytes)
}

fn parse_observation_v1(raw: &[u8]) -> Result<ObservationV1, IngressError> {
    if raw.len() > MAX_RESPONSE_BYTES {
        return Err(IngressError::InvalidRequest);
    }
    let Value::Object(map) = parse_unique(raw).map_err(|_| IngressError::InvalidRequest)? else {
        return Err(IngressError::InvalidRequest);
    };
    if map.len() != 10 {
        return Err(IngressError::InvalidRequest);
    }
    if map.get("schema").and_then(Value::as_str) != Some(SCHEMA_V1) {
        return Err(IngressError::InvalidRequest);
    }
    let req_str = |key: &str| -> Result<String, IngressError> {
        map.get(key)
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or(IngressError::InvalidRequest)
    };
    let purpose = map
        .get("purpose")
        .and_then(Value::as_str)
        .and_then(Purpose::parse)
        .ok_or(IngressError::InvalidRequest)?;
    let auth_kind = map
        .get("auth_kind")
        .and_then(Value::as_str)
        .and_then(AuthKind::parse)
        .ok_or(IngressError::InvalidRequest)?;
    let device_id = match map.get("device_id") {
        Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        _ => return Err(IngressError::InvalidRequest),
    };
    let obs = ObservationV1 {
        request_id: req_str("request_id")?,
        purpose,
        hub_id: req_str("hub_id")?,
        member_id: req_str("member_id")?,
        slug: req_str("slug")?,
        owner: req_str("owner")?,
        account_incarnation: req_str("account_incarnation")?,
        auth_kind,
        device_id,
    };
    if !validate_observation_v1(&obs) {
        return Err(IngressError::InvalidRequest);
    }
    Ok(obs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};
    use http::HeaderValue;

    const VALID_REQ_UUID4: &str = "550e8400-e29b-41d4-a716-446655440000";
    const VALID_INC_UUID4: &str = "9a1c2d3e-4f50-4678-9abc-def012345678";
    const VALID_HUB_UUID: &str = "95ab826a-1406-46a2-b5be-dfb138ae3d98";
    const VALID_MEMBER_ID: &str = "tok_0123456789abcdef";
    const NOW_MS: i64 = 1_760_000_000_000;

    fn valid_hub_token() -> String {
        let mut raw = [0u8; 32];
        for (i, b) in raw.iter_mut().enumerate() {
            *b = (i as u8).wrapping_mul(7).wrapping_add(11);
        }
        format!("{HUB_TOKEN_PREFIX}{}", B64.encode(raw))
    }

    fn valid_headers(slug: &str, secret: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(
            HEADER_NAME,
            HeaderValue::from_str(&valid_hub_token()).unwrap(),
        );
        h.insert(
            ORG_AUTH_HEADER,
            HeaderValue::from_str(&format!("{slug}:{secret}")).unwrap(),
        );
        h
    }

    fn valid_body(slug: &str, purpose: &str) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "request_id": VALID_REQ_UUID4,
            "purpose": purpose,
            "slug": slug,
        }))
        .unwrap()
    }

    fn signing_key(seed_byte: u8) -> SigningKey {
        SigningKey::from_bytes(&[seed_byte; 32])
    }

    fn make_dev1_secret(slug: &str, device_id: &str, unix_ms: i64, key: &SigningKey) -> String {
        let sig = key.sign(auth::call_message(slug, device_id, unix_ms).as_bytes());
        format!(
            "{DEVICE_PREFIX}{device_id}.{unix_ms}.{}",
            B64.encode(sig.to_bytes())
        )
    }

    #[test]
    fn fixed_secure_policy_and_path_boundaries() {
        assert!(is_observe_path("/api/account/v1/observe"));
        assert!(!is_observe_path("/api/account/v1/observe/"));
        assert!(is_observe_trailing_slash_path("/api/account/v1/observe/"));
        assert!(!is_observe_trailing_slash_path("/api/account/v1/observe"));

        assert_eq!(check_fixed_secure(true, false), Ok(()));
        assert_eq!(
            check_fixed_secure(false, false),
            Err(IngressError::HubNotSecure)
        );
        assert_eq!(
            check_fixed_secure(true, true),
            Err(IngressError::HubPolicyNotFixed)
        );
        assert_eq!(
            check_fixed_secure(false, true),
            Err(IngressError::HubPolicyNotFixed)
        );

        // Fixed-secure and method checks run before header/body parsing.
        let empty = HeaderMap::new();
        assert_eq!(
            parse_ingress(&Method::GET, false, false, &empty, b"bad").unwrap_err(),
            IngressError::HubNotSecure
        );
        assert_eq!(
            parse_ingress(&Method::GET, true, true, &empty, b"bad").unwrap_err(),
            IngressError::HubPolicyNotFixed
        );
        assert_eq!(
            parse_ingress(&Method::GET, true, false, &empty, b"bad").unwrap_err(),
            IngressError::MethodNotAllowed
        );
        assert_eq!(
            parse_ingress(&Method::OPTIONS, true, false, &empty, b"").unwrap_err(),
            IngressError::MethodNotAllowed
        );
        assert_eq!(IngressError::MethodNotAllowed.allow_header(), Some("POST"));
        assert_eq!(IngressError::InvalidRequest.allow_header(), None);
    }

    #[test]
    fn strict_hub_token_header_rejects_malformed_and_redacts_digest() {
        let empty = HeaderMap::new();
        assert_eq!(
            parse_hub_token_header(&empty).unwrap_err(),
            IngressError::HubTokenRequired
        );

        // Sec-WebSocket-Protocol is always 400 (never 403 token-required hold).
        let mut ws = HeaderMap::new();
        ws.insert(
            header::SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static("mht1.fake"),
        );
        assert_eq!(
            parse_hub_token_header(&ws).unwrap_err(),
            IngressError::InvalidHubTokenHeader
        );
        ws.insert(
            HEADER_NAME,
            HeaderValue::from_str(&valid_hub_token()).unwrap(),
        );
        assert_eq!(
            parse_hub_token_header(&ws).unwrap_err(),
            IngressError::InvalidHubTokenHeader
        );

        // Duplicate X-Hub-Token headers.
        let tok = valid_hub_token();
        let mut dup = HeaderMap::new();
        dup.append(HEADER_NAME, HeaderValue::from_str(&tok).unwrap());
        dup.append(HEADER_NAME, HeaderValue::from_str(&tok).unwrap());
        assert_eq!(
            parse_hub_token_header(&dup).unwrap_err(),
            IngressError::InvalidHubTokenHeader
        );

        // Non-zero trailing bits in the 43rd base64url char (32 bytes = 256 bits;
        // 43 * 6 = 258 bits, so the final 2 bits must be zero; 'B' sets bit 0).
        let mut bad_bits = tok.clone();
        bad_bits.pop();
        bad_bits.push('B');
        assert_eq!(bad_bits.len(), HUB_TOKEN_LEN);

        // 48-byte tokens with standard base64 '+'/'/' or non-ASCII byte 0xe9.
        let mut std_b64 = tok.clone();
        std_b64.replace_range(5..6, "+");
        let mut non_ascii_48 = tok.as_bytes().to_vec();
        non_ascii_48[HUB_TOKEN_LEN - 1] = 0xe9;

        // Whitespace, wrong prefix, padding, wrong length, latin-1 non-ASCII.
        let bad_values: Vec<HeaderValue> = vec![
            HeaderValue::from_str(&bad_bits).unwrap(),
            HeaderValue::from_str(&std_b64).unwrap(),
            HeaderValue::from_str(&format!(" {tok}")).unwrap(),
            HeaderValue::from_str(&format!("{tok} ")).unwrap(),
            HeaderValue::from_str(&format!("{tok}=")).unwrap(),
            HeaderValue::from_str(&tok.replacen("mht1_", "mhi1_", 1)).unwrap(),
            HeaderValue::from_str(&tok[..HUB_TOKEN_LEN - 1]).unwrap(),
            HeaderValue::from_bytes(&non_ascii_48).unwrap(),
            HeaderValue::from_bytes(&[b'm', b'h', b't', b'1', b'_', 0xe9]).unwrap(),
        ];
        for bad in bad_values {
            let mut h = HeaderMap::new();
            h.insert(HEADER_NAME, bad);
            assert_eq!(
                parse_hub_token_header(&h).unwrap_err(),
                IngressError::InvalidHubTokenHeader
            );
        }

        let mut ok_h = HeaderMap::new();
        ok_h.insert(HEADER_NAME, HeaderValue::from_str(&tok).unwrap());
        let digest = parse_hub_token_header(&ok_h).unwrap();
        assert_eq!(digest.0, sha256_bytes(&tok));
        assert_eq!(format!("{digest:?}"), "[redacted]");
    }

    #[test]
    fn strict_org_auth_header_and_logged_slugs_redaction() {
        // Missing and duplicate X-Org-Auth are strictly 400 (never 401).
        let empty = HeaderMap::new();
        assert_eq!(
            parse_org_auth_header(&empty).unwrap_err(),
            IngressError::InvalidRequest
        );
        let mut dup = HeaderMap::new();
        dup.append(ORG_AUTH_HEADER, HeaderValue::from_static("alice:sec1"));
        dup.append(ORG_AUTH_HEADER, HeaderValue::from_static("alice:sec2"));
        assert_eq!(
            parse_org_auth_header(&dup).unwrap_err(),
            IngressError::InvalidRequest
        );

        // Multiplexing, spaces, tabs, latin-1, invalid slug, empty secret, missing colon, >512 B.
        let over_512 = format!("alice:{}", "s".repeat(MAX_ORG_AUTH_BYTES - 5));
        assert_eq!(over_512.len(), MAX_ORG_AUTH_BYTES + 1);
        let exact_512 = format!("alice:{}", "s".repeat(MAX_ORG_AUTH_BYTES - 6));
        assert_eq!(exact_512.len(), MAX_ORG_AUTH_BYTES);

        let bad_headers = [
            HeaderValue::from_static("alice:sec1 bob:sec2"),
            HeaderValue::from_static(" alice:sec1"),
            HeaderValue::from_static("alice:sec1 "),
            HeaderValue::from_bytes(b"alice:sec\t1").unwrap(),
            HeaderValue::from_bytes(b"alice:caf\xe9").unwrap(),
            HeaderValue::from_static("Alice:sec1"),
            HeaderValue::from_static("-alice:sec1"),
            HeaderValue::from_static("alice:"),
            HeaderValue::from_static(":sec1"),
            HeaderValue::from_static("alice_only"),
            HeaderValue::from_str(&over_512).unwrap(),
        ];
        for bad in bad_headers {
            let mut h = HeaderMap::new();
            h.insert(ORG_AUTH_HEADER, bad);
            let err = parse_org_auth_header(&h).unwrap_err();
            assert_eq!(err, IngressError::InvalidRequest);
            assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        }

        // Raw byte boundary checks for control chars / NUL / DEL / non-ASCII.
        for bad_raw in [
            &b""[..],
            &b"alice:sec\x001"[..],
            &b"alice:sec\r1"[..],
            &b"alice:sec\n1"[..],
            &b"alice:sec\x1f1"[..],
            &b"alice:sec\x7f1"[..],
            &b"alice:sec\x801"[..],
        ] {
            assert_eq!(
                parse_org_auth_bytes(bad_raw).unwrap_err(),
                IngressError::InvalidRequest
            );
        }

        // Exact 512 B and colons inside secret are accepted, and Debug redacts secret.
        let mut ok_h = HeaderMap::new();
        ok_h.insert(ORG_AUTH_HEADER, HeaderValue::from_str(&exact_512).unwrap());
        let parsed = parse_org_auth_header(&ok_h).unwrap();
        assert_eq!(parsed.slug(), "alice");
        assert_eq!(parsed.secret().len(), MAX_ORG_AUTH_BYTES - 6);
        let dbg = format!("{parsed:?}");
        assert!(dbg.contains("alice") && dbg.contains("[redacted]"));
        assert!(!dbg.contains(parsed.secret()));

        let colon_secret = parse_org_auth_bytes(b"alice.1:part1:part2").unwrap();
        assert_eq!(colon_secret.slug(), "alice.1");
        assert_eq!(colon_secret.secret(), "part1:part2");

        // Untrusted raw X-Org-Auth leaks via auth::logged_slugs, whereas safe_logged_slugs
        // suppresses everything until full ingress validation succeeds.
        let mut leaky = HeaderMap::new();
        leaky.insert(
            HEADER_NAME,
            HeaderValue::from_str(&valid_hub_token()).unwrap(),
        );
        leaky.insert(
            ORG_AUTH_HEADER,
            HeaderValue::from_static("SECRET_TOKEN_MATERIAL:oops bob:extra"),
        );
        assert_eq!(
            auth::logged_slugs(leaky.get(ORG_AUTH_HEADER)),
            vec!["SECRET_TOKEN_MATERIAL", "bob"]
        );
        let rejected = parse_ingress(
            &Method::POST,
            true,
            false,
            &leaky,
            &valid_body("alice", "register"),
        );
        assert_eq!(rejected.unwrap_err(), IngressError::InvalidRequest);
        assert!(safe_logged_slugs(None).is_empty());

        let clean = valid_headers("alice.1", "my-secret-value");
        let accepted = parse_ingress(
            &Method::POST,
            true,
            false,
            &clean,
            &valid_body("alice.1", "revalidate"),
        )
        .unwrap();
        assert_eq!(accepted.token_hash.0, sha256_bytes(&valid_hub_token()));
        assert_eq!(accepted.org_auth.slug(), "alice.1");
        assert_eq!(accepted.org_auth.secret(), "my-secret-value");
        assert_eq!(accepted.request.request_id, VALID_REQ_UUID4);
        assert_eq!(accepted.request.purpose, Purpose::Revalidate);
        assert_eq!(safe_logged_slugs(Some(&accepted)), vec!["alice.1"]);
        let ingress_dbg = format!("{accepted:?}");
        assert!(!ingress_dbg.contains("my-secret-value"));
        assert!(ingress_dbg.contains("[redacted]"));

        // Member-token ingress runs before X-Org-Auth and body parsing.
        let mut only_bad_org = HeaderMap::new();
        only_bad_org.insert(ORG_AUTH_HEADER, HeaderValue::from_static("malformed"));
        assert_eq!(
            parse_ingress(&Method::POST, true, false, &only_bad_org, b"not-json").unwrap_err(),
            IngressError::HubTokenRequired
        );
        only_bad_org.insert(HEADER_NAME, HeaderValue::from_static("mht1_short"));
        assert_eq!(
            parse_ingress(&Method::POST, true, false, &only_bad_org, b"not-json").unwrap_err(),
            IngressError::InvalidHubTokenHeader
        );
    }

    #[test]
    fn request_json_bounds_unique_keys_uuidv4_and_slug_match() {
        // Exact 1,024 B allowed; 1,025 B rejected with 413 body_too_large.
        let base = format!(
            "{{\"request_id\":\"{VALID_REQ_UUID4}\",\"purpose\":\"register\",\"slug\":\"alice\"}}"
        );
        let pad_1024 = format!("{base}{}", " ".repeat(MAX_REQUEST_BYTES - base.len()));
        assert_eq!(pad_1024.len(), MAX_REQUEST_BYTES);
        let parsed = parse_observe_request(pad_1024.as_bytes()).unwrap();
        assert_eq!(parsed.request_id, VALID_REQ_UUID4);
        assert_eq!(parsed.purpose, Purpose::Register);
        assert_eq!(parsed.slug, "alice");

        let pad_1025 = format!("{pad_1024} ");
        assert_eq!(pad_1025.len(), MAX_REQUEST_BYTES + 1);
        assert_eq!(
            parse_observe_request(pad_1025.as_bytes()).unwrap_err(),
            IngressError::BodyTooLarge
        );

        // Duplicate keys (via parse_unique) and trailing bytes rejected.
        let dup_key = format!(
            "{{\"request_id\":\"{VALID_REQ_UUID4}\",\"purpose\":\"register\",\"slug\":\"alice\",\"slug\":\"alice\"}}"
        );
        assert_eq!(
            parse_observe_request(dup_key.as_bytes()).unwrap_err(),
            IngressError::InvalidRequest
        );
        let trailing = format!("{base}{{}}");
        assert_eq!(
            parse_observe_request(trailing.as_bytes()).unwrap_err(),
            IngressError::InvalidRequest
        );

        // Non-v4, nil, uppercase, wrong-variant, and non-ASCII UUIDs rejected.
        let bad_uuids = [
            "00000000-0000-0000-0000-000000000000", // nil
            "11111111-1111-1111-8111-111111111111", // UUIDv1
            "01945000-0000-7000-8000-000000000001", // UUIDv7
            "550e8400-e29b-41d4-c716-446655440000", // variant c (non-RFC4122)
            "550e8400-e29b-41d4-7716-446655440000", // variant 7 (NCS)
            "550E8400-E29B-41D4-A716-446655440000", // uppercase
            "550e8400e29b41d4a716446655440000",     // simple (unhyphenated)
        ];
        for bad_id in bad_uuids {
            assert!(!is_canonical_uuid_v4(bad_id), "accepted bad uuid {bad_id}");
            let body = serde_json::to_vec(&json!({
                "request_id": bad_id,
                "purpose": "register",
                "slug": "alice",
            }))
            .unwrap();
            assert_eq!(
                parse_observe_request(&body).unwrap_err(),
                IngressError::InvalidRequest
            );
        }

        // Unknown / forbidden client-local or server-owned fields rejected.
        for extra_key in [
            "hub_id",
            "member_id",
            "owner",
            "account_incarnation",
            "org_id",
            "data_root_id",
            "fingerprint",
            "slot",
        ] {
            let body = serde_json::to_vec(&json!({
                "request_id": VALID_REQ_UUID4,
                "purpose": "register",
                "slug": "alice",
                extra_key: "x",
            }))
            .unwrap();
            assert_eq!(
                parse_observe_request(&body).unwrap_err(),
                IngressError::InvalidRequest
            );
        }

        // Invalid purpose, missing field, non-object JSON.
        assert_eq!(
            parse_observe_request(br#"[]"#).unwrap_err(),
            IngressError::InvalidRequest
        );
        let bad_purpose = serde_json::to_vec(&json!({
            "request_id": VALID_REQ_UUID4,
            "purpose": "refresh",
            "slug": "alice",
        }))
        .unwrap();
        assert_eq!(
            parse_observe_request(&bad_purpose).unwrap_err(),
            IngressError::InvalidRequest
        );

        // Header slug != body slug is strictly 400 invalid_request (never 401).
        let hdrs = valid_headers("alice", "top-secret");
        let mismatched = valid_body("bob", "register");
        let err = parse_ingress(&Method::POST, true, false, &hdrs, &mismatched).unwrap_err();
        assert_eq!(err, IngressError::InvalidRequest);
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn strict_device_id_unpadded_dev1_and_credential_verification() {
        // Strict device_id bounds: 1..=64 printable ASCII 0x21..=0x7e (dots allowed).
        let max_dev = "d".repeat(DEVICE_ID_MAX);
        let too_long_dev = "d".repeat(DEVICE_ID_MAX + 1);
        assert!(is_valid_device_id("a"));
        assert!(is_valid_device_id("phone.v2_main-1"));
        assert!(is_valid_device_id(&max_dev));
        assert!(!is_valid_device_id(""));
        assert!(!is_valid_device_id(&too_long_dev));
        assert!(!is_valid_device_id("dev with space"));
        assert!(!is_valid_device_id("dev\t1"));
        assert!(!is_valid_device_id("dev\x7f"));
        assert!(!is_valid_device_id("dev\u{00e9}"));

        let slug = "alice.org";
        let shared_secret = "shared-v1-secret-value";
        let stored_fp = auth::fingerprint(shared_secret);
        let key = signing_key(42);
        let pub_b64 = B64.encode(key.verifying_key().to_bytes());
        assert_eq!(pub_b64.len(), ED25519_PUBKEY_B64_LEN);

        // 1) Shared-secret-first precedence when shared_key_enabled=true, including
        //    a literal `dev1.`-prefixed shared secret AND fallback to an enrolled device.
        let v_shared =
            verify_account_credential_strict(slug, shared_secret, &stored_fp, true, None, NOW_MS)
                .unwrap();
        assert_eq!(v_shared.auth_kind, AuthKind::SharedSecret);
        assert_eq!(v_shared.device_id, None);
        assert_eq!(v_shared.owner, owner_token(slug, &stored_fp));

        let dev_prefixed_shared = make_dev1_secret(slug, "laptop.work.1", NOW_MS, &key);
        let dev_prefixed_fp = auth::fingerprint(&dev_prefixed_shared);
        let v_shared_first = verify_account_credential_strict(
            slug,
            &dev_prefixed_shared,
            &dev_prefixed_fp,
            true,
            Some(&pub_b64),
            NOW_MS,
        )
        .unwrap();
        assert_eq!(v_shared_first.auth_kind, AuthKind::SharedSecret);
        assert_eq!(v_shared_first.device_id, None);

        let v_shared_fallback = verify_account_credential_strict(
            slug,
            &dev_prefixed_shared,
            &stored_fp,
            true,
            Some(&pub_b64),
            NOW_MS,
        )
        .unwrap();
        assert_eq!(v_shared_fallback.auth_kind, AuthKind::DeviceKey);
        assert_eq!(
            v_shared_fallback.device_id.as_deref(),
            Some("laptop.work.1")
        );

        // 2) Shared secret rejected when shared_key_enabled=false -> 401.
        assert_eq!(
            verify_account_credential_strict(slug, shared_secret, &stored_fp, false, None, NOW_MS)
                .unwrap_err(),
            IngressError::AccountAuthFailed
        );

        // 3) Valid unpadded dev1. with dots in device_id succeeds (both boundary and exact).
        let dev_secret = make_dev1_secret(slug, "laptop.work.1", NOW_MS - CALL_SKEW_MS, &key);
        let parsed = parse_device_auth_strict(&dev_secret).unwrap();
        assert_eq!(parsed.device_id, "laptop.work.1");
        assert_eq!(parsed.unix_ms, NOW_MS - CALL_SKEW_MS);
        let v_dev = verify_account_credential_strict(
            slug,
            &dev_secret,
            &stored_fp,
            false,
            Some(&pub_b64),
            NOW_MS,
        )
        .unwrap();
        assert_eq!(v_dev.auth_kind, AuthKind::DeviceKey);
        assert_eq!(v_dev.device_id.as_deref(), Some("laptop.work.1"));
        assert_eq!(v_dev.owner, owner_token(slug, &stored_fp));

        // 4) Skew outside ±10 min rejected as 401.
        let skewed = make_dev1_secret(slug, "laptop.work.1", NOW_MS - CALL_SKEW_MS - 1, &key);
        assert_eq!(
            verify_account_credential_strict(
                slug,
                &skewed,
                &stored_fp,
                false,
                Some(&pub_b64),
                NOW_MS
            )
            .unwrap_err(),
            IngressError::AccountAuthFailed
        );

        // 5) Padded signature (==), non-zero trailing signature bits, leading-zero ms,
        //    overlong device_id, and non-printable device_id are rejected by strict parser.
        let padded_sig = format!("{dev_secret}==");
        assert!(parse_device_auth_strict(&padded_sig).is_none());
        let mut bad_sig_bits = dev_secret.clone();
        bad_sig_bits.pop();
        bad_sig_bits.push('B');
        assert!(parse_device_auth_strict(&bad_sig_bits).is_none());
        let leading_zero = format!(
            "{DEVICE_PREFIX}dev1.0{NOW_MS}.{}",
            B64.encode(key.sign(b"x").to_bytes())
        );
        assert!(parse_device_auth_strict(&leading_zero).is_none());
        let overlong_dev_secret = make_dev1_secret(slug, &too_long_dev, NOW_MS, &key);
        assert!(parse_device_auth_strict(&overlong_dev_secret).is_none());
        let bad_char_dev = format!(
            "{DEVICE_PREFIX}bad dev.{NOW_MS}.{}",
            B64.encode(key.sign(b"x").to_bytes())
        );
        assert!(parse_device_auth_strict(&bad_char_dev).is_none());

        // 6) Corrupt stored fingerprint or padded/corrupt stored devices.public_key
        //    fails closed with 503 hub_state_unavailable (never false 401 clear).
        assert_eq!(
            verify_account_credential_strict(slug, shared_secret, "NOT-HEX", true, None, NOW_MS)
                .unwrap_err(),
            IngressError::HubStateUnavailable
        );
        let padded_pub = format!("{pub_b64}=");
        assert!(parse_unpadded_verifying_key_strict(&padded_pub).is_none());
        assert_eq!(
            verify_account_credential_strict(
                slug,
                &dev_secret,
                &stored_fp,
                false,
                Some(&padded_pub),
                NOW_MS
            )
            .unwrap_err(),
            IngressError::HubStateUnavailable
        );

        // 7) Missing/revoked device row (None) -> uniform 401.
        assert_eq!(
            verify_account_credential_strict(slug, &dev_secret, &stored_fp, false, None, NOW_MS)
                .unwrap_err(),
            IngressError::AccountAuthFailed
        );

        // 8) Wrong signing key -> uniform 401.
        let wrong_key = signing_key(99);
        let wrong_sig = make_dev1_secret(slug, "laptop.work.1", NOW_MS, &wrong_key);
        assert_eq!(
            verify_account_credential_strict(
                slug,
                &wrong_sig,
                &stored_fp,
                false,
                Some(&pub_b64),
                NOW_MS
            )
            .unwrap_err(),
            IngressError::AccountAuthFailed
        );
    }

    #[test]
    fn observation_v1_codec_bounds_and_error_code_matrix() {
        let max_slug = "a".repeat(128);
        let max_dev = "z".repeat(DEVICE_ID_MAX);
        let owner = owner_token(&max_slug, &auth::fingerprint("secret"));

        let shared_obs = ObservationV1 {
            request_id: VALID_REQ_UUID4.into(),
            purpose: Purpose::Register,
            hub_id: VALID_HUB_UUID.into(),
            member_id: VALID_MEMBER_ID.into(),
            slug: max_slug.clone(),
            owner: owner.clone(),
            account_incarnation: VALID_INC_UUID4.into(),
            auth_kind: AuthKind::SharedSecret,
            device_id: None,
        };
        let encoded_shared = encode_observation_v1(&shared_obs).unwrap();
        assert!(encoded_shared.len() <= MAX_RESPONSE_BYTES);
        assert_eq!(parse_observation_v1(&encoded_shared).unwrap(), shared_obs);

        // Worst-case 128-char slug + 64-char device_id fits cleanly well under 1,024 B.
        let dev_obs = ObservationV1 {
            purpose: Purpose::Revalidate,
            auth_kind: AuthKind::DeviceKey,
            device_id: Some(max_dev),
            ..shared_obs.clone()
        };
        let encoded_dev = encode_observation_v1(&dev_obs).unwrap();
        assert!(encoded_dev.len() <= MAX_RESPONSE_BYTES);
        assert_eq!(parse_observation_v1(&encoded_dev).unwrap(), dev_obs);

        // Mismatched auth_kind / device_id pairing, bad member_id, non-v4 incarnation fail closed.
        let bad_pairing = ObservationV1 {
            auth_kind: AuthKind::SharedSecret,
            device_id: Some("d1".into()),
            ..shared_obs.clone()
        };
        assert_eq!(
            encode_observation_v1(&bad_pairing).unwrap_err(),
            IngressError::HubStateUnavailable
        );
        let bad_member = ObservationV1 {
            member_id: "tok_0123456789abcdeZ".into(),
            ..shared_obs.clone()
        };
        assert_eq!(
            encode_observation_v1(&bad_member).unwrap_err(),
            IngressError::HubStateUnavailable
        );
        let bad_inc = ObservationV1 {
            account_incarnation: "01945000-0000-7000-8000-000000000001".into(),
            ..shared_obs.clone()
        };
        assert_eq!(
            encode_observation_v1(&bad_inc).unwrap_err(),
            IngressError::HubStateUnavailable
        );

        // Remaining byte counter enforces exact 1,024 vs 1,025 byte boundary.
        let mut exact_cap = Remaining(MAX_RESPONSE_BYTES);
        assert!(exact_cap.write_all(&vec![b'x'; MAX_RESPONSE_BYTES]).is_ok());
        assert!(exact_cap.flush().is_ok());
        assert!(exact_cap.write_all(b"x").is_err());

        // Over-1,024 B response, duplicate-key response, extra field, wrong schema, and nil hub_id rejected.
        let mut padded_over = encoded_shared.clone();
        padded_over.resize(MAX_RESPONSE_BYTES + 1, b' ');
        assert_eq!(
            parse_observation_v1(&padded_over).unwrap_err(),
            IngressError::InvalidRequest
        );
        let dup_resp = format!(
            "{{\"schema\":\"{SCHEMA_V1}\",\"schema\":\"{SCHEMA_V1}\",\"request_id\":\"{VALID_REQ_UUID4}\",\"purpose\":\"register\",\"hub_id\":\"{VALID_HUB_UUID}\",\"member_id\":\"{VALID_MEMBER_ID}\",\"slug\":\"alice\",\"owner\":\"{owner}\",\"account_incarnation\":\"{VALID_INC_UUID4}\",\"auth_kind\":\"shared_secret\",\"device_id\":null}}"
        );
        assert_eq!(
            parse_observation_v1(dup_resp.as_bytes()).unwrap_err(),
            IngressError::InvalidRequest
        );
        let extra_field = serde_json::to_vec(&json!({
            "schema": SCHEMA_V1,
            "request_id": VALID_REQ_UUID4,
            "purpose": "register",
            "hub_id": VALID_HUB_UUID,
            "member_id": VALID_MEMBER_ID,
            "slug": "alice",
            "owner": owner,
            "account_incarnation": VALID_INC_UUID4,
            "auth_kind": "shared_secret",
            "device_id": null,
            "extra": true,
        }))
        .unwrap();
        assert_eq!(
            parse_observation_v1(&extra_field).unwrap_err(),
            IngressError::InvalidRequest
        );
        let nil_hub = serde_json::to_vec(&json!({
            "schema": SCHEMA_V1,
            "request_id": VALID_REQ_UUID4,
            "purpose": "register",
            "hub_id": "00000000-0000-0000-0000-000000000000",
            "member_id": VALID_MEMBER_ID,
            "slug": "alice",
            "owner": owner,
            "account_incarnation": VALID_INC_UUID4,
            "auth_kind": "shared_secret",
            "device_id": null,
        }))
        .unwrap();
        assert_eq!(
            parse_observation_v1(&nil_hub).unwrap_err(),
            IngressError::InvalidRequest
        );

        // Exhaustive error-code / status / hold-classification matrix (zero echoing).
        let matrix = [
            (IngressError::HubNotSecure, 403, "hub_not_secure", false),
            (
                IngressError::HubPolicyNotFixed,
                503,
                "hub_policy_not_fixed",
                false,
            ),
            (
                IngressError::MethodNotAllowed,
                405,
                "method_not_allowed",
                false,
            ),
            (
                IngressError::HubTokenRequired,
                403,
                "hub_token_required",
                true,
            ),
            (
                IngressError::InvalidHubTokenHeader,
                400,
                "invalid_hub_token_header",
                false,
            ),
            (
                IngressError::HubTokenInvalid,
                403,
                "hub_token_invalid",
                true,
            ),
            (
                IngressError::HubTokenRevoked,
                403,
                "hub_token_revoked",
                true,
            ),
            (
                IngressError::HubTokenExpired,
                403,
                "hub_token_expired",
                true,
            ),
            (IngressError::HubTokenScope, 403, "hub_token_scope", true),
            (
                IngressError::HubTokenRateLimited,
                429,
                "hub_token_rate_limited",
                false,
            ),
            (IngressError::BodyTooLarge, 413, "body_too_large", false),
            (IngressError::InvalidRequest, 400, "invalid_request", false),
            (
                IngressError::AccountAuthFailed,
                401,
                "account_auth_failed",
                false,
            ),
            (IngressError::HubBusyRetry, 503, "hub_busy_retry", false),
            (
                IngressError::HubStateUnavailable,
                503,
                "hub_state_unavailable",
                false,
            ),
        ];
        for (err, status, code, is_hold) in matrix {
            assert_eq!(err.status().as_u16(), status);
            assert_eq!(err.code(), code);
            assert_eq!(err.is_member_token_hold(), is_hold);
            let j = err.error_json();
            assert_eq!(j["code"], code);
            assert!(!j["detail"].as_str().unwrap().is_empty());
        }
    }
}
