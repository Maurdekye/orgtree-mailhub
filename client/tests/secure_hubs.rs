//! Hermetic tests for `orgtree-mailhub-client` Mail hub 2.10.0 (`secure_hubs`) support:
//! `HubTokenError`, `Health` / `Capabilities` parsing, `HubClientBuilder::access_token`,
//! `set_access_token`, `redeem_invite`, native WS `X-Hub-Token` + non-downgrade on 403 JSON
//! + `4403` revocation close handling, and secret redaction.

#![cfg(not(target_arch = "wasm32"))]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::ws::{CloseFrame, Message, WebSocketUpgrade};
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use axum::Router;
use mailhub_client::{
    classify_error, Auth, Capabilities, Error, Health, HubClient, HubTokenErrorKind, Identity,
    InviteFile, PollConfig, Secret, StreamConfig, INVITE_FILE_MAX_BYTES,
};
use serde_json::{json, Value};

#[test]
fn classify_error_maps_hub_token_and_invite_codes() {
    let cases = [
        ("hub_token_required", HubTokenErrorKind::Required, false),
        ("hub_token_invalid", HubTokenErrorKind::Invalid, false),
        ("hub_token_revoked", HubTokenErrorKind::Revoked, false),
        ("hub_token_expired", HubTokenErrorKind::Expired, false),
        ("hub_token_scope", HubTokenErrorKind::Scope, false),
        ("invite_invalid", HubTokenErrorKind::InviteInvalid, false),
        ("invite_expired", HubTokenErrorKind::InviteExpired, false),
        ("invite_used", HubTokenErrorKind::InviteUsed, false),
    ];
    for (code, kind, retryable) in cases {
        let err = classify_error(
            403,
            None,
            json!({ "detail": "refused", "code": code }),
        );
        match &err {
            Error::HubToken(e) => {
                assert_eq!(e.code, code);
                assert_eq!(e.kind, kind);
                assert_eq!(e.detail, "refused");
            }
            other => panic!("expected Error::HubToken for {code}, got {other:?}"),
        }
        assert_eq!(err.is_retryable(), retryable, "{code}");
    }

    let cfg_err = classify_error(
        503,
        None,
        json!({ "detail": "hub security configuration is invalid", "code": "hub_config_invalid" }),
    );
    assert!(matches!(
        cfg_err,
        Error::HubToken(ref e) if e.kind == HubTokenErrorKind::ConfigInvalid
    ));
    assert!(cfg_err.is_retryable());

    let rl = classify_error(
        429,
        Some("45"),
        json!({ "detail": "too many invalid access tokens", "code": "hub_token_rate_limited" }),
    );
    assert!(matches!(
        rl,
        Error::RateLimited { retry_after, .. } if retry_after == Duration::from_secs(45)
    ));
    assert!(rl.is_retryable());
}

#[test]
fn health_and_capabilities_parse_secure_hub_fields_and_remain_backwards_compatible() {
    // Redacted 2.10.0 secure hub /healthz (orgs/queued/door omitted, door_redacted=true).
    let raw = json!({
        "ok": true,
        "name": "vault-hub",
        "hub_id": "11111111-2222-3333-4444-555555555555",
        "secure": true,
        "door_redacted": true,
        "version": "2.10.0",
        "features": ["stream", "secure_hubs"],
        "token": { "valid": true, "kind": "member", "id": "tok_abc", "label": "Desk" }
    });
    let h: Health = serde_json::from_value(raw).unwrap();
    assert!(h.secure);
    assert!(h.door_redacted);
    assert_eq!(h.hub_id.as_deref(), Some("11111111-2222-3333-4444-555555555555"));
    assert_eq!(h.orgs, None);
    assert_eq!(h.queued, None);
    let probe = h.token.as_ref().unwrap();
    assert!(probe.valid);
    assert_eq!(probe.kind.as_deref(), Some("member"));
    assert_eq!(probe.id.as_deref(), Some("tok_abc"));

    let caps = Capabilities::from_health(h, 1000, 1000);
    assert!(caps.secure_hubs);
    assert!(caps.stream);

    // Legacy 2.9.0 /healthz omits all new fields -> defaults cleanly.
    let legacy: Health = serde_json::from_value(json!({
        "ok": true,
        "name": "legacy-hub",
        "orgs": 3,
        "queued": 0,
        "version": "2.9.0",
        "features": ["stream"]
    }))
    .unwrap();
    assert!(!legacy.secure);
    assert!(!legacy.door_redacted);
    assert!(legacy.hub_id.is_none());
    assert!(legacy.token.is_none());
    let lcaps = Capabilities::from_health(legacy, 1000, 1000);
    assert!(!lcaps.secure_hubs);
}

#[derive(Default)]
struct MockSecureState {
    valid_token: Mutex<String>,
    close_next_ws_4403: Mutex<bool>,
    redeem_saw_hub_token: Mutex<bool>,
    ws_tokens_seen: Mutex<Vec<Option<String>>>,
}

async fn start_mock_secure(initial_token: &str) -> (String, Arc<MockSecureState>) {
    let state = Arc::new(MockSecureState {
        valid_token: Mutex::new(initial_token.to_string()),
        ..Default::default()
    });
    let app = Router::new()
        .route("/healthz", get(mock_healthz))
        .route("/api/tokens/redeem", post(mock_redeem))
        .route("/api/roster", get(mock_roster))
        .route("/api/stream", get(mock_stream))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), state)
}

fn json_resp(status: StatusCode, body: Value) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap()
}

async fn mock_healthz(State(st): State<Arc<MockSecureState>>, headers: HeaderMap) -> Response {
    let want = st.valid_token.lock().unwrap().clone();
    let presented = headers.get("x-hub-token").and_then(|v| v.to_str().ok());
    let mut body = json!({
        "ok": true,
        "name": "mock-secure",
        "hub_id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
        "secure": true,
        "version": "2.10.0",
        "features": ["stream", "secure_hubs"],
    });
    if let Some(tok) = presented {
        if tok == want {
            body["orgs"] = json!(1);
            body["queued"] = json!(0);
            body["token"] = json!({ "valid": true, "kind": "member", "id": "tok_1", "label": "ok" });
        } else {
            body["token"] = json!({ "valid": false, "code": "hub_token_invalid" });
        }
    }
    json_resp(StatusCode::OK, body)
}

async fn mock_redeem(
    State(st): State<Arc<MockSecureState>>,
    headers: HeaderMap,
    raw: String,
) -> Response {
    if headers.contains_key("x-hub-token") {
        *st.redeem_saw_hub_token.lock().unwrap() = true;
    }
    let body: Value = serde_json::from_str(&raw).unwrap_or(Value::Null);
    if body.get("invite").and_then(Value::as_str) == Some("mhi1_valid_invite_code") {
        let tok = st.valid_token.lock().unwrap().clone();
        json_resp(
            StatusCode::CREATED,
            json!({
                "id": "tok_redeemed_1",
                "token": tok,
                "token_hint": "mht1_aaaa",
                "label": body.get("label").and_then(Value::as_str).unwrap_or("Phone"),
                "kind": "member",
                "expires_at": null,
            }),
        )
    } else {
        json_resp(
            StatusCode::FORBIDDEN,
            json!({ "detail": "Invalid invite code.", "code": "invite_invalid" }),
        )
    }
}

async fn mock_roster(State(st): State<Arc<MockSecureState>>, headers: HeaderMap) -> Response {
    let want = st.valid_token.lock().unwrap().clone();
    match headers.get("x-hub-token").and_then(|v| v.to_str().ok()) {
        None => json_resp(
            StatusCode::FORBIDDEN,
            json!({ "detail": "This hub requires an access token.", "code": "hub_token_required" }),
        ),
        Some(t) if t == want => json_resp(
            StatusCode::OK,
            json!({ "name": "mock-secure", "version": "2.10.0", "orgs": [] }),
        ),
        Some(_) => json_resp(
            StatusCode::FORBIDDEN,
            json!({ "detail": "Invalid access token.", "code": "hub_token_invalid" }),
        ),
    }
}

async fn mock_stream(
    State(st): State<Arc<MockSecureState>>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let want = st.valid_token.lock().unwrap().clone();
    let presented = headers
        .get("x-hub-token")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    st.ws_tokens_seen.lock().unwrap().push(presented.clone());
    match presented {
        None => json_resp(
            StatusCode::FORBIDDEN,
            json!({ "detail": "This hub requires an access token.", "code": "hub_token_required" }),
        ),
        Some(ref t) if t != &want => json_resp(
            StatusCode::FORBIDDEN,
            json!({ "detail": "This access token has been revoked.", "code": "hub_token_revoked" }),
        ),
        Some(_) => {
            let st2 = st.clone();
            ws.protocols(["orgtree-hub-stream.1"])
                .on_upgrade(move |mut socket| async move {
                    if let Some(Ok(Message::Text(_))) = socket.recv().await {
                        let _ = socket
                            .send(Message::Text(
                                json!({ "type": "welcome", "v": 1, "version": "2.10.0", "slugs": ["alice.sec"] })
                                    .to_string()
                                    .into(),
                            ))
                            .await;
                    }
                    while let Some(Ok(Message::Text(txt))) = socket.recv().await {
                        let close_now = *st2.close_next_ws_4403.lock().unwrap();
                        if close_now {
                            let _ = socket
                                .send(Message::Close(Some(CloseFrame {
                                    code: 4403,
                                    reason: "hub_token_revoked".into(),
                                })))
                                .await;
                            break;
                        }
                        let req: Value = serde_json::from_str(txt.as_str()).unwrap_or(Value::Null);
                        let id = req.get("id").and_then(Value::as_u64).unwrap_or(1);
                        let _ = socket
                            .send(Message::Text(
                                json!({
                                    "type": "answer",
                                    "id": id,
                                    "status": 200,
                                    "body": { "name": "mock-secure", "version": "2.10.0", "messages": [], "receipts": [], "roster": [] }
                                })
                                .to_string()
                                .into(),
                            ))
                            .await;
                    }
                })
        }
    }
}

#[tokio::test]
async fn client_access_token_redeem_and_stream_4403_end_to_end() {
    let tok1 = "mht1_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let tok2 = "mht1_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let (url, state) = start_mock_secure(tok1).await;
    let id = Identity::from_parts("alice.sec", "shared-secret-value-123456").unwrap();

    // 1. Without a token: /healthz works (redacted), /api/roster fails with Error::HubToken(Required).
    let client = HubClient::builder(&url)
        .unwrap()
        .auth(Auth::Shared(id))
        .stream_config(StreamConfig::default().time_divisor(60))
        .build()
        .unwrap();
    let hz = client.healthz().await.unwrap();
    assert!(hz.secure);
    assert!(hz.orgs.is_none());
    let err = client.roster().await.unwrap_err();
    assert!(
        matches!(err, Error::HubToken(ref e) if e.kind == HubTokenErrorKind::Required),
        "expected HubToken(Required), got {err:?}"
    );

    // 2. Redeem invite: works without X-Hub-Token (even if a stale token is configured!), redacts Debug.
    client.set_access_token(Some(Secret::new("mht1_stale_ignored_on_redeem").unwrap()));
    let redeemed = client
        .redeem_invite("mhi1_valid_invite_code", Some("Test Phone"))
        .await
        .unwrap();
    assert!(!*state.redeem_saw_hub_token.lock().unwrap(), "/api/tokens/redeem must not send X-Hub-Token");
    assert_eq!(redeemed.id, "tok_redeemed_1");
    assert_eq!(redeemed.token.expose_secret(), tok1);
    let dbg = format!("{redeemed:?}");
    assert!(!dbg.contains(tok1), "RedeemedToken Debug leaked token: {dbg}");
    assert!(dbg.contains("[REDACTED]"));

    // Invalid invite returns Error::HubToken(InviteInvalid).
    let inv_err = client.redeem_invite("mhi1_bogus", None).await.unwrap_err();
    assert!(matches!(inv_err, Error::HubToken(ref e) if e.kind == HubTokenErrorKind::InviteInvalid));

    // 3. Set redeemed token -> /healthz reports valid token + unredacted counts, /api/roster succeeds.
    client.set_access_token(Some(redeemed.token.clone()));
    let hz2 = client.healthz().await.unwrap();
    assert_eq!(hz2.orgs, Some(1));
    assert!(hz2.token.as_ref().is_some_and(|t| t.valid));
    let _ = client.roster().await.unwrap();

    // 4. Native WS stream without token fails immediately with HubToken(Required), NOT Downgraded.
    client.set_access_token(None);
    let mut poll = client.poll_stream(PollConfig::default().wait_secs(0));
    let ws_err = poll.next_batch().await.unwrap_err();
    assert!(
        matches!(ws_err, Error::HubToken(ref e) if e.kind == HubTokenErrorKind::Required),
        "WS 403 JSON must return HubToken(Required) immediately, got {ws_err:?}"
    );

    // 5. With valid token -> WS connects and answers; when hub closes 4403 hub_token_revoked,
    //    next_batch returns Error::HubToken(Revoked) immediately without looping/downgrading!
    client.set_access_token(Some(Secret::new(tok1).unwrap()));
    let batch = poll.next_batch().await.unwrap();
    assert!(batch.messages.is_empty());

    *state.close_next_ws_4403.lock().unwrap() = true;
    let rev_err = poll.next_batch().await.unwrap_err();
    assert!(
        matches!(rev_err, Error::HubToken(ref e) if e.kind == HubTokenErrorKind::Revoked),
        "WS 4403 close must surface Error::HubToken(Revoked), got {rev_err:?}"
    );

    // 6. Updating access token recycles WS cleanly with the new token.
    *state.valid_token.lock().unwrap() = tok2.to_string();
    *state.close_next_ws_4403.lock().unwrap() = false;
    client.set_access_token(Some(Secret::new(tok2).unwrap()));
    let batch2 = poll.next_batch().await.unwrap();
    assert!(batch2.messages.is_empty());
    let seen = state.ws_tokens_seen.lock().unwrap();
    assert_eq!(seen.last().and_then(|o| o.as_deref()), Some(tok2));
}

#[test]
fn invite_file_parse_serialize_redaction_and_rejections() {
    let raw = br#"{
        "format": "orgtree-mailhub-invite",
        "version": 1,
        "hubs": ["https://hub.example.com/", "http://100.64.1.2:7378"],
        "invite": "mhi1_secret_code_0123456789abcdef",
        "hub_name": "Example Hub",
        "hub_id": "11111111-2222-3333-4444-555555555555",
        "label": "Phone",
        "expires_at": "2026-12-16T10:00:00Z"
    }"#;
    let parsed = InviteFile::parse_bytes(raw).unwrap();
    assert!(!parsed.legacy_admin_json);
    assert_eq!(parsed.hubs, vec!["https://hub.example.com", "http://100.64.1.2:7378"]);
    assert_eq!(parsed.invite.expose_secret(), "mhi1_secret_code_0123456789abcdef");
    assert_eq!(parsed.hub_name.as_deref(), Some("Example Hub"));
    assert_eq!(parsed.hub_id.as_deref(), Some("11111111-2222-3333-4444-555555555555"));
    assert_eq!(parsed.label.as_deref(), Some("Phone"));

    let dbg = format!("{parsed:?}");
    assert!(!dbg.contains("mhi1_secret_code"), "Debug leaked invite secret: {dbg}");
    assert!(dbg.contains("[REDACTED]"));

    let roundtrip = InviteFile::parse_bytes(parsed.to_json_pretty().unwrap().as_bytes()).unwrap();
    assert_eq!(roundtrip, parsed);

    // Address-less canonical file is valid.
    let addrless = InviteFile::parse_bytes(br#"{
        "format": "orgtree-mailhub-invite",
        "version": 1,
        "invite": "mhi1_addrless_code_12345"
    }"#).unwrap();
    assert!(addrless.hubs.is_empty());
    assert!(!addrless.legacy_admin_json);

    // Singular "hub" field tolerated when "hubs" is absent.
    let singular = InviteFile::parse_bytes(br#"{
        "format": "orgtree-mailhub-invite",
        "version": 1,
        "hub": "https://single.example.com/",
        "invite": "mhi1_single_code_12345"
    }"#).unwrap();
    assert_eq!(singular.hubs, vec!["https://single.example.com"]);

    // Legacy 2.10.0 `invite create --json` output accepted as address-less fallback.
    let legacy = InviteFile::parse_bytes(br#"{
        "id": "inv_0123456789abcdef",
        "invite": "mhi1_legacy_code_12345",
        "label": "Old script",
        "kind": "member",
        "expires_at": "2026-12-16T10:00:00Z"
    }"#).unwrap();
    assert!(legacy.legacy_admin_json);
    assert!(legacy.hubs.is_empty());
    assert!(legacy.hub_id.is_none());
    assert_eq!(legacy.label.as_deref(), Some("Old script"));

    // Rejections: oversize, newer version, bad format, bad invite, bad URL.
    let too_big = vec![b' '; INVITE_FILE_MAX_BYTES + 1];
    assert!(InviteFile::parse_bytes(&too_big).is_err());
    let newer = InviteFile::parse_bytes(br#"{"format":"orgtree-mailhub-invite","version":2,"invite":"mhi1_abc"}"#).unwrap_err();
    assert!(newer.to_string().contains("update"), "{newer}");
    assert!(InviteFile::parse_bytes(br#"{"format":"other","version":1,"invite":"mhi1_abc"}"#).is_err());
    assert!(InviteFile::parse_bytes(br#"{"format":"orgtree-mailhub-invite","version":1,"invite":"not_an_invite"}"#).is_err());
    assert!(InviteFile::parse_bytes(br#"{"format":"orgtree-mailhub-invite","version":1,"hubs":["https://user:pass@hub.example.com"],"invite":"mhi1_abc"}"#).is_err());
    assert!(InviteFile::parse_bytes(br#"{"format":"orgtree-mailhub-invite","version":1,"hubs":["ftp://hub.example.com"],"invite":"mhi1_abc"}"#).is_err());
}
