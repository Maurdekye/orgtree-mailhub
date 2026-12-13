//! Secure hubs outbound push cutoff (A1 + P1):
//! - Un-admitted pre-enablement push rows (`admitted_by_token_id IS NULL`) are
//!   skipped when `secure=true` (zero outbound pushes leave the hub).
//! - Staged push subscriptions registered WITH a valid token while `secure=false`
//!   record `admitted_by_token_id` and CONTINUE receiving pushes after `secure=true` (P1).
//! - Revoking a token deletes its `device_push` rows and stops outbound pushes immediately (A1).
//! - Naturally expired tokens are skipped by the push worker even with no admin action.
//!
//!     HUB_TEST_PG=<folder> cargo test --features push-test --test secure_hubs_push -- --nocapture

#![cfg(feature = "push-test")]
mod support;

use std::process::Command;
use std::sync::{
    atomic::{AtomicU16, Ordering},
    Arc,
};
use std::time::Duration;

use axum::{
    body::{Body, Bytes},
    extract::{Request, State},
    Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use http::{HeaderMap, Response};
use http_body_util::BodyExt;
use mailhub::Hub;
use serde_json::{json, Value};
use support::*;
use tokio::sync::mpsc;
use web_push_native::p256::{elliptic_curve::sec1::ToEncodedPoint, SecretKey};

const SUB_KEY: [u8; 32] = [7u8; 32];
const AUTH_BYTES: [u8; 16] = [9u8; 16];
const VAPID_KEY: [u8; 32] = [11u8; 32];

#[derive(Clone)]
struct Receiver {
    tx: mpsc::UnboundedSender<(String, HeaderMap, Bytes)>,
    status: Arc<AtomicU16>,
}

async fn receive(State(state): State<Receiver>, req: Request) -> Response<Body> {
    let (parts, body) = req.into_parts();
    let path = parts.uri.path().to_string();
    let bytes = body.collect().await.unwrap().to_bytes();
    let _ = state.tx.send((path, parts.headers, bytes));
    Response::builder()
        .status(state.status.load(Ordering::SeqCst))
        .body(Body::empty())
        .unwrap()
}

fn cli_json(db_url: &str, data: &std::path::Path, args: &[&str]) -> Value {
    let out = Command::new(env!("CARGO_BIN_EXE_orgtree-mailhub"))
        .args(args)
        .env("HUB_DATABASE_URL", db_url)
        .env("HUB_DATA", data)
        .env("HUB_NAME", "test-hub")
        .output()
        .expect("run orgtree-mailhub CLI");
    assert!(
        out.status.success(),
        "CLI {:?} failed:\nstdout: {}\nstderr: {}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

async fn register_user(h: &Arc<Hub>, name: &str, token: Option<&str>) -> (String, String) {
    let slug = format!("{name}.sp.{}", token_hex3());
    let auth = pair(&slug, &token_hex16());
    let mut call = Call::new("POST", "/api/register")
        .auth(&auth)
        .json(json!({"slug": slug, "org_name": name, "username": "sp", "kind": "person"}));
    if let Some(t) = token {
        call = call.header("x-hub-token", t);
    }
    let r = call.send(h).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    (slug, auth)
}

async fn dispatch_all(h: &Arc<Hub>, sql: &tokio_postgres::Client) -> usize {
    let mut total = 0;
    for _ in 0..20 {
        sql.batch_execute(
            "UPDATE device_push SET next_attempt = now() - interval '1 second' WHERE next_attempt IS NOT NULL",
        )
        .await
        .unwrap();
        let n = mailhub::push::dispatch_due(h).await.unwrap();
        total += n;
        if n == 0 {
            break;
        }
    }
    total
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_cutoff_on_unadmitted_revoked_and_expired_tokens_plus_staged_open_to_secure() {
    let pg = TestPg::start();
    let db_url = pg.fresh_db("secpush").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-secpush-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let rt_file = data.join("runtime.json");
    std::fs::write(&rt_file, r#"{"secure": false}"#).unwrap();

    let hub = hub(
        &db_url,
        &data,
        &[
            ("HUB_PUSH_CONTACT", "mailto:owner@example.com"),
            ("HUB_RUNTIME_CONFIG_FILE", rt_file.to_str().unwrap()),
        ],
    )
    .await;
    let sql = sql_client(&db_url).await;

    // Local fake push receiver capturing every outbound delivery path.
    let (tx, mut rx) = mpsc::unbounded_channel();
    let state = Receiver { tx, status: Arc::new(AtomicU16::new(201)) };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let recv_addr = listener.local_addr().unwrap();
    let router = Router::new().fallback(receive).with_state(state);
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    // Mint tokens while hub is still open (secure=false).
    let tok_staged = cli_json(&db_url, &data, &["token", "create", "--label", "staged-dev", "--json"]);
    let tok_staged_id = tok_staged["id"].as_str().unwrap().to_string();
    let tok_staged_raw = tok_staged["token"].as_str().unwrap().to_string();

    let tok_short = cli_json(
        &db_url,
        &data,
        &["token", "create", "--label", "short-dev", "--expires", "2s", "--json"],
    );
    let tok_short_raw = tok_short["token"].as_str().unwrap().to_string();

    // Register users + devices while secure=false.
    let (alice, alice_auth) = register_user(&hub, "alice", None).await;
    let (sender, sender_auth) = register_user(&hub, "sender", Some(&tok_staged_raw)).await;
    for dev in ["pre-open", "staged", "short"] {
        let r = Call::new("POST", "/api/sync")
            .auth(&alice_auth)
            .json(json!({"device_id": dev, "wait": 0}))
            .send(&hub)
            .await;
        assert_eq!(r.code(), 200, "{}", r.text());
    }

    let private = SecretKey::from_slice(&SUB_KEY).unwrap();
    let p256dh = URL_SAFE_NO_PAD.encode(private.public_key().to_encoded_point(false).as_bytes());
    let auth_b64 = URL_SAFE_NO_PAD.encode(AUTH_BYTES);
    let vapid_b64 = URL_SAFE_NO_PAD.encode(VAPID_KEY);

    let sub_body = |dev: &str| {
        json!({
            "kind": "webpush",
            "device_id": dev,
            "endpoint": format!("http://{recv_addr}/sub/{dev}"),
            "p256dh": p256dh,
            "auth": auth_b64,
            "vapid": vapid_b64,
            "navigate": "http://localhost:8080",
            "preview": true,
        })
    };

    // Device "pre-open": registers push with NO hub token (admitted_by_token_id = NULL).
    let r = Call::new("POST", "/api/push")
        .auth(&alice_auth)
        .json(sub_body("pre-open"))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());

    // Device "staged": registers push WITH valid token while hub is still open (P1!).
    let r = Call::new("POST", "/api/push")
        .auth(&alice_auth)
        .header("x-hub-token", &tok_staged_raw)
        .json(sub_body("staged"))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());

    // Device "short": registers push WITH 2s short-lived token.
    let r = Call::new("POST", "/api/push")
        .auth(&alice_auth)
        .header("x-hub-token", &tok_short_raw)
        .json(sub_body("short"))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());

    // Drain any initial registration wake.
    let _ = dispatch_all(&hub, &sql).await;
    while rx.try_recv().is_ok() {}

    // 1. Flip secure=true! Send mail to Alice.
    std::fs::write(&rt_file, r#"{"secure": true}"#).unwrap();
    let r = Call::new("POST", "/api/send")
        .auth(&sender_auth)
        .header("x-hub-token", &tok_staged_raw)
        .json(json!({"to": alice, "id": "m1", "body": "hello after secure on", "kind": "message"}))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());

    let _ = dispatch_all(&hub, &sql).await;
    let mut got_paths = Vec::new();
    while let Ok((p, _, _)) = rx.try_recv() {
        got_paths.push(p);
    }
    assert!(
        !got_paths.iter().any(|p| p == "/sub/pre-open"),
        "A1: pre-enablement un-admitted push row MUST NOT deliver when secure=true: {got_paths:?}"
    );
    assert!(
        got_paths.iter().any(|p| p == "/sub/staged"),
        "P1: device that staged a valid token on open hub MUST keep receiving push after secure=true: {got_paths:?}"
    );

    // 2. Revoke tok_staged via CLI -> must delete its device_push row (push_dropped >= 1)
    //    and zero pushes leave the hub on subsequent mail!
    let rev = cli_json(&db_url, &data, &["token", "revoke", &tok_staged_id, "--json"]);
    assert!(
        rev["push_dropped"].as_u64().unwrap_or(0) >= 1,
        "CLI revoke must drop device_push rows for revoked token: {rev}"
    );

    // Mint a fresh sender token so we can send another mail after tok_staged is revoked.
    let tok_sender2 = cli_json(&db_url, &data, &["token", "create", "--label", "sender2", "--json"]);
    let tok_sender2_raw = tok_sender2["token"].as_str().unwrap().to_string();

    // Wait for tok_short (2s) to naturally expire (no admin action!).
    tokio::time::sleep(Duration::from_millis(2300)).await;

    let r = Call::new("POST", "/api/send")
        .auth(&sender_auth)
        .header("x-hub-token", &tok_sender2_raw)
        .json(json!({"to": alice, "id": "m2", "body": "secret after revoke+expiry", "kind": "message"}))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());

    let _ = dispatch_all(&hub, &sql).await;
    let mut after_paths = Vec::new();
    while let Ok((p, _, _)) = rx.try_recv() {
        after_paths.push(p);
    }
    assert!(
        after_paths.is_empty(),
        "A1+A8: revoked, expired, and un-admitted subscriptions must emit ZERO pushes: {after_paths:?}"
    );

    let _ = std::fs::remove_dir_all(&data);
    let _ = sender;
}
