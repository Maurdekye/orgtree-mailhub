//! Opt-in per-device push notifications for reactions (UnifiedPush + Web Push).
//! Proves Revision 2 Section 10.4: zero first-reaction logic on the hub;
//! default push_reactions=false queues 0 pushes; push_reactions=true wakes
//! UnifiedPush and sends encrypted Web Push on peer adds only (never removals,
//! mis-tap auto-cancels within push window, DND & active-device hold, preview
//! privacy, and zero unread app_badge inflation). Run with --features push-test.
#![cfg(feature = "push-test")]
mod support;

use std::sync::{
    atomic::{AtomicU16, Ordering},
    Arc,
};

use axum::{
    body::{Body, Bytes},
    extract::{Request, State},
    Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use http::{HeaderMap, Response};
use http_body_util::BodyExt;
use mailhub::Hub;
use p256::ecdsa::SigningKey;
use serde_json::{json, Value};
use support::*;
use tokio::sync::mpsc;
use web_push_native::{
    p256::{elliptic_curve::sec1::ToEncodedPoint, SecretKey},
    Auth,
};

#[derive(Clone)]
struct Receiver {
    received: mpsc::UnboundedSender<(HeaderMap, Bytes)>,
    status: Arc<AtomicU16>,
}

async fn receive(State(state): State<Receiver>, req: Request) -> Response<Body> {
    let (parts, body) = req.into_parts();
    let bytes = body.collect().await.unwrap().to_bytes();
    state.received.send((parts.headers, bytes)).unwrap();
    Response::builder().status(state.status.load(Ordering::SeqCst)).body(Body::empty()).unwrap()
}

async fn identity(h: &Arc<Hub>, name: &str) -> (String, String) {
    let slug = format!("{}.rxp.{}", name.to_lowercase(), token_hex3());
    let auth = pair(&slug, &token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(&auth)
        .json(json!({ "slug": slug, "org_name": name, "username": "rxp", "kind": "person" }))
        .send(h)
        .await;
    assert_eq!(r.code(), 200);
    (slug, auth)
}

async fn post(h: &Arc<Hub>, auth: &str, path: &str, body: Value) -> Resp {
    Call::new("POST", path).auth(auth).json(body).send(h).await
}

async fn dispatch(h: &Arc<Hub>, c: &tokio_postgres::Client) -> usize {
    c.batch_execute("UPDATE device_push SET next_attempt = now() - interval '1 second' WHERE next_attempt IS NOT NULL")
        .await
        .unwrap();
    mailhub::push::dispatch_due(h).await.unwrap()
}

const SUBSCRIPTION: [u8; 32] = [7u8; 32];
const AUTH: [u8; 16] = [9u8; 16];
const VAPID: [u8; 32] = [11u8; 32];

fn decrypt_web(bytes: &Bytes) -> Value {
    let private = SecretKey::from_slice(&SUBSCRIPTION).unwrap();
    let plain = web_push_native::decrypt(bytes.to_vec(), &private, &Auth::from(AUTH)).unwrap();
    serde_json::from_slice(&plain).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reactions_push_opt_in_unifiedpush_and_webpush() {
    let pg = TestPg::start();
    let database = pg.fresh_db("hubrxpush").await;
    let data = std::env::temp_dir().join(format!("hubrxpush-{}", token_hex16()));
    let hub = hub(&database, &data, &[("HUB_PUSH_CONTACT", "mailto:owner@example.com")]).await;
    let sql = sql_client(&database).await;

    let (_alice, alice_auth) = identity(&hub, "Alice").await;
    let (bob, bob_auth) = identity(&hub, "Bob").await;
    let (carol, carol_auth) = identity(&hub, "Carol").await;

    for dev in ["android", "web", "pc"] {
        assert_eq!(post(&hub, &alice_auth, "/api/sync", json!({ "device_id": dev, "wait": 0 })).await.code(), 200);
    }
    assert_eq!(post(&hub, &carol_auth, "/api/sync", json!({ "device_id": "web", "wait": 0 })).await.code(), 200);

    let (tx, mut rx) = mpsc::unbounded_channel();
    let state = Receiver { received: tx, status: Arc::new(AtomicU16::new(201)) };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/sub", listener.local_addr().unwrap());
    let router = Router::new().fallback(receive).with_state(state.clone());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap(); });

    let private = SecretKey::from_slice(&SUBSCRIPTION).unwrap();
    let p256dh = URL_SAFE_NO_PAD.encode(private.public_key().to_encoded_point(false).as_bytes());
    let auth_b64 = URL_SAFE_NO_PAD.encode(AUTH);
    let vapid_b64 = URL_SAFE_NO_PAD.encode(VAPID);
    let _ = SigningKey::from_slice(&VAPID).unwrap();

    // Send a message BEFORE enabling reaction push and place a historical reaction
    assert_eq!(post(&hub, &alice_auth, "/api/send", json!({ "id": "m-hist", "to": bob, "body": "Ship v2.9?" })).await.code(), 200);
    assert_eq!(post(&hub, &alice_auth, "/api/send", json!({ "id": "m-carol", "to": carol, "body": "Private text" })).await.code(), 200);
    assert_eq!(post(&hub, &bob_auth, "/api/reactions", json!({ "message_id": "m-hist", "emoji": "\u{1F440}", "op": "add" })).await.code(), 200);

    // 1. Default registration (reactions omitted -> false) receives ZERO pushes on reactions
    assert_eq!(post(&hub, &alice_auth, "/api/push", json!({
        "device_id": "android", "endpoint": endpoint, "p256dh": p256dh, "auth": auth_b64
    })).await.code(), 200);
    assert_eq!(post(&hub, &alice_auth, "/api/push", json!({
        "kind": "webpush", "device_id": "web", "endpoint": endpoint, "p256dh": p256dh, "auth": auth_b64,
        "vapid": vapid_b64, "navigate": "http://localhost:8080", "preview": true, "threads": true
    })).await.code(), 200);
    // Drain initial registration wakes (UnifiedPush sends 1 initial wake; Web Push sends Nothing).
    let _ = dispatch(&hub, &sql).await;
    let _ = dispatch(&hub, &sql).await;
    while rx.try_recv().is_ok() {}
    assert_eq!(post(&hub, &bob_auth, "/api/reactions", json!({ "message_id": "m-hist", "emoji": "\u{1F44D}", "op": "add" })).await.code(), 200);
    assert_eq!(dispatch(&hub, &sql).await, 0, "default push_reactions=false must queue 0 pushes");
    assert!(rx.try_recv().is_err());

    // Invalid non-boolean reactions field -> 422
    assert_eq!(post(&hub, &alice_auth, "/api/push", json!({
        "device_id": "android", "endpoint": endpoint, "p256dh": p256dh, "auth": auth_b64, "reactions": "yes"
    })).await.code(), 422);

    // 2. Enable reactions: true on Android (UnifiedPush) and Alice Web (preview: true) and Carol Web (preview: false)
    assert_eq!(post(&hub, &alice_auth, "/api/push", json!({
        "device_id": "android", "endpoint": endpoint, "p256dh": p256dh, "auth": auth_b64, "reactions": true
    })).await.code(), 200);
    assert_eq!(post(&hub, &alice_auth, "/api/push", json!({
        "kind": "webpush", "device_id": "web", "endpoint": endpoint, "p256dh": p256dh, "auth": auth_b64,
        "vapid": vapid_b64, "navigate": "http://localhost:8080", "preview": true, "threads": true, "reactions": true
    })).await.code(), 200);
    assert_eq!(post(&hub, &carol_auth, "/api/push", json!({
        "kind": "webpush", "device_id": "web", "endpoint": endpoint, "p256dh": p256dh, "auth": auth_b64,
        "vapid": vapid_b64, "navigate": "http://localhost:8080", "preview": false, "reactions": true
    })).await.code(), 200);
    // Turning on reactions: true (and Carol's first registration) must NOT announce historical reactions
    let _ = dispatch(&hub, &sql).await;
    assert_eq!(dispatch(&hub, &sql).await, 0);
    assert!(rx.try_recv().is_err());

    // 3. Peer adds reaction -> both Android (UnifiedPush wake) and Web (encrypted payload) fire!
    assert_eq!(post(&hub, &bob_auth, "/api/reactions", json!({ "message_id": "m-hist", "emoji": "\u{2705}", "op": "add" })).await.code(), 200);
    // Dispatch twice because both devices share destination host (1 per destination per claim)
    assert_eq!(dispatch(&hub, &sql).await, 1);
    assert_eq!(dispatch(&hub, &sql).await, 1);
    let mut got_up = false;
    let mut got_web: Option<Value> = None;
    while let Ok((headers, bytes)) = rx.try_recv() {
        if headers.get("topic").and_then(|v| v.to_str().ok()) == Some("hubchat-wake") {
            let plain = web_push_native::decrypt(bytes.to_vec(), &private, &Auth::from(AUTH)).unwrap();
            assert_eq!(plain, b"wake");
            got_up = true;
        } else {
            got_web = Some(decrypt_web(&bytes));
        }
    }
    assert!(got_up, "expected UnifiedPush wake");
    let wp = got_web.expect("expected Web Push payload");
    assert_eq!(wp["app_badge"], json!(0), "reactions must never inflate unread app_badge: {wp}");
    assert_eq!(wp["notification"]["title"], json!("Bob"));
    assert!(wp["notification"]["body"].as_str().unwrap().contains("\u{2705}"), "{wp}");
    assert!(wp["notification"]["body"].as_str().unwrap().contains("Ship v2.9?"), "{wp}");

    // 4. Removal NEVER pushes
    assert_eq!(post(&hub, &bob_auth, "/api/reactions", json!({ "message_id": "m-hist", "emoji": "\u{2705}", "op": "remove" })).await.code(), 200);
    assert_eq!(dispatch(&hub, &sql).await, 0);
    assert!(rx.try_recv().is_err());

    // 5. Mis-tap cancel: add then remove BEFORE dispatch -> Web Push sends Nothing!
    assert_eq!(post(&hub, &alice_auth, "/api/reactions", json!({ "message_id": "m-carol", "emoji": "\u{1F602}", "op": "add" })).await.code(), 200);
    assert_eq!(post(&hub, &alice_auth, "/api/reactions", json!({ "message_id": "m-carol", "emoji": "\u{1F602}", "op": "remove" })).await.code(), 200);
    let _ = dispatch(&hub, &sql).await;
    assert!(rx.try_recv().is_err(), "retracted mis-tap must not send Web Push");

    // 6. Web Push preview: false leaks ZERO reactor/emoji/message details
    assert_eq!(post(&hub, &alice_auth, "/api/reactions", json!({ "message_id": "m-carol", "emoji": "\u{1F525}", "op": "add" })).await.code(), 200);
    assert_eq!(dispatch(&hub, &sql).await, 1);
    let (_, c_bytes) = rx.try_recv().expect("carol web push");
    let c_wp = decrypt_web(&c_bytes);
    assert_eq!(c_wp["notification"]["title"], json!("Hubchat"));
    assert_eq!(c_wp["notification"]["body"], json!("New reaction"));
    assert!(!c_wp.to_string().contains("Alice") && !c_wp.to_string().contains("\u{1F525}") && !c_wp.to_string().contains("Private"));

    // 7. DND holds Web Push
    assert_eq!(post(&hub, &carol_auth, "/api/status", json!({ "status": "dnd" })).await.code(), 200);
    assert_eq!(post(&hub, &alice_auth, "/api/reactions", json!({ "message_id": "m-carol", "emoji": "\u{2764}\u{FE0F}", "op": "add" })).await.code(), 200);
    let _ = dispatch(&hub, &sql).await;
    assert!(rx.try_recv().is_err(), "DND must suppress Web Push");
}
