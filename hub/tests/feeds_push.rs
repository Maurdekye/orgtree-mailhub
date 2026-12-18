//! Feeds, part A2 (Mail hub 2.11.0): push for feed-aware devices (contract
//! A6). A real HTTP delivery to a local receiver. Run with --features
//! push-test.
//!
//! - `POST /api/push` takes `feeds` (default false) for both registration
//!   kinds; resending the registration without it turns it off.
//! - Only visible new incoming posts above H, to subscribed accounts, on
//!   devices registered with `feeds: true`, are pushed. Never backlog, own
//!   posts, reactions, withdrawals, names, or an account that only inspects,
//!   unsubscribed, in Do not disturb or blocking the author.
#![cfg(feature = "push-test")]
mod support;

use axum::{
    body::{Body, Bytes},
    extract::{Request, State},
    Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use http::Response;
use http_body_util::BodyExt;
use mailhub::Hub;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use support::*;
use tokio::sync::mpsc;
use web_push_native::p256::{elliptic_curve::sec1::ToEncodedPoint, SecretKey};

type Id = (String, String);

#[derive(Clone)]
struct Receiver {
    received: mpsc::UnboundedSender<(String, Bytes)>,
}

async fn receive(State(state): State<Receiver>, req: Request) -> Response<Body> {
    let (parts, body) = req.into_parts();
    let bytes = body.collect().await.unwrap().to_bytes();
    state.received.send((parts.uri.path().to_string(), bytes)).unwrap();
    Response::builder().status(201).body(Body::empty()).unwrap()
}

async fn register(hub: &Arc<Hub>, name: &str) -> Id {
    let slug = format!("{name}.fp.{}", token_hex3());
    let secret = token_hex16();
    let r = Call::new("POST", "/api/register")
        .auth(pair(&slug, &secret))
        .json(json!({ "slug": slug, "org_name": name, "username": "fp", "kind": "person" }))
        .send(hub)
        .await;
    assert_eq!(r.code(), 200, "register {slug}: {}", r.text());
    (slug, secret)
}

async fn post(hub: &Arc<Hub>, who: &Id, path: &str, body: Value) -> Resp {
    Call::new("POST", path).auth(pair(&who.0, &who.1)).json(body).send(hub).await
}

async fn feed_post(hub: &Arc<Hub>, hub_id: &str, who: &Id, feed: &str, op: &str, body: &str) -> String {
    let r = post(hub, who, "/api/feeds/send", json!({ "hub_id": hub_id, "feed_id": feed, "op": op, "body": body, "create_if_missing": true })).await;
    assert_eq!(r.code(), 200, "send {op}: {}", r.text());
    r.json()["post_id"].as_str().unwrap().to_string()
}

async fn subscribe(hub: &Arc<Hub>, hub_id: &str, who: &Id, feed: &str, limit: u64) {
    let r = Call::new("POST", "/api/feeds/subscribe")
        .auth(pair(&who.0, &who.1))
        .header("idempotency-key", format!("k{}", token_hex16()))
        .json(json!({ "hub_id": hub_id, "feed_id": feed, "limit": limit }))
        .send(hub)
        .await;
    assert_eq!(r.code(), 200, "subscribe: {}", r.text());
}

/// Wait until the fan-out worker has handled every committed feed change.
async fn fanned(sql: &tokio_postgres::Client) {
    for _ in 0..200 {
        let left: i64 = sql.query_one("SELECT count(*) FROM feeds WHERE fanned_through < change_seq", &[]).await.unwrap().get(0);
        if left == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("the fan-out worker did not catch up within 5 s");
}

/// The address's devices with a wake due. `pending` itself only counts up
/// (a sent wake clears `next_attempt`, not the counter).
async fn queued(sql: &tokio_postgres::Client, slug: &str) -> i64 {
    sql.query_one("SELECT count(*) FROM device_push WHERE slug = $1 AND next_attempt IS NOT NULL", &[&slug]).await.unwrap().get(0)
}

/// Make every wake due and send them all. One `dispatch_due` takes one wake
/// per destination host, and every test device shares the loopback host, so
/// it repeats until nothing is left to take (bounded); the total taken.
async fn dispatch(h: &Arc<Hub>, c: &tokio_postgres::Client) -> usize {
    let mut total = 0;
    for _ in 0..20 {
        c.batch_execute("UPDATE device_push SET next_attempt = now() - interval '1 second' WHERE next_attempt IS NOT NULL").await.unwrap();
        let n = mailhub::push::dispatch_due(h).await.unwrap();
        if n == 0 {
            return total;
        }
        total += n;
    }
    panic!("wakes still due after 20 rounds");
}

/// Send the wakes every registration queues (existing behaviour) and drop
/// what they deliver, so that what follows counts only feed wakes.
async fn drain_registrations<T: std::fmt::Debug>(h: &Arc<Hub>, c: &tokio_postgres::Client, rx: &mut mpsc::UnboundedReceiver<T>) {
    dispatch(h, c).await;
    while let Ok(Some(_)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {}
    let left: i64 = c.query_one("SELECT count(*) FROM device_push WHERE next_attempt IS NOT NULL", &[]).await.unwrap().get(0);
    assert_eq!(left, 0, "the registration wakes are sent");
}

fn keys() -> (String, String) {
    let private = SecretKey::from_slice(&[7u8; 32]).unwrap();
    (URL_SAFE_NO_PAD.encode(private.public_key().to_encoded_point(false).as_bytes()), URL_SAFE_NO_PAD.encode([9u8; 16]))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_registration_takes_feeds_default_false() {
    let pg = TestPg::start();
    let database = pg.fresh_db("fpreg").await;
    let data = std::env::temp_dir().join(format!("fpreg-{}", token_hex16()));
    let hub = hub(&database, &data, &[]).await;
    let sql = sql_client(&database).await;
    let bob = register(&hub, "bob").await;
    assert_eq!(post(&hub, &bob, "/api/sync", json!({ "device_id": "phone", "wait": 0 })).await.code(), 200);
    let (p256dh, auth) = keys();
    // a loopback endpoint the hub's endpoint policy admits under push-test
    // (a name that does not resolve is refused before any feed code runs)
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/id", listener.local_addr().unwrap());
    let base = json!({ "device_id": "phone", "endpoint": endpoint, "p256dh": p256dh, "auth": auth });
    let feeds_of = || async { sql.query_one("SELECT feeds FROM device_push WHERE device_id = 'phone'", &[]).await.unwrap().get::<_, bool>(0) };

    let r = post(&hub, &bob, "/api/push", base.clone()).await;
    assert_eq!(r.json(), json!({ "registered": true }), "{}", r.text());
    assert!(!feeds_of().await, "default false");
    let mut on = base.clone();
    on["feeds"] = json!(true);
    assert_eq!(post(&hub, &bob, "/api/push", on.clone()).await.json(), json!({ "registered": true }));
    assert!(feeds_of().await);
    // the complete registration again, without feeds: off
    assert_eq!(post(&hub, &bob, "/api/push", base.clone()).await.code(), 200);
    assert!(!feeds_of().await, "resending without feeds turns it off");
    for bad in [json!("yes"), json!(1), Value::Null] {
        let mut b = base.clone();
        b["feeds"] = bad.clone();
        let r = post(&hub, &bob, "/api/push", b).await;
        assert_eq!(r.code(), 422, "{bad}: {}", r.text());
    }
    // webpush takes it too
    let mut web = on.clone();
    web["kind"] = json!("webpush");
    web["vapid"] = json!(URL_SAFE_NO_PAD.encode([11u8; 32]));
    web["navigate"] = json!("http://localhost:8080");
    assert_eq!(post(&hub, &bob, "/api/push", web).await.json(), json!({ "registered": true }));
    assert!(feeds_of().await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unifiedpush_wakes_only_for_new_visible_incoming_posts_of_subscribed_feeds() {
    let pg = TestPg::start();
    let database = pg.fresh_db("fpup").await;
    let data = std::env::temp_dir().join(format!("fpup-{}", token_hex16()));
    let hub = hub(&database, &data, &[]).await;
    let sql = sql_client(&database).await;
    let hid = Call::new("GET", "/healthz").send(&hub).await.json()["hub_id"].as_str().unwrap().to_string();
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let carol = register(&hub, "carol").await;
    let dave = register(&hub, "dave").await;

    let (tx, mut rx) = mpsc::unbounded_channel();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new().fallback(receive).with_state(Receiver { received: tx });
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let (p256dh, auth) = keys();
    for (who, feeds) in [(&bob, true), (&carol, true), (&dave, false)] {
        assert_eq!(post(&hub, who, "/api/sync", json!({ "device_id": "phone", "wait": 0 })).await.code(), 200);
        let reg = json!({ "device_id": "phone", "endpoint": format!("{base}/{}", who.0), "p256dh": p256dh, "auth": auth, "feeds": feeds });
        assert_eq!(post(&hub, who, "/api/push", reg).await.json(), json!({ "registered": true }));
    }
    drain_registrations(&hub, &sql, &mut rx).await;

    // backlog, then subscriptions: bob and dave subscribe, carol only reads
    feed_post(&hub, &hid, &alice, "build", "m1", "backlog").await;
    subscribe(&hub, &hid, &bob, "build", 32).await;
    subscribe(&hub, &hid, &dave, "build", 0).await;
    let r = Call::new("POST", "/api/feeds/read")
        .auth(pair(&carol.0, &carol.1))
        .header("idempotency-key", "c-read")
        .json(json!({ "hub_id": hid, "feed_id": "build" }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    fanned(&sql).await;
    assert_eq!(queued(&sql, &bob.0).await, 0, "subscription history is quiet");

    // a new post by alice: bob (subscribed, feeds:true) is woken; carol
    // (inspector) and dave (feeds:false) are not
    feed_post(&hub, &hid, &alice, "build", "m2", "new").await;
    fanned(&sql).await;
    assert!(queued(&sql, &bob.0).await > 0, "bob is queued");
    assert_eq!(queued(&sql, &carol.0).await, 0, "an inspector is never pushed");
    assert_eq!(queued(&sql, &dave.0).await, 0, "a device without feeds is not woken for feeds");
    assert!(dispatch(&hub, &sql).await >= 1);
    let (path, body) = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.unwrap().unwrap();
    assert_eq!(path, format!("/{}", bob.0));
    assert_eq!(wake_text(&body), b"wake", "content-free signal");
    while let Ok(Some(extra)) = tokio::time::timeout(Duration::from_millis(300), rx.recv()).await {
        panic!("one push only, got another to {}", extra.0);
    }

    // never: bob's own post (reactions, withdrawals and names:
    // `unifiedpush_never_wakes_for_reactions_withdrawals_or_names`)
    feed_post(&hub, &hid, &bob, "build", "b1", "mine").await;
    fanned(&sql).await;
    assert_eq!(queued(&sql, &bob.0).await, 0, "own posts never push");

    // a blocked author is not eligible
    assert_eq!(post(&hub, &bob, "/api/blocks", json!({ "address": alice.0, "blocked": true })).await.code(), 200);
    feed_post(&hub, &hid, &alice, "build", "m3", "from a blocked author").await;
    fanned(&sql).await;
    dispatch(&hub, &sql).await;
    assert!(tokio::time::timeout(Duration::from_millis(500), rx.recv()).await.is_err(), "nothing for a blocked author");
    assert_eq!(post(&hub, &bob, "/api/blocks", json!({ "address": alice.0, "blocked": false })).await.code(), 200);

    // Do not disturb holds it at dispatch
    assert_eq!(post(&hub, &bob, "/api/status", json!({ "status": "dnd" })).await.code(), 200);
    feed_post(&hub, &hid, &alice, "build", "m4", "during dnd").await;
    fanned(&sql).await;
    dispatch(&hub, &sql).await;
    assert!(tokio::time::timeout(Duration::from_millis(500), rx.recv()).await.is_err(), "nothing during DND");
    assert_eq!(post(&hub, &bob, "/api/status", json!({ "status": "auto" })).await.code(), 200);

    // K25: a wake queued before an unsubscribe still goes, as the bare
    // `wake`, and the app then finds no feed news for that feed
    let r = post(&hub, &bob, "/api/sync", json!({ "device_id": "phone", "wait": 0, "feeds": "" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let news_cursor = r.json()["feeds"]["cursor"].as_str().unwrap().to_string();
    feed_post(&hub, &hid, &alice, "build", "m5", "queued").await;
    fanned(&sql).await;
    assert!(queued(&sql, &bob.0).await > 0, "queued while subscribed");
    let st = Call::new("GET", &format!("/api/feeds/resolve?hub_id={hid}&feed_id=build")).auth(pair(&bob.0, &bob.1)).send(&hub).await.json();
    let r = post(&hub, &bob, "/api/feeds/state", json!({ "hub_id": hid, "feed_id": "build", "op": "off", "if_rev": st["feed"]["state"]["rev"], "mode": "off" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    dispatch(&hub, &sql).await;
    let (path, body) = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.unwrap().unwrap();
    assert_eq!(path, format!("/{}", bob.0));
    assert_eq!(wake_text(&body), b"wake");
    let r = post(&hub, &bob, "/api/sync", json!({ "device_id": "phone", "wait": 0, "feeds": news_cursor })).await;
    let kinds: Vec<Value> = r.json()["feeds"]["changes"].as_array().unwrap().iter().filter(|c| c["feed_id"] == json!("build")).map(|c| c["type"].clone()).collect();
    assert_eq!(kinds, vec![json!("state")], "no feed content news after the unsubscribe: {}", r.text());

    // unsubscribed: a new post queues nothing
    feed_post(&hub, &hid, &alice, "build", "m6", "after").await;
    fanned(&sql).await;
    dispatch(&hub, &sql).await;
    assert!(tokio::time::timeout(Duration::from_millis(500), rx.recv()).await.is_err(), "nothing after the unsubscribe");
}

/// A reaction, a withdrawal and a name change never wake a subscriber.
/// Needs piece A3's reactions, remove and name routes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unifiedpush_never_wakes_for_reactions_withdrawals_or_names() {
    let pg = TestPg::start();
    let database = pg.fresh_db("fpupa3").await;
    let data = std::env::temp_dir().join(format!("fpupa3-{}", token_hex16()));
    let hub = hub(&database, &data, &[]).await;
    let sql = sql_client(&database).await;
    let hid = Call::new("GET", "/healthz").send(&hub).await.json()["hub_id"].as_str().unwrap().to_string();
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new().fallback(receive).with_state(Receiver { received: tx });
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let (p256dh, auth) = keys();
    assert_eq!(post(&hub, &bob, "/api/sync", json!({ "device_id": "phone", "wait": 0 })).await.code(), 200);
    let reg = json!({ "device_id": "phone", "endpoint": format!("{base}/{}", bob.0), "p256dh": p256dh, "auth": auth, "feeds": true });
    assert_eq!(post(&hub, &bob, "/api/push", reg).await.json(), json!({ "registered": true }));
    drain_registrations(&hub, &sql, &mut rx).await;
    let p1 = feed_post(&hub, &hid, &alice, "build", "m1", "backlog").await;
    let own = feed_post(&hub, &hid, &bob, "build", "b1", "mine").await;
    subscribe(&hub, &hid, &bob, "build", 0).await;
    fanned(&sql).await;
    assert_eq!(queued(&sql, &bob.0).await, 0);

    let r = post(&hub, &alice, "/api/feeds/reactions", json!({ "hub_id": hid, "feed_id": "build", "post_id": own, "action": "add", "emoji": "👍", "op": "e1" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let r = post(&hub, &alice, "/api/feeds/remove", json!({ "hub_id": hid, "feed_id": "build", "post_id": p1, "op": "d1" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let r = post(&hub, &alice, "/api/feeds/name", json!({ "hub_id": hid, "feed_id": "build", "name": "Build", "op": "n1" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    fanned(&sql).await;
    assert_eq!(queued(&sql, &bob.0).await, 0, "reactions, withdrawals and names never push");
}

const SUBSCRIPTION: [u8; 32] = [7u8; 32];
const AUTH: [u8; 16] = [9u8; 16];

/// A UnifiedPush body decrypted with the keys of `keys()`.
fn wake_text(bytes: &Bytes) -> Vec<u8> {
    let private = SecretKey::from_slice(&[7u8; 32]).unwrap();
    web_push_native::decrypt(bytes.to_vec(), &private, &web_push_native::Auth::from([9u8; 16])).unwrap()
}

fn opened(bytes: &Bytes) -> Value {
    let private = SecretKey::from_slice(&SUBSCRIPTION).unwrap();
    let plain = web_push_native::decrypt(bytes.to_vec(), &private, &web_push_native::Auth::from(AUTH)).unwrap();
    assert!(plain.len() <= 2000);
    serde_json::from_slice(&plain).unwrap()
}

/// P3: a feed post is its own Web Push, also when direct mail is waiting in
/// the same wake; preview on names the feed and the sender and opens the
/// feed; preview off says nothing of the feed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webpush_feed_notification_is_its_own_push_and_honours_preview() {
    let pg = TestPg::start();
    let database = pg.fresh_db("fpweb").await;
    let data = std::env::temp_dir().join(format!("fpweb-{}", token_hex16()));
    let hub = hub(&database, &data, &[]).await;
    let sql = sql_client(&database).await;
    let hid = Call::new("GET", "/healthz").send(&hub).await.json()["hub_id"].as_str().unwrap().to_string();
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let carol = register(&hub, "carol").await;

    let (tx, mut rx) = mpsc::unbounded_channel();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new().fallback(receive).with_state(Receiver { received: tx });
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let private = SecretKey::from_slice(&SUBSCRIPTION).unwrap();
    let p256dh = URL_SAFE_NO_PAD.encode(private.public_key().to_encoded_point(false).as_bytes());
    for (who, preview) in [(&bob, true), (&carol, false)] {
        assert_eq!(post(&hub, who, "/api/sync", json!({ "device_id": "web", "wait": 0 })).await.code(), 200);
        let reg = json!({ "kind": "webpush", "device_id": "web", "endpoint": format!("{base}/{}", who.0), "p256dh": p256dh,
            "auth": URL_SAFE_NO_PAD.encode(AUTH), "vapid": URL_SAFE_NO_PAD.encode([11u8; 32]), "navigate": "http://localhost:8080",
            "preview": preview, "feeds": true });
        assert_eq!(post(&hub, who, "/api/push", reg).await.json(), json!({ "registered": true }));
    }
    feed_post(&hub, &hid, &alice, "build", "m0", "backlog").await;
    subscribe(&hub, &hid, &bob, "build", 0).await;
    subscribe(&hub, &hid, &carol, "build", 0).await;
    fanned(&sql).await;

    // direct mail and a feed post in the same wake: two pushes to bob
    let r = post(&hub, &alice, "/api/send", json!({ "to": bob.0, "id": "dm1", "body": "a direct message", "kind": "message" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    feed_post(&hub, &hid, &alice, "build", "m1", "Ready to ship").await;
    fanned(&sql).await;
    dispatch(&hub, &sql).await;
    let mut got: Vec<(String, Value)> = Vec::new();
    while let Ok(Some((path, body))) = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await {
        got.push((path, opened(&body)));
    }
    let bobs: Vec<&Value> = got.iter().filter(|(p, _)| p == &format!("/{}", bob.0)).map(|(_, v)| v).collect();
    assert_eq!(bobs.len(), 2, "mail and feed are separate pushes: {got:?}");
    let feed = bobs.iter().find(|v| v["notification"]["tag"] == json!("hf-build")).expect("a feed notification");
    assert_eq!(feed["notification"]["title"], json!("#build · alice"));
    assert_eq!(feed["notification"]["body"], json!("Ready to ship"));
    assert_eq!(feed["notification"]["navigate"], json!(format!("http://localhost:8080/#/feed/{hid}/build")));
    assert!(bobs.iter().any(|v| v["notification"]["body"] == json!("a direct message")), "{bobs:?}");

    // preview off: nothing of the feed, no slug, no text
    let carols: Vec<&Value> = got.iter().filter(|(p, _)| p == &format!("/{}", carol.0)).map(|(_, v)| v).collect();
    assert_eq!(carols.len(), 1, "{got:?}");
    let n = &carols[0]["notification"];
    assert_eq!(n["title"], json!("Hubchat"));
    assert_eq!(n["body"], json!("New post"));
    assert_eq!(n["navigate"], json!("http://localhost:8080/"));
    assert_eq!(n["tag"], json!("hc-new"));
    let text = carols[0].to_string();
    assert!(!text.contains("build") && !text.contains("Ready") && !text.contains(&alice.0), "{text}");

    // two posts of one feed before the next wake: "2 new posts"; nothing
    // repeats what was already announced
    feed_post(&hub, &hid, &alice, "build", "m2", "two").await;
    feed_post(&hub, &hid, &alice, "build", "m3", "three").await;
    fanned(&sql).await;
    dispatch(&hub, &sql).await;
    let (path, body) = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.unwrap().unwrap();
    let v = opened(&body);
    let who = if path == format!("/{}", bob.0) { "bob" } else { "carol" };
    let (path2, body2) = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.unwrap().unwrap();
    assert_ne!(path, path2);
    let v2 = opened(&body2);
    let (vb, vc) = if who == "bob" { (v, v2) } else { (v2, v) };
    assert_eq!(vb["notification"]["body"], json!("2 new posts"), "{vb}");
    assert_eq!(vb["notification"]["tag"], json!("hf-build"));
    assert_eq!(vc["notification"]["body"], json!("2 new posts"), "{vc}");
    dispatch(&hub, &sql).await;
    assert!(tokio::time::timeout(Duration::from_millis(500), rx.recv()).await.is_err(), "nothing announced twice");
}

/// A6 recheck at dispatch for Web Push: a new subscription starts its alerts
/// at its own boundary (K17), even over a mark of the old one; Do not
/// disturb at dispatch sends nothing and keeps the mark, as with mail; a post
/// withdrawn before dispatch is not announced. The withdrawal is written by
/// SQL as the remove route writes it (A3's route is not on this branch).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webpush_feed_alerts_are_rechecked_at_dispatch() {
    let pg = TestPg::start();
    let database = pg.fresh_db("fpwebre").await;
    let data = std::env::temp_dir().join(format!("fpwebre-{}", token_hex16()));
    let hub = hub(&database, &data, &[]).await;
    let sql = sql_client(&database).await;
    let hid = Call::new("GET", "/healthz").send(&hub).await.json()["hub_id"].as_str().unwrap().to_string();
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;

    let (tx, mut rx) = mpsc::unbounded_channel();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new().fallback(receive).with_state(Receiver { received: tx });
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let private = SecretKey::from_slice(&SUBSCRIPTION).unwrap();
    let p256dh = URL_SAFE_NO_PAD.encode(private.public_key().to_encoded_point(false).as_bytes());
    assert_eq!(post(&hub, &bob, "/api/sync", json!({ "device_id": "web", "wait": 0 })).await.code(), 200);
    let reg = json!({ "kind": "webpush", "device_id": "web", "endpoint": format!("{base}/{}", bob.0), "p256dh": p256dh,
        "auth": URL_SAFE_NO_PAD.encode(AUTH), "vapid": URL_SAFE_NO_PAD.encode([11u8; 32]), "navigate": "http://localhost:8080",
        "preview": true, "feeds": true });
    assert_eq!(post(&hub, &bob, "/api/push", reg).await.json(), json!({ "registered": true }));
    feed_post(&hub, &hid, &alice, "build", "m0", "backlog").await;
    subscribe(&hub, &hid, &bob, "build", 0).await;
    fanned(&sql).await;
    let bobs_pushes = |rx: &mut mpsc::UnboundedReceiver<(String, Bytes)>| {
        let mut out = Vec::new();
        while let Ok((path, body)) = rx.try_recv() {
            assert_eq!(path, format!("/{}", bob.0));
            out.push(opened(&body));
        }
        out
    };
    let settle = || tokio::time::sleep(Duration::from_millis(700));

    // 1. K17: a post queued in the first subscription (a mark of its epoch),
    // then unsubscribe, two posts, subscribe again with limit 0, one post:
    // the push names that one post only
    feed_post(&hub, &hid, &alice, "build", "m1", "first epoch").await;
    fanned(&sql).await;
    let st = Call::new("GET", &format!("/api/feeds/resolve?hub_id={hid}&feed_id=build")).auth(pair(&bob.0, &bob.1)).send(&hub).await.json();
    let r = post(&hub, &bob, "/api/feeds/state", json!({ "hub_id": hid, "feed_id": "build", "op": "off1", "if_rev": st["feed"]["state"]["rev"], "mode": "off" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    feed_post(&hub, &hid, &alice, "build", "m2", "while off").await;
    feed_post(&hub, &hid, &alice, "build", "m3", "still off").await;
    subscribe(&hub, &hid, &bob, "build", 0).await;
    feed_post(&hub, &hid, &alice, "build", "m4", "after subscribing again").await;
    fanned(&sql).await;
    dispatch(&hub, &sql).await;
    settle().await;
    let got = bobs_pushes(&mut rx);
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0]["notification"]["title"], json!("#build · alice"), "{}", got[0]);
    assert_eq!(got[0]["notification"]["body"], json!("after subscribing again"), "{}", got[0]);

    // 2. Do not disturb at dispatch: nothing, and the mark stays
    assert_eq!(post(&hub, &bob, "/api/status", json!({ "status": "dnd" })).await.code(), 200);
    feed_post(&hub, &hid, &alice, "build", "m5", "during dnd").await;
    fanned(&sql).await;
    dispatch(&hub, &sql).await;
    settle().await;
    assert_eq!(bobs_pushes(&mut rx).len(), 0, "no alert in Do not disturb");
    assert_eq!(post(&hub, &bob, "/api/status", json!({ "status": "auto" })).await.code(), 200);
    feed_post(&hub, &hid, &alice, "build", "m6", "after dnd").await;
    fanned(&sql).await;
    dispatch(&hub, &sql).await;
    settle().await;
    let got = bobs_pushes(&mut rx);
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0]["notification"]["title"], json!("#build"), "several posts of one feed: the feed alone: {}", got[0]);
    assert_eq!(got[0]["notification"]["body"], json!("2 new posts"), "{}", got[0]);

    // 3. fanned out, then withdrawn before dispatch: not announced
    let w = feed_post(&hub, &hid, &alice, "build", "m7", "withdrawn soon").await;
    fanned(&sql).await;
    sql.execute("UPDATE feed_posts SET removed_at = now() WHERE id = $1", &[&w]).await.unwrap();
    dispatch(&hub, &sql).await;
    settle().await;
    assert_eq!(bobs_pushes(&mut rx).len(), 0, "a withdrawn post is not announced");
}

// ---------------------------------------------------------------------------
// 5b (addendum section 5): under `references_only` the hub pushes only for
// posts that reference the account. The mark, the flag in `state` and the
// reference rule are the core seat's; these tests use them through the wire
// only (`state` with `references_only`, a `@net:<address>` mention, a
// `reply_to` of the account's post).

/// A hub with a local push receiver.
struct Rig {
    _pg: TestPg,
    hub: Arc<Hub>,
    sql: tokio_postgres::Client,
    hid: String,
    rx: mpsc::UnboundedReceiver<(String, Bytes)>,
    base: String,
}

async fn rig(name: &str) -> Rig {
    let pg = TestPg::start();
    let database = pg.fresh_db(name).await;
    let data = std::env::temp_dir().join(format!("{name}-{}", token_hex16()));
    let hub = hub(&database, &data, &[]).await;
    let sql = sql_client(&database).await;
    let hid = Call::new("GET", "/healthz").send(&hub).await.json()["hub_id"].as_str().unwrap().to_string();
    let (tx, rx) = mpsc::unbounded_channel();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new().fallback(receive).with_state(Receiver { received: tx });
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    Rig { _pg: pg, hub, sql, hid, rx, base }
}

/// A Web Push device of `who` registered for feeds, preview on; its pushes
/// arrive at `/<address>-<device>`.
async fn web_device(r: &Rig, who: &Id, device: &str) {
    let private = SecretKey::from_slice(&SUBSCRIPTION).unwrap();
    let p256dh = URL_SAFE_NO_PAD.encode(private.public_key().to_encoded_point(false).as_bytes());
    assert_eq!(post(&r.hub, who, "/api/sync", json!({ "device_id": device, "wait": 0 })).await.code(), 200);
    let reg = json!({ "kind": "webpush", "device_id": device, "endpoint": format!("{}/{}-{device}", r.base, who.0), "p256dh": p256dh,
        "auth": URL_SAFE_NO_PAD.encode(AUTH), "vapid": URL_SAFE_NO_PAD.encode([11u8; 32]), "navigate": "http://localhost:8080",
        "preview": true, "feeds": true });
    assert_eq!(post(&r.hub, who, "/api/push", reg).await.json(), json!({ "registered": true }));
}

/// Send every due wake and take what the receiver got: (path, opened payload).
async fn web_pushes(r: &mut Rig) -> Vec<(String, Value)> {
    dispatch(&r.hub, &r.sql).await;
    let mut out = Vec::new();
    while let Ok(Some((path, body))) = tokio::time::timeout(Duration::from_millis(700), r.rx.recv()).await {
        out.push((path, opened(&body)));
    }
    out
}

/// The pushes of `got` that went to a device of `who`.
fn to<'a>(got: &'a [(String, Value)], who: &Id) -> Vec<&'a Value> {
    got.iter().filter(|(p, _)| p.starts_with(&format!("/{}-", who.0))).map(|(_, v)| v).collect()
}

/// Set the flag through `state` (addendum section 4).
async fn references_only(r: &Rig, who: &Id, feed: &str, on: bool, op: &str) {
    let st = Call::new("GET", &format!("/api/feeds/resolve?hub_id={}&feed_id={feed}", r.hid)).auth(pair(&who.0, &who.1)).send(&r.hub).await.json();
    let res = post(&r.hub, who, "/api/feeds/state", json!({ "hub_id": r.hid, "feed_id": feed, "op": op, "if_rev": st["feed"]["state"]["rev"], "references_only": on })).await;
    assert_eq!(res.code(), 200, "references_only {on}: {}", res.text());
}

async fn feed_reply(r: &Rig, who: &Id, feed: &str, op: &str, body: &str, reply_to: &str) -> String {
    let res = post(&r.hub, who, "/api/feeds/send", json!({ "hub_id": r.hid, "feed_id": feed, "op": op, "body": body, "reply_to": reply_to })).await;
    assert_eq!(res.code(), 200, "reply {op}: {}", res.text());
    res.json()["post_id"].as_str().unwrap().to_string()
}

/// Section 5, Web Push: under the flag only a reference is eligible, at
/// fan-out (nothing is queued for a plain post) and in the push; "N new
/// posts" counts references only; an account without the flag is pushed as
/// before; never the account's own post; Do not disturb silences references.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webpush_under_references_only_alerts_only_for_references_and_counts_them() {
    let mut r = rig("fpref").await;
    let alice = register(&r.hub, "alice").await;
    let bob = register(&r.hub, "bob").await;
    let carol = register(&r.hub, "carol").await;
    web_device(&r, &bob, "web").await;
    web_device(&r, &carol, "web").await;
    feed_post(&r.hub, &r.hid, &alice, "build", "m0", "backlog").await;
    subscribe(&r.hub, &r.hid, &bob, "build", 0).await;
    subscribe(&r.hub, &r.hid, &carol, "build", 0).await;
    references_only(&r, &bob, "build", true, "ro1").await;
    let b1 = feed_post(&r.hub, &r.hid, &bob, "build", "b1", "bob asks").await;
    fanned(&r.sql).await;
    web_pushes(&mut r).await;

    // a plain post: nothing queued for bob; carol, without the flag, as before
    feed_post(&r.hub, &r.hid, &alice, "build", "p1", "plain").await;
    fanned(&r.sql).await;
    assert_eq!(queued(&r.sql, &bob.0).await, 0, "a plain post queues nothing under the flag");
    assert!(queued(&r.sql, &carol.0).await > 0, "carol is queued as before");
    let got = web_pushes(&mut r).await;
    assert_eq!(to(&got, &bob).len(), 0, "{got:?}");
    assert_eq!(to(&got, &carol).len(), 1, "{got:?}");

    // a mention, a plain post and a reply before the next wake: bob's push
    // counts the two references, carol's all three
    feed_post(&r.hub, &r.hid, &alice, "build", "p2", &format!("@net:{} can you look?", bob.0)).await;
    feed_post(&r.hub, &r.hid, &alice, "build", "p3", "plain again").await;
    feed_reply(&r, &alice, "build", "p4", "agreed", &b1).await;
    fanned(&r.sql).await;
    let got = web_pushes(&mut r).await;
    let bobs = to(&got, &bob);
    assert_eq!(bobs.len(), 1, "{got:?}");
    assert_eq!(bobs[0]["notification"]["title"], json!("#build"), "{}", bobs[0]);
    assert_eq!(bobs[0]["notification"]["body"], json!("2 new posts"), "references only: {}", bobs[0]);
    let carols = to(&got, &carol);
    assert_eq!(carols.len(), 1, "{got:?}");
    assert_eq!(carols[0]["notification"]["body"], json!("3 new posts"), "{}", carols[0]);

    // a lone reference names its sender and its text, as before
    let text = format!("thanks @net:{}", bob.0);
    feed_post(&r.hub, &r.hid, &alice, "build", "p5", &text).await;
    fanned(&r.sql).await;
    let got = web_pushes(&mut r).await;
    let bobs = to(&got, &bob);
    assert_eq!(bobs.len(), 1, "{got:?}");
    assert_eq!(bobs[0]["notification"]["title"], json!("#build · alice"), "{}", bobs[0]);
    assert_eq!(bobs[0]["notification"]["body"], json!(text), "{}", bobs[0]);

    // never bob's own post, even one that mentions him
    feed_post(&r.hub, &r.hid, &bob, "build", "b2", &format!("@net:{} note to self", bob.0)).await;
    fanned(&r.sql).await;
    assert_eq!(queued(&r.sql, &bob.0).await, 0, "own posts never push");
    let got = web_pushes(&mut r).await;
    assert_eq!(to(&got, &bob).len(), 0, "{got:?}");

    // Do not disturb silences references too
    assert_eq!(post(&r.hub, &bob, "/api/status", json!({ "status": "dnd" })).await.code(), 200);
    feed_post(&r.hub, &r.hid, &alice, "build", "p6", &format!("@net:{} during dnd", bob.0)).await;
    fanned(&r.sql).await;
    let got = web_pushes(&mut r).await;
    assert_eq!(to(&got, &bob).len(), 0, "no alert in Do not disturb: {got:?}");
}

/// Section 5: the check before the send reads the flag live. A plain post
/// queued while the flag was off is not announced once the flag is on, and
/// the next reference's push counts only itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webpush_flag_turned_on_before_the_send_leaves_plain_posts_out() {
    let mut r = rig("fprefon").await;
    let alice = register(&r.hub, "alice").await;
    let bob = register(&r.hub, "bob").await;
    web_device(&r, &bob, "web").await;
    feed_post(&r.hub, &r.hid, &alice, "build", "m0", "backlog").await;
    subscribe(&r.hub, &r.hid, &bob, "build", 0).await;
    fanned(&r.sql).await;
    web_pushes(&mut r).await;

    feed_post(&r.hub, &r.hid, &alice, "build", "p1", "plain, queued before the flag").await;
    fanned(&r.sql).await;
    assert!(queued(&r.sql, &bob.0).await > 0, "queued while the flag is off");
    references_only(&r, &bob, "build", true, "ro1").await;
    let got = web_pushes(&mut r).await;
    assert_eq!(to(&got, &bob).len(), 0, "the flag is read at the send: {got:?}");

    let text = format!("@net:{} a reference", bob.0);
    feed_post(&r.hub, &r.hid, &alice, "build", "p2", &text).await;
    fanned(&r.sql).await;
    let got = web_pushes(&mut r).await;
    let bobs = to(&got, &bob);
    assert_eq!(bobs.len(), 1, "{got:?}");
    assert_eq!(bobs[0]["notification"]["title"], json!("#build · alice"), "one post, not two: {}", bobs[0]);
    assert_eq!(bobs[0]["notification"]["body"], json!(text), "{}", bobs[0]);
}

/// Section 5, UnifiedPush: the same test at fan-out. A plain post queues no
/// wake under the flag; a mention and a reply to the account's post do.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unifiedpush_under_references_only_wakes_only_for_references() {
    let mut r = rig("fprefup").await;
    let alice = register(&r.hub, "alice").await;
    let bob = register(&r.hub, "bob").await;
    let (p256dh, auth) = keys();
    assert_eq!(post(&r.hub, &bob, "/api/sync", json!({ "device_id": "phone", "wait": 0 })).await.code(), 200);
    let reg = json!({ "device_id": "phone", "endpoint": format!("{}/{}-phone", r.base, bob.0), "p256dh": p256dh, "auth": auth, "feeds": true });
    assert_eq!(post(&r.hub, &bob, "/api/push", reg).await.json(), json!({ "registered": true }));
    drain_registrations(&r.hub, &r.sql, &mut r.rx).await;
    feed_post(&r.hub, &r.hid, &alice, "build", "m0", "backlog").await;
    subscribe(&r.hub, &r.hid, &bob, "build", 0).await;
    references_only(&r, &bob, "build", true, "ro1").await;
    let b1 = feed_post(&r.hub, &r.hid, &bob, "build", "b1", "bob asks").await;
    fanned(&r.sql).await;
    assert_eq!(queued(&r.sql, &bob.0).await, 0, "own posts never wake");

    feed_post(&r.hub, &r.hid, &alice, "build", "p1", "plain").await;
    fanned(&r.sql).await;
    assert_eq!(queued(&r.sql, &bob.0).await, 0, "a plain post never wakes under the flag");

    for (op, text) in [("p2", format!("@net:{} look", bob.0)), ("p3", String::new())] {
        if text.is_empty() {
            feed_reply(&r, &alice, "build", op, "a reply", &b1).await;
        } else {
            feed_post(&r.hub, &r.hid, &alice, "build", op, &text).await;
        }
        fanned(&r.sql).await;
        assert!(queued(&r.sql, &bob.0).await > 0, "{op}: a reference wakes");
        assert!(dispatch(&r.hub, &r.sql).await >= 1);
        let (path, body) = tokio::time::timeout(Duration::from_secs(5), r.rx.recv()).await.unwrap().unwrap();
        assert_eq!(path, format!("/{}-phone", bob.0));
        assert_eq!(wake_text(&body), b"wake", "content-free");
    }
}

/// Section 5: turning the flag off never alerts for a post from before the
/// change. A plain post committed while the flag was on and fanned out only
/// after it went off (made deterministic by moving `fanned_through` back
/// over that post's change and running the pass again) is announced on no
/// device: not on one that already has a mark of this feed (`web`, from an
/// earlier reference), nor on one that has none yet (`web2`). A post after
/// the change alerts on both and names only itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webpush_flag_turned_off_never_alerts_for_a_post_from_before_the_change() {
    let mut r = rig("fprefoff").await;
    let alice = register(&r.hub, "alice").await;
    let bob = register(&r.hub, "bob").await;
    web_device(&r, &bob, "web").await;
    feed_post(&r.hub, &r.hid, &alice, "build", "m0", "backlog").await;
    subscribe(&r.hub, &r.hid, &bob, "build", 0).await;
    references_only(&r, &bob, "build", true, "ro1").await;
    feed_post(&r.hub, &r.hid, &alice, "build", "p1", &format!("@net:{} first", bob.0)).await;
    fanned(&r.sql).await;
    let got = web_pushes(&mut r).await;
    assert_eq!(to(&got, &bob).len(), 1, "the reference makes web's mark: {got:?}");
    web_device(&r, &bob, "web2").await;
    web_pushes(&mut r).await;

    let before: i64 = r.sql.query_one("SELECT change_seq FROM feeds WHERE slug = 'build'", &[]).await.unwrap().get(0);
    feed_post(&r.hub, &r.hid, &alice, "build", "p2", "plain, committed before the change").await;
    fanned(&r.sql).await;
    assert_eq!(queued(&r.sql, &bob.0).await, 0, "the flag is on: nothing queued");
    references_only(&r, &bob, "build", false, "ro2").await;
    // as if p2 had fanned out only after the change
    r.sql.execute("UPDATE feeds SET fanned_through = $1 WHERE slug = 'build'", &[&before]).await.unwrap();
    mailhub::feeds::fanout::pass(&r.hub).await.unwrap();
    let got = web_pushes(&mut r).await;
    assert_eq!(to(&got, &bob).len(), 0, "a post from before the change never alerts: {got:?}");

    feed_post(&r.hub, &r.hid, &alice, "build", "p3", "after the change").await;
    fanned(&r.sql).await;
    let got = web_pushes(&mut r).await;
    let mut paths: Vec<&str> = got.iter().filter(|(p, _)| p.starts_with(&format!("/{}-", bob.0))).map(|(p, _)| p.as_str()).collect();
    paths.sort();
    assert_eq!(paths, vec![format!("/{}-web", bob.0), format!("/{}-web2", bob.0)], "{got:?}");
    for v in to(&got, &bob) {
        assert_eq!(v["notification"]["title"], json!("#build · alice"), "{v}");
        assert_eq!(v["notification"]["body"], json!("after the change"), "{v}");
    }
}

/// Section 5 and K57 point 7: "the account's own post" is the same address
/// AND the same owner, at fan-out and in the push. A post written under
/// bob's address by an earlier owner (made by SQL: the post and its change
/// carry another owner, then the fan-out runs again over that change) is
/// announced to bob.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_post_by_an_earlier_owner_of_the_address_is_not_the_accounts_own() {
    let mut r = rig("fpowner").await;
    let alice = register(&r.hub, "alice").await;
    let bob = register(&r.hub, "bob").await;
    web_device(&r, &bob, "web").await;
    feed_post(&r.hub, &r.hid, &alice, "build", "m0", "backlog").await;
    subscribe(&r.hub, &r.hid, &bob, "build", 0).await;
    fanned(&r.sql).await;
    web_pushes(&mut r).await;

    let p = feed_post(&r.hub, &r.hid, &bob, "build", "b1", "by an earlier owner").await;
    fanned(&r.sql).await;
    let got = web_pushes(&mut r).await;
    assert_eq!(to(&got, &bob).len(), 0, "bob's own post: {got:?}");

    r.sql.execute("UPDATE feed_posts SET from_fp = 'an-earlier-owner' WHERE id = $1", &[&p]).await.unwrap();
    r.sql.execute("UPDATE feed_changes SET author_fp = 'an-earlier-owner' WHERE post_id = $1 AND slot = 'post'", &[&p]).await.unwrap();
    r.sql.execute("UPDATE feeds SET fanned_through = fanned_through - 1 WHERE slug = 'build'", &[]).await.unwrap();
    mailhub::feeds::fanout::pass(&r.hub).await.unwrap();
    let got = web_pushes(&mut r).await;
    let bobs = to(&got, &bob);
    assert_eq!(bobs.len(), 1, "same address, another owner: not bob's own: {got:?}");
    assert_eq!(bobs[0]["notification"]["body"], json!("by an earlier owner"), "{}", bobs[0]);
}
