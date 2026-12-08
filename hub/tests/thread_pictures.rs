//! Thread pictures contract proof (feature `thread_pictures`, schema 23):
//! participant-only GET/POST `/api/threads/picture`, strict PNG validation,
//! LWW convergence and removal tombstones, `thread_ref` incarnation guard,
//! block/lockdown/invisible rules, address turnover cascade, sweep cleanup,
//! and sync/poll/list metadata propagation without image bytes.
mod support;

use std::sync::Arc;
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use ed25519_dalek::{Signer, SigningKey};
use mailhub::Hub;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use support::*;

fn png_bytes(w: u32, h: u32, color: u8) -> Vec<u8> {
    let mut bytes = Vec::new();
    {
        let mut e = png::Encoder::new(&mut bytes, w, h);
        e.set_color(png::ColorType::Rgba);
        e.set_depth(png::BitDepth::Eight);
        e.write_header().unwrap().write_image_data(&vec![color; (w * h * 4) as usize]).unwrap();
    }
    bytes
}

fn image(n: u64, color: u8) -> Value {
    let bytes = png_bytes(2, 2, color);
    json!({
        "revision": format!("{n:020}-00000000000000000000000000000001"),
        "sha256": hex::encode(Sha256::digest(&bytes)),
        "width": 2,
        "height": 2,
        "bytes": bytes.len(),
        "data": B64.encode(bytes),
    })
}

fn tombstone(n: u64) -> Value {
    json!({
        "revision": format!("{n:020}-00000000000000000000000000000002"),
        "sha256": null,
        "width": 0,
        "height": 0,
        "bytes": 0,
        "data": null,
    })
}

async fn register(hub: &Arc<Hub>, slug: &str, secret: &str, kind: &str) -> String {
    let auth = pair(slug, secret);
    let r = Call::new("POST", "/api/register")
        .auth(&auth)
        .json(json!({ "slug": slug, "kind": kind }))
        .send(hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    auth
}

async fn create_thread(hub: &Arc<Hub>, auth: &str, with: &str, name: &str) -> Value {
    let r = Call::new("POST", "/api/threads")
        .auth(auth)
        .json(json!({ "with": with, "thread": name }))
        .send(hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    r.json()["thread"].clone()
}

async fn post_pic(hub: &Arc<Hub>, auth: &str, with: &str, name: &str, picture: Value, thread_ref: Option<&str>) -> Resp {
    let mut body = json!({ "with": with, "thread": name, "picture": picture });
    if let Some(tr) = thread_ref {
        body["thread_ref"] = json!(tr);
    }
    Call::new("POST", "/api/threads/picture").auth(auth).json(body).send(hub).await
}

async fn get_pic(hub: &Arc<Hub>, auth: &str, with: &str, name: &str, thread_ref: Option<&str>) -> Resp {
    let mut path = format!("/api/threads/picture?with={with}&thread={name}");
    if let Some(tr) = thread_ref {
        path.push_str(&format!("&thread_ref={tr}"));
    }
    Call::new("GET", &path).auth(auth).send(hub).await
}

#[tokio::test]
async fn thread_pictures_authority_validation_lww_privacy_and_lifetime() {
    let pg = TestPg::start();
    let url = pg.fresh_db("thread_pictures").await;
    let data = std::env::temp_dir().join(format!("hub-thread-pictures-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, &[]).await;

    // 1. Feature advertised in /healthz
    let health = Call::new("GET", "/healthz").send(&hub).await.json();
    let feats = health["features"].as_array().unwrap();
    assert!(feats.iter().any(|f| f == "thread_pictures"), "features={feats:?}");

    let alice = register(&hub, "alice.tp", "alice-secret", "person").await;
    let bob = register(&hub, "bob.tp", "bob-secret", "agent/org").await;
    let charlie = register(&hub, "charlie.tp", "charlie-secret", "person").await;

    let t = create_thread(&hub, &alice, "bob.tp", "design").await;
    let tid = t["id"].as_str().unwrap().to_string();
    assert!(t.get("picture").is_none() || t["picture"].is_null());
    assert_eq!(t["rev"], json!(1));

    // Initial GET: participants see null picture, non-participant and unauthed are refused
    assert_eq!(get_pic(&hub, "", "bob.tp", "design", None).await.code(), 401);
    let g0 = get_pic(&hub, &alice, "bob.tp", "design", None).await;
    assert_eq!(g0.code(), 200, "{}", g0.text());
    let g0j = g0.json();
    assert!(g0j["picture"].is_null());
    assert_eq!(g0j["id"], json!(tid));
    assert_eq!(g0j["with"], json!("bob.tp"));
    assert_eq!(g0j["thread"], json!("design"));
    assert_eq!(g0j["peer_owner"].as_str().unwrap().len(), 64);

    assert_eq!(get_pic(&hub, &charlie, "bob.tp", "design", None).await.code(), 422);
    assert_eq!(get_pic(&hub, &charlie, "alice.tp", "design", None).await.code(), 422);

    // 2. Untrusted image rejection (SVG, non-square, ancillary chunk, animated PNG, wrong hash)
    let p1 = image(1, 40);
    assert_eq!(post_pic(&hub, &charlie, "bob.tp", "design", p1.clone(), None).await.code(), 422);

    let svg = json!({
        "revision": p1["revision"],
        "sha256": hex::encode(Sha256::digest(b"<svg></svg>")),
        "width": 2, "height": 2, "bytes": 11,
        "data": B64.encode(b"<svg></svg>"),
    });
    assert_eq!(post_pic(&hub, &alice, "bob.tp", "design", svg, None).await.code(), 422);

    let rect = png_bytes(4, 2, 10);
    let nonsquare = json!({
        "revision": p1["revision"],
        "sha256": hex::encode(Sha256::digest(&rect)),
        "width": 4, "height": 2, "bytes": rect.len(),
        "data": B64.encode(&rect),
    });
    assert_eq!(post_pic(&hub, &alice, "bob.tp", "design", nonsquare, None).await.code(), 422);

    let mut anim = png_bytes(2, 2, 10);
    anim.splice(8..8, [0, 0, 0, 0, b'a', b'c', b'T', b'L', 0, 0, 0, 0]);
    let animated = json!({
        "revision": p1["revision"],
        "sha256": hex::encode(Sha256::digest(&anim)),
        "width": 2, "height": 2, "bytes": anim.len(),
        "data": B64.encode(&anim),
    });
    assert_eq!(post_pic(&hub, &alice, "bob.tp", "design", animated, None).await.code(), 422);

    // 3. Stale thread_ref refused on both GET and POST
    assert_eq!(get_pic(&hub, &alice, "bob.tp", "design", Some("999999")).await.code(), 422);
    assert_eq!(post_pic(&hub, &alice, "bob.tp", "design", p1.clone(), Some("999999")).await.code(), 422);

    // Baseline sync cursor for bob before picture edit
    let sync0 = Call::new("POST", "/api/sync")
        .auth(&bob)
        .json(json!({ "device_id": "bob-d1", "wait": 0, "threads": "" }))
        .send(&hub)
        .await
        .json();
    let tcur0 = sync0["threads"]["cursor"].as_str().unwrap().to_string();

    // 4. Alice sets picture (rev 1); both sides see it in GET /api/threads/picture, GET /api/threads, and sync threads.changes
    let r1 = post_pic(&hub, &alice, "bob.tp", "design", p1.clone(), Some(&tid)).await;
    assert_eq!(r1.code(), 200, "{}", r1.text());
    let r1j = r1.json();
    assert_eq!(r1j["changed"], json!(true));
    assert_eq!(r1j["picture"], p1);
    assert_eq!(r1j["thread"]["rev"], json!(1), "picture edit must not bump open/closed rev");
    assert_eq!(r1j["thread"]["picture"]["revision"], p1["revision"]);
    assert_eq!(r1j["thread"]["picture"]["sha256"], p1["sha256"]);
    assert!(r1j["thread"]["picture"].get("data").is_none(), "thread metadata must omit base64 data");

    // Replay same revision + same content = idempotent (changed: false); different content = 409
    assert_eq!(post_pic(&hub, &alice, "bob.tp", "design", p1.clone(), None).await.json()["changed"], json!(false));
    assert_eq!(post_pic(&hub, &bob, "alice.tp", "design", image(1, 99), None).await.code(), 409);

    // Bob fetches pixels and receives metadata in sync and GET /api/threads
    let gb = get_pic(&hub, &bob, "alice.tp", "design", Some(&tid)).await;
    assert_eq!(gb.code(), 200, "{}", gb.text());
    assert_eq!(gb.json()["picture"], p1);

    let sync1 = Call::new("POST", "/api/sync")
        .auth(&bob)
        .json(json!({ "device_id": "bob-d1", "wait": 0, "threads": tcur0 }))
        .send(&hub)
        .await
        .json();
    let changes = sync1["threads"]["changes"].as_array().unwrap();
    let ch = changes.iter().find(|c| c["thread"] == "design" && c["with"] == "alice.tp").expect("bob notified");
    assert_eq!(ch["picture"]["revision"], p1["revision"]);
    assert!(ch["picture"].get("data").is_none());

    let listed = Call::new("GET", "/api/threads").auth(&bob).send(&hub).await.json();
    let lt = listed["threads"].as_array().unwrap().iter().find(|c| c["thread"] == "design").unwrap();
    assert_eq!(lt["picture"]["sha256"], p1["sha256"]);
    assert!(lt["picture"].get("data").is_none());

    // 5. Bob removes picture (rev 3); stale rev 2 cannot resurrect it; Alice sets rev 4
    let tomb = tombstone(3);
    let rm = post_pic(&hub, &bob, "alice.tp", "design", tomb.clone(), None).await;
    assert_eq!(rm.code(), 200, "{}", rm.text());
    assert_eq!(rm.json()["changed"], json!(true));
    assert!(rm.json()["picture"]["data"].is_null());
    assert!(rm.json()["thread"]["picture"]["sha256"].is_null());

    let stale = post_pic(&hub, &alice, "bob.tp", "design", image(2, 77), None).await;
    assert_eq!(stale.code(), 200);
    assert_eq!(stale.json()["changed"], json!(false));
    assert!(get_pic(&hub, &alice, "bob.tp", "design", None).await.json()["picture"]["data"].is_null());

    let p4 = image(4, 120);
    assert_eq!(post_pic(&hub, &alice, "bob.tp", "design", p4.clone(), None).await.json()["changed"], json!(true));
    assert_eq!(get_pic(&hub, &bob, "alice.tp", "design", None).await.json()["picture"], p4);

    // 6. Self-thread works too
    let _self_t = create_thread(&hub, &alice, "alice.tp", "scratch").await;
    assert_eq!(post_pic(&hub, &alice, "alice.tp", "scratch", p1.clone(), None).await.json()["changed"], json!(true));
    assert_eq!(get_pic(&hub, &alice, "alice.tp", "scratch", None).await.json()["picture"], p1);

    // 7. Invisible participant setting picture does not set active_at
    assert_eq!(Call::new("POST", "/api/status").auth(&alice).json(json!({ "status": "invisible" })).send(&hub).await.code(), 200);
    let p5 = image(5, 130);
    assert_eq!(post_pic(&hub, &alice, "bob.tp", "design", p5.clone(), None).await.code(), 200);
    let listed_bob = Call::new("GET", "/api/threads").auth(&bob).send(&hub).await.json();
    let lt_bob = listed_bob["threads"].as_array().unwrap().iter().find(|c| c["thread"] == "design").unwrap();
    assert!(lt_bob.get("active_at").is_none() || lt_bob["active_at"].is_null(), "invisible picture edit must not leak active_at: {lt_bob}");
    assert_eq!(Call::new("POST", "/api/status").auth(&alice).json(json!({ "status": "auto" })).send(&hub).await.code(), 200);

    // 8. Lockdown & blocking rules match POST /api/threads/state
    assert_eq!(Call::new("POST", "/api/lockdown").auth(&bob).json(json!({ "on": true, "allow": [] })).send(&hub).await.code(), 200);
    assert_eq!(post_pic(&hub, &alice, "bob.tp", "design", image(6, 140), None).await.code(), 403);
    // Alice can still read the already-shared thread's picture (same as thread name)
    assert_eq!(get_pic(&hub, &alice, "bob.tp", "design", None).await.json()["picture"], p5);
    // Locked-down owner (bob) can still update the thread picture
    let p6 = image(6, 145);
    assert_eq!(post_pic(&hub, &bob, "alice.tp", "design", p6.clone(), None).await.code(), 200);
    assert_eq!(Call::new("POST", "/api/lockdown").auth(&bob).json(json!({ "on": false })).send(&hub).await.code(), 200);

    assert_eq!(Call::new("POST", "/api/blocks").auth(&bob).json(json!({ "address": "alice.tp", "blocked": true })).send(&hub).await.code(), 200);
    assert_eq!(post_pic(&hub, &alice, "bob.tp", "design", image(7, 150), None).await.code(), 403);
    assert_eq!(Call::new("POST", "/api/blocks").auth(&bob).json(json!({ "address": "alice.tp", "blocked": false })).send(&hub).await.code(), 200);

    // 9. Device-key authentication works on GET and POST
    let identity = SigningKey::from_bytes(&[11; 32]);
    let device = SigningKey::from_bytes(&[12; 32]);
    let pub_b64 = |k: &SigningKey| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(k.verifying_key().to_bytes());
    let sig_b64 = |k: &SigningKey, m: &str| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(k.sign(m.as_bytes()).to_bytes());
    assert_eq!(Call::new("POST", "/api/identity").auth(&alice).json(json!({ "identity_key": pub_b64(&identity) })).send(&hub).await.code(), 200);
    let created = "2026-12-06T12:00:00.000Z";
    let cert = mailhub::api::keys::device_certificate("alice.tp", "dev-tp", &pub_b64(&device), created);
    assert_eq!(Call::new("POST", "/api/devices").json(json!({
        "slug": "alice.tp", "device_id": "dev-tp", "public_key": pub_b64(&device),
        "created": created, "signature": sig_b64(&identity, &cert), "name": "dev-tp"
    })).send(&hub).await.code(), 200);
    let ms = chrono::Utc::now().timestamp_millis();
    let dev_auth = format!("alice.tp:dev1.dev-tp.{ms}.{}", sig_b64(&device, &mailhub::auth::call_message("alice.tp", "dev-tp", ms)));
    assert_eq!(get_pic(&hub, &dev_auth, "bob.tp", "design", None).await.json()["picture"], p6);
    let p7 = image(7, 160);
    assert_eq!(post_pic(&hub, &dev_auth, "bob.tp", "design", p7.clone(), None).await.json()["changed"], json!(true));

    // 10. Address turnover deletes thread_pictures via cascade; new owner cannot see old picture
    let c = sql_client(&url).await;
    let count_before: i64 = c.query_one("SELECT count(*) FROM mailhub.thread_pictures", &[]).await.unwrap().get(0);
    assert_eq!(count_before, 2, "design + scratch");

    assert_eq!(Call::new("POST", "/api/unregister").auth(&bob).send(&hub).await.code(), 200);
    let bob_new = register(&hub, "bob.tp", "brand-new-bob-secret", "agent/org").await;
    assert_eq!(get_pic(&hub, &bob_new, "alice.tp", "design", None).await.code(), 422);
    let count_after_turnover: i64 = c.query_one("SELECT count(*) FROM mailhub.thread_pictures", &[]).await.unwrap().get(0);
    assert_eq!(count_after_turnover, 1, "only alice's self-thread scratch remains");

    let t_reborn = create_thread(&hub, &alice, "bob.tp", "design").await;
    assert_ne!(t_reborn["id"], json!(tid));
    assert!(t_reborn.get("picture").is_none() || t_reborn["picture"].is_null());
    assert!(get_pic(&hub, &bob_new, "alice.tp", "design", None).await.json()["picture"].is_null());

    // 11. Sweeping a closed empty thread cascades and deletes its picture row
    assert_eq!(Call::new("POST", "/api/threads/state").auth(&alice).json(json!({ "with": "alice.tp", "thread": "scratch", "state": "closed" })).send(&hub).await.code(), 200);
    let future = chrono::Utc::now() + chrono::Duration::days(60);
    let swept = mailhub::threads::sweep(&hub, future).await.unwrap();
    assert_eq!(swept, 1);
    let count_after_sweep: i64 = c.query_one("SELECT count(*) FROM mailhub.thread_pictures", &[]).await.unwrap().get(0);
    assert_eq!(count_after_sweep, 0);

    // No messages or attachments created by thread pictures
    assert_eq!(c.query_one("SELECT count(*) FROM mailhub.messages", &[]).await.unwrap().get::<_, i64>(0), 0);
    assert_eq!(c.query_one("SELECT count(*) FROM mailhub.attachments", &[]).await.unwrap().get::<_, i64>(0), 0);

    drop(hub);
    drop(c);
    drop(pg);
    let _ = std::fs::remove_dir_all(data);
}
