//! Per-thread `active` and `active_at` ("last seen", v2.8.0 `client_kinds`)
//! and retirement of legacy `thread_status` (`listening` / per-thread
//! `active_now`).
//!
//!     HUB_TEST_PG=<folder> cargo test --features test-clock --test thread_status -- --nocapture

#![cfg(feature = "test-clock")]
mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use mailhub::api::sync::{presence_loop, ACTIVE_FOR};
use mailhub::presence::{HANG_UP_GRACE, PRESENCE_WINDOW};
use mailhub::Hub;
use serde_json::{json, Value};
use support::*;
use tokio::task::JoinHandle;

type Id = (String, String);

async fn register(hub: &Arc<Hub>, name: &str, kind: &str) -> Id {
    let id = (format!("{name}.sta.{}", token_hex3()), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&id.0, &id.1))
        .json(json!({ "slug": id.0, "org_name": name, "username": "sta", "kind": kind }))
        .send(hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    id
}

async fn post(hub: &Arc<Hub>, who: &Id, path: &str, body: Value) -> Resp {
    Call::new("POST", path).auth(pair(&who.0, &who.1)).json(body).send(hub).await
}

fn park_poll(hub: &Arc<Hub>, who: &Id) -> JoinHandle<Resp> {
    let (h, w) = (hub.clone(), who.clone());
    tokio::spawn(async move { Call::new("POST", "/api/poll?wait=55").auth(pair(&w.0, &w.1)).send(&h).await })
}

async fn create(hub: &Arc<Hub>, who: &Id, with: &str, thread: &str) {
    let r = post(hub, who, "/api/threads", json!({ "with": with, "thread": thread })).await;
    assert_eq!(r.code(), 200, "create {thread}: {}", r.text());
}

async fn list_row(hub: &Arc<Hub>, who: &Id, with: &str, name: &str) -> Value {
    let r = Call::new("GET", &format!("/api/threads?with={with}")).auth(pair(&who.0, &who.1)).send(hub).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    r.json()["threads"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["thread"] == json!(name))
        .cloned()
        .unwrap_or_else(|| panic!("{name} is not listed: {}", r.text()))
}

fn at(v: &Value) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(v.as_str().unwrap_or_else(|| panic!("not a time: {v}"))).unwrap().with_timezone(&Utc)
}

async fn test_hub(name: &str) -> (TestPg, Arc<Hub>, String) {
    let pg = TestPg::start();
    let url = pg.fresh_db(name).await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-{name}-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, &[]).await;
    tokio::spawn(presence_loop(hub.clone()));
    (pg, hub, url)
}

#[tokio::test]
async fn legacy_thread_status_is_silently_ignored_and_never_emitted() {
    let (_pg, hub, _url) = test_hub("hubstaretired").await;
    let ann = register(&hub, "ann", "person").await;
    let org = register(&hub, "org", "agent/org").await;
    create(&hub, &ann, &org.0, "help").await;

    // Older clients sending `thread_status` get 200 OK with no echo and no error
    let r = post(
        &hub,
        &org,
        "/api/presence",
        json!({ "busy": false, "thread_status": { "default": { "listening": true, "active_now": true } } }),
    )
    .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert!(r.json().get("thread_status").is_none(), "retired field must not be echoed: {}", r.text());

    let row = list_row(&hub, &ann, &org.0, "help").await;
    assert!(row.get("status").is_none(), "GET /api/threads must not emit retired status: {row}");
    assert_eq!(row["active"], json!(false), "{row}");

    let sync = post(&hub, &ann, "/api/sync", json!({ "device_id": "d1", "wait": 0, "threads": "" })).await.json();
    assert!(sync.get("thread_status").is_none(), "sync must not emit retired thread_status: {sync}");
    assert_eq!(sync["thread_active"], json!({}), "sync with threads carries thread_active: {sync}");

    let plain = post(&hub, &ann, "/api/sync", json!({ "device_id": "d2", "wait": 0 })).await.json();
    assert!(plain.get("thread_status").is_none() && plain.get("thread_active").is_none(), "{plain}");

    let poll = post(&hub, &org, "/api/poll?wait=0", json!({ "threads": { org.0.clone(): "" } })).await.json();
    assert!(poll.get("thread_status").is_none(), "{poll}");
    assert_eq!(poll["thread_active"], json!({ org.0.clone(): {} }), "{poll}");
    println!("  ok  retired thread_status is silently ignored and never emitted");
}

#[tokio::test]
async fn thread_active_and_last_seen_are_symmetric_across_kinds() {
    let (_pg, hub, _url) = test_hub("hubthractive").await;
    let ann = register(&hub, "ann", "person").await;
    let org = register(&hub, "org", "agent/org").await;
    let custom = register(&hub, "bot", "Bridge/CI").await;
    create(&hub, &ann, &org.0, "help").await;
    create(&hub, &ann, &org.0, "other").await;
    create(&hub, &ann, &custom.0, "alerts").await;

    // 1. Declared per-thread active + active_at via POST /api/presence {thread_active}
    let org_poll = park_poll(&hub, &org);
    let r = post(
        &hub,
        &org,
        "/api/presence",
        json!({
            "busy": false,
            "thread_active": {
                ann.0.clone(): {
                    "help": { "active": true, "active_at": "2026-12-01T10:00:00.000Z" },
                    "other": { "active": false, "active_at": "2026-12-01T09:00:00.000Z" }
                }
            }
        }),
    )
    .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["thread_active"], json!({ "active": 1, "threads": 2 }));

    let help = list_row(&hub, &ann, &org.0, "help").await;
    let other = list_row(&hub, &ann, &org.0, "other").await;
    assert_eq!((help["active"].clone(), help["active_at"].clone()), (json!(true), json!("2026-12-01T10:00:00.000Z")), "{help}");
    assert_eq!((other["active"].clone(), other["active_at"].clone()), (json!(false), json!("2026-12-01T09:00:00.000Z")), "{other}");

    // Sync carries thread_active and thread news carries active_at
    let s1 = post(&hub, &ann, "/api/sync", json!({ "device_id": "a1", "wait": 0, "threads": "" })).await.json();
    assert_eq!(s1["thread_active"], json!({ org.0.clone(): ["help"] }), "{s1}");
    let changes = s1["threads"]["changes"].as_array().unwrap();
    let help_news = changes.iter().find(|c| c["thread"] == json!("help")).unwrap();
    assert_eq!(help_news["active_at"], json!("2026-12-01T10:00:00.000Z"), "{help_news}");

    // Monotonicity: an older active_at does not overwrite a newer one
    let r = post(
        &hub,
        &org,
        "/api/presence",
        json!({
            "busy": false,
            "thread_active": {
                ann.0.clone(): {
                    "help": { "active": false, "active_at": "2026-12-01T08:00:00.000Z" }
                }
            }
        }),
    )
    .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let help = list_row(&hub, &ann, &org.0, "help").await;
    assert_eq!((help["active"].clone(), help["active_at"].clone()), (json!(false), json!("2026-12-01T10:00:00.000Z")), "{help}");

    // 2. Device foreground thread via POST /api/devices/active {active, thread}
    // Works for any kind (person, custom, agent/org)
    let r = post(
        &hub,
        &ann,
        "/api/devices/active",
        json!({ "device_id": "a1", "active": true, "thread": { "with": org.0, "thread": "help" } }),
    )
    .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let org_sees = list_row(&hub, &org, &ann.0, "help").await;
    assert_eq!(org_sees["active"], json!(true), "{org_sees}");
    assert!(org_sees["active_at"].is_string(), "{org_sees}");

    // Poll with threads receives thread_active for org
    let polled = post(&hub, &org, "/api/poll?wait=0", json!({ "threads": { org.0.clone(): "" } })).await.json();
    assert_eq!(polled["thread_active"], json!({ org.0.clone(): { ann.0.clone(): ["help"] } }), "{polled}");

    // Switching away / ending device active updates active_at and clears active
    let before = Utc::now() - chrono::Duration::seconds(1);
    let r = post(&hub, &ann, "/api/devices/active", json!({ "device_id": "a1", "active": false })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let org_sees2 = list_row(&hub, &org, &ann.0, "help").await;
    assert_eq!(org_sees2["active"], json!(false), "{org_sees2}");
    assert!(at(&org_sees2["active_at"]) >= before);

    // 3. Sending into a thread monotonically updates sender's per-thread active_at
    let r = post(
        &hub,
        &custom,
        "/api/threads/send",
        json!({ "to": ann.0, "thread_id": "alerts", "body": "ping" }),
    )
    .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let sent = at(&r.json()["received_at"]);
    let alerts = list_row(&hub, &ann, &custom.0, "alerts").await;
    assert_eq!(at(&alerts["active_at"]), sent, "send advances per-thread active_at: {alerts}");

    // 4. Going offline mid-turn stamps per-thread active_at = now and clears thread_active
    let r = post(
        &hub,
        &org,
        "/api/presence",
        json!({ "busy": false, "thread_active": { ann.0.clone(): { "help": { "active": true } } } }),
    )
    .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(list_row(&hub, &ann, &org.0, "help").await["active"], json!(true));
    let before_off = Utc::now() - chrono::Duration::seconds(1);
    org_poll.abort();
    let _ = org_poll.await;
    hub.presence.advance(HANG_UP_GRACE + PRESENCE_WINDOW + Duration::from_secs(1));
    let t0 = Instant::now();
    loop {
        let row = list_row(&hub, &ann, &org.0, "help").await;
        if row["active"] == json!(false) && row["active_at"].as_str().is_some_and(|s| at(&json!(s)) >= before_off) {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(4), "offline mid-turn did not stamp thread active_at: {row}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // 5. Device thread lease expiry stamps active_at and clears thread_active
    let ann_poll = park_poll(&hub, &ann);
    let _ = post(
        &hub,
        &ann,
        "/api/devices/active",
        json!({ "device_id": "a2", "active": true, "thread": { "with": custom.0, "thread": "alerts" } }),
    )
    .await;
    assert_eq!(list_row(&hub, &custom, &ann.0, "alerts").await["active"], json!(true));
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let before_exp = Utc::now() - chrono::Duration::seconds(1);
    hub.presence.advance(ACTIVE_FOR + Duration::from_secs(1));
    let t0 = Instant::now();
    loop {
        let row = list_row(&hub, &custom, &ann.0, "alerts").await;
        if row["active"] == json!(false) && row["active_at"].as_str().is_some_and(|s| at(&json!(s)) >= before_exp) {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(4), "device lease expiry did not stamp thread active_at: {row}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // 6. Invisible hides thread_active and freezes active_at; lockdown hides both from unlisted viewer
    assert_eq!(post(&hub, &ann, "/api/status", json!({ "status": "invisible" })).await.code(), 200);
    let frozen = list_row(&hub, &custom, &ann.0, "alerts").await["active_at"].clone();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        post(&hub, &ann, "/api/threads/send", json!({ "to": custom.0, "thread_id": "alerts", "body": "stealth" })).await.code(),
        200
    );
    assert_eq!(
        post(
            &hub,
            &ann,
            "/api/devices/active",
            json!({ "device_id": "a2", "active": true, "thread": { "with": custom.0, "thread": "alerts" } })
        )
        .await
        .code(),
        200
    );
    let inv_row = list_row(&hub, &custom, &ann.0, "alerts").await;
    assert_eq!((inv_row["active"].clone(), inv_row["active_at"].clone()), (json!(false), frozen), "Invisible hides active and freezes active_at: {inv_row}");
    assert_eq!(post(&hub, &ann, "/api/status", json!({ "status": "auto" })).await.code(), 200);

    // Lockdown masks both thread_active and active_at for unlisted viewers
    assert_eq!(post(&hub, &ann, "/api/lockdown", json!({ "on": true, "allow": [] })).await.code(), 200);
    let locked_row = list_row(&hub, &custom, &ann.0, "alerts").await;
    assert_eq!(locked_row["active"], json!(false), "{locked_row}");
    assert!(locked_row.get("active_at").is_none(), "lockdown must mask thread active_at: {locked_row}");
    let locked_sync = post(&hub, &custom, "/api/sync", json!({ "device_id": "c1", "wait": 0, "threads": "" })).await.json();
    assert_eq!(locked_sync["thread_active"], json!({}), "{locked_sync}");

    // Validation refusals
    for bad in [
        json!("bad"),
        json!({ "Not A Slug": { "help": { "active": true } } }),
        json!({ ann.0.clone(): { "Bad Name": { "active": true } } }),
        json!({ ann.0.clone(): { "help": { "active": "yes" } } }),
        json!({ ann.0.clone(): { "help": { "active": true, "active_at": "yesterday" } } }),
    ] {
        let r = post(&hub, &org, "/api/presence", json!({ "busy": false, "thread_active": bad })).await;
        assert_eq!(r.code(), 422, "bad thread_active should 422: {}", r.text());
    }
    let r = post(&hub, &ann, "/api/devices/active", json!({ "device_id": "a1", "active": true, "thread": "bad" })).await;
    assert_eq!(r.code(), 422, "{}", r.text());

    ann_poll.abort();
    println!("  ok  per-thread active and active_at work symmetrically with offline, expiry, Invisible and lockdown");
}

#[tokio::test]
async fn replacement_owner_never_receives_old_owners_live_thread_active() {
    let (_pg, hub, _url) = test_hub("hubstaowner").await;
    let alice = register(&hub, "alice", "agent/org").await;
    let carol = register(&hub, "carol", "person").await;
    let bob_slug = format!("bob.sta.{}", token_hex3());
    let bob_old = (bob_slug.clone(), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&bob_old.0, &bob_old.1))
        .json(json!({ "slug": bob_old.0, "org_name": "bob-old", "username": "sta", "kind": "person" }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());

    create(&hub, &alice, &bob_old.0, "secret-project").await;
    create(&hub, &carol, &bob_old.0, "secret-device").await;

    let alice_poll = park_poll(&hub, &alice);
    let carol_poll = park_poll(&hub, &carol);
    assert_eq!(
        post(&hub, &alice, "/api/presence", json!({ "busy": false, "thread_active": { &bob_old.0: { "secret-project": { "active": true } } } })).await.code(),
        200
    );
    assert_eq!(
        post(&hub, &carol, "/api/devices/active", json!({ "device_id": "c1", "active": true, "thread": { "with": &bob_old.0, "thread": "secret-device" } })).await.code(),
        200
    );

    // Old owner sees both live threads
    let old_sync = post(&hub, &bob_old, "/api/sync", json!({ "device_id": "bold", "wait": 0, "threads": "" })).await.json();
    assert_eq!(old_sync["thread_active"][&alice.0], json!(["secret-project"]), "{old_sync}");
    assert_eq!(old_sync["thread_active"][&carol.0], json!(["secret-device"]), "{old_sync}");

    // Old owner unregisters; a brand-new owner claims the same address
    assert_eq!(post(&hub, &bob_old, "/api/unregister", json!({})).await.code(), 200);
    let bob_new = (bob_slug.clone(), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&bob_new.0, &bob_new.1))
        .json(json!({ "slug": bob_new.0, "org_name": "bob-new", "username": "sta", "kind": "person" }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());

    // Replacement owner must see NO thread names from the former owner in sync or poll
    let new_sync = post(&hub, &bob_new, "/api/sync", json!({ "device_id": "bnew", "wait": 0, "threads": "" })).await.json();
    assert_eq!(new_sync["thread_active"], json!({}), "sync leaked former owner's thread names: {new_sync}");
    let new_poll = post(&hub, &bob_new, "/api/poll?wait=0", json!({ "threads": { &bob_new.0: "" } })).await.json();
    assert_eq!(new_poll["thread_active"][&bob_new.0], json!({}), "poll leaked former owner's thread names: {new_poll}");

    // Delayed reports from alice/carol naming the deleted thread must also never leak to bob_new
    assert_eq!(
        post(&hub, &alice, "/api/presence", json!({ "busy": false, "thread_active": { &bob_new.0: { "secret-project": { "active": true } } } })).await.code(),
        200
    );
    assert_eq!(
        post(&hub, &carol, "/api/devices/active", json!({ "device_id": "c1", "active": true, "thread": { "with": &bob_new.0, "thread": "secret-device" } })).await.code(),
        200
    );
    let after_delayed = post(&hub, &bob_new, "/api/sync", json!({ "device_id": "bnew", "wait": 0, "threads": "" })).await.json();
    assert_eq!(after_delayed["thread_active"], json!({}), "delayed report leaked non-existent thread name: {after_delayed}");

    alice_poll.abort();
    carol_poll.abort();
}

async fn roster_active_at(hub: &Arc<Hub>, who: &Id, target: &str) -> Value {
    let r = Call::new("GET", "/api/roster").auth(pair(&who.0, &who.1)).send(hub).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    r.json()["roster"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["slug"] == json!(target))
        .unwrap_or_else(|| panic!("{target} not in roster: {}", r.text()))["active_at"]
        .clone()
}

#[tokio::test]
async fn invisible_disconnect_never_advances_contact_or_thread_active_at() {
    let (_pg, hub, _url) = test_hub("hubstainv").await;
    let ann = register(&hub, "ann", "person").await;
    let org = register(&hub, "org", "agent/org").await;
    create(&hub, &ann, &org.0, "work").await;

    let org_poll = park_poll(&hub, &org);
    assert_eq!(
        post(
            &hub,
            &org,
            "/api/presence",
            json!({
                "busy": false,
                "active": true,
                "thread_active": { &ann.0: { "work": { "active": true } } }
            }),
        )
        .await
        .code(),
        200
    );
    tokio::time::sleep(Duration::from_millis(1200)).await;

    // Go Invisible while declaring contact + thread active: frozen at T1
    assert_eq!(post(&hub, &org, "/api/status", json!({ "status": "invisible" })).await.code(), 200);
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let frozen_contact = roster_active_at(&hub, &ann, &org.0).await;
    let frozen_thread = list_row(&hub, &ann, &org.0, "work").await["active_at"].clone();
    assert!(frozen_contact.is_string(), "going invisible while active should stamp contact active_at: {frozen_contact}");
    assert!(frozen_thread.is_string(), "going invisible while active should stamp thread active_at: {frozen_thread}");

    // Sleep so wall clock advances measurably, then go offline while still Invisible
    tokio::time::sleep(Duration::from_millis(200)).await;
    org_poll.abort();
    let _ = org_poll.await;
    hub.presence.advance(HANG_UP_GRACE + PRESENCE_WINDOW + Duration::from_secs(1));
    tokio::time::sleep(Duration::from_millis(1500)).await;

    assert_eq!(
        roster_active_at(&hub, &ann, &org.0).await,
        frozen_contact,
        "offline while Invisible leaked disconnect time into contact active_at"
    );
    assert_eq!(
        list_row(&hub, &ann, &org.0, "work").await["active_at"],
        frozen_thread,
        "offline while Invisible leaked disconnect time into thread active_at"
    );

    // Reconnect while still Invisible, declare active again, then disconnect again: must still stay frozen
    let org_poll2 = park_poll(&hub, &org);
    assert_eq!(
        post(
            &hub,
            &org,
            "/api/presence",
            json!({
                "busy": false,
                "active": true,
                "thread_active": { &ann.0: { "work": { "active": true } } }
            }),
        )
        .await
        .code(),
        200
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    org_poll2.abort();
    let _ = org_poll2.await;
    hub.presence.advance(HANG_UP_GRACE + PRESENCE_WINDOW + Duration::from_secs(1));
    tokio::time::sleep(Duration::from_millis(1500)).await;

    assert_eq!(
        roster_active_at(&hub, &ann, &org.0).await,
        frozen_contact,
        "activity while already Invisible leaked disconnect time into contact active_at"
    );
    assert_eq!(
        list_row(&hub, &ann, &org.0, "work").await["active_at"],
        frozen_thread,
        "activity while already Invisible leaked disconnect time into thread active_at"
    );
}

#[tokio::test]
async fn lockdown_suppresses_activity_only_thread_news_and_refreshes_on_allow() {
    let (_pg, hub, _url) = test_hub("hubstalock").await;
    let org = register(&hub, "org", "agent/org").await;
    let allowed = register(&hub, "allow", "person").await;
    let outsider = register(&hub, "out", "person").await;
    let outsider2 = register(&hub, "out2", "person").await;
    create(&hub, &org, &allowed.0, "vip").await;
    create(&hub, &org, &outsider.0, "work").await;
    create(&hub, &org, &outsider2.0, "side").await;

    // Org locks down allowing only `allowed`
    assert_eq!(post(&hub, &org, "/api/lockdown", json!({ "on": true, "allow": [&allowed.0] })).await.code(), 200);

    // Baseline cursors for outsider (with in-use device), outsider2, and allowed
    assert_eq!(post(&hub, &outsider, "/api/devices/active", json!({ "device_id": "o1", "active": true })).await.code(), 200);
    let out_s0 = post(&hub, &outsider, "/api/sync", json!({ "device_id": "o1", "wait": 0, "threads": "" })).await.json();
    let out_cur = out_s0["cursor"].as_str().unwrap().to_string();
    let out_tcur = out_s0["threads"]["cursor"].as_str().unwrap().to_string();
    let out_p0 = post(&hub, &outsider, "/api/poll?wait=0", json!({ "threads": { &outsider.0: "" } })).await.json();
    let out_pcur = out_p0["threads"][&outsider.0]["cursor"].as_str().unwrap().to_string();
    let out2_s0 = post(&hub, &outsider2, "/api/sync", json!({ "device_id": "o2", "wait": 0, "threads": "" })).await.json();
    let out2_tcur = out2_s0["threads"]["cursor"].as_str().unwrap().to_string();
    let allow_s0 = post(&hub, &allowed, "/api/sync", json!({ "device_id": "a1", "wait": 0, "threads": "" })).await.json();
    let allow_tcur = allow_s0["threads"]["cursor"].as_str().unwrap().to_string();

    // Activity-only updates on locked-out threads + allowed thread
    let t_mark = "2026-12-01T12:00:00.000Z";
    let t_mark2 = "2026-12-01T12:05:00.000Z";
    assert_eq!(
        post(
            &hub,
            &org,
            "/api/presence",
            json!({
                "busy": false,
                "thread_active": {
                    &allowed.0: { "vip": { "active": true, "active_at": t_mark } },
                    &outsider.0: { "work": { "active": true, "active_at": t_mark } },
                    &outsider2.0: { "side": { "active": false, "active_at": t_mark2 } }
                }
            }),
        )
        .await
        .code(),
        200
    );
    assert_eq!(
        post(
            &hub,
            &org,
            "/api/devices/active",
            json!({ "device_id": "org1", "active": true, "thread": { "with": &outsider.0, "thread": "work" } }),
        )
        .await
        .code(),
        200
    );

    // Allowed peer sees org's thread activity update
    let allow_s1 = post(&hub, &allowed, "/api/sync", json!({ "device_id": "a1", "wait": 0, "threads": allow_tcur })).await.json();
    assert_eq!(allow_s1["threads"]["changes"].as_array().unwrap().len(), 1, "allowed peer should receive activity news: {allow_s1}");
    assert_eq!(allow_s1["threads"]["changes"][0]["active_at"], json!(t_mark), "{allow_s1}");

    // Outsider MUST receive NO thread news and NO cursor advance in sync or poll
    let out_s1 = post(&hub, &outsider, "/api/sync", json!({ "device_id": "o1", "cursor": out_cur, "wait": 0, "threads": out_tcur })).await.json();
    assert_eq!(out_s1["threads"]["changes"], json!([]), "lockdown leaked activity-only thread news via sync: {out_s1}");
    assert_eq!(out_s1["threads"]["cursor"], json!(out_tcur), "lockdown leaked activity via thread cursor advance: {out_s1}");
    let out_p1 = post(&hub, &outsider, "/api/poll?wait=0", json!({ "threads": { &outsider.0: out_pcur } })).await.json();
    assert_eq!(out_p1["threads"][&outsider.0]["changes"], json!([]), "lockdown leaked activity-only thread news via poll: {out_p1}");
    assert_eq!(out_p1["threads"][&outsider.0]["cursor"], json!(out_pcur), "lockdown leaked activity via poll thread cursor: {out_p1}");

    // Parked sync for in-use outsider must NOT wake early for hidden activity
    let hub_c = hub.clone();
    let out_c = outsider.clone();
    let cur_c = out_s1["cursor"].as_str().unwrap().to_string();
    let tcur_c = out_tcur.clone();
    let parked = tokio::spawn(async move {
        let start = Instant::now();
        let resp = post(&hub_c, &out_c, "/api/sync", json!({ "device_id": "o1", "cursor": cur_c, "wait": 1, "threads": tcur_c })).await.json();
        (start.elapsed(), resp)
    });
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        post(&hub, &org, "/api/devices/active", json!({ "device_id": "org1", "active": false })).await.code(),
        200
    );
    let (elapsed, woke_resp) = parked.await.unwrap();
    assert!(elapsed >= Duration::from_millis(700), "in-use locked-out device woke early ({elapsed:?}) on hidden thread activity: {woke_resp}");
    assert_eq!(woke_resp["threads"]["changes"], json!([]), "{woke_resp}");
    assert_eq!(woke_resp["threads"]["cursor"], json!(out_tcur), "{woke_resp}");

    // Genuine lifecycle change (close) DOES arrive for outsider, without active_at
    assert_eq!(post(&hub, &org, "/api/threads/state", json!({ "with": &outsider.0, "thread": "work", "state": "closed" })).await.code(), 200);
    let out_s2 = post(&hub, &outsider, "/api/sync", json!({ "device_id": "o1", "wait": 0, "threads": out_tcur })).await.json();
    let changes2 = out_s2["threads"]["changes"].as_array().unwrap();
    assert_eq!(changes2.len(), 1, "genuine lifecycle change must arrive: {out_s2}");
    assert_eq!(changes2[0]["state"], json!("closed"), "{out_s2}");
    assert!(changes2[0].get("active_at").is_none(), "closed row must still mask active_at under lockdown: {out_s2}");
    let out_tcur2 = out_s2["threads"]["cursor"].as_str().unwrap().to_string();

    // Adding outsider to allow list refreshes its thread news with org's real active_at
    assert_eq!(post(&hub, &org, "/api/lockdown", json!({ "on": true, "allow": [&allowed.0, &outsider.0] })).await.code(), 200);
    let out_s3 = post(&hub, &outsider, "/api/sync", json!({ "device_id": "o1", "wait": 0, "threads": out_tcur2 })).await.json();
    let changes3 = out_s3["threads"]["changes"].as_array().unwrap();
    assert_eq!(changes3.len(), 1, "allowing outsider must refresh thread active_at: {out_s3}");
    assert!(changes3[0]["active_at"].is_string(), "refreshed row must carry active_at: {out_s3}");

    // Lifting lockdown refreshes outsider2's thread news with org's stored active_at
    assert_eq!(post(&hub, &org, "/api/lockdown", json!({ "on": false })).await.code(), 200);
    let out2_s1 = post(&hub, &outsider2, "/api/sync", json!({ "device_id": "o2", "wait": 0, "threads": out2_tcur })).await.json();
    let changes_u2 = out2_s1["threads"]["changes"].as_array().unwrap();
    assert_eq!(changes_u2.len(), 1, "lifting lockdown must refresh outsider2 thread active_at: {out2_s1}");
    assert_eq!(changes_u2[0]["active_at"], json!(t_mark2), "{out2_s1}");
}

#[tokio::test]
async fn thread_send_locks_mailbox_heads_in_sorted_slug_order() {
    let (_pg, hub, _url) = test_hub("hubstalockord").await;
    let alice = register(&hub, "alice", "person").await;
    let zoe = register(&hub, "zoe", "agent/org").await;
    assert!(alice.0 < zoe.0, "expected alice < zoe: {} vs {}", alice.0, zoe.0);
    create(&hub, &alice, &zoe.0, "work").await;

    // Ensure both mailbox_heads rows exist
    assert_eq!(
        post(&hub, &alice, "/api/send", json!({ "to": &zoe.0, "body": "seed" })).await.code(),
        200
    );

    // Hold mailbox_heads(alice) in a separate transaction (as an opposite-direction
    // DM zoe -> alice does before acquiring zoe)
    let mut blocker = hub.db.get().await.unwrap();
    let tx = blocker.transaction().await.unwrap();
    tx.query_one("SELECT 1 FROM mailbox_heads WHERE slug = $1 FOR UPDATE", &[&alice.0]).await.unwrap();

    // Start alice -> zoe thread send (recipient sorts AFTER sender!)
    let hub_c = hub.clone();
    let alice_c = alice.clone();
    let zoe_slug = zoe.0.clone();
    let send_task = tokio::spawn(async move {
        post(&hub_c, &alice_c, "/api/threads/send", json!({ "to": zoe_slug, "thread_id": "work", "body": "in-thread" })).await
    });

    // Give send_task enough time to reach mailbox_heads locking
    tokio::time::sleep(Duration::from_millis(200)).await;

    // If send_task respected sorted slug order (alice then zoe), it is blocked
    // waiting for alice and MUST NOT yet hold zoe. Locking zoe NOWAIT succeeds.
    let lock_zoe = tx
        .query_one("SELECT 1 FROM mailbox_heads WHERE slug = $1 FOR UPDATE NOWAIT", &[&zoe.0])
        .await;
    assert!(
        lock_zoe.is_ok(),
        "thread send locked recipient mailbox_heads ({}) before sender ({}) — AB-BA deadlock risk: {:?}",
        zoe.0,
        alice.0,
        lock_zoe.err()
    );
    tx.commit().await.unwrap();

    let resp = send_task.await.unwrap();
    assert_eq!(resp.code(), 200, "{}", resp.text());
}

#[tokio::test]
async fn offline_clears_foreground_device_thread_leases_on_reconnect() {
    let (_pg, hub, _url) = test_hub("hubstaoffdev").await;
    let ann = register(&hub, "ann", "person").await;
    let org = register(&hub, "org", "agent/org").await;
    create(&hub, &ann, &org.0, "help").await;

    // Device d1 establishes baseline cursor, opens foreground thread "help" (ACTIVE_FOR = 90s), and parks sync
    let s0 = post(&hub, &ann, "/api/sync", json!({ "device_id": "d1", "wait": 0, "threads": "" })).await.json();
    let cur = s0["cursor"].as_str().unwrap().to_string();
    let tcur = s0["threads"]["cursor"].as_str().unwrap().to_string();
    assert_eq!(
        post(
            &hub,
            &ann,
            "/api/devices/active",
            json!({ "device_id": "d1", "active": true, "thread": { "with": &org.0, "thread": "help" } }),
        )
        .await
        .code(),
        200
    );
    let hub_c = hub.clone();
    let ann_c = ann.clone();
    let ann_sync = tokio::spawn(async move {
        post(&hub_c, &ann_c, "/api/sync", json!({ "device_id": "d1", "cursor": cur, "wait": 55, "threads": tcur })).await
    });
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(list_row(&hub, &org, &ann.0, "help").await["active"], json!(true));

    // d1 hangs up; advance past HANG_UP_GRACE (10s) while STILL well inside ACTIVE_FOR (90s)
    ann_sync.abort();
    let _ = ann_sync.await;
    hub.presence.advance(HANG_UP_GRACE + Duration::from_secs(2));
    // Wait for presence_loop to observe ann offline
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(list_row(&hub, &org, &ann.0, "help").await["active"], json!(false), "ann should be offline after HANG_UP_GRACE");

    // A second device d2 brings ann back online WITHOUT opening "help"
    let _ = post(&hub, &ann, "/api/sync", json!({ "device_id": "d2", "wait": 0, "threads": "" })).await;

    let row = list_row(&hub, &org, &ann.0, "help").await;
    assert_eq!(row["active"], json!(false), "old disconnected device lease reappeared after reconnect: {row}");
    let org_sync = post(&hub, &org, "/api/sync", json!({ "device_id": "o1", "wait": 0, "threads": "" })).await.json();
    assert_eq!(org_sync["thread_active"], json!({}), "old thread lease leaked into thread_active: {org_sync}");
}

#[tokio::test]
async fn self_threads_omit_activity_consistently_across_list_and_sync() {
    let (_pg, hub, _url) = test_hub("hubstaself").await;
    let ann = register(&hub, "ann", "person").await;
    create(&hub, &ann, &ann.0, "notes").await;

    // Send into self-thread, report presence and foreground device on it
    assert_eq!(
        post(&hub, &ann, "/api/threads/send", json!({ "to": &ann.0, "thread_id": "notes", "body": "memo" })).await.code(),
        200
    );
    assert_eq!(
        post(
            &hub,
            &ann,
            "/api/presence",
            json!({ "busy": false, "thread_active": { &ann.0: { "notes": { "active": true, "active_at": "2026-12-01T10:00:00.000Z" } } } }),
        )
        .await
        .code(),
        200
    );
    assert_eq!(
        post(
            &hub,
            &ann,
            "/api/devices/active",
            json!({ "device_id": "a1", "active": true, "thread": { "with": &ann.0, "thread": "notes" } }),
        )
        .await
        .code(),
        200
    );

    // GET /api/threads and POST /api/sync must agree: no active_at and active == false on self-threads
    let row = list_row(&hub, &ann, &ann.0, "notes").await;
    assert_eq!(row["active"], json!(false), "self-thread must not be active: {row}");
    assert!(row.get("active_at").is_none(), "self-thread must omit active_at consistently across list and sync: {row}");

    let sync = post(&hub, &ann, "/api/sync", json!({ "device_id": "a2", "wait": 0, "threads": "" })).await.json();
    assert_eq!(sync["thread_active"], json!({}), "{sync}");
    let news = sync["threads"]["changes"].as_array().unwrap().iter().find(|c| c["thread"] == json!("notes")).unwrap();
    assert!(news.get("active_at").is_none(), "self-thread sync row must omit active_at: {news}");
}

#[tokio::test]
async fn parked_poll_and_sync_never_leak_after_address_turnover() {
    let (_pg, hub, _url) = test_hub("hubstaturnover").await;
    let alice = register(&hub, "alice", "agent/org").await;
    let dan = register(&hub, "dan", "agent/org").await;
    let alice_poll = park_poll(&hub, &alice);

    // 1. Single-slug parked poll: bob_old parks, unregisters, bob_new registers
    //    and creates a live thread with alice. bob_old's parked poll must be
    //    discarded (401) and never receive bob_new's thread names.
    let bob_slug = format!("bob.turn.{}", token_hex3());
    let bob_old = (bob_slug.clone(), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&bob_old.0, &bob_old.1))
        .json(json!({ "slug": bob_old.0, "org_name": "bob-old", "username": "sta", "kind": "person" }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());

    let h_poll = hub.clone();
    let bob_old_clone = bob_old.clone();
    let parked_single = tokio::spawn(async move {
        Call::new("POST", "/api/poll?wait=5")
            .auth(pair(&bob_old_clone.0, &bob_old_clone.1))
            .json(json!({ "threads": { &bob_old_clone.0: "" } }))
            .send(&h_poll)
            .await
    });
    tokio::time::sleep(Duration::from_millis(120)).await;

    assert_eq!(post(&hub, &bob_old, "/api/unregister", json!({})).await.code(), 200);
    let bob_new = (bob_slug.clone(), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&bob_new.0, &bob_new.1))
        .json(json!({ "slug": bob_new.0, "org_name": "bob-new", "username": "sta", "kind": "person" }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    create(&hub, &alice, &bob_new.0, "secret-turnover").await;
    assert_eq!(
        post(&hub, &alice, "/api/presence", json!({ "busy": false, "thread_active": { &bob_new.0: { "secret-turnover": { "active": true } } } })).await.code(),
        200
    );

    let resp = tokio::time::timeout(Duration::from_secs(6), parked_single)
        .await
        .expect("parked single-slug poll timed out")
        .unwrap();
    assert_eq!(
        resp.code(),
        401,
        "parked poll for turned-over owner must be discarded (401), got {}: {}",
        resp.code(),
        resp.text()
    );
    assert!(
        !resp.text().contains("secret-turnover"),
        "parked poll leaked replacement owner's thread name: {}",
        resp.text()
    );

    // 2. Multiplexed parked poll (bob_old2 + dan): bob_old2 turns over to bob_new2
    //    while dan stays valid. The poll must drop bob and answer only for dan.
    let bob2_slug = format!("bob2.turn.{}", token_hex3());
    let bob2_old = (bob2_slug.clone(), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&bob2_old.0, &bob2_old.1))
        .json(json!({ "slug": bob2_old.0, "org_name": "bob2-old", "username": "sta", "kind": "person" }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());

    let h_mux = hub.clone();
    let mux_auth = format!("{} {}", pair(&bob2_old.0, &bob2_old.1), pair(&dan.0, &dan.1));
    let bob2_slug_clone = bob2_slug.clone();
    let dan_slug_clone = dan.0.clone();
    let parked_mux = tokio::spawn(async move {
        Call::new("POST", "/api/poll?wait=5")
            .auth(mux_auth)
            .json(json!({ "threads": { &bob2_slug_clone: "", &dan_slug_clone: "" } }))
            .send(&h_mux)
            .await
    });
    tokio::time::sleep(Duration::from_millis(120)).await;

    assert_eq!(post(&hub, &bob2_old, "/api/unregister", json!({})).await.code(), 200);
    let bob2_new = (bob2_slug.clone(), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&bob2_new.0, &bob2_new.1))
        .json(json!({ "slug": bob2_new.0, "org_name": "bob2-new", "username": "sta", "kind": "person" }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    create(&hub, &alice, &bob2_new.0, "secret-mux").await;
    assert_eq!(
        post(&hub, &alice, "/api/presence", json!({ "busy": false, "thread_active": { &bob2_new.0: { "secret-mux": { "active": true } } } })).await.code(),
        200
    );
    assert_eq!(
        post(&hub, &alice, "/api/send", json!({ "to": &dan.0, "body": "wake dan" })).await.code(),
        200
    );

    let mux_resp = tokio::time::timeout(Duration::from_secs(6), parked_mux)
        .await
        .expect("parked mux poll timed out")
        .unwrap();
    assert_eq!(mux_resp.code(), 200, "{}", mux_resp.text());
    let mux_json = mux_resp.json();
    assert!(
        mux_json["threads"].get(&bob2_slug).is_none() && mux_json["thread_active"].get(&bob2_slug).is_none(),
        "multiplexed poll must drop turned-over owner: {mux_json}"
    );
    assert!(
        !mux_resp.text().contains("secret-mux"),
        "multiplexed poll leaked replacement owner's thread name: {}",
        mux_resp.text()
    );
    assert!(mux_json["threads"].get(&dan.0).is_some(), "valid sibling slug must still be served: {mux_json}");

    // 3. Parked sync: bob3_old parks with cursor + thread cursor, unregisters,
    //    bob3_new registers and creates a live thread with alice. bob3_old's
    //    parked sync must be discarded (401) and never leak bob3_new's threads.
    let bob3_slug = format!("bob3.turn.{}", token_hex3());
    let bob3_old = (bob3_slug.clone(), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&bob3_old.0, &bob3_old.1))
        .json(json!({ "slug": bob3_old.0, "org_name": "bob3-old", "username": "sta", "kind": "person" }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let s0 = post(&hub, &bob3_old, "/api/sync", json!({ "device_id": "b3old", "wait": 0, "threads": "" })).await.json();
    let cur0 = s0["cursor"].clone();
    let tcur0 = s0["threads"]["cursor"].clone();

    let h_sync = hub.clone();
    let bob3_old_clone = bob3_old.clone();
    let parked_sync = tokio::spawn(async move {
        Call::new("POST", "/api/sync")
            .auth(pair(&bob3_old_clone.0, &bob3_old_clone.1))
            .json(json!({ "device_id": "b3old", "cursor": cur0, "threads": tcur0, "wait": 5 }))
            .send(&h_sync)
            .await
    });
    tokio::time::sleep(Duration::from_millis(120)).await;

    assert_eq!(post(&hub, &bob3_old, "/api/unregister", json!({})).await.code(), 200);
    let bob3_new = (bob3_slug.clone(), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&bob3_new.0, &bob3_new.1))
        .json(json!({ "slug": bob3_new.0, "org_name": "bob3-new", "username": "sta", "kind": "person" }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    create(&hub, &alice, &bob3_new.0, "secret-sync-turnover").await;
    assert_eq!(
        post(&hub, &alice, "/api/presence", json!({ "busy": false, "thread_active": { &bob3_new.0: { "secret-sync-turnover": { "active": true } } } })).await.code(),
        200
    );

    let sync_resp = tokio::time::timeout(Duration::from_secs(6), parked_sync)
        .await
        .expect("parked sync timed out")
        .unwrap();
    assert_eq!(
        sync_resp.code(),
        401,
        "parked sync for turned-over owner must be discarded (401), got {}: {}",
        sync_resp.code(),
        sync_resp.text()
    );
    assert!(
        !sync_resp.text().contains("secret-sync-turnover"),
        "parked sync leaked replacement owner's thread name: {}",
        sync_resp.text()
    );

    alice_poll.abort();
}

#[tokio::test]
async fn delayed_thread_active_report_with_stale_thread_ref_dropped_on_recreated_name() {
    let (_pg, hub, _url) = test_hub("hubstagen").await;
    let alice = register(&hub, "alice", "agent/org").await;
    let carol = register(&hub, "carol", "person").await;
    let bob_slug = format!("bob.gen.{}", token_hex3());
    let bob_old = (bob_slug.clone(), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&bob_old.0, &bob_old.1))
        .json(json!({ "slug": bob_old.0, "org_name": "bob-old", "username": "sta", "kind": "person" }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());

    let r1 = post(&hub, &alice, "/api/threads", json!({ "with": &bob_old.0, "thread": "reused-name" })).await;
    assert_eq!(r1.code(), 200, "{}", r1.text());
    let old_alice_id = r1.json()["thread"]["id"].as_str().unwrap().to_string();

    let r2 = post(&hub, &carol, "/api/threads", json!({ "with": &bob_old.0, "thread": "reused-device" })).await;
    assert_eq!(r2.code(), 200, "{}", r2.text());
    let old_carol_id = r2.json()["thread"]["id"].as_str().unwrap().to_string();

    // Turnover: bob_old leaves, bob_new claims the same slug and recreates the same thread names
    assert_eq!(post(&hub, &bob_old, "/api/unregister", json!({})).await.code(), 200);
    let bob_new = (bob_slug.clone(), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&bob_new.0, &bob_new.1))
        .json(json!({ "slug": bob_new.0, "org_name": "bob-new", "username": "sta", "kind": "person" }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());

    let n1 = post(&hub, &alice, "/api/threads", json!({ "with": &bob_new.0, "thread": "reused-name" })).await;
    assert_eq!(n1.code(), 200, "{}", n1.text());
    let new_alice_id = n1.json()["thread"]["id"].as_str().unwrap().to_string();
    assert_ne!(old_alice_id, new_alice_id);

    let n2 = post(&hub, &carol, "/api/threads", json!({ "with": &bob_new.0, "thread": "reused-device" })).await;
    assert_eq!(n2.code(), 200, "{}", n2.text());
    let new_carol_id = n2.json()["thread"]["id"].as_str().unwrap().to_string();
    assert_ne!(old_carol_id, new_carol_id);

    let alice_poll = park_poll(&hub, &alice);
    let carol_poll = park_poll(&hub, &carol);

    // Delayed POST /api/presence report carrying the old thread generation must be dropped
    // (neither live thread_active nor active_at may touch the recreated thread).
    let stale_pres = post(
        &hub,
        &alice,
        "/api/presence",
        json!({
            "busy": false,
            "thread_active": {
                &bob_new.0: {
                    "reused-name": {
                        "active": true,
                        "active_at": "2026-12-05T12:00:00.000Z",
                        "thread_ref": old_alice_id
                    }
                }
            }
        }),
    )
    .await;
    assert_eq!(stale_pres.code(), 200, "{}", stale_pres.text());
    assert_eq!(stale_pres.json()["thread_active"]["active"], json!(0), "{}", stale_pres.text());

    // Delayed POST /api/devices/active carrying the old thread generation must be dropped.
    let stale_dev = post(
        &hub,
        &carol,
        "/api/devices/active",
        json!({
            "device_id": "c1",
            "active": true,
            "thread": { "with": &bob_new.0, "thread": "reused-device", "thread_ref": old_carol_id }
        }),
    )
    .await;
    assert_eq!(stale_dev.code(), 200, "{}", stale_dev.text());

    let s = post(&hub, &bob_new, "/api/sync", json!({ "device_id": "bnew", "wait": 0, "threads": "" })).await.json();
    assert_eq!(s["thread_active"], json!({}), "delayed stale-generation report touched recreated thread: {s}");
    assert!(
        list_row(&hub, &bob_new, &alice.0, "reused-name").await.get("active_at").is_none(),
        "delayed presence active_at with stale thread_ref touched recreated thread"
    );
    assert!(
        list_row(&hub, &bob_new, &carol.0, "reused-device").await.get("active_at").is_none(),
        "delayed device active with stale thread_ref touched recreated thread"
    );

    // Non-string thread_ref is 422 on both endpoints
    assert_eq!(
        post(&hub, &alice, "/api/presence", json!({ "busy": false, "thread_active": { &bob_new.0: { "reused-name": { "active": true, "thread_ref": 7 } } } })).await.code(),
        422
    );
    assert_eq!(
        post(&hub, &carol, "/api/devices/active", json!({ "device_id": "c1", "active": true, "thread": { "with": &bob_new.0, "thread": "reused-device", "thread_ref": 7 } })).await.code(),
        422
    );

    // Positive control: matching new thread_ref is applied on both endpoints
    let ok_pres = post(
        &hub,
        &alice,
        "/api/presence",
        json!({ "busy": false, "thread_active": { &bob_new.0: { "reused-name": { "active": true, "thread_ref": new_alice_id } } } }),
    )
    .await;
    assert_eq!(ok_pres.code(), 200, "{}", ok_pres.text());
    assert_eq!(ok_pres.json()["thread_active"]["active"], json!(1), "{}", ok_pres.text());

    let ok_dev = post(
        &hub,
        &carol,
        "/api/devices/active",
        json!({ "device_id": "c1", "active": true, "thread": { "with": &bob_new.0, "thread": "reused-device", "thread_ref": new_carol_id } }),
    )
    .await;
    assert_eq!(ok_dev.code(), 200, "{}", ok_dev.text());

    let s2 = post(&hub, &bob_new, "/api/sync", json!({ "device_id": "bnew", "wait": 0, "threads": "" })).await.json();
    assert_eq!(s2["thread_active"][&alice.0], json!(["reused-name"]), "{s2}");
    assert_eq!(s2["thread_active"][&carol.0], json!(["reused-device"]), "{s2}");

    alice_poll.abort();
    carol_poll.abort();
}

/// Follow-up #1b: when a replacement thread under a reused name ALREADY has an
/// active lease, a delayed report carrying the old thread_ref (on either
/// POST /api/devices/active or POST /api/presence) must leave the replacement
/// lease and its active_at completely untouched (no lease clear, no arrival-time stamp).
#[tokio::test]
async fn stale_thread_ref_preserves_existing_replacement_lease_and_timestamp() {
    let (_pg, hub, _url) = test_hub("hubstastalepres").await;
    let alice = register(&hub, "alice", "agent/org").await;
    let carol = register(&hub, "carol", "person").await;
    let bob = register(&hub, "bob", "person").await;

    // Create, remove, and recreate threads under the same names for the same contact pairs
    let o1 = post(&hub, &alice, "/api/threads", json!({ "with": &bob.0, "thread": "reused-pres" })).await;
    assert_eq!(o1.code(), 200, "{}", o1.text());
    let old_pres_id = o1.json()["thread"]["id"].as_str().unwrap().to_string();

    let o2 = post(&hub, &carol, "/api/threads", json!({ "with": &bob.0, "thread": "reused-dev" })).await;
    assert_eq!(o2.code(), 200, "{}", o2.text());
    let old_dev_id = o2.json()["thread"]["id"].as_str().unwrap().to_string();

    assert_eq!(
        post(&hub, &alice, "/api/threads/state", json!({ "with": &bob.0, "thread": "reused-pres", "state": "closed" })).await.code(),
        200
    );
    assert_eq!(
        post(&hub, &carol, "/api/threads/state", json!({ "with": &bob.0, "thread": "reused-dev", "state": "closed" })).await.code(),
        200
    );
    {
        let c = hub.db.get().await.unwrap();
        c.execute(
            "UPDATE threads SET state_at = now() - interval '31 days', created_at = now() - interval '40 days'",
            &[],
        )
        .await
        .unwrap();
    }
    mailhub::sweep::run_once(&hub).await.expect("sweep old closed empty threads");

    let n1 = post(&hub, &alice, "/api/threads", json!({ "with": &bob.0, "thread": "reused-pres" })).await;
    assert_eq!(n1.code(), 200, "{}", n1.text());
    let new_pres_id = n1.json()["thread"]["id"].as_str().unwrap().to_string();
    assert_ne!(old_pres_id, new_pres_id);

    let n2 = post(&hub, &carol, "/api/threads", json!({ "with": &bob.0, "thread": "reused-dev" })).await;
    assert_eq!(n2.code(), 200, "{}", n2.text());
    let new_dev_id = n2.json()["thread"]["id"].as_str().unwrap().to_string();
    assert_ne!(old_dev_id, new_dev_id);

    let alice_poll = park_poll(&hub, &alice);
    let carol_poll = park_poll(&hub, &carol);

    // Establish replacement leases FIRST (before any stale report arrives)
    let alice_mark = "2026-12-05T11:00:00.000Z";
    let ok_pres = post(
        &hub,
        &alice,
        "/api/presence",
        json!({
            "busy": false,
            "thread_active": {
                &bob.0: {
                    "reused-pres": { "active": true, "active_at": alice_mark, "thread_ref": new_pres_id }
                }
            }
        }),
    )
    .await;
    assert_eq!(ok_pres.code(), 200, "{}", ok_pres.text());
    assert_eq!(ok_pres.json()["thread_active"]["active"], json!(1), "{}", ok_pres.text());

    let ok_dev = post(
        &hub,
        &carol,
        "/api/devices/active",
        json!({
            "device_id": "c1",
            "active": true,
            "thread": { "with": &bob.0, "thread": "reused-dev", "thread_ref": new_dev_id }
        }),
    )
    .await;
    assert_eq!(ok_dev.code(), 200, "{}", ok_dev.text());

    let s0 = post(&hub, &bob, "/api/sync", json!({ "device_id": "b1", "wait": 0, "threads": "" })).await.json();
    assert_eq!(s0["thread_active"][&alice.0], json!(["reused-pres"]), "{s0}");
    assert_eq!(s0["thread_active"][&carol.0], json!(["reused-dev"]), "{s0}");

    let alice_initial = list_row(&hub, &bob, &alice.0, "reused-pres").await["active_at"].clone();
    assert_eq!(at(&alice_initial), at(&json!(alice_mark)));
    let carol_initial = list_row(&hub, &bob, &carol.0, "reused-dev").await["active_at"].clone();
    assert!(carol_initial.is_string(), "expected initial active_at on replacement device lease: {carol_initial}");

    // Ensure arrival wall clock strictly exceeds carol_initial
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Stale POST /api/devices/active (active: true with old_dev_id) must NOT clear
    // the active replacement lease and must NOT stamp it with arrival time.
    let stale_dev_on = post(
        &hub,
        &carol,
        "/api/devices/active",
        json!({
            "device_id": "c1",
            "active": true,
            "thread": { "with": &bob.0, "thread": "reused-dev", "thread_ref": old_dev_id }
        }),
    )
    .await;
    assert_eq!(stale_dev_on.code(), 200, "{}", stale_dev_on.text());

    let s1 = post(&hub, &bob, "/api/sync", json!({ "device_id": "b1", "wait": 0, "threads": "" })).await.json();
    assert_eq!(
        s1["thread_active"][&carol.0],
        json!(["reused-dev"]),
        "stale devices/active(true) cleared replacement thread lease: {s1}"
    );
    let carol_after_on = list_row(&hub, &bob, &carol.0, "reused-dev").await["active_at"].clone();
    assert_eq!(
        carol_after_on, carol_initial,
        "stale devices/active(true) stamped replacement thread with arrival time"
    );

    // Stale POST /api/devices/active (active: false with old_dev_id) must also leave
    // the replacement lease and its timestamp untouched.
    let stale_dev_off = post(
        &hub,
        &carol,
        "/api/devices/active",
        json!({
            "device_id": "c1",
            "active": false,
            "thread": { "with": &bob.0, "thread": "reused-dev", "thread_ref": old_dev_id }
        }),
    )
    .await;
    assert_eq!(stale_dev_off.code(), 200, "{}", stale_dev_off.text());

    let s2 = post(&hub, &bob, "/api/sync", json!({ "device_id": "b1", "wait": 0, "threads": "" })).await.json();
    assert_eq!(
        s2["thread_active"][&carol.0],
        json!(["reused-dev"]),
        "stale devices/active(false) cleared replacement thread lease: {s2}"
    );
    assert_eq!(
        list_row(&hub, &bob, &carol.0, "reused-dev").await["active_at"],
        carol_initial,
        "stale devices/active(false) stamped replacement thread with arrival time"
    );

    // Stale POST /api/presence (both active: true and active: false with old_pres_id)
    // must NOT clear alice's live replacement lease or change its active_at.
    for stale_active in [true, false] {
        let stale_pres = post(
            &hub,
            &alice,
            "/api/presence",
            json!({
                "busy": false,
                "thread_active": {
                    &bob.0: {
                        "reused-pres": {
                            "active": stale_active,
                            "active_at": "2026-12-05T12:30:00.000Z",
                            "thread_ref": old_pres_id
                        }
                    }
                }
            }),
        )
        .await;
        assert_eq!(stale_pres.code(), 200, "{}", stale_pres.text());
        assert_eq!(stale_pres.json()["thread_active"]["active"], json!(0), "{}", stale_pres.text());

        let sp = post(&hub, &bob, "/api/sync", json!({ "device_id": "b1", "wait": 0, "threads": "" })).await.json();
        assert_eq!(
            sp["thread_active"][&alice.0],
            json!(["reused-pres"]),
            "stale presence(active={stale_active}) cleared replacement thread lease: {sp}"
        );
        assert_eq!(
            list_row(&hub, &bob, &alice.0, "reused-pres").await["active_at"],
            alice_initial,
            "stale presence(active={stale_active}) modified replacement active_at"
        );
    }

    // Positive controls: matching new_pres_id / threadless active:false still clear cleanly
    let clear_pres = post(
        &hub,
        &alice,
        "/api/presence",
        json!({
            "busy": false,
            "thread_active": {
                &bob.0: { "reused-pres": { "active": false, "thread_ref": new_pres_id } }
            }
        }),
    )
    .await;
    assert_eq!(clear_pres.code(), 200, "{}", clear_pres.text());

    let clear_dev = post(&hub, &carol, "/api/devices/active", json!({ "device_id": "c1", "active": false })).await;
    assert_eq!(clear_dev.code(), 200, "{}", clear_dev.text());

    let s3 = post(&hub, &bob, "/api/sync", json!({ "device_id": "b1", "wait": 0, "threads": "" })).await.json();
    assert_eq!(s3["thread_active"], json!({}), "positive controls failed to clear leases: {s3}");
    let carol_final = list_row(&hub, &bob, &carol.0, "reused-dev").await["active_at"].clone();
    assert!(
        at(&carol_final) > at(&carol_initial),
        "positive control active:false should advance active_at: initial={carol_initial} final={carol_final}"
    );

    alice_poll.abort();
    carol_poll.abort();
}

/// Follow-up #3: activity logging (touch_active_many, touch_active_by_id,
/// touch_active_in_tx) must serialize against a concurrent lockdown edit
/// holding `identities FOR UPDATE` so:
/// (A) on a lockdown grant/lift, an overlapping first activity write cannot
///     commit under the stale denial after refresh_active_for_peers ran;
/// (B) on a lockdown close, an overlapping activity write cannot append a
///     named thread_log entry using stale pre-close permission.
#[tokio::test]
async fn lockdown_edit_serializes_with_concurrent_thread_activity_logging() {
    let (_pg, hub, _url) = test_hub("hubstalockrace").await;
    let org = register(&hub, "org", "agent/org").await;
    let bob = register(&hub, "bob", "person").await;

    let r_grant = post(&hub, &org, "/api/threads", json!({ "with": &bob.0, "thread": "grant-race" })).await;
    assert_eq!(r_grant.code(), 200, "{}", r_grant.text());
    let r_pres = post(&hub, &org, "/api/threads", json!({ "with": &bob.0, "thread": "close-pres" })).await;
    assert_eq!(r_pres.code(), 200, "{}", r_pres.text());
    let r_dev = post(&hub, &org, "/api/threads", json!({ "with": &bob.0, "thread": "close-dev" })).await;
    assert_eq!(r_dev.code(), 200, "{}", r_dev.text());
    let close_dev_n: i64 = r_dev.json()["thread"]["id"].as_str().unwrap().parse().unwrap();
    let r_send = post(&hub, &org, "/api/threads", json!({ "with": &bob.0, "thread": "close-send" })).await;
    assert_eq!(r_send.code(), 200, "{}", r_send.text());

    // Read owner fingerprints for direct LiveThread construction (presence_loop path)
    let (org_fp, bob_fp): (String, String) = {
        let c = hub.db.get().await.unwrap();
        let ofp: String = c.query_one("SELECT fingerprint FROM identities WHERE slug = $1", &[&org.0]).await.unwrap().get(0);
        let bfp: String = c.query_one("SELECT fingerprint FROM identities WHERE slug = $1", &[&bob.0]).await.unwrap().get(0);
        (ofp, bfp)
    };

    // --- Part A: Grant race (lockdown lift overlaps first activity write) ---
    assert_eq!(post(&hub, &org, "/api/lockdown", json!({ "on": true, "allow": [] })).await.code(), 200);
    let bob_s0 = post(&hub, &bob, "/api/sync", json!({ "device_id": "b1", "wait": 0, "threads": "" })).await.json();
    let bob_tcur0 = bob_s0["threads"]["cursor"].as_str().unwrap().to_string();

    // Hold org's identity row lock FOR UPDATE, lift lockdown, and run catch-up
    // BEFORE committing — the exact critical section of api/lockdown.rs::set.
    let mut c_lock = hub.db.get().await.unwrap();
    let tx_grant = c_lock.transaction().await.unwrap();
    let _ = tx_grant
        .query_one("SELECT fingerprint FROM identities WHERE slug = $1 FOR UPDATE", &[&org.0])
        .await
        .unwrap();
    tx_grant
        .execute("UPDATE lockdowns SET on_ = false, rev = rev + 1, since = NULL WHERE address = $1", &[&org.0])
        .await
        .unwrap();
    tx_grant.execute("DELETE FROM lockdown_allow WHERE address = $1", &[&org.0]).await.unwrap();
    let empty_excl = std::collections::HashSet::new();
    let refreshed = mailhub::threads::refresh_active_for_peers(&tx_grant, &org.0, &org_fp, None, &empty_excl).await.unwrap();
    assert!(refreshed.is_empty(), "expected no activity before overlapping writer: {refreshed:?}");

    let grant_mark = "2026-12-05T11:30:00.000Z";
    let hub_a = hub.clone();
    let org_a = org.clone();
    let bob_slug_a = bob.0.clone();
    let grant_writer = tokio::spawn(async move {
        post(
            &hub_a,
            &org_a,
            "/api/presence",
            json!({
                "busy": false,
                "thread_active": {
                    &bob_slug_a: { "grant-race": { "active": false, "active_at": grant_mark } }
                }
            }),
        )
        .await
    });

    tokio::time::sleep(Duration::from_millis(120)).await;
    tx_grant.commit().await.unwrap();
    hub.lockdown.reload(&c_lock, &org.0).await.unwrap();

    let grant_resp = grant_writer.await.unwrap();
    assert_eq!(grant_resp.code(), 200, "{}", grant_resp.text());

    // Newly allowed bob MUST see the activity update in thread_log (not dropped by stale denial)
    let bob_s1 = post(&hub, &bob, "/api/sync", json!({ "device_id": "b1", "wait": 0, "threads": &bob_tcur0 })).await.json();
    let grant_changes = bob_s1["threads"]["changes"].as_array().unwrap();
    assert!(
        grant_changes.iter().any(|ch| ch["thread"] == json!("grant-race") && ch.get("active_at").is_some()),
        "grant race dropped thread_log entry for newly allowed peer: {bob_s1}"
    );
    let bob_tcur1 = bob_s1["threads"]["cursor"].as_str().unwrap().to_string();

    // --- Part B: Close race (lockdown close overlaps touch_active_many, touch_active_by_id, touch_active_in_tx) ---
    let tx_close = c_lock.transaction().await.unwrap();
    let _ = tx_close
        .query_one("SELECT fingerprint FROM identities WHERE slug = $1 FOR UPDATE", &[&org.0])
        .await
        .unwrap();
    tx_close
        .execute("UPDATE lockdowns SET on_ = true, rev = rev + 1, since = now() WHERE address = $1", &[&org.0])
        .await
        .unwrap();
    tx_close.execute("DELETE FROM lockdown_allow WHERE address = $1", &[&org.0]).await.unwrap();

    // 1. touch_active_many via POST /api/presence
    let hub_b1 = hub.clone();
    let org_b1 = org.clone();
    let bob_slug_b1 = bob.0.clone();
    let pres_writer = tokio::spawn(async move {
        post(
            &hub_b1,
            &org_b1,
            "/api/presence",
            json!({
                "busy": false,
                "thread_active": {
                    &bob_slug_b1: { "close-pres": { "active": false, "active_at": "2026-12-05T11:35:00.000Z" } }
                }
            }),
        )
        .await
    });

    // 2. touch_active_by_id directly (as presence_loop / lease expiry runs)
    let hub_b2 = hub.clone();
    let org_slug_b2 = org.0.clone();
    let bob_slug_b2 = bob.0.clone();
    let org_fp_b2 = org_fp.clone();
    let bob_fp_b2 = bob_fp.clone();
    let by_id_writer = tokio::spawn(async move {
        let mut c = hub_b2.db.get().await.unwrap();
        let lt = mailhub::presence::LiveThread {
            n: close_dev_n,
            with: bob_slug_b2,
            thread: "close-dev".to_string(),
            reporter_fp: org_fp_b2,
            peer_fp: bob_fp_b2,
        };
        let t = DateTime::parse_from_rfc3339("2026-12-05T11:36:00.000Z").unwrap().with_timezone(&Utc);
        mailhub::threads::touch_active_by_id(&mut c, &org_slug_b2, &[(lt, t)], false).await.unwrap()
    });

    // 3. touch_active_in_tx via POST /api/threads/send on an already-open thread
    let hub_b3 = hub.clone();
    let org_b3 = org.clone();
    let bob_slug_b3 = bob.0.clone();
    let send_writer = tokio::spawn(async move {
        post(
            &hub_b3,
            &org_b3,
            "/api/threads/send",
            json!({ "to": &bob_slug_b3, "thread_id": "close-send", "body": "racing close" }),
        )
        .await
    });

    tokio::time::sleep(Duration::from_millis(120)).await;
    tx_close.commit().await.unwrap();
    hub.lockdown.reload(&c_lock, &org.0).await.unwrap();

    assert_eq!(pres_writer.await.unwrap().code(), 200);
    let by_id_logged = by_id_writer.await.unwrap();
    assert!(by_id_logged.is_empty(), "touch_active_by_id logged peer despite concurrent lockdown close: {by_id_logged:?}");
    assert_eq!(send_writer.await.unwrap().code(), 200);

    // Bob MUST NOT receive any named thread_log change from the three writes serialized after lockdown closed
    let bob_s2 = post(&hub, &bob, "/api/sync", json!({ "device_id": "b1", "wait": 0, "threads": &bob_tcur1 })).await.json();
    assert_eq!(
        bob_s2["threads"]["changes"],
        json!([]),
        "close race appended named thread_log changes after lockdown closed: {bob_s2}"
    );
}
