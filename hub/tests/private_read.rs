//! A private read mark (Mail hub 2.8.0, feature `private_read`; docs/v2-additions.md,
//! "Read on your own devices only"): a receipt `seen` marks a message read on the
//! reader's own devices only. Its sender is never told: no change in its sync, nothing
//! in its history, chat list, thread list or v1 poll receipts. The reader's unread
//! counts treat it as read. Docket hubchat-dismissing-unread-read-state-no-longer-s
//! (USER 2026-12-05: with Read receipts off, your own devices still sync read state).
//!
//!     HUB_TEST_PG=<folder> cargo test --test private_read -- --nocapture

mod support;

use std::sync::Arc;

use mailhub::api::sync::presence_loop;
use mailhub::Hub;
use serde_json::{json, Value};
use support::*;

type Id = (String, String);

async fn register(hub: &Arc<Hub>, name: &str, kind: &str) -> Id {
    let id = (format!("{name}.pr.{}", token_hex3()), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&id.0, &id.1))
        .json(json!({ "slug": id.0, "org_name": name, "username": "pr", "kind": kind }))
        .send(hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    id
}

async fn post(hub: &Arc<Hub>, who: &Id, path: &str, body: Value) -> Resp {
    Call::new("POST", path).auth(pair(&who.0, &who.1)).json(body).send(hub).await
}

async fn get(hub: &Arc<Hub>, who: &Id, path: &str) -> Value {
    let r = Call::new("GET", path).auth(pair(&who.0, &who.1)).send(hub).await;
    assert_eq!(r.code(), 200, "{path}: {}", r.text());
    r.json()
}

/// Sync until nothing more waits; every changed message and the last cursor.
async fn drain(hub: &Arc<Hub>, who: &Id, device: &str, cursor: &Value) -> (Vec<Value>, Value) {
    let mut cursor = cursor.clone();
    let mut out = Vec::new();
    loop {
        let r = post(hub, who, "/api/sync", json!({ "device_id": device, "cursor": cursor, "wait": 0, "threads": "" })).await;
        assert_eq!(r.code(), 200, "{}", r.text());
        let a = r.json();
        out.extend(a["changes"].as_array().unwrap().iter().filter_map(|c| c.get("message").cloned()));
        cursor = a["cursor"].clone();
        if a["more"] != json!(true) {
            return (out, cursor);
        }
    }
}

async fn receipt(hub: &Arc<Hub>, who: &Id, id: &str, state: &str) -> i64 {
    let r = post(hub, who, "/api/receipts", json!({ "receipts": [{ "id": id, "state": state, "at": "2026-12-05T10:00:00.000Z" }] })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    r.json()["recorded"].as_i64().unwrap()
}

fn of<'a>(list: &'a [Value], id: &str) -> Option<&'a Value> {
    list.iter().find(|m| m["id"] == json!(id))
}

#[tokio::test]
async fn seen_reaches_the_readers_own_devices_and_never_the_sender() {
    let pg = TestPg::start();
    let url = pg.fresh_db("hubprivread").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-privread-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, &[]).await;
    tokio::spawn(presence_loop(hub.clone()));

    // POSITIVE CONTROL: the hub carries mail, lists the feature, and a plain read still works
    let h = Call::new("GET", "/healthz").send(&hub).await.json();
    assert!(h["features"].as_array().unwrap().contains(&json!("private_read")), "the hub does not list `private_read`: {h}");
    let ann = register(&hub, "ann", "person").await;
    let bob = register(&hub, "bob", "person").await;
    let (_, mut phone) = drain(&hub, &ann, "ann-phone", &Value::Null).await;
    let (_, mut laptop) = drain(&hub, &ann, "ann-laptop", &Value::Null).await;
    let (_, mut bob_pc) = drain(&hub, &bob, "bob-pc", &Value::Null).await;
    for id in ["p1", "p2", "p3"] {
        let r = post(&hub, &bob, "/api/send", json!({ "id": id, "to": ann.0, "body": format!("body of {id}") })).await;
        assert_eq!(r.code(), 200, "{}", r.text());
    }
    post(&hub, &bob, "/api/threads", json!({ "with": ann.0, "thread": "notes" })).await;
    let r = post(&hub, &bob, "/api/threads/send", json!({ "id": "t1", "to": ann.0, "body": "in the thread", "thread_id": "notes" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    for (who, dev, cur) in [(&ann, "ann-phone", &mut phone), (&ann, "ann-laptop", &mut laptop), (&bob, "bob-pc", &mut bob_pc)] {
        let (_, c) = drain(&hub, who, dev, cur).await;
        *cur = c;
    }
    assert_eq!(receipt(&hub, &ann, "p3", "read").await, 1, "POSITIVE CONTROL: a plain read");
    let (_, c) = drain(&hub, &bob, "bob-pc", &bob_pc).await;
    bob_pc = c;
    let (_, c) = drain(&hub, &ann, "ann-phone", &phone).await;
    phone = c;
    let (_, c) = drain(&hub, &ann, "ann-laptop", &laptop).await;
    laptop = c;
    println!("  ok  POSITIVE CONTROL: mail, the feature, a plain read");

    // the laptop reads p1 and the thread privately
    assert_eq!(receipt(&hub, &ann, "p1", "seen").await, 1);
    assert_eq!(receipt(&hub, &ann, "t1", "seen").await, 1);
    // the reader's other device hears it
    let (on_phone, _) = drain(&hub, &ann, "ann-phone", &phone).await;
    for id in ["p1", "t1"] {
        let m = of(&on_phone, id).unwrap_or_else(|| panic!("the phone did not hear {id}: {on_phone:?}"));
        assert_eq!((m["seen_at"].clone(), m["read_at"].clone()), (json!("2026-12-05T10:00:00.000Z"), Value::Null), "{m}");
    }
    assert!(of(&on_phone, "p2").is_none(), "an unread one did not change");
    let (on_laptop, _) = drain(&hub, &ann, "ann-laptop", &laptop).await;
    assert!(of(&on_laptop, "p1").is_some(), "the device that read it hears it too (as for read)");
    println!("  ok  `seen` reaches the reader's own devices, with seen_at and no read_at");

    // the sender: nothing at all
    let (on_bob, _) = drain(&hub, &bob, "bob-pc", &bob_pc).await;
    assert!(on_bob.is_empty(), "the sender's sync changed: {on_bob:?}");
    let hist = get(&hub, &bob, &format!("/api/history?with={}&threads=1", ann.0)).await;
    for m in hist["messages"].as_array().unwrap() {
        assert!(m.get("seen_at").is_none(), "the sender's history shows seen_at: {m}");
        if m["id"] == json!("p1") || m["id"] == json!("t1") {
            assert_eq!(m["read_at"], Value::Null, "{m}");
        }
    }
    let conv = get(&hub, &bob, "/api/conversations").await;
    assert!(!conv.to_string().contains("seen_at"), "the sender's chat list shows seen_at: {conv}");
    let thr = get(&hub, &bob, &format!("/api/threads?with={}", ann.0)).await;
    assert!(!thr.to_string().contains("seen_at"), "the sender's thread list shows seen_at: {thr}");
    let poll = post(&hub, &bob, "/api/poll?wait=0", json!({})).await.json();
    let told: Vec<&Value> = poll["receipts"].as_array().unwrap().iter().filter(|r| r["id"] == json!("p1") || r["id"] == json!("t1")).collect();
    assert!(told.iter().all(|r| r["state"] != json!("read") && r["state"] != json!("seen")), "the sender's poll was told: {poll}");
    println!("  ok  the sender is told nothing: sync, history, chat list, thread list, v1 poll");

    // the reader's counts and pages treat it as read
    let row = |v: &Value| v["conversations"].as_array().unwrap().iter().find(|c| c["with"] == json!(bob.0)).cloned().unwrap();
    assert_eq!(row(&get(&hub, &ann, "/api/conversations?main=1").await)["unread"], json!(1), "p2 only");
    let notes = get(&hub, &ann, &format!("/api/threads?with={}", bob.0)).await;
    assert_eq!(notes["threads"][0]["unread"], json!(0), "{notes}");
    assert_eq!(notes["threads"][0]["last"]["seen_at"], json!("2026-12-05T10:00:00.000Z"), "{notes}");
    let mine = get(&hub, &ann, &format!("/api/history?with={}", bob.0)).await;
    let p1 = of(mine["messages"].as_array().unwrap(), "p1").unwrap();
    assert_eq!(p1["seen_at"], json!("2026-12-05T10:00:00.000Z"), "the reader's history shows it: {p1}");
    println!("  ok  the reader's chat list, thread list and history count it read");

    // only the addressee, only once, and never over a read
    assert_eq!(receipt(&hub, &bob, "p2", "seen").await, 0, "the sender cannot mark it");
    assert_eq!(receipt(&hub, &ann, "p1", "seen").await, 0, "a second device's seen moves nothing");
    assert_eq!(receipt(&hub, &ann, "p3", "seen").await, 0, "already read: seen adds nothing");
    // a later plain read still tells the sender (Read receipts turned on again)
    assert_eq!(receipt(&hub, &ann, "p1", "read").await, 1);
    let (on_bob, _) = drain(&hub, &bob, "bob-pc", &bob_pc).await;
    let p1 = of(&on_bob, "p1").expect("the sender hears a plain read");
    assert!(p1.get("seen_at").is_none() && p1["read_at"] != Value::Null, "{p1}");
    println!("  ok  only the addressee, once, never over a read; a plain read later still reaches the sender");
}
