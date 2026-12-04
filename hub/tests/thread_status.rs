//! Who is listening on a thread (feature `threads`, v2.7.0;
//! docs/v2-additions.md, "Who is listening: `thread_status`"; Orgtree docket
//! implement-threads-mail-hub-2-7-0-hubchat-1-6-0-o, user 2026-12-03: each
//! thread shows whether an agent is listening on the other end, and whether
//! the agent that handles it is in a turn right now).
//!
//! An org or an agent session says it with its presence report (`POST
//! /api/presence {thread_status}`): a default and overrides per thread, each
//! `{listening, active_now}`. The hub keeps it in memory, tells each viewer
//! only the two yes/no values of the threads it is part of, and drops the
//! report when the address is seen offline or misses two five-minute
//! refreshes. The minutes pass on the presence clock (feature `test-clock`).
//!
//!     HUB_TEST_PG=<folder> cargo test --features test-clock --test thread_status -- --nocapture

#![cfg(feature = "test-clock")]
mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use mailhub::api::sync::presence_loop;
use mailhub::presence::PRESENCE_WINDOW;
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

/// A long poll (as Orgtree's engine holds one), parked until aborted: it
/// keeps the address online however far the clock moves.
fn park_poll(hub: &Arc<Hub>, who: &Id) -> JoinHandle<Resp> {
    let (h, w) = (hub.clone(), who.clone());
    tokio::spawn(async move { Call::new("POST", "/api/poll?wait=55").auth(pair(&w.0, &w.1)).send(&h).await })
}

/// Wait until the hub shows each address online. Called once the clock has
/// moved past the presence window, when only a parked poll keeps an address
/// online: so it returns when the hub has parked them, however long a new
/// database connection took (a fixed pause was too short on a loaded machine).
async fn wait_parked(hub: &Arc<Hub>, who: &[&str]) {
    let until = Instant::now() + Duration::from_secs(30);
    while !who.iter().all(|s| hub.presence.online(s)) {
        assert!(Instant::now() < until, "POSITIVE CONTROL: the long polls did not park: {who:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn create(hub: &Arc<Hub>, who: &Id, with: &str, thread: &str) {
    let r = post(hub, who, "/api/threads", json!({ "with": with, "thread": thread })).await;
    assert_eq!(r.code(), 200, "create {thread}: {}", r.text());
}

/// The org's presence report with this `thread_status`.
async fn report(hub: &Arc<Hub>, who: &Id, status: Value) -> Resp {
    post(hub, who, "/api/presence", json!({ "busy": false, "thread_status": status })).await
}

/// What `who` is told of the other side of its thread `name` with `with`
/// (`GET /api/threads`): the status, or null.
async fn status(hub: &Arc<Hub>, who: &Id, with: &str, name: &str) -> Value {
    let r = Call::new("GET", &format!("/api/threads?with={with}")).auth(pair(&who.0, &who.1)).send(hub).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let t = r.json()["threads"].as_array().unwrap().iter().find(|t| t["thread"] == json!(name)).cloned().unwrap_or_else(|| panic!("{name} is not listed: {}", r.text()));
    t["status"].clone()
}

fn st(listening: bool, active_now: bool) -> Value {
    json!({ "listening": listening, "active_now": active_now })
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
async fn an_org_says_who_is_listening_and_each_viewer_is_told_its_own_threads() {
    let (_pg, hub, _url) = test_hub("hubstasay").await;
    let ann = register(&hub, "ann", "person").await;
    let bob = register(&hub, "bob", "person").await;
    let org = register(&hub, "org", "org").await;
    let bot = register(&hub, "bot", "chat").await;
    // POSITIVE CONTROL: the presence report this builds on is taken
    let r = post(&hub, &org, "/api/presence", json!({ "busy": false })).await;
    assert_eq!(r.code(), 200, "POSITIVE CONTROL, a presence report: {}", r.text());
    assert_eq!(r.json(), json!({ "slug": org.0, "busy": false, "dnd": false }), "a report without thread_status answers as before");
    println!("  ok  POSITIVE CONTROL: a 2.6 presence report is answered as before");
    let h = Call::new("GET", "/healthz").send(&hub).await;
    assert!(h.json()["features"].as_array().unwrap().contains(&json!("threads")), "the hub does not list the feature `threads`");

    create(&hub, &ann, &org.0, "help").await;
    create(&hub, &ann, &org.0, "other").await;
    create(&hub, &bob, &org.0, "help").await;
    create(&hub, &ann, &bot.0, "session").await;
    create(&hub, &ann, &bob.0, "people").await;

    // online, but it reports nothing (an older Orgtree): no status
    assert_eq!(status(&hub, &ann, &org.0, "help").await, Value::Null);

    // a default for all its threads
    let r = report(&hub, &org, json!({ "default": { "listening": true } })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["thread_status"], json!({ "default": st(true, false), "threads": 0 }), "echoed as the hub read it: {}", r.text());
    assert_eq!(status(&hub, &ann, &org.0, "help").await, st(true, false));
    assert_eq!(status(&hub, &bob, &org.0, "help").await, st(true, false));
    println!("  ok  a default covers every thread of the address");

    // an override for one thread: its own listener, in a turn
    let r = report(&hub, &org, json!({ "default": { "listening": true, "active_now": false }, "threads": { ann.0.clone(): { "help": { "listening": false, "active_now": true } } } })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["thread_status"]["threads"], json!(1));
    assert_eq!(status(&hub, &ann, &org.0, "help").await, st(false, true), "the override");
    assert_eq!(status(&hub, &ann, &org.0, "other").await, st(true, false), "the default");
    assert_eq!(status(&hub, &bob, &org.0, "help").await, st(true, false), "another contact's thread of the same name is its own");
    println!("  ok  an override per thread; the same name with another contact is untouched");

    // a person never has a status, and a person's report is ignored
    assert_eq!(status(&hub, &org, &ann.0, "help").await, Value::Null, "the other side of this thread is a person");
    let r = post(&hub, &ann, "/api/presence", json!({ "busy": false, "thread_status": { "default": { "listening": true } } })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json().get("thread_status"), None, "a person's is not taken and not answered: {}", r.text());
    assert_eq!(status(&hub, &org, &ann.0, "help").await, Value::Null);
    assert_eq!(status(&hub, &bob, &ann.0, "people").await, Value::Null);
    // an agent session says its own
    assert_eq!(status(&hub, &ann, &bot.0, "session").await, Value::Null, "nothing said yet");
    assert_eq!(report(&hub, &bot, json!({ "default": { "listening": true } })).await.code(), 200);
    assert_eq!(status(&hub, &ann, &bot.0, "session").await, st(true, false));
    // "active now" on a thread is an org's to say (B4): an agent session's is not taken, as a default or for one thread
    let r = report(&hub, &bot, json!({ "default": { "listening": true, "active_now": true }, "threads": { ann.0.clone(): { "session": { "listening": true, "active_now": true } } } })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["thread_status"]["default"], st(true, false), "echoed as the hub took it: {}", r.text());
    assert_eq!(status(&hub, &ann, &bot.0, "session").await, st(true, false), "an agent session is listening, never active now");
    // POSITIVE CONTROL: the same report from an org is taken whole
    assert_eq!(report(&hub, &org, json!({ "default": { "listening": true, "active_now": true } })).await.code(), 200);
    assert_eq!(status(&hub, &ann, &org.0, "other").await, st(true, true), "POSITIVE CONTROL: an org says active now");
    assert_eq!(report(&hub, &org, json!({ "default": { "listening": true, "active_now": false }, "threads": { ann.0.clone(): { "help": { "listening": false, "active_now": true } } } })).await.code(), 200);
    println!("  ok  people have none; an agent session says whether it listens; active now is an org's");

    // a closed thread has no status
    let r = post(&hub, &ann, "/api/threads/state", json!({ "with": org.0, "thread": "other", "state": "closed" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(status(&hub, &ann, &org.0, "other").await, Value::Null);

    // sync: the whole map for a caller that asked, beside `online`; nothing for one that did not
    let asked = post(&hub, &ann, "/api/sync", json!({ "device_id": "new-app", "wait": 0, "threads": "" })).await.json();
    assert!(asked.get("online").is_some());
    assert_eq!(
        asked["thread_status"],
        json!({ org.0.clone(): { "help": st(false, true) }, bot.0.clone(): { "session": st(true, false) } }),
        "its own open threads that have a status, and nobody else's: {asked}"
    );
    let plain = post(&hub, &ann, "/api/sync", json!({ "device_id": "old-app", "wait": 0 })).await.json();
    assert_eq!(plain.get("thread_status"), None, "{plain}");
    // nothing changed: the next answer carries neither `online` nor the map
    let again = post(&hub, &ann, "/api/sync", json!({ "device_id": "new-app", "wait": 0, "cursor": asked["cursor"], "threads": asked["threads"]["cursor"] })).await.json();
    assert_eq!((again.get("online"), again.get("thread_status")), (None, None), "{again}");
    println!("  ok  sync answers carry the viewer's map with `online`, for callers that asked");

    // a report without the key leaves the last one standing; null withdraws it
    assert_eq!(post(&hub, &org, "/api/presence", json!({ "busy": false })).await.code(), 200);
    assert_eq!(status(&hub, &ann, &org.0, "help").await, st(false, true), "an older engine's report changes nothing here");
    let r = post(&hub, &org, "/api/presence", json!({ "busy": false, "thread_status": null })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(status(&hub, &ann, &org.0, "help").await, Value::Null, "withdrawn");
    println!("  ok  no key keeps the report; null withdraws it");

    for (bad, what) in [
        (json!({}), "no default"),
        (json!({ "default": {} }), "a default without listening"),
        (json!({ "default": { "listening": "yes" } }), "a listening that is no boolean"),
        (json!({ "default": { "listening": true, "active_now": 1 } }), "an active_now that is no boolean"),
        (json!({ "default": { "listening": true }, "threads": [] }), "threads that is no object"),
        (json!({ "default": { "listening": true }, "threads": { ann.0.clone(): { "Bad Name": { "listening": true } } } }), "a malformed thread name"),
        (json!({ "default": { "listening": true }, "threads": { "Not A Slug": { "help": { "listening": true } } } }), "a malformed address"),
        (json!({ "default": { "listening": true }, "threads": { ann.0.clone(): { "help": true } } }), "an override that is no object"),
        (json!("on"), "not an object"),
    ] {
        let r = report(&hub, &org, bad).await;
        assert_eq!(r.code(), 422, "{what}: {}", r.text());
    }
    let many: serde_json::Map<String, Value> = (0..2001).map(|i| (format!("t-{i}"), json!({ "listening": true }))).collect();
    let r = report(&hub, &org, json!({ "default": { "listening": true }, "threads": { ann.0.clone(): many } })).await;
    assert_eq!(r.code(), 422, "more than 2,000 overrides: {}", r.text());
    assert_eq!(status(&hub, &ann, &org.0, "help").await, Value::Null, "a refused report changes nothing");
    println!("  ok  refusals: shapes, names, more than 2,000 overrides");
}

#[tokio::test]
async fn a_report_lapses_and_offline_is_inactive() {
    let (_pg, hub, _url) = test_hub("hubstalapse").await;
    let ann = register(&hub, "ann", "person").await;
    let org = register(&hub, "org", "org").await;
    let old = register(&hub, "old", "org").await;
    create(&hub, &ann, &org.0, "help").await;
    create(&hub, &ann, &old.0, "legacy").await;
    assert_eq!(report(&hub, &org, json!({ "default": { "listening": true, "active_now": true } })).await.code(), 200, "POSITIVE CONTROL: a report is taken");
    assert_eq!(status(&hub, &ann, &org.0, "help").await, st(true, true));

    // nine minutes with the org's poll parked: still fresh
    let parked = park_poll(&hub, &org);
    let parked_old = park_poll(&hub, &old);
    hub.presence.advance(Duration::from_secs(9 * 60));
    wait_parked(&hub, &[org.0.as_str(), old.0.as_str()]).await;
    assert_eq!(status(&hub, &ann, &org.0, "help").await, st(true, true), "one missed refresh is not a lapse");
    // a refresh starts the count again
    assert_eq!(report(&hub, &org, json!({ "default": { "listening": true } })).await.code(), 200);
    hub.presence.advance(Duration::from_secs(9 * 60));
    assert_eq!(status(&hub, &ann, &org.0, "help").await, st(true, false));
    // two missed refreshes: no status, though the org is still online
    hub.presence.advance(Duration::from_secs(2 * 60));
    assert_eq!(status(&hub, &ann, &org.0, "help").await, Value::Null, "a lapsed report shows no status, never a stale one");
    let s = post(&hub, &ann, "/api/sync", json!({ "device_id": "a", "wait": 0, "threads": "" })).await.json();
    assert!(s["online"].as_array().unwrap().contains(&json!(org.0)), "the org is still online: {s}");
    assert_eq!(s["thread_status"], json!({}), "{s}");
    println!("  ok  a report lapses after two missed five-minute refreshes while the address stays online");

    // an org that never reported shows none while online (an older Orgtree)
    assert_eq!(status(&hub, &ann, &old.0, "legacy").await, Value::Null);
    parked.abort();
    parked_old.abort();
    // both calls are gone before the clock moves on (an abort lands at the
    // task's next turn)
    let _ = (parked.await, parked_old.await);

    // offline: Inactive, with or without a report
    assert_eq!(report(&hub, &org, json!({ "default": { "listening": true, "active_now": true } })).await.code(), 200);
    assert_eq!(status(&hub, &ann, &org.0, "help").await, st(true, true));
    hub.presence.advance(PRESENCE_WINDOW + Duration::from_secs(1));
    // the watcher's own call keeps it online; the orgs made none
    assert_eq!(status(&hub, &ann, &org.0, "help").await, st(false, false), "offline always shows Inactive");
    assert_eq!(status(&hub, &ann, &old.0, "legacy").await, st(false, false), "also one that never reported");
    // seen offline, its report is dropped: back online without a new one, it has none
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert_eq!(post(&hub, &org, "/api/presence", json!({ "busy": false })).await.code(), 200);
    assert_eq!(status(&hub, &ann, &org.0, "help").await, Value::Null, "the report did not survive going offline");
    println!("  ok  offline is Inactive; the report is dropped with it");
}

#[tokio::test]
async fn lockdown_hides_it_a_block_does_not_and_a_device_in_use_hears_a_change() {
    let (_pg, hub, _url) = test_hub("hubstamask").await;
    let ann = register(&hub, "ann", "person").await;
    let bob = register(&hub, "bob", "person").await;
    let org = register(&hub, "org", "org").await;
    let two = register(&hub, "two", "org").await;
    create(&hub, &ann, &org.0, "help").await;
    create(&hub, &bob, &org.0, "help").await;
    create(&hub, &two, &org.0, "between-orgs").await;
    assert_eq!(report(&hub, &org, json!({ "default": { "listening": true } })).await.code(), 200, "POSITIVE CONTROL: a report is taken");
    assert_eq!(status(&hub, &bob, &org.0, "help").await, st(true, false));

    // a block hides no presence, so it hides nothing here (user 2026-11-24)
    assert_eq!(post(&hub, &org, "/api/blocks", json!({ "address": bob.0, "blocked": true })).await.code(), 200);
    assert_eq!(status(&hub, &bob, &org.0, "help").await, st(true, false), "a blocked address still sees it");
    assert_eq!(post(&hub, &org, "/api/blocks", json!({ "address": bob.0, "blocked": false })).await.code(), 200);
    // a lockdown hides it from an address not on the list, as it hides presence
    assert_eq!(post(&hub, &org, "/api/lockdown", json!({ "on": true, "allow": [ann.0, two.0] })).await.code(), 200);
    assert_eq!(status(&hub, &bob, &org.0, "help").await, Value::Null, "closed to bob");
    assert_eq!(status(&hub, &ann, &org.0, "help").await, st(true, false), "open to ann");
    let s = post(&hub, &bob, "/api/sync", json!({ "device_id": "b", "wait": 0, "threads": "" })).await.json();
    assert_eq!(s["thread_status"], json!({}), "nor in its sync: {s}");
    println!("  ok  a block hides nothing; a lockdown hides it from an address not on the list");

    // a device in use hears a change within a second or two
    let first = post(&hub, &ann, "/api/sync", json!({ "device_id": "desk", "wait": 0, "threads": "" })).await.json();
    assert_eq!(first["thread_status"], json!({ org.0.clone(): { "help": st(true, false) } }));
    assert_eq!(post(&hub, &ann, "/api/devices/active", json!({ "device_id": "desk", "active": true })).await.code(), 200);
    let settled = post(&hub, &ann, "/api/sync", json!({ "device_id": "desk", "wait": 0, "cursor": first["cursor"], "threads": first["threads"]["cursor"] })).await.json();
    let (h, a, mail, thr) = (hub.clone(), ann.clone(), settled["cursor"].clone(), settled["threads"]["cursor"].clone());
    let parked = tokio::spawn(async move {
        let r = Call::new("POST", "/api/sync").auth(pair(&a.0, &a.1)).json(json!({ "device_id": "desk", "wait": 20, "cursor": mail, "threads": thr })).send(&h).await;
        (r.json(), Instant::now())
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let t0 = Instant::now();
    assert_eq!(report(&hub, &org, json!({ "default": { "listening": true }, "threads": { ann.0.clone(): { "help": { "listening": true, "active_now": true } } } })).await.code(), 200);
    let (told, at) = tokio::time::timeout(Duration::from_secs(6), parked).await.expect("the parked sync never answered").unwrap();
    assert!(at.duration_since(t0) < Duration::from_secs(4), "answered after {:?}", at.duration_since(t0));
    assert_eq!(told["thread_status"], json!({ org.0.clone(): { "help": st(true, true) } }), "{told}");
    println!("  ok  a device in use hears the change ({:?})", at.duration_since(t0));

    // the same report again is no news: a parked sync stays parked
    let (h, a, mail, thr) = (hub.clone(), ann.clone(), told["cursor"].clone(), told["threads"]["cursor"].clone());
    let parked = tokio::spawn(async move {
        Call::new("POST", "/api/sync").auth(pair(&a.0, &a.1)).json(json!({ "device_id": "desk", "wait": 3, "cursor": mail, "threads": thr })).send(&h).await.json()
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(report(&hub, &org, json!({ "default": { "listening": true }, "threads": { ann.0.clone(): { "help": { "listening": true, "active_now": true } } } })).await.code(), 200);
    let quiet = tokio::time::timeout(Duration::from_secs(8), parked).await.expect("the sync's own wait ended").unwrap();
    assert_eq!((quiet.get("online"), quiet.get("thread_status")), (None, None), "a refresh that changes nothing is not news: {quiet}");
    println!("  ok  a refresh that changes nothing wakes nobody");

    // polls (Orgtree): a map by polling address, for a poll that asked
    assert_eq!(report(&hub, &two, json!({ "default": { "listening": false } })).await.code(), 200);
    let polled = Call::new("POST", "/api/poll?wait=0").auth(pair(&two.0, &two.1)).json(json!({ "threads": { two.0.clone(): "" } })).send(&hub).await.json();
    assert_eq!(polled["thread_status"], json!({ two.0.clone(): { org.0.clone(): { "between-orgs": st(true, false) } } }), "{polled}");
    let plain = Call::new("POST", "/api/poll?wait=0").auth(pair(&two.0, &two.1)).send(&hub).await.json();
    assert_eq!(plain.get("thread_status"), None, "a poll that did not ask: {plain}");
    // and the other org sees this one's side
    assert_eq!(status(&hub, &org, &two.0, "between-orgs").await, st(false, false));
    println!("  ok  polls carry it per polling address, for a poll that asked");
}
