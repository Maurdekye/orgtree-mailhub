//! Threads (feature `threads`, v2.7.0, schema 19; docs/v2-additions.md,
//! "Threads"; Orgtree docket implement-threads-mail-hub-2-7-0-hubchat-1-6-0-o,
//! user 2026-12-03): several conversations at once between the same two
//! addresses. A thread is a named side conversation of one pair on one hub;
//! mail in no thread is the main conversation, exactly as before.
//!
//! What is proved here: create (idempotent on `op`, 409 with the existing
//! thread), close and reopen (shared, `if_rev`), list and search (closed
//! ones too), the thread send route (unknown thread refused, a closed thread
//! reopened by a new message and not by a repeat), the plain send staying in
//! the main conversation, history/conversations/delete narrowed to a thread
//! or to the main conversation, per-thread unread and last, thread news for
//! the callers that ask (and 2.6's answers for those that do not), blocks
//! and lockdown, the limits, a new owner inheriting nothing, and the removal
//! of closed empty threads.
//!
//!     HUB_TEST_PG=<folder> cargo test --test threads -- --nocapture

mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use mailhub::api::sync::presence_loop;
use mailhub::Hub;
use serde_json::{json, Value};
use support::*;

type Id = (String, String);

async fn register_with(hub: &Arc<Hub>, slug: &str, secret: &str, kind: &str) -> Id {
    let r = Call::new("POST", "/api/register")
        .auth(pair(slug, secret))
        .json(json!({ "slug": slug, "org_name": slug, "username": "thr", "kind": kind }))
        .send(hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    (slug.to_string(), secret.to_string())
}

async fn register(hub: &Arc<Hub>, name: &str, kind: &str) -> Id {
    register_with(hub, &format!("{name}.thr.{}", token_hex3()), &token_hex16(), kind).await
}

async fn post(hub: &Arc<Hub>, who: &Id, path: &str, body: Value) -> Resp {
    Call::new("POST", path).auth(pair(&who.0, &who.1)).json(body).send(hub).await
}

async fn get(hub: &Arc<Hub>, who: &Id, path: &str) -> Resp {
    Call::new("GET", path).auth(pair(&who.0, &who.1)).send(hub).await
}

async fn create(hub: &Arc<Hub>, who: &Id, with: &str, thread: &str) -> Resp {
    post(hub, who, "/api/threads", json!({ "with": with, "thread": thread })).await
}

/// Create, and the thread object of the 200.
async fn created(hub: &Arc<Hub>, who: &Id, with: &str, thread: &str) -> Value {
    let r = create(hub, who, with, thread).await;
    assert_eq!(r.code(), 200, "create {thread}: {}", r.text());
    assert_eq!(r.json()["created"], json!(true), "{}", r.text());
    r.json()["thread"].clone()
}

async fn set_state(hub: &Arc<Hub>, who: &Id, with: &str, thread: &str, state: &str) -> Resp {
    post(hub, who, "/api/threads/state", json!({ "with": with, "thread": thread, "state": state })).await
}

/// A plain send (the 2.6 route).
async fn send_plain(hub: &Arc<Hub>, from: &Id, to: &str, id: &str, thread_id: Option<&str>) -> Resp {
    let mut body = json!({ "id": id, "to": to, "body": format!("hello {id}") });
    if let Some(t) = thread_id {
        body["thread_id"] = json!(t);
    }
    post(hub, from, "/api/send", body).await
}

/// A send into a thread (the 2.7 route).
async fn send_in(hub: &Arc<Hub>, from: &Id, to: &str, id: &str, thread: &str) -> Resp {
    post(hub, from, "/api/threads/send", json!({ "id": id, "to": to, "body": format!("hello {id}"), "thread_id": thread })).await
}

async fn list(hub: &Arc<Hub>, who: &Id, query: &str) -> Value {
    let r = get(hub, who, &format!("/api/threads{query}")).await;
    assert_eq!(r.code(), 200, "list {query}: {}", r.text());
    r.json()
}

fn names(listing: &Value) -> Vec<String> {
    listing["threads"].as_array().unwrap_or_else(|| panic!("no threads in {listing}")).iter().map(|t| t["thread"].as_str().unwrap().to_string()).collect()
}

/// The thread `name` with `with` as `who` lists it.
async fn thread_of(hub: &Arc<Hub>, who: &Id, with: &str, name: &str) -> Value {
    let l = list(hub, who, &format!("?with={with}")).await;
    l["threads"].as_array().unwrap().iter().find(|t| t["thread"] == json!(name)).cloned().unwrap_or_else(|| panic!("{name} is not listed: {l}"))
}

async fn history(hub: &Arc<Hub>, who: &Id, query: &str) -> Value {
    let r = get(hub, who, &format!("/api/history{query}")).await;
    assert_eq!(r.code(), 200, "history {query}: {}", r.text());
    r.json()
}

fn ids(v: &Value) -> Vec<String> {
    v["messages"].as_array().unwrap_or_else(|| panic!("no messages in {v}")).iter().map(|m| m["id"].as_str().unwrap().to_string()).collect()
}

/// A sync that answers at once, following `more` (mail and thread news).
async fn sync_now(hub: &Arc<Hub>, who: &Id, device: &str, cursor: Option<&Value>, threads: Option<&str>) -> Value {
    let mut body = json!({ "device_id": device, "wait": 0 });
    if let Some(c) = cursor {
        body["cursor"] = c.clone();
    }
    if let Some(t) = threads {
        body["threads"] = json!(t);
    }
    let r = Call::new("POST", "/api/sync").auth(pair(&who.0, &who.1)).json(body).send(hub).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    r.json()
}

fn changed_messages(a: &Value) -> Vec<Value> {
    a["changes"].as_array().unwrap().iter().filter_map(|c| c.get("message").cloned()).collect()
}

fn news(a: &Value) -> Vec<Value> {
    a["threads"]["changes"].as_array().unwrap_or_else(|| panic!("no thread news in {a}")).clone()
}

fn keys(v: &Value) -> Vec<String> {
    let mut k: Vec<String> = v.as_object().unwrap_or_else(|| panic!("not an object: {v}")).keys().cloned().collect();
    k.sort();
    k
}

async fn test_hub(name: &str, extra: &[(&str, &str)]) -> (TestPg, Arc<Hub>, String) {
    let pg = TestPg::start();
    let url = pg.fresh_db(name).await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-{name}-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, extra).await;
    tokio::spawn(presence_loop(hub.clone()));
    (pg, hub, url)
}

/// The positive control every test starts with: the hub the test runs on
/// answers, registers and carries plain mail, so a failure below is about
/// threads.
async fn control(hub: &Arc<Hub>) -> (Id, Id) {
    let ann = register(hub, "ann", "person").await;
    let org = register(hub, "org", "org").await;
    let r = send_plain(hub, &ann, &org.0, &format!("control-{}", token_hex3()), None).await;
    assert_eq!(r.code(), 200, "POSITIVE CONTROL, a plain send: {}", r.text());
    println!("  ok  POSITIVE CONTROL: registered two addresses and sent plain mail");
    let h = Call::new("GET", "/healthz").send(hub).await;
    assert!(
        h.json()["features"].as_array().unwrap().contains(&json!("threads")),
        "the hub does not list the feature `threads`: {}",
        h.json()["features"]
    );
    (ann, org)
}

#[tokio::test]
async fn a_thread_is_created_listed_and_searched() {
    let (_pg, hub, _url) = test_hub("hubthrcreate", &[]).await;
    let (ann, org) = control(&hub).await;
    let h = Call::new("GET", "/healthz").send(&hub).await;
    assert_eq!(h.json()["max_threads_per_pair"], json!(500), "{}", h.text());

    let t = created(&hub, &ann, &org.0, "release-notes").await;
    assert_eq!(t["with"], json!(org.0), "with is the other address: {t}");
    assert_eq!(t["thread"], json!("release-notes"));
    assert_eq!(t["state"], json!("open"));
    assert_eq!(t["rev"], json!(1));
    assert_eq!(t["created_by"], json!(ann.0));
    assert_eq!(t["state_by"], json!(ann.0));
    assert!(t["id"].as_str().is_some_and(|i| !i.is_empty()), "an id: {t}");
    assert!(t["created_at"].as_str().is_some_and(|s| s.ends_with('Z')), "{t}");
    assert_eq!(t["created_at"], t["state_at"]);
    // the owner token of the other side, as its roster entry shows it
    let roster = get(&hub, &ann, "/api/roster").await.json();
    let org_row = roster["roster"].as_array().unwrap().iter().find(|r| r["slug"] == json!(org.0)).unwrap().clone();
    assert_eq!(t["peer_owner"], org_row["picture_owner"], "{t}");
    println!("  ok  create: an open, empty thread with id, rev 1, creator and peer_owner");

    // the other side sees it at once, from its own side
    let seen = thread_of(&hub, &org, &ann.0, "release-notes").await;
    assert_eq!((seen["with"].clone(), seen["id"].clone(), seen["state"].clone()), (json!(ann.0), t["id"].clone(), json!("open")));
    assert_eq!(seen["unread"], json!(0));
    assert_eq!(seen["last"], Value::Null, "an empty thread has no last message: {seen}");
    assert_eq!(seen["status"], Value::Null, "a person reports no status: {seen}");
    // no mail was written by the create
    let conv = get(&hub, &org, "/api/conversations").await.json();
    assert_eq!(conv["conversations"].as_array().unwrap().len(), 1, "only the control's mail: {conv}");
    println!("  ok  the other side lists it; a create writes no mail");

    // the same name again: a conflict that carries the thread, from either side
    for who in [&ann, &org] {
        let other = if who.0 == ann.0 { &org.0 } else { &ann.0 };
        let r = create(&hub, who, other, "release-notes").await;
        assert_eq!(r.code(), 409, "{}", r.text());
        assert_eq!(r.json()["thread"]["id"], t["id"], "the conflict carries the existing thread: {}", r.text());
        assert_eq!(r.json()["thread"]["with"], json!(other));
        assert!(r.json()["detail"].as_str().unwrap().contains("release-notes"), "{}", r.text());
    }
    println!("  ok  the name exists: 409 with the existing thread, for both sides");

    // an operation id makes a retry safe
    let body = json!({ "with": org.0, "thread": "retry-me", "op": "op-1" });
    let first = post(&hub, &ann, "/api/threads", body.clone()).await;
    assert_eq!(first.code(), 200, "{}", first.text());
    assert_eq!(first.json().get("duplicate"), None, "{}", first.text());
    let again = post(&hub, &ann, "/api/threads", body.clone()).await;
    assert_eq!(again.code(), 200, "the same op again: {}", again.text());
    assert_eq!(again.json()["duplicate"], json!(true));
    assert_eq!(again.json()["created"], json!(true));
    assert_eq!(again.json()["thread"]["id"], first.json()["thread"]["id"]);
    // another op, or the other side with the same op, is a conflict
    let r = post(&hub, &ann, "/api/threads", json!({ "with": org.0, "thread": "retry-me", "op": "op-2" })).await;
    assert_eq!(r.code(), 409, "{}", r.text());
    let r = post(&hub, &org, "/api/threads", json!({ "with": ann.0, "thread": "retry-me", "op": "op-1" })).await;
    assert_eq!(r.code(), 409, "{}", r.text());
    println!("  ok  the same op again answers as the first did (duplicate: true); another op is a 409");

    // two pairs can both have a thread of one name
    let bob = register(&hub, "bob", "person").await;
    let other = created(&hub, &bob, &org.0, "release-notes").await;
    assert_ne!(other["id"], t["id"]);
    // an address may have a thread with itself
    let own = created(&hub, &ann, &ann.0, "notes").await;
    assert_eq!(own["with"], json!(ann.0));
    assert_eq!(names(&list(&hub, &ann, &format!("?with={}", ann.0)).await), vec!["notes"]);
    println!("  ok  two pairs may share a name; a thread with oneself");

    // the grammar: 1 to 64, lowercase letters and digits in groups joined by single hyphens
    let long = "a".repeat(64);
    for good in ["a", "0", "a-b", "v2-7-0", long.as_str()] {
        let r = create(&hub, &bob, &ann.0, good).await;
        assert_eq!(r.code(), 200, "{good}: {}", r.text());
    }
    let too_long = "a".repeat(65);
    for bad in [json!(""), json!("Release"), json!("-a"), json!("a-"), json!("a--b"), json!("a_b"), json!("a b"), json!("a.b"), json!("é"), json!(too_long), json!(7), Value::Null] {
        let r = post(&hub, &bob, "/api/threads", json!({ "with": ann.0, "thread": bad })).await;
        assert_eq!(r.code(), 422, "{bad}: {}", r.text());
        assert!(r.json()["detail"].as_str().unwrap().contains("1 to 64"), "{}", r.text());
    }
    for (bad, what) in [
        (json!({ "thread": "x" }), "no with"),
        (json!({ "with": "Not A Slug", "thread": "x" }), "a malformed with"),
        (json!({ "with": "nobody.thr.000000", "thread": "x" }), "an address nobody holds"),
        (json!({ "with": org.0, "thread": "x", "op": "has space" }), "an op with a space"),
        (json!({ "with": org.0, "thread": "x", "op": "o".repeat(65) }), "an op too long"),
        (json!({ "with": org.0, "thread": "x", "op": 5 }), "an op that is no string"),
    ] {
        let r = post(&hub, &bob, "/api/threads", bad).await;
        assert_eq!(r.code(), 422, "{what}: {}", r.text());
    }
    assert_eq!(Call::new("POST", "/api/threads").json(json!({ "with": org.0, "thread": "x" })).send(&hub).await.code(), 401);
    assert_eq!(Call::new("GET", "/api/threads").send(&hub).await.code(), 401);
    println!("  ok  the name's grammar, and the refusals: with, op, no credentials");

    // list: ordered by the other address, then the name; one address or all; paged
    for name in ["zeta", "alpha", "mid"] {
        created(&hub, &ann, &org.0, name).await;
    }
    let with_org = list(&hub, &ann, &format!("?with={}", org.0)).await;
    assert_eq!(with_org["slug"], json!(ann.0));
    assert_eq!(names(&with_org), vec!["alpha", "mid", "release-notes", "retry-me", "zeta"]);
    assert_eq!(with_org["after"], Value::Null);
    let all = list(&hub, &ann, "").await;
    let pairs: Vec<(String, String)> =
        all["threads"].as_array().unwrap().iter().map(|t| (t["with"].as_str().unwrap().to_string(), t["thread"].as_str().unwrap().to_string())).collect();
    let mut sorted = pairs.clone();
    sorted.sort();
    assert_eq!(pairs, sorted, "by the other address, then the name");
    assert_eq!(pairs.len(), 5 + 1 + 5, "with the org, with itself, and bob's five: {pairs:?}");
    let mut paged = Vec::new();
    let mut after = String::new();
    loop {
        let page = list(&hub, &ann, &format!("?limit=4{after}")).await;
        assert!(page["threads"].as_array().unwrap().len() <= 4);
        paged.extend(page["threads"].as_array().unwrap().iter().map(|t| t["id"].clone()));
        match page["after"].as_str() {
            Some(a) => after = format!("&after={}", percent(a)),
            None => break,
        }
    }
    let whole: Vec<Value> = all["threads"].as_array().unwrap().iter().map(|t| t["id"].clone()).collect();
    assert_eq!(paged, whole, "the pages are the whole list, once each");
    println!("  ok  list: one address or all, ordered, paged with after");

    // search by name, closed ones too
    assert_eq!(set_state(&hub, &org, &ann.0, "zeta", "closed").await.code(), 200);
    assert_eq!(names(&list(&hub, &ann, "?q=ET").await), vec!["retry-me", "zeta"], "any case, closed too");
    assert_eq!(names(&list(&hub, &ann, "?q=e-").await), vec!["release-notes"], "any part of the name");
    assert_eq!(names(&list(&hub, &ann, &format!("?with={}&q=zet", org.0)).await), vec!["zeta"]);
    assert_eq!(names(&list(&hub, &ann, "?q=%25").await), Vec::<String>::new(), "q is matched literally");
    assert_eq!(names(&list(&hub, &ann, &format!("?with={}&state=open", org.0)).await), vec!["alpha", "mid", "release-notes", "retry-me"]);
    assert_eq!(names(&list(&hub, &ann, &format!("?with={}&state=closed", org.0)).await), vec!["zeta"]);
    assert_eq!(names(&list(&hub, &ann, &format!("?with={}&state=all", org.0)).await).len(), 5);
    assert_eq!(get(&hub, &ann, "/api/threads?state=half").await.code(), 422);
    assert_eq!(get(&hub, &ann, "/api/threads?limit=x").await.code(), 422);
    assert_eq!(get(&hub, &ann, "/api/threads?after=nonsense").await.code(), 422);
    println!("  ok  search finds threads by name, closed ones too; state filters");
}

fn percent(s: &str) -> String {
    percent_encoding::utf8_percent_encode(s, percent_encoding::NON_ALPHANUMERIC).to_string()
}

#[tokio::test]
async fn closing_and_reopening_is_shared_by_both_sides() {
    let (_pg, hub, _url) = test_hub("hubthrstate", &[]).await;
    let (ann, org) = control(&hub).await;
    let t = created(&hub, &ann, &org.0, "billing").await;
    assert_eq!(send_in(&hub, &ann, &org.0, "b-1", "billing").await.code(), 200);

    // the other side closes it: one shared state
    let r = set_state(&hub, &org, &ann.0, "billing", "closed").await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let closed = r.json()["thread"].clone();
    assert_eq!((closed["state"].clone(), closed["rev"].clone(), closed["state_by"].clone()), (json!("closed"), json!(2), json!(org.0)));
    assert_eq!(closed["id"], t["id"]);
    assert_eq!(closed["created_by"], json!(ann.0), "the creator stays");
    assert_eq!(thread_of(&hub, &ann, &org.0, "billing").await["state"], json!("closed"), "closed for the creator too");
    println!("  ok  either side closes; rev and state_by move");

    // nothing is deleted or marked read by closing
    let closed_view = thread_of(&hub, &org, &ann.0, "billing").await;
    assert_eq!(closed_view["unread"], json!(1), "{closed_view}");
    assert_eq!(ids(&history(&hub, &org, &format!("?with={}&thread=billing", ann.0)).await), vec!["b-1"]);

    // asking for the state it has changes nothing
    let r = set_state(&hub, &ann, &org.0, "billing", "closed").await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!((r.json()["thread"]["rev"].clone(), r.json()["thread"]["state_by"].clone()), (json!(2), json!(org.0)), "{}", r.text());

    // reopen, any number of times
    let r = set_state(&hub, &ann, &org.0, "billing", "open").await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!((r.json()["thread"]["state"].clone(), r.json()["thread"]["rev"].clone(), r.json()["thread"]["state_by"].clone()), (json!("open"), json!(3), json!(ann.0)));
    println!("  ok  the same state again changes nothing; reopen");

    // a stale request is refused with the thread as it stands
    let stale = post(&hub, &org, "/api/threads/state", json!({ "with": ann.0, "thread": "billing", "state": "closed", "if_rev": 2 })).await;
    assert_eq!(stale.code(), 409, "{}", stale.text());
    assert_eq!((stale.json()["thread"]["state"].clone(), stale.json()["thread"]["rev"].clone()), (json!("open"), json!(3)), "{}", stale.text());
    // the revision it has: applied
    let fresh = post(&hub, &org, "/api/threads/state", json!({ "with": ann.0, "thread": "billing", "state": "closed", "if_rev": 3 })).await;
    assert_eq!(fresh.code(), 200, "{}", fresh.text());
    assert_eq!(fresh.json()["thread"]["rev"], json!(4));
    // an old revision that asks for the state the thread already has is no conflict
    let same = post(&hub, &ann, "/api/threads/state", json!({ "with": org.0, "thread": "billing", "state": "closed", "if_rev": 1 })).await;
    assert_eq!(same.code(), 200, "{}", same.text());
    assert_eq!(same.json()["thread"]["rev"], json!(4));
    println!("  ok  if_rev: stale is a 409 with the current thread; current applies; already there is fine");
    // thread_ref: a decision about another thread of this name (one that was removed and made again) is not
    // applied to this one, whatever revision it names (review 2026-12-04)
    let its_id = same.json()["thread"]["id"].clone();
    let other = post(&hub, &ann, "/api/threads/state", json!({ "with": org.0, "thread": "billing", "state": "open", "if_rev": 4, "thread_ref": "999999" })).await;
    assert_eq!(other.code(), 422, "{}", other.text());
    assert_eq!(other.json()["unknown_thread"], json!("billing"), "{}", other.text());
    assert_eq!(thread_of(&hub, &ann, &org.0, "billing").await["state"], json!("closed"), "nothing changed");
    let r = post(&hub, &ann, "/api/threads/state", json!({ "with": org.0, "thread": "billing", "state": "open", "thread_ref": 7 })).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    let mine = post(&hub, &ann, "/api/threads/state", json!({ "with": org.0, "thread": "billing", "state": "open", "if_rev": 4, "thread_ref": its_id })).await;
    assert_eq!(mine.code(), 200, "POSITIVE CONTROL, the right id: {}", mine.text());
    assert_eq!(mine.json()["thread"]["state"], json!("open"));
    let back = post(&hub, &ann, "/api/threads/state", json!({ "with": org.0, "thread": "billing", "state": "closed" })).await;
    assert_eq!(back.code(), 200, "closed again for what follows: {}", back.text());
    println!("  ok  thread_ref: another thread of the name is not changed");

    for (bad, what) in [
        (json!({ "with": org.0, "thread": "billing", "state": "ajar" }), "a state that is neither"),
        (json!({ "with": org.0, "thread": "billing" }), "no state"),
        (json!({ "with": org.0, "thread": "billing", "state": "open", "if_rev": "3" }), "an if_rev that is no number"),
        (json!({ "with": org.0, "thread": "billing", "state": "open", "if_rev": -1 }), "a negative if_rev"),
        (json!({ "with": org.0, "thread": "Bad Name", "state": "open" }), "a malformed name"),
        (json!({ "thread": "billing", "state": "open" }), "no with"),
    ] {
        let r = post(&hub, &ann, "/api/threads/state", bad).await;
        assert_eq!(r.code(), 422, "{what}: {}", r.text());
    }
    let r = set_state(&hub, &ann, &org.0, "no-such-thread", "closed").await;
    assert_eq!(r.code(), 422, "{}", r.text());
    assert_eq!(r.json()["unknown_thread"], json!("no-such-thread"), "{}", r.text());
    assert_eq!(Call::new("POST", "/api/threads/state").json(json!({ "with": org.0, "thread": "billing", "state": "open" })).send(&hub).await.code(), 401);
    println!("  ok  refusals: state, if_rev, name, an unknown thread (unknown_thread), no credentials");
}

#[tokio::test]
async fn a_message_names_its_thread_and_the_plain_send_stays_in_the_main_conversation() {
    let (_pg, hub, url) = test_hub("hubthrsend", &[]).await;
    let (ann, org) = control(&hub).await;
    created(&hub, &ann, &org.0, "auth-fix").await;

    // the thread route needs a thread that exists
    let r = post(&hub, &ann, "/api/threads/send", json!({ "id": "x-0", "to": org.0, "body": "no thread named" })).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    assert!(r.json()["detail"].as_str().unwrap().contains("thread_id"), "{}", r.text());
    let r = send_in(&hub, &ann, &org.0, "x-1", "auth-fxi").await;
    assert_eq!(r.code(), 422, "a typing mistake never starts a conversation: {}", r.text());
    assert_eq!(r.json()["unknown_thread"], json!("auth-fxi"), "{}", r.text());
    let r = send_in(&hub, &ann, &org.0, "x-2", "Not A Name").await;
    assert_eq!(r.code(), 422, "{}", r.text());
    // a sender may name the thread it wrote for by its id: another thread of that name does not take the message
    let its_id = thread_of(&hub, &ann, &org.0, "auth-fix").await["id"].clone();
    let r = post(&hub, &ann, "/api/threads/send", json!({ "id": "x-3", "to": org.0, "body": "for an earlier thread", "thread_id": "auth-fix", "thread_ref": "999999" })).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    assert_eq!(r.json()["unknown_thread"], json!("auth-fix"), "{}", r.text());
    let r = post(&hub, &ann, "/api/threads/send", json!({ "id": "x-4", "to": org.0, "body": "x", "thread_id": "auth-fix", "thread_ref": 7 })).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    let c = sql_client(&url).await;
    let kept: i64 = c.query_one("SELECT count(*) FROM messages WHERE id IN ('x-0', 'x-1', 'x-2', 'x-3', 'x-4')", &[]).await.unwrap().get(0);
    assert_eq!(kept, 0, "a refused message is not stored");
    assert_eq!(Call::new("POST", "/api/threads/send").json(json!({ "to": org.0, "body": "x", "thread_id": "auth-fix" })).send(&hub).await.code(), 401);
    println!("  ok  the thread route: thread_id required; an unknown thread is refused and nothing is stored");

    // a message in the thread, one in the main conversation, and a plain
    // send whose thread_id only looks like the thread's name
    // (with the id the thread has, POSITIVE CONTROL of the refused `thread_ref` above)
    let r = post(&hub, &ann, "/api/threads/send", json!({ "id": "t-1", "to": org.0, "body": "hello t-1", "thread_id": "auth-fix", "thread_ref": its_id })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["duplicate"], json!(false));
    assert_eq!(send_plain(&hub, &ann, &org.0, "m-1", None).await.code(), 200);
    assert_eq!(send_plain(&hub, &ann, &org.0, "m-2", Some("auth-fix")).await.code(), 200, "the plain send takes any thread_id, as 2.6 did");
    assert_eq!(send_plain(&hub, &ann, &org.0, "m-3", Some("Whatever Text!")).await.code(), 200);
    assert_eq!(send_in(&hub, &org, &ann.0, "t-2", "auth-fix").await.code(), 200, "the other side answers in the thread");

    let thread = history(&hub, &org, &format!("?with={}&thread=auth-fix", ann.0)).await;
    assert_eq!(ids(&thread), vec!["t-2", "t-1"], "newest first: {thread}");
    assert!(thread["messages"].as_array().unwrap().iter().all(|m| m["thread"] == json!("auth-fix") && m["thread_id"] == json!("auth-fix")), "{thread}");
    let main = history(&hub, &org, &format!("?with={}&main=1", ann.0)).await;
    let main_ids = ids(&main);
    assert!(main_ids.contains(&"m-1".to_string()) && main_ids.contains(&"m-2".to_string()) && main_ids.contains(&"m-3".to_string()), "{main_ids:?}");
    assert!(!main_ids.iter().any(|i| i.starts_with("t-")), "no thread mail in the main conversation: {main_ids:?}");
    let m2 = main["messages"].as_array().unwrap().iter().find(|m| m["id"] == json!("m-2")).unwrap().clone();
    assert_eq!(m2["thread_id"], json!("auth-fix"), "kept as the sender wrote it");
    assert_eq!(m2.get("thread"), None, "but it is not in the thread: {m2}");
    println!("  ok  a filed message carries `thread`; a plain send with the same text in thread_id is main-conversation mail");

    // the whole pair, as an older app asks: everything, and exactly 2.6's keys
    let whole = history(&hub, &org, &format!("?with={}", ann.0)).await;
    assert_eq!(ids(&whole).len(), 6, "the control's mail, three plain and two in the thread: {whole}");
    let old_keys = keys(whole["messages"].as_array().unwrap().iter().find(|m| m["id"] == json!("m-1")).unwrap());
    for m in whole["messages"].as_array().unwrap() {
        assert_eq!(keys(m), old_keys, "an app that does not ask gets 2.6's envelope: {m}");
    }
    // the same pair with threads=1: `thread` on the filed ones only
    let marked = history(&hub, &org, &format!("?with={}&threads=1", ann.0)).await;
    for m in marked["messages"].as_array().unwrap() {
        let filed = m["id"].as_str().unwrap().starts_with("t-");
        assert_eq!(m.get("thread").is_some(), filed, "{m}");
    }
    assert_eq!(get(&hub, &org, &format!("/api/history?with={}&thread=auth-fix&main=1", ann.0)).await.code(), 422, "one filter at a time");
    let r = get(&hub, &org, &format!("/api/history?with={}&thread=nope", ann.0)).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    assert_eq!(r.json()["unknown_thread"], json!("nope"));
    println!("  ok  history: one thread, the main conversation, or the whole pair with 2.6's envelopes");

    // a message id is one message in one place
    let r = send_in(&hub, &ann, &org.0, "t-1", "auth-fix").await;
    assert_eq!((r.code(), r.json()["duplicate"].clone()), (200, json!(true)), "a repeat in the same thread: {}", r.text());
    let r = send_plain(&hub, &ann, &org.0, "t-1", None).await;
    assert_eq!(r.code(), 409, "a repeat that names another conversation: {}", r.text());
    let r = send_in(&hub, &ann, &org.0, "m-1", "auth-fix").await;
    assert_eq!(r.code(), 409, "{}", r.text());
    created(&hub, &ann, &org.0, "other").await;
    let r = send_in(&hub, &ann, &org.0, "t-1", "other").await;
    assert_eq!(r.code(), 409, "{}", r.text());
    assert_eq!(ids(&history(&hub, &org, &format!("?with={}&thread=other", ann.0)).await), Vec::<String>::new());
    println!("  ok  a repeat must name the same conversation, or it is a 409");

    // the hub never places a message by what it quotes
    let r = post(&hub, &org, "/api/send", json!({ "id": "q-1", "to": ann.0, "body": "quoting", "reply_to": "t-1" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert!(ids(&history(&hub, &ann, &format!("?with={}&main=1", org.0)).await).contains(&"q-1".to_string()), "a plain reply to thread mail is main-conversation mail");
    println!("  ok  reply_to never places a message");

    // a new message reopens a closed thread; a repeat of an accepted one does not
    assert_eq!(set_state(&hub, &org, &ann.0, "auth-fix", "closed").await.code(), 200);
    let before = thread_of(&hub, &ann, &org.0, "auth-fix").await;
    assert_eq!(before["state"], json!("closed"));
    let r = send_in(&hub, &ann, &org.0, "t-1", "auth-fix").await;
    assert_eq!((r.code(), r.json()["duplicate"].clone()), (200, json!(true)));
    assert_eq!(thread_of(&hub, &ann, &org.0, "auth-fix").await["state"], json!("closed"), "a repeat reopens nothing");
    let r = send_in(&hub, &ann, &org.0, "t-3", "auth-fix").await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let after = thread_of(&hub, &org, &ann.0, "auth-fix").await;
    assert_eq!(after["state"], json!("open"), "{after}");
    assert_eq!(after["rev"].as_i64().unwrap(), before["rev"].as_i64().unwrap() + 1);
    assert_eq!(after["state_by"], json!(ann.0), "reopened by its sender");
    println!("  ok  a new message reopens a closed thread; a repeat does not");

    // the operator's page shows the thread
    let ui = Call::new("GET", "/ui/messages?limit=50").send(&hub).await.json();
    let t3 = ui["messages"].as_array().unwrap().iter().find(|m| m["id"] == json!("t-3")).unwrap().clone();
    assert_eq!(t3["thread"], json!("auth-fix"), "{t3}");
    let m2 = ui["messages"].as_array().unwrap().iter().find(|m| m["id"] == json!("m-2")).unwrap().clone();
    assert_eq!(m2.get("thread"), None, "{m2}");
}

#[tokio::test]
async fn unread_last_conversations_and_delete_are_per_conversation() {
    let (_pg, hub, _url) = test_hub("hubthrcount", &[]).await;
    let (ann, org) = control(&hub).await;
    created(&hub, &ann, &org.0, "one").await;
    created(&hub, &ann, &org.0, "two").await;
    for (id, thread) in [("a-1", Some("one")), ("a-2", Some("one")), ("b-1", Some("two")), ("m-1", None), ("m-2", None)] {
        let r = match thread {
            Some(t) => send_in(&hub, &ann, &org.0, id, t).await,
            None => send_plain(&hub, &ann, &org.0, id, None).await,
        };
        assert_eq!(r.code(), 200, "{id}: {}", r.text());
    }

    // each thread counts itself
    let one = thread_of(&hub, &org, &ann.0, "one").await;
    assert_eq!(one["unread"], json!(2), "{one}");
    assert_eq!(one["last"]["id"], json!("a-2"));
    assert_eq!(one["last"]["thread"], json!("one"), "last is a message as history shows it: {one}");
    assert!(one["last"].get("read_at").is_some(), "with its receipt ladder: {one}");
    let two = thread_of(&hub, &org, &ann.0, "two").await;
    assert_eq!((two["unread"].clone(), two["last"]["id"].clone()), (json!(1), json!("b-1")));
    // the sender has nothing unread; its last is the same message
    let mine = thread_of(&hub, &ann, &org.0, "one").await;
    assert_eq!((mine["unread"].clone(), mine["last"]["id"].clone()), (json!(0), json!("a-2")));
    println!("  ok  GET /api/threads: unread and last per thread");

    // the conversation list: the whole pair by default, the main conversation with main=1
    let row = |v: &Value| v["conversations"].as_array().unwrap().iter().find(|c| c["with"] == json!(ann.0)).cloned().unwrap();
    let whole = row(&get(&hub, &org, "/api/conversations").await.json());
    assert_eq!(whole["unread"], json!(6), "the whole pair, as before (the control's mail too): {whole}");
    assert_eq!(whole["last"].get("thread"), None, "{whole}");
    let main = row(&get(&hub, &org, "/api/conversations?main=1").await.json());
    assert_eq!(main["unread"], json!(3), "the control's mail and two plain: {main}");
    assert_eq!(main["last"]["id"], json!("m-2"));
    // one thread by name: only the addresses the caller has that thread with, counted and shown by itself
    let named = get(&hub, &org, "/api/conversations?thread=one").await.json();
    assert_eq!(named["conversations"].as_array().unwrap().len(), 1, "{named}");
    let one_row = row(&named);
    assert_eq!((one_row["unread"].clone(), one_row["last"]["id"].clone(), one_row["last"]["thread"].clone()), (one["unread"].clone(), json!("a-2"), json!("one")), "as GET /api/threads counts it: {one_row}");
    // a thread nothing was written in yet is a row too, with no last message (review 2026-12-04, MH-4b)
    created(&hub, &ann, &org.0, "empty").await;
    let empty = get(&hub, &org, "/api/conversations?thread=empty").await.json();
    assert_eq!(empty["conversations"].as_array().unwrap().len(), 1, "{empty}");
    assert_eq!((row(&empty)["unread"].clone(), row(&empty)["last"].clone()), (json!(0), Value::Null), "{empty}");
    let none = get(&hub, &org, "/api/conversations?thread=no-such-thread").await.json();
    assert_eq!(none["conversations"], json!([]), "a name the caller has with nobody: {none}");
    assert_eq!(get(&hub, &org, "/api/conversations?thread=one&main=1").await.code(), 422);
    assert_eq!(get(&hub, &org, "/api/conversations?thread=Not%20A%20Name").await.code(), 422);
    println!("  ok  conversations: the pair as before; main=1 counts the main conversation alone; thread=<name> one thread");

    // reading is per message
    let r = post(&hub, &org, "/api/receipts", json!({ "receipts": [{ "id": "a-1", "state": "read" }] })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(thread_of(&hub, &org, &ann.0, "one").await["unread"], json!(1));
    assert_eq!(thread_of(&hub, &org, &ann.0, "two").await["unread"], json!(1), "another thread is untouched");

    // delete narrows the same way, and is still per side
    let r = Call::new("DELETE", &format!("/api/conversations/{}?thread=one", ann.0)).auth(pair(&org.0, &org.1)).send(&hub).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["deleted"], json!(2));
    assert_eq!(ids(&history(&hub, &org, &format!("?with={}&thread=one", ann.0)).await), Vec::<String>::new());
    assert_eq!(ids(&history(&hub, &ann, &format!("?with={}&thread=one", org.0)).await), vec!["a-2", "a-1"], "the other side keeps its copies");
    assert_eq!(thread_of(&hub, &org, &ann.0, "one").await["state"], json!("open"), "deleting never changes the thread's record");
    assert_eq!(thread_of(&hub, &org, &ann.0, "one").await["last"], Value::Null);
    let r = Call::new("DELETE", &format!("/api/conversations/{}?main=1", ann.0)).auth(pair(&org.0, &org.1)).send(&hub).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["deleted"], json!(3));
    assert_eq!(ids(&history(&hub, &org, &format!("?with={}", ann.0)).await), vec!["b-1"], "only the other thread's mail is left");
    let r = Call::new("DELETE", &format!("/api/conversations/{}?thread=one&main=1", ann.0)).auth(pair(&org.0, &org.1)).send(&hub).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    let r = Call::new("DELETE", &format!("/api/conversations/{}?thread=nope", ann.0)).auth(pair(&org.0, &org.1)).send(&hub).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    // without a filter: every copy the caller has with that address
    let r = Call::new("DELETE", &format!("/api/conversations/{}", ann.0)).auth(pair(&org.0, &org.1)).send(&hub).await;
    assert_eq!(r.json()["deleted"], json!(1));
    println!("  ok  delete: one thread, the main conversation, or the pair; per side");
}

#[tokio::test]
async fn thread_news_reaches_the_callers_that_ask_and_only_them() {
    let (_pg, hub, _url) = test_hub("hubthrnews", &[]).await;
    let (ann, org) = control(&hub).await;

    // an app that does not ask: 2.6's answer, whatever happens to threads
    let old = sync_now(&hub, &org, "old-app", None, None).await;
    let old_keys = keys(&old);
    assert!(!old_keys.contains(&"threads".to_string()) && !old_keys.contains(&"thread_status".to_string()), "{old_keys:?}");
    let old_message_keys = keys(&changed_messages(&old)[0]);

    // one that asks: an empty catalog at first
    let new = sync_now(&hub, &org, "new-app", None, Some("")).await;
    assert_eq!(news(&new), Vec::<Value>::new(), "{new}");
    assert_eq!(new["threads"]["more"], json!(false));
    let cursor = new["threads"]["cursor"].as_str().unwrap().to_string();

    // a parked sync that asked answers when the other side creates a thread
    let (h, o, mail, thr) = (hub.clone(), org.clone(), new["cursor"].clone(), cursor.clone());
    let parked = tokio::spawn(async move {
        let r = Call::new("POST", "/api/sync").auth(pair(&o.0, &o.1)).json(json!({ "device_id": "new-app", "wait": 20, "cursor": mail, "threads": thr })).send(&h).await;
        (r.json(), Instant::now())
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let t0 = Instant::now();
    let t = created(&hub, &ann, &org.0, "plans").await;
    let (a, at) = tokio::time::timeout(Duration::from_secs(5), parked).await.expect("the parked sync never answered").unwrap();
    assert!(at.duration_since(t0) < Duration::from_secs(3), "answered after {:?}", at.duration_since(t0));
    let n = news(&a);
    assert_eq!(n.len(), 1, "{a}");
    assert_eq!((n[0]["id"].clone(), n[0]["with"].clone(), n[0]["thread"].clone(), n[0]["state"].clone()), (t["id"].clone(), json!(ann.0), json!("plans"), json!("open")));
    assert_eq!(n[0].get("unread"), None, "news is the record, not its counts: {}", n[0]);
    println!("  ok  the other side hears of a new thread at once ({:?})", at.duration_since(t0));

    // a message and a close: the thread comes once, as it is now, with the message
    assert_eq!(send_in(&hub, &ann, &org.0, "p-1", "plans").await.code(), 200);
    assert_eq!(set_state(&hub, &ann, &org.0, "plans", "closed").await.code(), 200);
    let b = sync_now(&hub, &org, "new-app", Some(&a["cursor"]), a["threads"]["cursor"].as_str()).await;
    let n = news(&b);
    assert_eq!(n.len(), 1, "one entry per thread, moved to the end: {b}");
    assert_eq!((n[0]["state"].clone(), n[0]["rev"].clone()), (json!("closed"), json!(2)));
    let m = changed_messages(&b);
    assert_eq!(m.len(), 1);
    assert_eq!((m[0]["id"].clone(), m[0]["thread"].clone(), m[0]["thread_id"].clone()), (json!("p-1"), json!("plans"), json!("plans")));
    // nothing new: no changes, the same cursor
    let c = sync_now(&hub, &org, "new-app", Some(&b["cursor"]), b["threads"]["cursor"].as_str()).await;
    assert_eq!(news(&c), Vec::<Value>::new());
    assert_eq!(c["threads"]["cursor"], b["threads"]["cursor"]);
    println!("  ok  each thread once, as it is now; a filed message carries `thread` for the asker");

    // a new message into the closed thread: the reopening is news to both sides
    assert_eq!(send_in(&hub, &org, &ann.0, "p-2", "plans").await.code(), 200);
    let d = sync_now(&hub, &org, "new-app", Some(&c["cursor"]), c["threads"]["cursor"].as_str()).await;
    assert_eq!((news(&d)[0]["state"].clone(), news(&d)[0]["state_by"].clone()), (json!("open"), json!(org.0)));
    let from_start = sync_now(&hub, &ann, "ann-app", None, Some("")).await;
    assert_eq!(news(&from_start).iter().map(|t| t["thread"].clone()).collect::<Vec<_>>(), vec![json!("plans")], "an empty cursor is the whole catalog");
    assert_eq!(news(&from_start)[0]["with"], json!(org.0));

    // the app that did not ask saw none of it: the same keys as before
    let old2 = sync_now(&hub, &org, "old-app", Some(&old["cursor"]), None).await;
    assert_eq!(keys(&old2).iter().filter(|k| k.starts_with("thread")).count(), 0, "{old2}");
    let got = changed_messages(&old2);
    assert_eq!(got.iter().map(|m| m["id"].clone()).collect::<Vec<_>>(), vec![json!("p-1"), json!("p-2")], "it still gets the mail, in the pair's one conversation");
    for m in &got {
        assert_eq!(keys(m), old_message_keys, "with 2.6's envelope: {m}");
        assert_eq!(m["thread_id"], json!("plans"));
    }
    println!("  ok  an app that does not ask gets thread mail with 2.6's keys and no thread news");

    // a cursor that is not one, or from another history
    let r = post(&hub, &org, "/api/sync", json!({ "device_id": "new-app", "wait": 0, "threads": "nonsense" })).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    let r = post(&hub, &org, "/api/sync", json!({ "device_id": "new-app", "wait": 0, "threads": 5 })).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    let far = sync_now(&hub, &org, "new-app", None, Some("999999")).await;
    assert_eq!(far["threads"]["reset"], json!(true), "{far}");
    assert_eq!(news(&far).len(), 1, "starts over: {far}");

    // polls: a map by address, in a JSON body. A sync marks the mail it
    // carries fetched, so the poll's queue holds what came since: one message
    // in the thread and one in the main conversation
    assert_eq!(send_in(&hub, &ann, &org.0, "p-3", "plans").await.code(), 200);
    assert_eq!(send_plain(&hub, &ann, &org.0, "p-4", None).await.code(), 200);
    let polled = Call::new("POST", "/api/poll?wait=0").auth(pair(&org.0, &org.1)).json(json!({ "threads": { org.0.clone(): "" } })).send(&hub).await;
    assert_eq!(polled.code(), 200, "{}", polled.text());
    let pj = polled.json();
    let mine = &pj["threads"][&org.0];
    assert_eq!(mine["changes"].as_array().unwrap().len(), 1, "{pj}");
    assert_eq!(mine["changes"][0]["thread"], json!("plans"));
    let queued = pj["messages"].as_array().unwrap();
    assert_eq!(queued.iter().map(|m| m["id"].clone()).collect::<Vec<_>>(), vec![json!("p-3"), json!("p-4")], "POSITIVE CONTROL: both are queued: {pj}");
    assert_eq!((queued[0].get("thread"), queued[1].get("thread")), (Some(&json!("plans")), None), "queued thread mail carries `thread` for a poll that asked, main mail has none: {pj}");
    // a poll without a body is today's poll: the same queue, no thread news, no `thread`
    let plain = Call::new("POST", "/api/poll?wait=0").auth(pair(&org.0, &org.1)).send(&hub).await.json();
    assert_eq!(plain.get("threads"), None, "{plain}");
    assert_eq!(plain["messages"].as_array().unwrap().len(), 2, "POSITIVE CONTROL: unacked mail comes again: {plain}");
    assert!(plain["messages"].as_array().unwrap().iter().all(|m| m.get("thread").is_none()), "{plain}");
    // a parked poll that asked answers for a thread change alone
    let (h, o, cur) = (hub.clone(), org.clone(), mine["cursor"].clone());
    let ack: Vec<Value> = pj["messages"].as_array().unwrap().iter().map(|m| m["id"].clone()).collect();
    assert_eq!(post(&hub, &org, "/api/ack", json!({ "ids": ack })).await.code(), 200);
    let parked = tokio::spawn(async move {
        let r = Call::new("POST", "/api/poll?wait=20").auth(pair(&o.0, &o.1)).json(json!({ "threads": { o.0.clone(): cur } })).send(&h).await;
        (r.json(), Instant::now())
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let t0 = Instant::now();
    created(&hub, &ann, &org.0, "second").await;
    let (p, at) = tokio::time::timeout(Duration::from_secs(5), parked).await.expect("the parked poll never answered").unwrap();
    assert!(at.duration_since(t0) < Duration::from_secs(3));
    assert_eq!(p["threads"][&org.0]["changes"][0]["thread"], json!("second"), "{p}");
    assert_eq!(p["messages"], json!([]));
    println!("  ok  polls ask with a map by address and are woken by a thread change");

    for bad in [json!({ "threads": "x" }), json!({ "threads": { org.0.clone(): 5 } }), json!({ "threads": { "someone.else": "" } })] {
        let r = Call::new("POST", "/api/poll?wait=0").auth(pair(&org.0, &org.1)).json(bad.clone()).send(&hub).await;
        assert_eq!(r.code(), 422, "{bad}: {}", r.text());
    }
    // an address this poll did not prove beside one it did (one stale credential of several orgs): left out of
    // the answer, and the proven one is answered (review 2026-12-04, MH-3)
    let r = Call::new("POST", "/api/poll?wait=0").auth(pair(&org.0, &org.1)).json(json!({ "threads": { org.0.clone(): "", "someone.else": "" } })).send(&hub).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let news = r.json()["threads"].clone();
    assert_eq!(news.as_object().unwrap().keys().collect::<Vec<_>>(), vec![&org.0], "{news}");
    assert!(!news[&org.0]["changes"].as_array().unwrap().is_empty(), "{news}");
}

#[tokio::test]
async fn blocks_and_lockdown_refuse_what_a_send_would_be_refused() {
    let (_pg, hub, _url) = test_hub("hubthrrefuse", &[]).await;
    let (ann, org) = control(&hub).await;
    let bob = register(&hub, "bob", "person").await;
    created(&hub, &bob, &org.0, "before").await;

    // the org blocks bob: bob can neither create, close, reopen nor send
    assert_eq!(post(&hub, &org, "/api/blocks", json!({ "address": bob.0, "blocked": true })).await.code(), 200);
    let r = create(&hub, &bob, &org.0, "new-one").await;
    assert_eq!(r.code(), 403, "{}", r.text());
    assert_eq!(r.json()["blocked_by"], json!(org.0), "the block's own body: {}", r.text());
    let r = set_state(&hub, &bob, &org.0, "before", "closed").await;
    assert_eq!(r.code(), 403, "{}", r.text());
    let r = send_in(&hub, &bob, &org.0, "blocked-1", "before").await;
    assert_eq!(r.code(), 403, "{}", r.text());
    assert_eq!(r.json()["blocked_by"], json!(org.0));
    if mailhub::blocks::TWO_WAY {
        let r = create(&hub, &org, &bob.0, "from-the-blocker").await;
        assert_eq!(r.code(), 403, "{}", r.text());
        assert_eq!(r.json()["blocking"], json!(bob.0));
    }
    assert_eq!(names(&list(&hub, &bob, &format!("?with={}", org.0)).await), vec!["before"], "nothing was made; the thread stays listed");
    assert_eq!(thread_of(&hub, &bob, &org.0, "before").await["state"], json!("open"));
    assert_eq!(post(&hub, &org, "/api/blocks", json!({ "address": bob.0, "blocked": false })).await.code(), 200);
    assert_eq!(create(&hub, &bob, &org.0, "new-one").await.code(), 200, "unblocked");
    println!("  ok  a blocked address cannot create, close, reopen or send; unblocked, it can");

    // lockdown: an address not on the list is refused; the address itself may still act
    assert_eq!(post(&hub, &org, "/api/lockdown", json!({ "on": true, "allow": [ann.0] })).await.code(), 200);
    let r = create(&hub, &bob, &org.0, "locked-out").await;
    assert_eq!(r.code(), 403, "{}", r.text());
    assert_eq!(r.json()["locked"], json!(org.0), "the lockdown's own body: {}", r.text());
    assert_eq!(set_state(&hub, &bob, &org.0, "before", "closed").await.code(), 403);
    assert_eq!(send_in(&hub, &bob, &org.0, "locked-1", "before").await.code(), 403);
    assert_eq!(create(&hub, &ann, &org.0, "listed").await.code(), 200, "a listed address");
    assert_eq!(create(&hub, &org, &bob.0, "from-inside").await.code(), 200, "the address in lockdown may still write to anyone");
    assert_eq!(set_state(&hub, &org, &bob.0, "before", "closed").await.code(), 200);
    println!("  ok  lockdown: refused for an address not on the list, as a send is");
}

#[tokio::test]
async fn the_limits_hold_and_reopening_never_counts() {
    let (_pg, hub, url) = test_hub("hubthrlimits", &[]).await;
    let (ann, org) = control(&hub).await;
    let c = sql_client(&url).await;

    // 30 new threads per address per minute
    for i in 0..30 {
        let r = create(&hub, &ann, &org.0, &format!("t-{i}")).await;
        assert_eq!(r.code(), 200, "thread {i}: {}", r.text());
    }
    let r = create(&hub, &ann, &org.0, "t-30").await;
    assert_eq!(r.code(), 429, "{}", r.text());
    let wait = r.json()["retry_after"].as_i64().unwrap_or(0);
    assert!((1..=60).contains(&wait), "retry_after in seconds: {}", r.text());
    assert_eq!(r.headers.get("retry-after").and_then(|v| v.to_str().ok()), Some(wait.to_string().as_str()));
    // a conflict, a repeat of an op and a reopening are no new thread
    assert_eq!(create(&hub, &ann, &org.0, "t-0").await.code(), 409, "a name that exists is told so, not rate limited");
    assert_eq!(set_state(&hub, &ann, &org.0, "t-0", "closed").await.code(), 200);
    assert_eq!(set_state(&hub, &ann, &org.0, "t-0", "open").await.code(), 200, "reopening never counts");
    // the other address has its own minute
    assert_eq!(create(&hub, &org, &ann.0, "from-org").await.code(), 200);
    // a minute later it may again
    c.execute("UPDATE threads SET created_at = created_at - interval '61 seconds' WHERE created_by = $1", &[&ann.0]).await.unwrap();
    assert_eq!(create(&hub, &ann, &org.0, "t-30").await.code(), 200);
    println!("  ok  30 new threads a minute per address: 429 with retry_after; conflicts and reopening do not count");

    // 500 kept per pair, open and closed together
    let have: i64 = c.query_one("SELECT count(*) FROM threads", &[]).await.unwrap().get(0);
    assert_eq!(have, 32);
    c.execute(
        "INSERT INTO threads (lo, hi, lo_fp, hi_fp, thread, state, rev, created_by, created_at, state_by, state_at)
         SELECT t.lo, t.hi, t.lo_fp, t.hi_fp, 'bulk-' || g, 'closed', 2, t.created_by, now() - interval '1 hour', t.created_by, now() - interval '1 hour'
           FROM (SELECT * FROM threads LIMIT 1) t, generate_series(1, 467) g",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(create(&hub, &org, &ann.0, "the-500th").await.code(), 200);
    let r = create(&hub, &org, &ann.0, "one-too-many").await;
    assert_eq!(r.code(), 422, "{}", r.text());
    assert_eq!(r.json()["max_threads_per_pair"], json!(500), "{}", r.text());
    // at the limit the threads that exist still send and reopen
    assert_eq!(send_in(&hub, &ann, &org.0, "into-closed", "bulk-1").await.code(), 200, "a send into a closed thread still reopens it");
    assert_eq!(thread_of(&hub, &ann, &org.0, "bulk-1").await["state"], json!("open"));
    // another pair is not affected
    let bob = register(&hub, "bob", "person").await;
    assert_eq!(create(&hub, &org, &bob.0, "another-pair").await.code(), 200);
    println!("  ok  500 kept per pair; at the limit, existing threads still send and reopen");
}

#[tokio::test]
async fn the_operator_can_raise_the_pair_limit() {
    let (_pg, hub, url) = test_hub("hubthrraise", &[("HUB_THREADS_PER_PAIR", "501")]).await;
    let (ann, org) = control(&hub).await;
    assert_eq!(Call::new("GET", "/healthz").send(&hub).await.json()["max_threads_per_pair"], json!(501));
    created(&hub, &ann, &org.0, "seed").await;
    let c = sql_client(&url).await;
    c.execute(
        "INSERT INTO threads (lo, hi, lo_fp, hi_fp, thread, state, rev, created_by, created_at, state_by, state_at)
         SELECT t.lo, t.hi, t.lo_fp, t.hi_fp, 'bulk-' || g, 'open', 1, t.created_by, now() - interval '1 hour', t.created_by, now() - interval '1 hour'
           FROM (SELECT * FROM threads LIMIT 1) t, generate_series(1, 499) g",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(create(&hub, &ann, &org.0, "the-501st").await.code(), 200);
    assert_eq!(create(&hub, &ann, &org.0, "the-502nd").await.code(), 422);
    // lowering it below the approved 500 is refused at start
    let vars: std::collections::HashMap<String, String> =
        [("HUB_DATABASE_URL", "postgres://x@localhost/y"), ("HUB_THREADS_PER_PAIR", "499")].iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
    assert!(mailhub::Config::from_vars(&vars).is_err(), "HUB_THREADS_PER_PAIR below 500");
}

#[tokio::test]
async fn a_new_owner_of_an_address_inherits_no_thread() {
    let (_pg, hub, _url) = test_hub("hubthrowner", &[]).await;
    let (ann, org) = control(&hub).await;
    let t = created(&hub, &ann, &org.0, "old-owner").await;
    assert_eq!(send_in(&hub, &ann, &org.0, "o-1", "old-owner").await.code(), 200);
    assert_eq!(send_in(&hub, &org, &ann.0, "o-2", "old-owner").await.code(), 200);
    let org_sync = sync_now(&hub, &org, "org-app", None, Some("")).await;
    assert_eq!(news(&org_sync).len(), 1);

    // the same owner leaving and coming back keeps its threads
    assert_eq!(post(&hub, &ann, "/api/unregister", json!({})).await.code(), 200);
    assert_eq!(thread_of(&hub, &org, &ann.0, "old-owner").await["id"], t["id"], "the other side keeps the thread while the address is away");
    register_with(&hub, &ann.0, &ann.1, "person").await;
    assert_eq!(thread_of(&hub, &ann, &org.0, "old-owner").await["id"], t["id"], "the same owner is back");
    println!("  ok  the same owner coming back keeps its threads");

    // a different owner takes the address: its threads are removed and the other side is told
    assert_eq!(post(&hub, &ann, "/api/unregister", json!({})).await.code(), 200);
    let thief = register_with(&hub, &ann.0, &token_hex16(), "person").await;
    assert_eq!(names(&list(&hub, &thief, "").await), Vec::<String>::new(), "a new owner sees no thread of the old one");
    assert_eq!(news(&sync_now(&hub, &thief, "thief-app", None, Some("")).await), Vec::<Value>::new(), "nor any news of one");
    assert_eq!(names(&list(&hub, &org, &format!("?with={}", ann.0)).await), Vec::<String>::new(), "removed for the other side too");
    let told = sync_now(&hub, &org, "org-app", Some(&org_sync["cursor"]), org_sync["threads"]["cursor"].as_str()).await;
    let n = news(&told);
    assert_eq!(n.len(), 1, "{told}");
    assert_eq!(n[0], json!({ "id": t["id"], "with": ann.0, "thread": "old-owner", "gone": true }), "the other side is told it is gone");
    // its mail stays, as main-conversation mail
    let main = ids(&history(&hub, &org, &format!("?with={}&main=1", ann.0)).await);
    assert!(main.contains(&"o-1".to_string()) && main.contains(&"o-2".to_string()), "{main:?}");
    let r = send_in(&hub, &org, &ann.0, "o-3", "old-owner").await;
    assert_eq!(r.code(), 422, "the thread no longer exists: {}", r.text());
    // the name is free again and makes a new thread
    let again = created(&hub, &org, &ann.0, "old-owner").await;
    assert_ne!(again["id"], t["id"], "a new thread, not the old one back");
    assert_eq!(ids(&history(&hub, &org, &format!("?with={}&thread=old-owner", ann.0)).await), Vec::<String>::new(), "the old mail is not in the new thread");
    println!("  ok  a new owner inherits nothing: the thread is removed, the other side is told `gone`, the mail stays in the main conversation");
}

#[tokio::test]
async fn a_new_owner_of_an_address_reads_no_removal_record_of_the_old_one() {
    let (_pg, hub, _url) = test_hub("hubthrownerlog", &[]).await;
    let (ann, org) = control(&hub).await;
    let t = created(&hub, &ann, &org.0, "secret-plans").await;
    // the other address goes to a new owner: the thread is removed, and ann's log holds the removal
    assert_eq!(post(&hub, &org, "/api/unregister", json!({})).await.code(), 200);
    register_with(&hub, &org.0, &token_hex16(), "org").await;
    // POSITIVE CONTROL, the continuing owner: ann leaves, comes back, and still hears that it is gone
    assert_eq!(post(&hub, &ann, "/api/unregister", json!({})).await.code(), 200);
    register_with(&hub, &ann.0, &ann.1, "person").await;
    let told = sync_now(&hub, &ann, "ann-app", None, Some("")).await;
    assert_eq!(news(&told), vec![json!({ "id": t["id"], "with": org.0, "thread": "secret-plans", "gone": true })], "POSITIVE CONTROL: {told}");
    // ann's address goes to another owner. No thread row is left to remove, only the removal record, which
    // names a contact and a thread of the previous owner: it is not the new owner's to read
    assert_eq!(post(&hub, &ann, "/api/unregister", json!({})).await.code(), 200);
    let thief = register_with(&hub, &ann.0, &token_hex16(), "person").await;
    let seen = sync_now(&hub, &thief, "thief-app", None, Some("")).await;
    assert_eq!(news(&seen), Vec::<Value>::new(), "{seen}");
    assert!(!seen.to_string().contains("secret-plans"), "{seen}");
    let polled = Call::new("POST", "/api/poll?wait=0").auth(pair(&thief.0, &thief.1)).json(json!({ "threads": { thief.0.clone(): "" } })).send(&hub).await.json();
    assert!(!polled.to_string().contains("secret-plans"), "nor through a poll: {polled}");
    // the new owner's own threads are heard as ever
    let own = created(&hub, &thief, &org.0, "fresh-start").await;
    let later = sync_now(&hub, &thief, "thief-app", Some(&seen["cursor"]), seen["threads"]["cursor"].as_str()).await;
    assert_eq!(news(&later).iter().map(|n| n["id"].clone()).collect::<Vec<_>>(), vec![own["id"].clone()], "{later}");
    println!("  ok  a removal record is its owner's: the continuing owner hears it, a later owner of the address never does");
}

#[tokio::test]
async fn a_closed_empty_thread_is_removed_only_after_it_stayed_closed() {
    // the test hub keeps mail 30 days (HUB_RETENTION_DAYS=30)
    let (_pg, hub, url) = test_hub("hubthrsweep", &[]).await;
    let (ann, org) = control(&hub).await;
    let c = sql_client(&url).await;
    for name in ["open-empty", "closed-young", "closed-with-mail", "closed-old", "reopened"] {
        created(&hub, &ann, &org.0, name).await;
    }
    assert_eq!(send_in(&hub, &ann, &org.0, "kept-1", "closed-with-mail").await.code(), 200);
    for name in ["closed-young", "closed-with-mail", "closed-old", "reopened"] {
        assert_eq!(set_state(&hub, &org, &ann.0, name, "closed").await.code(), 200);
    }
    let old = thread_of(&hub, &ann, &org.0, "closed-old").await;
    // 31 days ago for all but the young one; "reopened" was closed long ago but opened since
    c.execute("UPDATE threads SET state_at = now() - interval '31 days', created_at = now() - interval '40 days' WHERE thread <> 'closed-young'", &[]).await.unwrap();
    assert_eq!(set_state(&hub, &ann, &org.0, "reopened", "open").await.code(), 200);
    assert_eq!(set_state(&hub, &ann, &org.0, "reopened", "closed").await.code(), 200);
    let org_sync = sync_now(&hub, &org, "org-app", None, Some("")).await;

    mailhub::sweep::run_once(&hub).await.expect("the sweep");
    let left = names(&list(&hub, &ann, &format!("?with={}", org.0)).await);
    assert_eq!(left, vec!["closed-with-mail", "closed-young", "open-empty", "reopened"], "only the thread closed, empty and closed for the whole retention is gone");
    let told = sync_now(&hub, &org, "org-app", Some(&org_sync["cursor"]), org_sync["threads"]["cursor"].as_str()).await;
    assert_eq!(news(&told), vec![json!({ "id": old["id"], "with": ann.0, "thread": "closed-old", "gone": true })], "both sides are told");
    let ann_told = sync_now(&hub, &ann, "ann-app", None, Some("")).await;
    assert!(news(&ann_told).contains(&json!({ "id": old["id"], "with": org.0, "thread": "closed-old", "gone": true })), "{ann_told}");
    println!("  ok  removed: closed, empty and closed for the retention period; told to both sides");

    // until then a closed thread is searchable and can be reopened
    assert_eq!(names(&list(&hub, &ann, "?q=young").await), vec!["closed-young"]);
    assert_eq!(set_state(&hub, &ann, &org.0, "closed-young", "open").await.code(), 200);
    // a name used again later is a new thread
    let again = created(&hub, &ann, &org.0, "closed-old").await;
    assert_ne!(again["id"], old["id"]);
    // once both sides deleted its mail, a long-closed thread goes too
    for who in [&ann, &org] {
        let other = if who.0 == ann.0 { &org.0 } else { &ann.0 };
        let r = Call::new("DELETE", &format!("/api/conversations/{other}?thread=closed-with-mail")).auth(pair(&who.0, &who.1)).send(&hub).await;
        assert_eq!(r.code(), 200, "{}", r.text());
    }
    mailhub::sweep::run_once(&hub).await.expect("the sweep");
    assert!(!names(&list(&hub, &ann, &format!("?with={}", org.0)).await).contains(&"closed-with-mail".to_string()));
    println!("  ok  a closed thread stays searchable and reopenable until then; its name is free afterwards");
}

#[tokio::test]
async fn without_a_retention_period_a_closed_empty_thread_goes_after_thirty_days() {
    let (_pg, hub, url) = test_hub("hubthrsweep30", &[("HUB_RETENTION_DAYS", "")]).await;
    let (ann, org) = control(&hub).await;
    let c = sql_client(&url).await;
    for name in ["twenty-nine", "thirty-one"] {
        created(&hub, &ann, &org.0, name).await;
        assert_eq!(set_state(&hub, &ann, &org.0, name, "closed").await.code(), 200);
    }
    c.execute("UPDATE threads SET state_at = now() - interval '29 days' WHERE thread = 'twenty-nine'", &[]).await.unwrap();
    c.execute("UPDATE threads SET state_at = now() - interval '31 days' WHERE thread = 'thirty-one'", &[]).await.unwrap();
    mailhub::sweep::run_once(&hub).await.expect("the sweep");
    assert_eq!(names(&list(&hub, &ann, &format!("?with={}", org.0)).await), vec!["twenty-nine"]);
}

#[tokio::test]
async fn typing_may_name_the_thread() {
    let (_pg, hub, _url) = test_hub("hubthrtyping", &[]).await;
    let (ann, org) = control(&hub).await;
    created(&hub, &ann, &org.0, "draft").await;
    let asked = sync_now(&hub, &ann, "new-app", None, Some("")).await;
    let plain = sync_now(&hub, &ann, "old-app", None, None).await;

    let r = post(&hub, &org, "/api/typing", json!({ "to": [ann.0], "thread": "draft" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["counted"], json!(1));
    let a = post(&hub, &ann, "/api/sync", json!({ "device_id": "new-app", "wait": 0, "cursor": asked["cursor"], "threads": asked["threads"]["cursor"], "typing": true })).await.json();
    assert_eq!(a["typing"], json!([{ "from": org.0, "thread": "draft" }]), "{a}");
    let b = post(&hub, &ann, "/api/sync", json!({ "device_id": "old-app", "wait": 0, "cursor": plain["cursor"], "typing": true })).await.json();
    assert_eq!(b["typing"], json!([{ "from": org.0 }]), "an app that did not ask gets the heartbeat as before: {b}");
    println!("  ok  a heartbeat names its thread for a sync that asked");

    // a heartbeat in the thread and one in the main conversation are two for the asker, one for the rest
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(post(&hub, &org, "/api/typing", json!({ "to": [ann.0], "thread": "draft" })).await.code(), 200);
    assert_eq!(post(&hub, &org, "/api/typing", json!({ "to": [ann.0] })).await.json()["counted"], json!(1), "another conversation is not absorbed");
    let a = post(&hub, &ann, "/api/sync", json!({ "device_id": "new-app", "wait": 0, "cursor": asked["cursor"], "threads": asked["threads"]["cursor"], "typing": true })).await.json();
    assert_eq!(a["typing"], json!([{ "from": org.0 }, { "from": org.0, "thread": "draft" }]), "{a}");
    let b = post(&hub, &ann, "/api/sync", json!({ "device_id": "old-app", "wait": 0, "cursor": plain["cursor"], "typing": true })).await.json();
    assert_eq!(b["typing"], json!([{ "from": org.0 }]), "{b}");

    for bad in [json!("Not A Name"), json!(""), json!(5)] {
        let r = post(&hub, &org, "/api/typing", json!({ "to": [ann.0], "thread": bad })).await;
        assert_eq!(r.code(), 422, "{bad}: {}", r.text());
    }
    let r = post(&hub, &org, "/api/typing", json!({ "to": [ann.0], "body": "text" })).await;
    assert_eq!(r.code(), 422, "still nothing but slug, to and thread: {}", r.text());
}
