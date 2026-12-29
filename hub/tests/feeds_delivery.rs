//! Feeds, part A2 (Mail hub 2.11.0, feature `feeds`): subscriptions and
//! delivery. Black-box requests through the in-process harness, written from
//! the client contract (feeds-client-contract.md, A2-A4 and A6):
//!
//! - subscribe (A4): `read` plus the subscribed flag; defaults unread_only
//!   true and limit 32; no cursor or history argument; limit 0 starts live
//!   delivery with no posts and no marks; never `newer`, `newer_unread` or
//!   `unread_cursor`; again while subscribed reads again without moving the
//!   boundary; a retry replays the original selection.
//! - state (A4): unsubscribe and the list entry, 404/409/422, marks kept, a
//!   later subscription starts a fresh boundary.
//! - subscribers (A3): identities only, inspectors never listed, the
//!   caller's blocks applied before counting and paging, paging, 404/422.
//! - delivery (A4): post, removed, reactions and name changes over the
//!   per-feed change log, from the subscription boundary, never marking.
//! - feed news (A6): opt-in `feeds` cursor on sync and poll, `dirty` for
//!   subscribed accounts only, the private `state` hint, and an omitted
//!   field giving exactly the old answer.
//!
//! Every helper names the feed by `hub_id` + `feed_id`, as A1 requires.

mod support;

use std::sync::Arc;

use mailhub::Hub;
use serde_json::{json, Value};
use support::*;

type Id = (String, String);

async fn fresh_hub(tag: &str, extra: &[(&str, &str)]) -> (TestPg, String, Arc<Hub>, String) {
    let pg = TestPg::start();
    let url = pg.fresh_db(tag).await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-feeds-{tag}-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let h = hub(&url, &data, extra).await;
    let health = Call::new("GET", "/healthz").send(&h).await.json();
    let hub_id = health["hub_id"].as_str().expect("hub_id on /healthz").to_string();
    (pg, url, h, hub_id)
}

async fn register(hub: &Arc<Hub>, name: &str) -> Id {
    let slug = format!("{name}.fd.{}", token_hex3());
    let secret = token_hex16();
    let r = Call::new("POST", "/api/register")
        .auth(pair(&slug, &secret))
        .json(json!({ "slug": slug, "org_name": name, "username": "fd", "kind": "person" }))
        .send(hub)
        .await;
    assert_eq!(r.code(), 200, "register {slug}: {}", r.text());
    (slug, secret)
}

async fn post(hub: &Arc<Hub>, who: &Id, path: &str, body: Value) -> Resp {
    Call::new("POST", path).auth(pair(&who.0, &who.1)).json(body).send(hub).await
}

async fn post_key(hub: &Arc<Hub>, who: &Id, path: &str, key: &str, body: Value) -> Resp {
    Call::new("POST", path).auth(pair(&who.0, &who.1)).header("idempotency-key", key).json(body).send(hub).await
}

async fn get(hub: &Arc<Hub>, who: &Id, path: &str) -> Resp {
    Call::new("GET", path).auth(pair(&who.0, &who.1)).send(hub).await
}

/// One post through A1's send; the first creates the feed. Returns the post id.
async fn feed_post(hub: &Arc<Hub>, hub_id: &str, who: &Id, feed: &str, op: &str, body: &str) -> String {
    let r = post(
        hub,
        who,
        "/api/feeds/send",
        json!({ "hub_id": hub_id, "feed_id": feed, "op": op, "body": body, "create_if_missing": true }),
    )
    .await;
    assert_eq!(r.code(), 200, "send {op}: {}", r.text());
    r.json()["post_id"].as_str().expect("post_id").to_string()
}

async fn subscribe(hub: &Arc<Hub>, hub_id: &str, who: &Id, feed: &str, extra: Value) -> Resp {
    let mut body = json!({ "hub_id": hub_id, "feed_id": feed });
    if let Value::Object(m) = extra {
        for (k, v) in m {
            body[k] = v;
        }
    }
    post_key(hub, who, "/api/feeds/subscribe", &format!("k{}", token_hex16()), body).await
}

async fn resolve(hub: &Arc<Hub>, hub_id: &str, who: &Id, feed: &str) -> Value {
    let r = get(hub, who, &format!("/api/feeds/resolve?hub_id={hub_id}&feed_id={feed}")).await;
    assert_eq!(r.code(), 200, "resolve {feed}: {}", r.text());
    r.json()
}

async fn read(hub: &Arc<Hub>, hub_id: &str, who: &Id, feed: &str, extra: Value) -> Value {
    let mut body = json!({ "hub_id": hub_id, "feed_id": feed });
    if let Value::Object(m) = extra {
        for (k, v) in m {
            body[k] = v;
        }
    }
    let r = post_key(hub, who, "/api/feeds/read", &format!("k{}", token_hex16()), body).await;
    assert_eq!(r.code(), 200, "read {feed}: {}", r.text());
    r.json()
}

async fn state(hub: &Arc<Hub>, hub_id: &str, who: &Id, feed: &str, op: &str, extra: Value) -> Resp {
    let mut body = json!({ "hub_id": hub_id, "feed_id": feed, "op": op });
    if let Value::Object(m) = extra {
        for (k, v) in m {
            body[k] = v;
        }
    }
    post(hub, who, "/api/feeds/state", body).await
}

async fn delivery(hub: &Arc<Hub>, hub_id: &str, who: &Id, feed: &str, rev: &str, cursor: &str, limit: Option<u64>) -> Resp {
    let mut body = json!({ "hub_id": hub_id, "feed_id": feed, "rev": rev, "cursor": cursor });
    if let Some(l) = limit {
        body["limit"] = json!(l);
    }
    post(hub, who, "/api/feeds/delivery", body).await
}

fn ids(page: &Value) -> Vec<String> {
    page["posts"].as_array().expect("posts array").iter().map(|p| p["id"].as_str().unwrap().to_string()).collect()
}

fn s(v: &Value) -> String {
    v.as_str().unwrap_or_else(|| panic!("not a string: {v}")).to_string()
}

/// A feed by `alice` with `n` posts; returns the post ids oldest first.
async fn board(hub: &Arc<Hub>, hub_id: &str, alice: &Id, feed: &str, n: usize) -> Vec<String> {
    let mut out = Vec::new();
    for i in 0..n {
        out.push(feed_post(hub, hub_id, alice, feed, &format!("{feed}-m{i}"), &format!("post {i}")).await);
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscribe_defaults_to_unread_posts_and_keeps_its_boundary() {
    let (_pg, _url, hub, hid) = fresh_hub("fdsub", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let posts = board(&hub, &hid, &alice, "build", 5).await;

    // a plain subscribe: unread_only true, limit 32
    let r = subscribe(&hub, &hid, &bob, "build", json!({})).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let page = r.json();
    assert_eq!(ids(&page), posts, "all five unread posts, oldest first");
    assert!(page["posts"].as_array().unwrap().iter().all(|p| p["read"] == json!(false)), "pre-read flags: {page}");
    assert_eq!(page["more"], json!(0));
    assert_eq!(page["more_unread"], json!(0));
    for absent in ["before_cursor", "newer", "newer_unread", "unread_cursor"] {
        assert!(page.get(absent).is_none(), "subscribe never carries {absent}: {page}");
    }
    let st = resolve(&hub, &hid, &bob, "build").await;
    assert_eq!(st["feed"]["state"]["mode"], json!("subscribe"));
    assert_eq!(st["feed"]["state"]["listed"], json!(true));
    assert_eq!(st["feed"]["state"]["start"], json!("5"), "H is the head at subscribe: {st}");
    // K35: only mark_read with inspected records a visit, never subscribe
    assert_eq!(st["feed"]["state"]["last_inspected_at"], Value::Null, "subscribe records no visit: {st}");
    let rev = s(&st["feed"]["state"]["rev"]);

    // a new post, then subscribe again: reads again (only the new unread
    // post), and the boundary and the live delivery stay where they were
    let p6 = feed_post(&hub, &hid, &alice, "build", "build-m5", "post 5").await;
    let again = subscribe(&hub, &hid, &bob, "build", json!({})).await;
    assert_eq!(again.code(), 200, "{}", again.text());
    assert_eq!(ids(&again.json()), vec![p6.clone()]);
    let st2 = resolve(&hub, &hid, &bob, "build").await;
    assert_eq!(st2["feed"]["state"]["start"], json!("5"), "subscribing again keeps H: {st2}");
    let d = delivery(&hub, &hid, &bob, "build", &s(&st2["feed"]["state"]["rev"]), "", None).await;
    assert_eq!(d.code(), 200, "{}", d.text());
    let kinds: Vec<Value> = d.json()["changes"].as_array().unwrap().iter().map(|c| c["type"].clone()).collect();
    assert_eq!(kinds, vec![json!("post")], "delivery from the saved start still has post 6: {}", d.text());
    let _ = rev;

    // subscribe marks exactly what it returned: nothing is left unread
    let rest = read(&hub, &hid, &bob, "build", json!({ "unread_only": true })).await;
    assert_eq!(rest["posts"], json!([]));
    assert_eq!(rest["more_unread"], json!(0));

    // a subscribe that selects nothing marks nothing: read_rev stays
    let before = resolve(&hub, &hid, &bob, "build").await["feed"]["state"].clone();
    let none = subscribe(&hub, &hid, &bob, "build", json!({})).await;
    assert_eq!(none.code(), 200, "{}", none.text());
    assert_eq!(ids(&none.json()), Vec::<String>::new());
    let after = resolve(&hub, &hid, &bob, "build").await["feed"]["state"].clone();
    assert_eq!(after["read_rev"], before["read_rev"], "nothing selected, nothing marked: {after}");
    assert_eq!(after["last_inspected_at"], Value::Null, "{after}");
}

/// K48: on an account that is already subscribed, `subscribe` with limit 0
/// answers the older edge of the window delivery built: `more`,
/// `more_unread` and `before_cursor` through the original H (not the head),
/// and changes nothing, marks nothing and logs no `state` hint.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscribe_limit_zero_when_subscribed_answers_the_older_edge() {
    let (_pg, url, hub, hid) = fresh_hub("fdedge", &[]).await;
    let sql = sql_client(&url).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let posts = board(&hub, &hid, &alice, "build", 5).await;
    assert_eq!(subscribe(&hub, &hid, &bob, "build", json!({ "limit": 0 })).await.code(), 200);
    let st0 = resolve(&hub, &hid, &bob, "build").await["feed"]["state"].clone();
    assert_eq!(st0["start"], json!("5"), "{st0}");
    let rev = s(&st0["rev"]);

    // two more posts, delivered live
    let p6 = feed_post(&hub, &hid, &alice, "build", "m6", "post 6").await;
    let p7 = feed_post(&hub, &hid, &alice, "build", "m7", "post 7").await;
    for _ in 0..200 {
        let left: i64 = sql.query_one("SELECT count(*) FROM feeds WHERE fanned_through < change_seq", &[]).await.unwrap().get(0);
        if left == 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    let news0 = sync_feeds(&hub, &bob, "desk", "", 0.0).await;
    let ncur = s(&news0["cursor"]);
    let d0 = delivery(&hub, &hid, &bob, "build", &rev, "", None).await.json();

    // the older edge: no posts, counts through the original H only
    let edge = subscribe(&hub, &hid, &bob, "build", json!({ "limit": 0 })).await;
    assert_eq!(edge.code(), 200, "{}", edge.text());
    let edge = edge.json();
    assert_eq!(edge["posts"], json!([]), "{edge}");
    assert_eq!(edge["more"], json!(5), "through the original H, not the head: {edge}");
    assert_eq!(edge["more_unread"], json!(5), "{edge}");
    let before = s(&edge["before_cursor"]);

    // nothing changed: the boundary, the rev, the delivery, the read record
    let st1 = resolve(&hub, &hid, &bob, "build").await["feed"]["state"].clone();
    for k in ["start", "rev", "read_rev", "last_seen_post", "last_inspected_at"] {
        assert_eq!(st1[k], st0[k], "{k} unchanged: {st0} -> {st1}");
    }
    let d1 = delivery(&hub, &hid, &bob, "build", &rev, "", None).await.json();
    assert_eq!(d1["changes"], d0["changes"], "the delivery is unchanged");
    let kinds: Vec<Value> = d1["changes"].as_array().unwrap().iter().map(|c| c["post"]["id"].clone()).collect();
    assert_eq!(kinds, vec![json!(p6), json!(p7)]);
    // and no `state` hint
    let news1 = sync_feeds(&hub, &bob, "desk", &ncur, 0.5).await;
    assert_eq!(news_of(&news1, "build"), Vec::<String>::new(), "no hint: {news1}");

    // the cursor reads from H down (last: a read marks)
    let older = read(&hub, &hid, &bob, "build", json!({ "cursor": before })).await;
    assert_eq!(ids(&older), posts, "{older}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscribe_options_limit_zero_and_refusals() {
    let (_pg, _url, hub, hid) = fresh_hub("fdopts", &[("HUB_MAX_FEED_HISTORY", "4")]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let carol = register(&hub, "carol").await;
    let posts = board(&hub, &hid, &alice, "build", 5).await;

    // refused: a cursor, a history argument, a limit above the hub's cap,
    // malformed types; none of them subscribes
    for bad in [
        json!({ "cursor": "B3" }),
        json!({ "history": 5 }),
        json!({ "limit": 5 }),
        json!({ "limit": -1 }),
        json!({ "limit": "2" }),
        json!({ "unread_only": "yes" }),
    ] {
        let r = subscribe(&hub, &hid, &bob, "build", bad.clone()).await;
        assert_eq!(r.code(), 422, "{bad}: {}", r.text());
        assert_eq!(r.json()["code"], json!("feed_invalid"), "{bad}: {}", r.text());
    }
    // K16: the Idempotency-Key is required
    let r = post(&hub, &bob, "/api/feeds/subscribe", json!({ "hub_id": hid, "feed_id": "build" })).await;
    assert_eq!(r.code(), 422, "no Idempotency-Key: {}", r.text());
    assert_eq!(resolve(&hub, &hid, &bob, "build").await["feed"]["state"]["mode"], json!("off"));
    let missing = subscribe(&hub, &hid, &bob, "nope", json!({})).await;
    assert_eq!(missing.code(), 404, "{}", missing.text());

    // the default limit is the cap when the cap is lower than 32
    let r = subscribe(&hub, &hid, &carol, "build", json!({ "unread_only": false })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let page = r.json();
    assert_eq!(ids(&page), posts[1..].to_vec(), "newest four, oldest first");
    assert_eq!(page["more"], json!(1));
    assert_eq!(page["more_unread"], json!(1));
    assert!(page.get("before_cursor").is_some(), "more > 0 gives before_cursor: {page}");

    // limit 0: live delivery with no history and no marks; everything
    // through H counts as older
    let r = subscribe(&hub, &hid, &bob, "build", json!({ "limit": 0 })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let page = r.json();
    assert_eq!(page["posts"], json!([]));
    assert_eq!(page["more"], json!(5));
    assert_eq!(page["more_unread"], json!(5));
    assert!(page.get("before_cursor").is_some(), "{page}");
    let still = read(&hub, &hid, &bob, "build", json!({ "unread_only": true, "limit": 4 })).await;
    assert_eq!(ids(&still), posts[1..].to_vec(), "limit 0 marked nothing");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscribe_retry_replays_the_original_selection() {
    let (_pg, _url, hub, hid) = fresh_hub("fdretry", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let posts = board(&hub, &hid, &alice, "build", 4).await;
    let body = json!({ "hub_id": hid, "feed_id": "build", "limit": 2 });
    let first = post_key(&hub, &bob, "/api/feeds/subscribe", "sub-1", body.clone()).await;
    assert_eq!(first.code(), 200, "{}", first.text());
    assert_eq!(ids(&first.json()), posts[2..].to_vec());
    let late = feed_post(&hub, &hid, &alice, "build", "late", "after the subscription").await;
    // the same key and arguments: the same two posts, not the next unread page,
    // with their original pre-read flags
    let replay = post_key(&hub, &bob, "/api/feeds/subscribe", "sub-1", body.clone()).await;
    assert_eq!(replay.code(), 200, "{}", replay.text());
    assert_eq!(ids(&replay.json()), posts[2..].to_vec());
    assert!(replay.json()["posts"].as_array().unwrap().iter().all(|p| p["read"] == json!(false)));
    // the boundary is the original one, not re-sampled by the replay
    let st = resolve(&hub, &hid, &bob, "build").await;
    assert_eq!(st["feed"]["state"]["start"], json!("4"));
    // the same key with other arguments: 409
    let other = post_key(&hub, &bob, "/api/feeds/subscribe", "sub-1", json!({ "hub_id": hid, "feed_id": "build", "limit": 3 })).await;
    assert_eq!(other.code(), 409, "{}", other.text());
    let unread = read(&hub, &hid, &bob, "build", json!({ "unread_only": true })).await;
    assert_eq!(ids(&unread), vec![posts[0].clone(), posts[1].clone(), late], "the replay marked nothing more");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_unsubscribes_manages_the_list_entry_and_keeps_marks() {
    let (_pg, _url, hub, hid) = fresh_hub("fdstate", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let posts = board(&hub, &hid, &alice, "build", 3).await;

    // listed alone, while only inspecting: the row, no subscription
    let st0 = resolve(&hub, &hid, &bob, "build").await["feed"]["state"].clone();
    assert_eq!(st0["mode"], json!("off"));
    assert_eq!(st0["listed"], json!(false));
    let r = state(&hub, &hid, &bob, "build", "s0", json!({ "if_rev": st0["rev"], "listed": true })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let ans = r.json();
    assert_eq!(ans["mode"], json!("off"));
    assert_eq!(ans["listed"], json!(true));
    assert_eq!(ans["duplicate"], json!(false));
    assert!(resolve(&hub, &hid, &bob, "build").await["feed"]["state"].get("start").is_none());

    let r = subscribe(&hub, &hid, &bob, "build", json!({ "limit": 1 })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let st = resolve(&hub, &hid, &bob, "build").await["feed"]["state"].clone();
    let rev: u64 = s(&st["rev"]).parse().unwrap();

    // refusals: subscribe here, listed false while subscribed, a stale rev,
    // a missing feed
    let r = state(&hub, &hid, &bob, "build", "s1", json!({ "if_rev": st["rev"], "mode": "subscribe" })).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    let r = state(&hub, &hid, &bob, "build", "s2", json!({ "if_rev": st["rev"], "listed": false })).await;
    assert_eq!(r.code(), 422, "only off permits listed false: {}", r.text());
    let r = state(&hub, &hid, &bob, "build", "s3", json!({ "if_rev": (rev - 1).to_string(), "mode": "off" })).await;
    assert_eq!(r.code(), 409, "{}", r.text());
    // K7: the conflict names its reason and the current revision
    assert_eq!(r.json()["code"], json!("feed_conflict"));
    assert_eq!(r.json()["reason"], json!("revision"));
    assert_eq!(r.json()["rev"], json!(rev.to_string()));
    let r = state(&hub, &hid, &bob, "nope", "s4", json!({ "if_rev": "0", "mode": "off" })).await;
    assert_eq!(r.code(), 404, "{}", r.text());

    // unsubscribe; a retry of the same op answers as the first did
    let body = json!({ "if_rev": st["rev"], "mode": "off", "listed": true });
    let r = state(&hub, &hid, &bob, "build", "s5", body.clone()).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["rev"], json!((rev + 1).to_string()));
    let again = state(&hub, &hid, &bob, "build", "s5", body).await;
    assert_eq!(again.code(), 200, "{}", again.text());
    assert_eq!(again.json()["duplicate"], json!(true));
    assert_eq!(again.json()["rev"], json!((rev + 1).to_string()));
    let st = resolve(&hub, &hid, &bob, "build").await["feed"]["state"].clone();
    assert_eq!(st["mode"], json!("off"));
    assert!(st.get("start").is_none(), "start only while subscribed: {st}");

    // the marks stay: the post subscribe returned is still read
    let unread = read(&hub, &hid, &bob, "build", json!({ "unread_only": true })).await;
    assert_eq!(ids(&unread), posts[..2].to_vec());

    // delivery is refused while off (wrong mode)
    let d = delivery(&hub, &hid, &bob, "build", &s(&st["rev"]), "", None).await;
    assert_eq!(d.code(), 409, "{}", d.text());

    // a later subscription starts a fresh boundary
    feed_post(&hub, &hid, &alice, "build", "m-late", "late").await;
    let r = subscribe(&hub, &hid, &bob, "build", json!({ "limit": 0 })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(resolve(&hub, &hid, &bob, "build").await["feed"]["state"]["start"], json!("4"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscribers_lists_identities_only_through_the_callers_view() {
    let (_pg, _url, hub, hid) = fresh_hub("fdsubs", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let carol = register(&hub, "carol").await;
    let dave = register(&hub, "dave").await;
    board(&hub, &hid, &alice, "build", 2).await;
    assert_eq!(subscribe(&hub, &hid, &alice, "build", json!({})).await.code(), 200);
    assert_eq!(subscribe(&hub, &hid, &bob, "build", json!({ "limit": 0 })).await.code(), 200);
    // carol only inspects, and lists the feed: never a subscriber
    read(&hub, &hid, &carol, "build", json!({})).await;
    let st = resolve(&hub, &hid, &carol, "build").await["feed"]["state"].clone();
    assert_eq!(state(&hub, &hid, &carol, "build", "c1", json!({ "if_rev": st["rev"], "listed": true })).await.code(), 200);

    let path = format!("/api/feeds/subscribers?hub_id={hid}&feed_id=build");
    let r = get(&hub, &dave, &path).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let page = r.json();
    let mut want = vec![alice.0.clone(), bob.0.clone()];
    want.sort();
    let from: Vec<String> = page["items"].as_array().unwrap().iter().map(|i| s(&i["from"])).collect();
    assert_eq!(from, want, "ordered by address: {page}");
    assert_eq!(page["count"], json!(2));
    assert!(page["next"].is_null(), "{page}");
    for item in page["items"].as_array().unwrap() {
        // compared sorted: the map keeps the hub's key order
        let mut keys: Vec<&String> = item.as_object().unwrap().keys().collect();
        keys.sort();
        assert_eq!(keys, vec!["author_ref", "from"], "identities only: {item}");
    }

    // paging
    let r = get(&hub, &dave, &format!("{path}&limit=1")).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let p1 = r.json();
    assert_eq!(p1["items"].as_array().unwrap().len(), 1);
    assert_eq!(p1["count"], json!(2));
    let next = s(&p1["next"]);
    let p2 = get(&hub, &dave, &format!("{path}&limit=1&cursor={next}")).await.json();
    assert_eq!(s(&p2["items"][0]["from"]), want[1]);
    assert!(p2["next"].is_null(), "{p2}");

    // the caller's blocks apply before counting
    let r = post(&hub, &dave, "/api/blocks", json!({ "address": alice.0, "blocked": true })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let page = get(&hub, &dave, &path).await.json();
    let from: Vec<String> = page["items"].as_array().unwrap().iter().map(|i| s(&i["from"])).collect();
    assert_eq!(from, vec![bob.0.clone()]);
    assert_eq!(page["count"], json!(1));

    // refusals
    for bad in ["&limit=0", "&limit=101", "&limit=x", "&cursor=%21%21"] {
        let r = get(&hub, &dave, &format!("{path}{bad}")).await;
        assert_eq!(r.code(), 422, "{bad}: {}", r.text());
    }
    let r = get(&hub, &dave, &format!("/api/feeds/subscribers?hub_id={hid}&feed_id=nope")).await;
    assert_eq!(r.code(), 404, "{}", r.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivery_carries_changes_from_the_boundary_and_marks_nothing() {
    let (_pg, _url, hub, hid) = fresh_hub("fddeliv", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let carol = register(&hub, "carol").await;
    let posts = board(&hub, &hid, &alice, "build", 2).await;
    assert_eq!(subscribe(&hub, &hid, &bob, "build", json!({ "limit": 0 })).await.code(), 200);
    let rev = s(&resolve(&hub, &hid, &bob, "build").await["feed"]["state"]["rev"]);

    // nothing yet after the boundary
    let d = delivery(&hub, &hid, &bob, "build", &rev, "", None).await;
    assert_eq!(d.code(), 200, "{}", d.text());
    let page = d.json();
    assert_eq!(page["changes"], json!([]));
    assert_eq!(page["more"], json!(false));
    assert_eq!(page["reset"], json!(false));
    assert_eq!(page["truncated"], json!(false));
    let c0 = s(&page["cursor"]);

    // two posts after the boundary, in the order they were made (reactions,
    // withdrawals and names: `delivery_carries_reactions_withdrawals_and_names`)
    let p3 = feed_post(&hub, &hid, &alice, "build", "m3", "post 3").await;
    let p4 = feed_post(&hub, &hid, &alice, "build", "m4", "post 4").await;

    let d = delivery(&hub, &hid, &bob, "build", &rev, &c0, Some(50)).await;
    assert_eq!(d.code(), 200, "{}", d.text());
    let page = d.json();
    let ch = page["changes"].as_array().unwrap();
    assert_eq!(ch.len(), 2, "{page}");
    assert_eq!(ch[0]["type"], json!("post"));
    assert_eq!(ch[0]["post"]["id"], json!(p3));
    assert_eq!(ch[0]["post"]["seq"], json!("3"));
    // P5: a delivered post carries `read` as it is now
    assert_eq!(ch[0]["post"]["read"], json!(false));
    assert_eq!(ch[1]["type"], json!("post"));
    assert_eq!(ch[1]["post"]["id"], json!(p4));
    assert_eq!(ch[1]["post"]["seq"], json!("4"));
    assert_eq!(page["more"], json!(false));
    let c4 = s(&page["cursor"]);

    // the empty cursor rebuilds from the boundary: the same changes
    let again = delivery(&hub, &hid, &bob, "build", &rev, "", None).await.json();
    assert_eq!(again["changes"], page["changes"]);

    // paging with a limit
    let d1 = delivery(&hub, &hid, &bob, "build", &rev, &c0, Some(1)).await.json();
    assert_eq!(d1["changes"].as_array().unwrap().len(), 1);
    assert_eq!(d1["more"], json!(true));
    let d2 = delivery(&hub, &hid, &bob, "build", &rev, &s(&d1["cursor"]), Some(50)).await.json();
    assert_eq!(d2["changes"].as_array().unwrap().len(), 1);

    // up to date: nothing, the cursor holds
    let tail = delivery(&hub, &hid, &bob, "build", &rev, &c4, None).await.json();
    assert_eq!(tail["changes"], json!([]));
    assert_eq!(tail["cursor"], json!(c4));

    // K4: a `listed` write alone never makes a consumer stale (while
    // subscribed only `listed: true` is allowed; whether or not it moves the
    // rev, the old rev of the same subscription keeps working)
    let st = resolve(&hub, &hid, &bob, "build").await["feed"]["state"].clone();
    assert_eq!(state(&hub, &hid, &bob, "build", "l1", json!({ "if_rev": st["rev"], "listed": true })).await.code(), 200);
    let newer_rev = s(&resolve(&hub, &hid, &bob, "build").await["feed"]["state"]["rev"]);
    assert_eq!(delivery(&hub, &hid, &bob, "build", &rev, &c4, None).await.code(), 200, "an old rev of the same subscription still works");
    assert_eq!(delivery(&hub, &hid, &bob, "build", &newer_rev, &c4, None).await.code(), 200);
    // K5: rev and cursor are required, limit at most 100
    let r = post(&hub, &bob, "/api/feeds/delivery", json!({ "hub_id": hid, "feed_id": "build", "cursor": "" })).await;
    assert_eq!(r.code(), 422, "rev is required: {}", r.text());
    let r = post(&hub, &bob, "/api/feeds/delivery", json!({ "hub_id": hid, "feed_id": "build", "rev": rev })).await;
    assert_eq!(r.code(), 422, "cursor is required: {}", r.text());
    assert_eq!(delivery(&hub, &hid, &bob, "build", &rev, "", Some(101)).await.code(), 422);
    assert_eq!(delivery(&hub, &hid, &bob, "build", &rev, "", Some(100)).await.code(), 200);

    // refusals: an inspector (wrong mode), a stale rev, a malformed cursor,
    // a bad limit, a missing feed
    let crev = s(&resolve(&hub, &hid, &carol, "build").await["feed"]["state"]["rev"]);
    assert_eq!(delivery(&hub, &hid, &carol, "build", &crev, "", None).await.code(), 409);
    let st = resolve(&hub, &hid, &bob, "build").await["feed"]["state"].clone();
    assert_eq!(state(&hub, &hid, &bob, "build", "off1", json!({ "if_rev": st["rev"], "mode": "off" })).await.code(), 200);
    assert_eq!(subscribe(&hub, &hid, &bob, "build", json!({ "limit": 0 })).await.code(), 200);
    assert_eq!(delivery(&hub, &hid, &bob, "build", &rev, &c4, None).await.code(), 409, "a stale subscription");
    let rev2 = s(&resolve(&hub, &hid, &bob, "build").await["feed"]["state"]["rev"]);
    assert_eq!(delivery(&hub, &hid, &bob, "build", &rev2, &c4, None).await.code(), 409, "a cursor of the older subscription, with a current rev");
    assert_eq!(delivery(&hub, &hid, &bob, "build", &rev2, "not-a-cursor", None).await.code(), 422);
    assert_eq!(delivery(&hub, &hid, &bob, "build", &rev2, "", Some(0)).await.code(), 422);
    assert_eq!(delivery(&hub, &hid, &bob, "nope", &rev2, "", None).await.code(), 404);
    // the fresh subscription starts after everything above
    let fresh = delivery(&hub, &hid, &bob, "build", &rev2, "", None).await.json();
    assert_eq!(fresh["changes"], json!([]), "{fresh}");

    // delivery marked nothing read (last: it reads through the read core)
    let unread = read(&hub, &hid, &bob, "build", json!({ "unread_only": true })).await;
    assert_eq!(ids(&unread), vec![posts[0].clone(), posts[1].clone(), p3.clone(), p4.clone()]);
}

/// P4, P5: reactions, withdrawals and names in the delivery log. Needs
/// piece A3's reactions, remove and name routes (and its reactions
/// renderer).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivery_carries_reactions_withdrawals_and_names() {
    let (_pg, _url, hub, hid) = fresh_hub("fdrwn", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let posts = board(&hub, &hid, &alice, "build", 2).await;
    assert_eq!(subscribe(&hub, &hid, &bob, "build", json!({ "limit": 0 })).await.code(), 200);
    let rev = s(&resolve(&hub, &hid, &bob, "build").await["feed"]["state"]["rev"]);

    // nothing yet after the boundary
    let d = delivery(&hub, &hid, &bob, "build", &rev, "", None).await;
    assert_eq!(d.code(), 200, "{}", d.text());
    let page = d.json();
    assert_eq!(page["changes"], json!([]));
    assert_eq!(page["more"], json!(false));
    assert_eq!(page["reset"], json!(false));
    assert_eq!(page["truncated"], json!(false));
    let c0 = s(&page["cursor"]);

    // a post, a reaction on it, the withdrawal of a post from before the
    // boundary and a name change: in the order they happened
    let p3 = feed_post(&hub, &hid, &alice, "build", "m3", "post 3").await;
    let r = post(&hub, &alice, "/api/feeds/reactions", json!({ "hub_id": hid, "feed_id": "build", "post_id": p3, "action": "add", "emoji": "👍", "op": "e1" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let r = post(&hub, &alice, "/api/feeds/remove", json!({ "hub_id": hid, "feed_id": "build", "post_id": posts[0], "op": "d1" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let r = post(&hub, &alice, "/api/feeds/name", json!({ "hub_id": hid, "feed_id": "build", "name": "Build updates", "op": "n1" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());

    let d = delivery(&hub, &hid, &bob, "build", &rev, &c0, Some(50)).await;
    assert_eq!(d.code(), 200, "{}", d.text());
    let page = d.json();
    let ch = page["changes"].as_array().unwrap();
    assert_eq!(ch.len(), 4, "{page}");
    assert_eq!(ch[0]["type"], json!("post"));
    assert_eq!(ch[0]["post"]["id"], json!(p3));
    assert_eq!(ch[0]["post"]["seq"], json!("3"));
    // P4: the post's current reactions as the caller sees them, with actors
    assert_eq!(ch[1], json!({ "type": "reactions", "post_id": p3, "reactions": [{ "emoji": "👍", "count": 1, "actors": [alice.0.clone()] }] }));
    // P5: a delivered post carries `read` as it is now
    assert_eq!(ch[0]["post"]["read"], json!(false));
    // P5: and its reactions as they are now, with all visible actors
    assert_eq!(ch[0]["post"]["reactions"], json!([{ "emoji": "👍", "count": 1, "actors": [alice.0.clone()] }]));
    assert_eq!(ch[2]["type"], json!("removed"));
    assert_eq!(ch[2]["post"], json!({ "id": posts[0], "feed_id": "build", "seq": "1", "removed": true }));
    assert_eq!(ch[3]["type"], json!("name"));
    assert!(ch[3]["at"].is_string(), "{page}");
    assert_eq!(page["more"], json!(false));
}

/// A sync answer's `feeds` object, waiting up to `wait` seconds for news.
async fn sync_feeds(hub: &Arc<Hub>, who: &Id, device: &str, cursor: &str, wait: f64) -> Value {
    let r = post(hub, who, "/api/sync", json!({ "device_id": device, "wait": wait, "feeds": cursor })).await;
    assert_eq!(r.code(), 200, "sync: {}", r.text());
    let out = r.json();
    assert!(out["feeds"].is_object(), "feeds news asked for: {out}");
    out["feeds"].clone()
}

/// Feed news after `cursor`, within `secs`: a parked sync may answer for
/// something else first (a roster change, say) with no feed news, so it
/// syncs again from the cursor it got until news comes or time is up.
async fn sync_news(hub: &Arc<Hub>, who: &Id, device: &str, cursor: &str, secs: f64) -> Value {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs_f64(secs);
    let mut cursor = cursor.to_string();
    loop {
        let left = deadline.saturating_duration_since(std::time::Instant::now()).as_secs_f64();
        let r = sync_feeds(hub, who, device, &cursor, left).await;
        if !r["changes"].as_array().unwrap().is_empty() || left <= 0.0 {
            return r;
        }
        cursor = s(&r["cursor"]);
    }
}

fn news_of(news: &Value, feed: &str) -> Vec<String> {
    news["changes"].as_array().unwrap().iter().filter(|c| c["feed_id"] == json!(feed)).map(|c| s(&c["type"])).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn feed_news_on_sync_reaches_subscribers_only() {
    let (_pg, _url, hub, hid) = fresh_hub("fdnews", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let carol = register(&hub, "carol").await;
    board(&hub, &hid, &alice, "build", 1).await;
    assert_eq!(subscribe(&hub, &hid, &bob, "build", json!({ "limit": 0 })).await.code(), 200);
    read(&hub, &hid, &carol, "build", json!({})).await;
    let st = resolve(&hub, &hid, &carol, "build").await["feed"]["state"].clone();
    assert_eq!(state(&hub, &hid, &carol, "build", "c1", json!({ "if_rev": st["rev"], "listed": true })).await.code(), 200);

    // the empty cursor snapshots personal state: one `state` per own row
    let b0 = sync_feeds(&hub, &bob, "desk", "", 0.0).await;
    assert_eq!(news_of(&b0, "build"), vec!["state"], "{b0}");
    assert_eq!(b0["reset"], json!(false));
    let c0 = sync_feeds(&hub, &carol, "desk", "", 0.0).await;
    assert_eq!(news_of(&c0, "build"), vec!["state"], "the listed row of an inspector: {c0}");

    // a new post: `dirty` for the subscriber (a parked sync answers), and no
    // content hint for the inspector even though the row is listed
    let bcur = s(&b0["cursor"]);
    let ccur = s(&c0["cursor"]);
    let waiter = {
        let hub = hub.clone();
        let bob = bob.clone();
        tokio::spawn(async move { sync_news(&hub, &bob, "desk", &bcur, 10.0).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    feed_post(&hub, &hid, &alice, "build", "m1", "news").await;
    let b1 = tokio::time::timeout(std::time::Duration::from_secs(8), waiter).await.expect("the parked sync answers").unwrap();
    assert_eq!(news_of(&b1, "build"), vec!["dirty"], "{b1}");
    let c1 = sync_feeds(&hub, &carol, "desk", &ccur, 0.5).await;
    assert_eq!(news_of(&c1, "build"), Vec::<String>::new(), "an inspector gets no content hints: {c1}");

    // K6: an own post gives the author's own subscribed account `dirty`
    let b1c = s(&b1["cursor"]);
    feed_post(&hub, &hid, &bob, "build", "b-own", "mine").await;
    let own = sync_news(&hub, &bob, "phone", &b1c, 5.0).await;
    assert_eq!(news_of(&own, "build"), vec!["dirty"], "{own}");
    let b1 = own;

    // carol's own read is personal state: `state`, never `dirty`
    read(&hub, &hid, &carol, "build", json!({})).await;
    let c2 = sync_news(&hub, &carol, "phone", &s(&c1["cursor"]), 2.0).await;
    assert_eq!(news_of(&c2, "build"), vec!["state"], "{c2}");

    // unsubscribe drops queued content hints of the old subscription; the
    // device learns of the state change
    let b1cur = s(&b1["cursor"]);
    feed_post(&hub, &hid, &alice, "build", "m2", "queued").await;
    let st = resolve(&hub, &hid, &bob, "build").await["feed"]["state"].clone();
    assert_eq!(state(&hub, &hid, &bob, "build", "b-off", json!({ "if_rev": st["rev"], "mode": "off" })).await.code(), 200);
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let b2 = sync_feeds(&hub, &bob, "desk", &b1cur, 0.0).await;
    assert_eq!(news_of(&b2, "build"), vec!["state"], "no dirty from the old subscription: {b2}");

    // a cursor this hub never wrote: reset with a replacement snapshot cursor
    let r = sync_feeds(&hub, &bob, "desk", "N999999", 0.0).await;
    assert_eq!(r["reset"], json!(true), "{r}");
    assert!(r["cursor"].is_string());
    // malformed: 422
    let r = post(&hub, &bob, "/api/sync", json!({ "device_id": "desk", "wait": 0, "feeds": 7 })).await;
    assert_eq!(r.code(), 422, "{}", r.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn feed_news_on_poll_for_proved_addresses() {
    let (_pg, _url, hub, hid) = fresh_hub("fdpoll", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    board(&hub, &hid, &alice, "build", 1).await;
    assert_eq!(subscribe(&hub, &hid, &bob, "build", json!({ "limit": 0 })).await.code(), 200);
    let r = post(&hub, &bob, "/api/poll?wait=0", json!({ "feeds": { bob.0.clone(): "" } })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let out = r.json();
    let mine = &out["feeds"][&bob.0];
    assert_eq!(news_of(mine, "build"), vec!["state"], "{out}");
    let cur = s(&mine["cursor"]);
    feed_post(&hub, &hid, &alice, "build", "m1", "news").await;
    let r = post(&hub, &bob, "/api/poll?wait=5", json!({ "feeds": { bob.0.clone(): cur } })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(news_of(&r.json()["feeds"][&bob.0], "build"), vec!["dirty"], "{}", r.text());
    // only proved addresses: none of the map is this poll's -> 422; an
    // unproved entry beside a valid one is left out
    let r = post(&hub, &bob, "/api/poll?wait=0", json!({ "feeds": { alice.0.clone(): "" } })).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    let r = post(&hub, &bob, "/api/poll?wait=0", json!({ "feeds": { alice.0.clone(): "", bob.0.clone(): "" } })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let feeds = r.json()["feeds"].as_object().unwrap().clone();
    assert!(feeds.contains_key(&bob.0) && !feeds.contains_key(&alice.0), "{feeds:?}");
    let r = post(&hub, &bob, "/api/poll?wait=0", json!({ "feeds": "N1" })).await;
    assert_eq!(r.code(), 422, "{}", r.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn not_asking_for_feed_news_is_the_old_answer() {
    let (_pg, _url, hub, hid) = fresh_hub("fdold", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let baseline = post(&hub, &bob, "/api/sync", json!({ "device_id": "old", "wait": 0 })).await.json();
    let poll0 = post(&hub, &bob, "/api/poll?wait=0", json!({})).await.json();
    board(&hub, &hid, &alice, "build", 1).await;
    assert_eq!(subscribe(&hub, &hid, &bob, "build", json!({ "limit": 0 })).await.code(), 200);

    // a parked old sync is not answered early by feed activity, and its
    // answer has exactly the keys it had before
    let cur = s(&baseline["cursor"]);
    let started = std::time::Instant::now();
    let waiter = {
        let hub = hub.clone();
        let bob = bob.clone();
        tokio::spawn(async move { post(&hub, &bob, "/api/sync", json!({ "device_id": "old", "wait": 2, "cursor": cur })).await.json() })
    };
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    feed_post(&hub, &hid, &alice, "build", "m1", "not for old clients").await;
    let after = waiter.await.unwrap();
    assert!(started.elapsed() >= std::time::Duration::from_millis(1800), "feed news woke an old sync");
    let keys = |v: &Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
    assert!(after.get("feeds").is_none(), "{after}");
    assert_eq!(after["changes"], json!([]), "no feed post in DM changes: {after}");
    for k in keys(&after) {
        assert!(baseline.get(&k).is_some() || ["online", "busy", "dnd", "active_now", "locked", "blocks", "blocked_by"].contains(&k.as_str()), "new key {k}: {after}");
    }
    let poll1 = post(&hub, &bob, "/api/poll?wait=0", json!({})).await.json();
    assert_eq!(keys(&poll1), keys(&poll0), "{poll1}");
    assert!(poll1.get("feeds").is_none());
    assert_eq!(poll1["messages"], json!([]), "no feed post in a poll: {poll1}");
}

/// K5: `reset` only for history compacted below the cursor on the same,
/// valid subscription; the empty cursor then rebuilds from the retained posts
/// above the boundary and continues live from a continuation captured before
/// the rebuild, so a post committed during the rebuild comes exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivery_reset_rebuilds_from_retained_posts() {
    let (_pg, url, hub, hid) = fresh_hub("fdreset", &[]).await;
    let sql = sql_client(&url).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    board(&hub, &hid, &alice, "build", 1).await;
    assert_eq!(subscribe(&hub, &hid, &bob, "build", json!({ "limit": 0 })).await.code(), 200);
    let rev = s(&resolve(&hub, &hid, &bob, "build").await["feed"]["state"]["rev"]);
    let p2 = feed_post(&hub, &hid, &alice, "build", "m2", "two").await;
    let p3 = feed_post(&hub, &hid, &alice, "build", "m3", "three").await;
    let c = s(&delivery(&hub, &hid, &bob, "build", &rev, "", None).await.json()["cursor"]);
    let p4 = feed_post(&hub, &hid, &alice, "build", "m4", "four").await;

    // compact the whole change log of the feed
    sql.batch_execute(
        "DELETE FROM feed_changes WHERE feed_n = (SELECT n FROM feeds WHERE slug = 'build');
         UPDATE feeds SET changes_floor = change_seq WHERE slug = 'build';",
    )
    .await
    .unwrap();
    let d = delivery(&hub, &hid, &bob, "build", &rev, &c, None).await;
    assert_eq!(d.code(), 200, "{}", d.text());
    assert_eq!(d.json()["reset"], json!(true), "{}", d.text());
    assert_eq!(d.json()["changes"], json!([]));
    // K40: the reset page says more, so a loop that follows `more` goes on
    assert_eq!(d.json()["more"], json!(true), "{}", d.text());
    assert_eq!(d.json()["cursor"], json!(""), "{}", d.text());

    // rebuild page by page; a post committed in the middle comes once
    let mut seen: Vec<String> = Vec::new();
    let mut cursor = String::new();
    let mut p5 = None;
    for round in 0..20 {
        let d = delivery(&hub, &hid, &bob, "build", &rev, &cursor, Some(1)).await;
        assert_eq!(d.code(), 200, "{}", d.text());
        let page = d.json();
        assert_eq!(page["reset"], json!(false), "the rebuild never resets again: {page}");
        for ch in page["changes"].as_array().unwrap() {
            if ch["type"] == json!("post") {
                seen.push(s(&ch["post"]["id"]));
            }
        }
        cursor = s(&page["cursor"]);
        if round == 0 {
            p5 = Some(feed_post(&hub, &hid, &alice, "build", "m5", "during the rebuild").await);
        }
        if page["more"] == json!(false) && round > 0 {
            break;
        }
    }
    let p5 = p5.unwrap();
    assert_eq!(seen, vec![p2, p3, p4, p5], "every retained post above the boundary, then the live one, each once");
}

/// A6: `refresh` when what a subscriber sees changed: a block either way
/// (both sides) and its own lockdown; an inspector gets none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn feed_news_refresh_on_blocks_and_lockdown() {
    let (_pg, url, hub, hid) = fresh_hub("fdrefresh", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let carol = register(&hub, "carol").await;
    board(&hub, &hid, &alice, "build", 1).await;
    assert_eq!(subscribe(&hub, &hid, &alice, "build", json!({ "limit": 0 })).await.code(), 200);
    assert_eq!(subscribe(&hub, &hid, &bob, "build", json!({ "limit": 0 })).await.code(), 200);
    read(&hub, &hid, &carol, "build", json!({})).await;
    // the first post's own hint goes to whoever is subscribed when the fan-out gets to it: let it
    // come before the starting positions, not among the hints below
    let db = sql_client(&url).await;
    for _ in 0..200 {
        if db.query_one("SELECT bool_and(fanned_through = change_seq) FROM feeds", &[]).await.unwrap().get::<_, bool>(0) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    let a0 = s(&sync_feeds(&hub, &alice, "desk", "", 0.0).await["cursor"]);
    let b0 = s(&sync_feeds(&hub, &bob, "desk", "", 0.0).await["cursor"]);
    let c0 = s(&sync_feeds(&hub, &carol, "desk", "", 0.0).await["cursor"]);

    assert_eq!(post(&hub, &bob, "/api/blocks", json!({ "address": alice.0, "blocked": true })).await.code(), 200);
    assert_eq!(post(&hub, &carol, "/api/blocks", json!({ "address": alice.0, "blocked": true })).await.code(), 200);
    let b1 = sync_news(&hub, &bob, "desk", &b0, 2.0).await;
    assert_eq!(news_of(&b1, "build"), vec!["refresh"], "{b1}");
    let a1 = sync_news(&hub, &alice, "desk", &a0, 2.0).await;
    assert_eq!(news_of(&a1, "build"), vec!["refresh"], "the blocked side's view changed too: {a1}");
    let c1 = sync_feeds(&hub, &carol, "desk", &c0, 0.5).await;
    assert_eq!(news_of(&c1, "build"), Vec::<String>::new(), "an inspector gets no refresh: {c1}");

    // the same block again changes nothing
    let b1c = s(&b1["cursor"]);
    assert_eq!(post(&hub, &bob, "/api/blocks", json!({ "address": alice.0, "blocked": true })).await.code(), 200);
    assert_eq!(news_of(&sync_feeds(&hub, &bob, "desk", &b1c, 0.5).await, "build"), Vec::<String>::new());

    // bob's own lockdown
    assert_eq!(post(&hub, &bob, "/api/lockdown", json!({ "on": true })).await.code(), 200);
    let b2 = sync_news(&hub, &bob, "desk", &b1c, 2.0).await;
    assert_eq!(news_of(&b2, "build"), vec!["refresh"], "{b2}");
}

/// A6 "Stream transport": the same `feeds` cursors on the stream's sync and
/// poll frames, and a parked stream poll answers when a feed changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn feed_news_over_the_stream() {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::tungstenite::Message;
    let (_pg, _url, hub, hid) = fresh_hub("fdstream", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    board(&hub, &hid, &alice, "build", 1).await;
    assert_eq!(subscribe(&hub, &hid, &bob, "build", json!({ "limit": 0 })).await.code(), 200);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = hub.shutdown.clone();
    let hub_ws = hub.clone();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, mailhub::server::full_app(hub_ws)).with_graceful_shutdown(stop.cancelled_owned()).await;
    });
    let mut req = format!("ws://{addr}/api/stream").into_client_request().unwrap();
    req.headers_mut().insert("Sec-WebSocket-Protocol", "orgtree-hub-stream.1".parse().unwrap());
    req.headers_mut().insert("X-Org-Auth", pair(&bob.0, &bob.1).parse().unwrap());
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    ws.send(Message::Text(json!({ "type": "hello", "v": 1 }).to_string().into())).await.unwrap();
    let _welcome = ws.next().await.unwrap().unwrap();
    type Ws = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;
    async fn answer(ws: &mut Ws, frame: Value) -> Value {
        ws.send(Message::Text(frame.to_string().into())).await.unwrap();
        loop {
            let m = tokio::time::timeout(std::time::Duration::from_secs(15), ws.next()).await.expect("an answer frame").unwrap().unwrap();
            let v: Value = serde_json::from_str(m.to_text().unwrap()).unwrap();
            if v["type"] == json!("answer") {
                return v;
            }
        }
    }
    let a = answer(&mut ws, json!({ "type": "sync", "id": 1, "body": { "device_id": "desk", "wait": 0, "feeds": "" } })).await;
    assert_eq!(a["status"], json!(200), "{a}");
    assert_eq!(news_of(&a["body"]["feeds"], "build"), vec!["state"], "{a}");
    let a = answer(&mut ws, json!({ "type": "poll", "id": 2, "body": { "wait": 0, "feeds": { bob.0.clone(): "" } } })).await;
    assert_eq!(a["status"], json!(200), "{a}");
    let cur = s(&a["body"]["feeds"][&bob.0]["cursor"]);
    assert_eq!(news_of(&a["body"]["feeds"][&bob.0], "build"), vec!["state"], "{a}");
    let poster = {
        let (hub, alice, hid) = (hub.clone(), alice.clone(), hid.clone());
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            feed_post(&hub, &hid, &alice, "build", "m1", "over the stream").await
        })
    };
    let a = answer(&mut ws, json!({ "type": "poll", "id": 3, "body": { "wait": 10, "feeds": { bob.0.clone(): cur } } })).await;
    assert_eq!(news_of(&a["body"]["feeds"][&bob.0], "build"), vec!["dirty"], "{a}");
    poster.await.unwrap();
    let _ = ws.close(None).await;
    hub.shutdown.cancel();
    let _ = srv.await;
}

/// K29: the delivery `picture` change is the same for every reader: the real
/// `revision` and `at` also when the reader filters the setter (the picture
/// route masks the record itself). Live and from an empty cursor.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivery_picture_change_keeps_its_revision_for_a_filtered_setter() {
    let (_pg, url, hub, hid) = fresh_hub("fdpicrev", &[]).await;
    let sql = sql_client(&url).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    board(&hub, &hid, &alice, "build", 1).await;
    assert_eq!(subscribe(&hub, &hid, &bob, "build", json!({ "limit": 0 })).await.code(), 200);
    let rev = s(&resolve(&hub, &hid, &bob, "build").await["feed"]["state"]["rev"]);
    let c0 = s(&delivery(&hub, &hid, &bob, "build", &rev, "", None).await.json()["cursor"]);

    // alice's picture, written as the picture route writes it (A3's route is
    // not on this branch): the row and its change, under the head lock
    let revision = "00000000000000000001-0123456789abcdef0123456789abcdef";
    sql.execute(
        "WITH f AS (SELECT n FROM feeds WHERE slug = 'build' FOR UPDATE),
              s AS (UPDATE feeds SET change_seq = change_seq + 1 WHERE n = (SELECT n FROM f) RETURNING n, change_seq),
              p AS (INSERT INTO feed_pictures (feed_n, revision, sha256, width, height, bytes, data, at, by_slug, by_fp)
                    SELECT n, $1, repeat('a', 64), 1, 1, 1, decode('00', 'hex'), now(), $2, 'fp-alice' FROM s)
         INSERT INTO feed_changes (feed_n, seq, slot, at) SELECT n, change_seq, 'picture', now() FROM s",
        &[&revision, &alice.0],
    )
    .await
    .unwrap();
    assert_eq!(post(&hub, &bob, "/api/blocks", json!({ "address": alice.0, "blocked": true })).await.code(), 200);

    let pictures = |page: &Value| -> Vec<Value> {
        page["changes"].as_array().expect("changes").iter().filter(|c| c["type"] == json!("picture")).cloned().collect()
    };
    let live = delivery(&hub, &hid, &bob, "build", &rev, &c0, None).await;
    assert_eq!(live.code(), 200, "{}", live.text());
    let p = pictures(&live.json());
    assert_eq!(p.len(), 1, "{}", live.text());
    assert_eq!(p[0]["revision"], json!(revision), "the real revision for a filtered setter: {}", live.text());
    assert!(p[0]["at"].is_string(), "{}", live.text());

    let fresh = delivery(&hub, &hid, &bob, "build", &rev, "", None).await;
    assert_eq!(fresh.code(), 200, "{}", fresh.text());
    for p in pictures(&fresh.json()) {
        assert_eq!(p["revision"], json!(revision), "from an empty cursor too: {}", fresh.text());
    }
}
