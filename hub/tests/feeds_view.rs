//! The viewing room (feature `feed_view`, Mail hub 2.11.0; the feeds design's
//! feed-view-addendum.md revision 2, K66): a parked `sync` names the feeds a
//! client has open (`feeds_view`) and answers when one moves past the cursor
//! it holds; `delivery` with `view: true` serves the difference to any reader,
//! subscribed or not, and marks nothing. Proves V6 "Hub".
//!
//!     HUB_TEST_PG=<folder> cargo test --test feeds_view -- --nocapture

mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use mailhub::Hub;
use serde_json::{json, Value};
use support::feeds::*;
use support::*;

async fn post(hub: &Arc<Hub>, who: &Id, path: &str, body: Value) -> Resp {
    Call::new("POST", path).auth(pair(&who.0, &who.1)).json(body).send(hub).await
}

fn s(v: &Value) -> String {
    v.as_str().unwrap_or_else(|| panic!("a string, got {v}")).to_string()
}

/// `resolve`'s change position for `who` (the live delivery cursor).
async fn changes_cursor(hub: &Arc<Hub>, who: &Id, feed: &str) -> String {
    let r = feed_get(hub, who, "/api/feeds/resolve", &[("feed_id", feed)]).await;
    assert_eq!(r.code(), 200, "resolve {feed}: {}", r.text());
    s(&r.json()["changes"])
}

/// The mail cursor of a first sync of `device`.
async fn mail_cursor(hub: &Arc<Hub>, who: &Id, device: &str) -> String {
    let r = post(hub, who, "/api/sync", json!({ "device_id": device, "wait": 0 })).await;
    assert_eq!(r.code(), 200, "sync: {}", r.text());
    s(&r.json()["cursor"])
}

/// One sync naming `view` (`null` names nothing), and how long it took.
async fn sync_view(hub: &Arc<Hub>, who: &Id, mail: &str, view: Value, wait: f64) -> (Resp, Duration) {
    let t = Instant::now();
    let mut body = json!({ "device_id": "desk", "wait": wait, "cursor": mail });
    if !view.is_null() {
        body["feeds_view"] = view;
    }
    let r = post(hub, who, "/api/sync", body).await;
    (r, t.elapsed())
}

/// Syncs naming `view` until an answer carries `feeds_view` or `secs` pass
/// (a parked sync may answer for something else first); the last answer.
async fn view_news(hub: Arc<Hub>, who: Id, mail: String, view: Value, secs: f64) -> Value {
    let deadline = Instant::now() + Duration::from_secs_f64(secs);
    let mut mail = mail;
    loop {
        let left = deadline.saturating_duration_since(Instant::now()).as_secs_f64();
        let (r, _) = sync_view(&hub, &who, &mail, view.clone(), left).await;
        assert_eq!(r.code(), 200, "sync: {}", r.text());
        let a = r.json();
        if a.get("feeds_view").is_some() || left <= 0.0 {
            return a;
        }
        mail = s(&a["cursor"]);
    }
}

/// View pages of `feed` from `cursor` while `more`: every change, and the
/// last page's cursor.
async fn view_fetch(hub: &Arc<Hub>, who: &Id, feed: &str, cursor: &str) -> (Vec<Value>, String) {
    let mut cursor = cursor.to_string();
    let mut changes = Vec::new();
    for _ in 0..20 {
        let r = feed_post(hub, who, "/api/feeds/delivery", json!({ "feed_id": feed, "view": true, "cursor": cursor })).await;
        assert_eq!(r.code(), 200, "view delivery: {}", r.text());
        let page = r.json();
        assert_eq!(page["reset"], json!(false), "{page}");
        changes.extend(page["changes"].as_array().unwrap().iter().cloned());
        cursor = s(&page["cursor"]);
        if page["more"] == json!(false) {
            return (changes, cursor);
        }
    }
    panic!("the view pages never ended");
}

fn dirty(feed: &str) -> Value {
    json!([{ "feed_id": feed, "type": "dirty" }])
}

/// Up to `secs` for `cond` to hold.
async fn wait_for(secs: f64, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs_f64(secs);
    loop {
        if cond() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn png_b64() -> String {
    use base64::Engine as _;
    let mut bytes = Vec::new();
    {
        let mut e = png::Encoder::new(&mut bytes, 4, 4);
        e.set_color(png::ColorType::Rgba);
        e.set_depth(png::BitDepth::Eight);
        e.write_header().unwrap().write_image_data(&[7u8; 64]).unwrap();
    }
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

// ------------------------------------------------------------------ V1

#[tokio::test]
async fn healthz_lists_feed_view() {
    let (_pg, _url, hub) = feed_hub("fvhealth", &[]).await;
    let h = Call::new("GET", "/healthz").send(&hub).await.json();
    let f = h["features"].as_array().unwrap();
    assert!(f.contains(&json!("feed_view")) && f.contains(&json!("feed_references")), "{h}");
    println!("  ok  /healthz lists feed_view beside feed_references");
}

// ------------------------------------------------------------------ V2

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parked_sync_naming_a_feed_answers_dirty_for_every_kind_of_change() {
    let (_pg, _url, hub) = feed_hub("fvdirty", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    post_text(&hub, &alice, "build", "one").await;
    let mut cur = changes_cursor(&hub, &bob, "build").await;
    let mut mail = mail_cursor(&hub, &bob, "desk").await;
    let mut pid = String::new();
    for kind in ["post", "reactions", "removed", "name", "picture"] {
        let waiter = tokio::spawn(view_news(hub.clone(), bob.clone(), mail.clone(), json!({ "build": cur }), 10.0));
        tokio::time::sleep(Duration::from_millis(300)).await;
        let r = match kind {
            "post" => {
                let p = post_text(&hub, &alice, "build", "two").await;
                pid = s(&p["post_id"]);
                None
            }
            "reactions" => Some(feed_post(&hub, &alice, "/api/feeds/reactions", json!({ "feed_id": "build", "post_id": pid, "action": "add", "emoji": "👍", "op": op() })).await),
            "removed" => Some(feed_post(&hub, &alice, "/api/feeds/remove", json!({ "feed_id": "build", "post_id": pid, "op": op() })).await),
            "name" => Some(feed_post(&hub, &alice, "/api/feeds/name", json!({ "feed_id": "build", "name": "The build", "op": op() })).await),
            _ => Some(feed_post(&hub, &alice, "/api/feeds/picture", json!({ "feed_id": "build", "data": png_b64(), "op": op() })).await),
        };
        if let Some(r) = r {
            assert_eq!(r.code(), 200, "{kind}: {}", r.text());
        }
        let a = tokio::time::timeout(Duration::from_secs(9), waiter).await.expect("the parked sync answers").unwrap();
        assert_eq!(a["feeds_view"], dirty("build"), "{kind}: {a}");
        mail = s(&a["cursor"]);
        let (changes, next) = view_fetch(&hub, &bob, "build", &cur).await;
        assert!(changes.iter().any(|c| c["type"] == json!(kind)), "{kind}: {changes:?}");
        cur = next;
        println!("  ok  a parked sync naming the feed answers dirty for another's {kind}");
    }
}

#[tokio::test]
async fn a_sync_answers_at_once_when_behind_and_never_for_a_feed_it_does_not_name() {
    let (_pg, _url, hub) = feed_hub("fvbehind", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    post_text(&hub, &alice, "build", "one").await;
    post_text(&hub, &alice, "other", "one").await;
    let cb = changes_cursor(&hub, &bob, "build").await;
    let co = changes_cursor(&hub, &bob, "other").await;
    let mail = mail_cursor(&hub, &bob, "desk").await;
    post_text(&hub, &alice, "build", "two").await;

    let (r, took) = sync_view(&hub, &bob, &mail, json!({ "build": cb }), 10.0).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["feeds_view"], dirty("build"), "{}", r.text());
    assert!(took < Duration::from_secs(3), "answered at once, not after {took:?}");
    println!("  ok  a cursor behind the feed is answered at once ({took:?})");

    let poster = {
        let (hub, alice) = (hub.clone(), alice.clone());
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            post_text(&hub, &alice, "build", "three").await;
        })
    };
    let (r, took) = sync_view(&hub, &bob, &mail, json!({ "other": co }), 2.0).await;
    poster.await.unwrap();
    assert_eq!(r.code(), 200, "{}", r.text());
    assert!(r.json().get("feeds_view").is_none(), "a feed it doesn't name says nothing: {}", r.text());
    assert!(took >= Duration::from_millis(1800), "it stayed parked: {took:?}");
    println!("  ok  a post to a feed the sync doesn't name leaves it parked");
}

#[tokio::test]
async fn a_fetched_cursor_is_quiet_also_after_a_page_filtered_empty() {
    let (_pg, _url, hub) = feed_hub("fvquiet", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let carol = register(&hub, "carol").await;
    post_text(&hub, &alice, "build", "one").await;
    let cur = changes_cursor(&hub, &bob, "build").await;
    let mail = mail_cursor(&hub, &bob, "desk").await;
    post_text(&hub, &alice, "build", "two").await;
    let (changes, cur) = view_fetch(&hub, &bob, "build", &cur).await;
    assert_eq!(changes.len(), 1, "{changes:?}");
    let (r, took) = sync_view(&hub, &bob, &mail, json!({ "build": cur }), 1.5).await;
    assert!(r.json().get("feeds_view").is_none(), "the fetched cursor is quiet: {}", r.text());
    assert!(took >= Duration::from_millis(1400), "it parked: {took:?}");
    println!("  ok  after a view fetch to more: false, a sync naming its cursor parks");

    block(&hub, &bob, &carol.0).await;
    post_text(&hub, &carol, "build", "from someone bob blocks").await;
    let (r, _) = sync_view(&hub, &bob, &mail, json!({ "build": cur }), 5.0).await;
    assert_eq!(r.json()["feeds_view"], dirty("build"), "the position moved: {}", r.text());
    let (changes, after) = view_fetch(&hub, &bob, "build", &cur).await;
    assert!(changes.is_empty(), "a blocked author's post comes in no page: {changes:?}");
    assert_ne!(after, cur, "the empty page's cursor is the later one");
    let (r, took) = sync_view(&hub, &bob, &mail, json!({ "build": after }), 1.5).await;
    assert!(r.json().get("feeds_view").is_none(), "quiet after a page filtered empty: {}", r.text());
    assert!(took >= Duration::from_millis(1400), "it parked: {took:?}");
    println!("  ok  a page whose only change was filtered out is empty, and its cursor is quiet");
}

#[tokio::test]
async fn gone_missing_and_scope_are_entries_and_the_mail_of_the_answer_is_intact() {
    let (_pg, _url, hub) = feed_hub("fvkinds", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    for f in ["build", "other", "third", "fourth", "doomed"] {
        post_text(&hub, &alice, f, "one").await;
    }
    let cd = changes_cursor(&hub, &bob, "doomed").await;
    let cb = changes_cursor(&hub, &bob, "build").await;
    let alice_other = changes_cursor(&hub, &alice, "other").await;
    let me = mailhub::feeds::admission::Account { slug: bob.0.clone(), fp: mailhub::auth::fingerprint(&bob.1) };
    let past = mailhub::api::feeds::delivery::live_cursor(&hub.hub_id, &me, "fourth", 0, 999);
    let mail = mail_cursor(&hub, &bob, "desk").await;
    let args: Vec<String> = ["remove", "doomed", "--reason", "a test", "--json"].iter().map(|a| a.to_string()).collect();
    mailhub::feeds::admin::cli(&hub.db, &hub.cfg, &args).await.expect("feed remove");
    let r = post(&hub, &alice, "/api/send", json!({ "id": "m-view", "to": bob.0, "body": "hello bob" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());

    let view = json!({
        "nope": cb,            // no such feed
        "doomed": cd,          // removed by the operator
        "build": "garbage",    // doesn't decode
        "other": alice_other,  // another account's
        "third": cb,           // another feed's
        "fourth": past,        // past the feed's position
    });
    let (r, _) = sync_view(&hub, &bob, &mail, view, 10.0).await;
    assert_eq!(r.code(), 200, "a cursor that can't be used never fails the request: {}", r.text());
    let a = r.json();
    let mut got: Vec<(String, String)> = a["feeds_view"].as_array().unwrap_or_else(|| panic!("{a}")).iter().map(|e| (s(&e["feed_id"]), s(&e["type"]))).collect();
    got.sort();
    let want: Vec<(String, String)> = [("build", "scope"), ("doomed", "gone"), ("fourth", "scope"), ("nope", "missing"), ("other", "scope"), ("third", "scope")]
        .iter()
        .map(|(f, t)| (f.to_string(), t.to_string()))
        .collect();
    assert_eq!(got, want, "{a}");
    let ids: Vec<&str> = a["changes"].as_array().unwrap().iter().filter_map(|m| m["message"]["id"].as_str()).collect();
    assert!(ids.contains(&"m-view"), "the mail of the same answer is intact: {a}");
    println!("  ok  missing, gone and four kinds of scope come as entries; the answer's mail is intact");
}

#[tokio::test]
async fn feeds_view_shapes_a_client_gets_wrong_are_422_and_empty_is_nothing() {
    let (_pg, _url, hub) = feed_hub("fvshape", &[]).await;
    let bob = register(&hub, "bob").await;
    let mail = mail_cursor(&hub, &bob, "desk").await;
    let nine: serde_json::Map<String, Value> = (0..9).map(|i| (format!("feed{i}"), json!("M"))).collect();
    for (what, view) in [
        ("nine feeds", Value::Object(nine)),
        ("a key that isn't a slug", json!({ "Not A Slug!": "M" })),
        ("a value that isn't a string", json!({ "build": 5 })),
        ("an array", json!(["build"])),
        ("a string", json!("build")),
    ] {
        let (r, _) = sync_view(&hub, &bob, &mail, view, 0.0).await;
        assert_eq!(r.code(), 422, "{what}: {}", r.text());
    }
    for view in [json!({})] {
        let (r, _) = sync_view(&hub, &bob, &mail, view, 0.0).await;
        assert_eq!(r.code(), 200, "{}", r.text());
        assert!(r.json().get("feeds_view").is_none(), "{}", r.text());
    }
    let r = post(&hub, &bob, "/api/sync", json!({ "device_id": "desk", "wait": 0, "cursor": mail, "feeds_view": null })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert!(r.json().get("feeds_view").is_none(), "{}", r.text());
    println!("  ok  9 feeds, a bad key, a bad value or a non-object are 422; {{}} and null name nothing");
}

// ------------------------------------------------------------------ V3

#[tokio::test]
async fn view_delivery_serves_a_reader_who_is_not_subscribed_and_marks_nothing() {
    let (_pg, url, hub) = feed_hub("fvdeliv", &[]).await;
    let sql = sql_client(&url).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    post_text(&hub, &alice, "build", "one").await;
    post_text(&hub, &alice, "build", "two").await;
    let cur0 = changes_cursor(&hub, &bob, "build").await;
    post_text(&hub, &alice, "build", "three").await;
    post_text(&hub, &alice, "build", "four").await;
    let state = |r: Resp| (r.code(), r.json());
    let rs_before = state(feed_get(&hub, &bob, "/api/feeds/read_state", &[("feed_id", "build")]).await);

    let r = feed_post(&hub, &bob, "/api/feeds/delivery", json!({ "feed_id": "build", "view": true, "cursor": cur0, "limit": 1 })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let p1 = r.json();
    assert_eq!(p1["more"], json!(true), "{p1}");
    let (rest, _) = view_fetch(&hub, &bob, "build", &s(&p1["cursor"])).await;
    let mut all = p1["changes"].as_array().unwrap().clone();
    all.extend(rest);
    let got: Vec<(String, String)> = all.iter().map(|c| (s(&c["type"]), s(&c["post"]["seq"]))).collect();
    assert_eq!(got, vec![("post".to_string(), "3".to_string()), ("post".to_string(), "4".to_string())], "exactly the changes after the cursor");
    assert_eq!(all[0]["post"]["read"], json!(false), "{all:?}");
    let rs_after = state(feed_get(&hub, &bob, "/api/feeds/read_state", &[("feed_id", "build")]).await);
    assert_eq!(rs_after, rs_before, "the read record is as it was");
    let r = feed_get(&hub, &bob, "/api/feeds/resolve", &[("feed_id", "build")]).await;
    assert_eq!(r.json()["feed"]["state"]["mode"], json!("off"), "still not subscribed: {}", r.text());
    println!("  ok  a reader who isn't subscribed gets exactly the changes after the cursor; read_state unchanged");

    for (what, body) in [
        ("no cursor", json!({ "feed_id": "build", "view": true })),
        ("an empty cursor", json!({ "feed_id": "build", "view": true, "cursor": "" })),
        ("a rev with view", json!({ "feed_id": "build", "view": true, "cursor": cur0, "rev": "1" })),
        ("view that isn't a boolean", json!({ "feed_id": "build", "view": "yes", "cursor": cur0 })),
    ] {
        let r = feed_post(&hub, &bob, "/api/feeds/delivery", body).await;
        assert_eq!(r.code(), 422, "{what}: {}", r.text());
    }
    let alice_cur = changes_cursor(&hub, &alice, "build").await;
    let r = feed_post(&hub, &bob, "/api/feeds/delivery", json!({ "feed_id": "build", "view": true, "cursor": alice_cur })).await;
    assert_eq!((r.code(), r.json()["reason"].clone()), (409, json!("scope")), "another account's cursor: {}", r.text());
    println!("  ok  view without a cursor, with an empty one, with rev, or not a boolean is 422; another's cursor 409 scope");

    // the change log compacted past the cursor: reset, no rebuild in view mode
    sql.execute("UPDATE feeds SET changes_floor = change_seq WHERE slug = 'build'", &[]).await.unwrap();
    let r = feed_post(&hub, &bob, "/api/feeds/delivery", json!({ "feed_id": "build", "view": true, "cursor": cur0 })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json(), json!({ "changes": [], "cursor": "", "more": false, "reset": true, "truncated": false }));
    println!("  ok  a cursor below the change log's floor is reset, more: false");
}

/// Post expiry deletes the change rows of expired posts and moves neither
/// `change_seq` nor `changes_floor`: the last page's cursor is still the
/// feed's position, so it stays quiet (review of 8c3e324).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fetched_cursor_is_quiet_after_the_changes_above_it_expired() {
    // the harness runs with HUB_RETENTION_DAYS=30
    let (_pg, url, hub) = feed_hub("fvexpire", &[]).await;
    let sql = sql_client(&url).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let p1 = s(&post_text(&hub, &alice, "build", "old").await["post_id"]);
    post_text(&hub, &alice, "build", "kept").await;
    let cur = changes_cursor(&hub, &bob, "build").await;
    let mail = mail_cursor(&hub, &bob, "desk").await;
    // the feed's newest change: a reaction to the post that expires
    let r = feed_post(&hub, &alice, "/api/feeds/reactions", json!({ "feed_id": "build", "post_id": p1, "action": "add", "emoji": "👍", "op": op() })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    sql.execute("UPDATE feed_posts SET at = now() - interval '31 days' WHERE id = $1", &[&p1]).await.unwrap();
    mailhub::sweep::run_once(&hub).await.expect("the sweep");
    let gone: i64 = sql
        .query_one("SELECT count(*) FROM feed_changes c JOIN feeds f ON f.n = c.feed_n WHERE f.slug = 'build' AND c.post_seq = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(gone, 0, "the expired post's change rows are gone");

    let (r, _) = sync_view(&hub, &bob, &mail, json!({ "build": cur }), 5.0).await;
    assert_eq!(r.json()["feeds_view"], dirty("build"), "the position moved: {}", r.text());
    let (changes, after) = view_fetch(&hub, &bob, "build", &cur).await;
    assert!(changes.is_empty(), "nothing above the cursor is left: {changes:?}");
    let (r, took) = sync_view(&hub, &bob, &mail, json!({ "build": after }), 1.5).await;
    assert!(r.json().get("feeds_view").is_none(), "the last page's cursor is the feed's position: {}", r.text());
    assert!(took >= Duration::from_millis(1400), "it parked: {took:?}");
    println!("  ok  after the changes above a cursor expired, the fetched cursor is quiet");
}

// ------------------------------------------------------------------ V4

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_viewer_entry_lives_exactly_as_long_as_its_http_request() {
    let (_pg, _url, hub) = feed_hub("fvlife", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    post_text(&hub, &alice, "build", "one").await;
    let cur = changes_cursor(&hub, &bob, "build").await;
    let mail = mail_cursor(&hub, &bob, "desk").await;
    assert_eq!(hub.feed_viewers.entries(), 0);

    let parked = {
        let (hub, bob, mail, cur) = (hub.clone(), bob.clone(), mail.clone(), cur.clone());
        tokio::spawn(async move { sync_view(&hub, &bob, &mail, json!({ "build": cur }), 20.0).await })
    };
    assert!(wait_for(5.0, || hub.feed_viewers.entries() == 1).await, "a parked sync naming a feed is one entry");
    parked.abort();
    let _ = parked.await;
    assert!(wait_for(2.0, || hub.feed_viewers.entries() == 0).await, "a dropped request leaves no entry");
    println!("  ok  a dropped HTTP request takes its entry with it");

    let parked = {
        let (hub, bob, mail, cur) = (hub.clone(), bob.clone(), mail.clone(), cur.clone());
        tokio::spawn(async move { view_news(hub, bob, mail, json!({ "build": cur }), 10.0).await })
    };
    assert!(wait_for(5.0, || hub.feed_viewers.entries() == 1).await, "parked again");
    post_text(&hub, &alice, "build", "two").await;
    let a = tokio::time::timeout(Duration::from_secs(9), parked).await.expect("answered").unwrap();
    assert_eq!(a["feeds_view"], dirty("build"), "{a}");
    assert_eq!(hub.feed_viewers.entries(), 0, "an answered request leaves no entry");
    let (r, _) = sync_view(&hub, &bob, &mail, json!({ "build": cur }), 10.0).await;
    assert_eq!(r.json()["feeds_view"], dirty("build"));
    assert_eq!(hub.feed_viewers.entries(), 0, "a request answered at once leaves no entry");
    println!("  ok  an answered request takes its entry with it");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_viewer_entry_ends_when_the_stream_replaces_the_request_or_closes() {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::tungstenite::Message;
    let (_pg, _url, hub) = feed_hub("fvstream", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    post_text(&hub, &alice, "build", "one").await;
    let cur = changes_cursor(&hub, &bob, "build").await;
    let mail = mail_cursor(&hub, &bob, "desk").await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = hub.shutdown.clone();
    let hub_ws = hub.clone();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, mailhub::server::full_app(hub_ws)).with_graceful_shutdown(stop.cancelled_owned()).await;
    });
    let open = || async {
        let mut req = format!("ws://{addr}/api/stream").into_client_request().unwrap();
        req.headers_mut().insert("Sec-WebSocket-Protocol", "orgtree-hub-stream.1".parse().unwrap());
        req.headers_mut().insert("X-Org-Auth", pair(&bob.0, &bob.1).parse().unwrap());
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        ws.send(Message::Text(json!({ "type": "hello", "v": 1 }).to_string().into())).await.unwrap();
        let _welcome = ws.next().await.unwrap().unwrap();
        ws
    };
    let sync = |id: u64, view: bool| {
        let mut body = json!({ "device_id": "desk", "wait": 30, "cursor": mail });
        if view {
            body["feeds_view"] = json!({ "build": cur });
        }
        Message::Text(json!({ "type": "sync", "id": id, "body": body }).to_string().into())
    };

    let mut ws = open().await;
    ws.send(sync(1, true)).await.unwrap();
    assert!(wait_for(5.0, || hub.feed_viewers.entries() == 1).await, "a parked stream sync naming a feed is one entry");
    ws.send(sync(2, false)).await.unwrap();
    assert!(wait_for(3.0, || hub.feed_viewers.entries() == 0).await, "replaced by a newer request: no entry");
    println!("  ok  a newer request on the stream takes the replaced one's entry with it");
    ws.send(sync(3, true)).await.unwrap();
    assert!(wait_for(5.0, || hub.feed_viewers.entries() == 1).await, "parked again");
    drop(ws);
    assert!(wait_for(5.0, || hub.feed_viewers.entries() == 0).await, "the socket closed: no entry");
    println!("  ok  a closed socket takes its entry with it");
    hub.shutdown.cancel();
    let _ = srv.await;
}
