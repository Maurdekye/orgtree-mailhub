//! Feed references (5b; feeds-design 5b-contract-addendum.md revision 1,
//! sections 1 to 4, 7 and 8; clarifications K56, K57): `send` keeps a
//! post's mentions and its parent's author, every `FeedPost` says
//! `reference: true` to the reader it references (and nothing otherwise),
//! the flag `references_only` through `state` and in `Feed.state`, and the
//! capability `feed_references`. The rule itself is unit-tested in
//! `src/feeds/reference.rs` over the shared case file.

mod support;

use std::sync::Arc;

use mailhub::Hub;
use serde_json::{json, Value};
use support::feeds::*;
use support::*;

async fn post_reply(hub: &Arc<Hub>, who: &Id, feed: &str, body: &str, reply_to: &str) -> String {
    let r = feed_post(hub, who, "/api/feeds/send", json!({ "feed_id": feed, "op": op(), "body": body, "reply_to": reply_to })).await;
    assert_eq!(r.code(), 200, "reply: {}", r.text());
    r.json()["post_id"].as_str().unwrap().to_string()
}

async fn id_of(hub: &Arc<Hub>, who: &Id, feed: &str, body: &str) -> String {
    post_text(hub, who, feed, body).await["post_id"].as_str().unwrap().to_string()
}

async fn subscribe(hub: &Arc<Hub>, who: &Id, key: &str, body: Value) -> Resp {
    Call::new("POST", "/api/feeds/subscribe")
        .auth(pair(&who.0, &who.1))
        .header("idempotency-key", key.to_string())
        .json(with_selector(hub, who, body))
        .send(hub)
        .await
}

async fn subscribed(hub: &Arc<Hub>, who: &Id, feed: &str, body: Value) -> Value {
    let mut body = body;
    body["feed_id"] = json!(feed);
    let r = subscribe(hub, who, &format!("k{}", token_hex16()), body).await;
    assert_eq!(r.code(), 200, "subscribe: {}", r.text());
    r.json()
}

async fn state(hub: &Arc<Hub>, who: &Id, feed: &str, op: &str, extra: Value) -> Resp {
    let mut body = json!({ "feed_id": feed, "op": op });
    if let Value::Object(m) = extra {
        for (k, v) in m {
            body[k] = v;
        }
    }
    feed_post(hub, who, "/api/feeds/state", body).await
}

async fn feed_state(hub: &Arc<Hub>, who: &Id, feed: &str) -> Value {
    let r = feed_get(hub, who, "/api/feeds/resolve", &[("feed_id", feed)]).await;
    assert_eq!(r.code(), 200, "resolve: {}", r.text());
    r.json()["feed"]["state"].clone()
}

fn rev_of(state: &Value) -> String {
    state["rev"].as_str().unwrap().to_string()
}

/// Each post's id and whether it says `reference: true`; asserts that the
/// field is either `true` or left out (never `false`).
fn refs(page: &Value, key: &str) -> Vec<(String, bool)> {
    page[key]
        .as_array()
        .unwrap_or_else(|| panic!("no {key} in {page}"))
        .iter()
        .map(|p| {
            let p = if key == "changes" { &p["post"] } else { p };
            match p.get("reference") {
                None => (p["id"].as_str().unwrap().to_string(), false),
                Some(Value::Bool(true)) => (p["id"].as_str().unwrap().to_string(), true),
                Some(other) => panic!("reference is true or left out, got {other} in {p}"),
            }
        })
        .collect()
}

fn marked(page: &Value, key: &str) -> Vec<String> {
    refs(page, key).into_iter().filter(|(_, r)| *r).map(|(id, _)| id).collect()
}

async fn sync_news(hub: &Arc<Hub>, who: &Id, cursor: &str, secs: f64) -> Value {
    let r = Call::new("POST", "/api/sync")
        .auth(pair(&who.0, &who.1))
        .json(json!({ "device_id": "dev-refs", "wait": secs, "feeds": cursor }))
        .send(hub)
        .await;
    assert_eq!(r.code(), 200, "sync: {}", r.text());
    r.json()["feeds"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn health_lists_feed_references() {
    let (_pg, _url, hub) = feed_hub("frhealth", &[]).await;
    let h = Call::new("GET", "/healthz").send(&hub).await.json();
    let features: Vec<&str> = h["features"].as_array().unwrap().iter().map(|f| f.as_str().unwrap()).collect();
    assert!(features.contains(&"feeds") && features.contains(&"feed_references"), "{features:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn send_keeps_the_mentions_and_the_parents_author() {
    let (_pg, url, hub) = feed_hub("frsend", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let carol = register(&hub, "carol").await;
    let a1 = id_of(&hub, &alice, "ks", "hello").await;
    let text = format!("hi @NET:{} and `@net:{}` then @net:{} and @net:{}", alice.0.to_uppercase(), carol.0, carol.0, alice.0);
    let b1 = post_reply(&hub, &bob, "ks", &text, &a1).await;
    let sql = sql_client(&url).await;
    let row = sql.query_one("SELECT mentions, reply_to_slug, reply_to_fp FROM feed_posts WHERE id = $1", &[&b1]).await.unwrap();
    let alice_fp: String = sql.query_one("SELECT from_fp FROM feed_posts WHERE id = $1", &[&a1]).await.unwrap().get(0);
    assert_eq!(row.get::<_, Vec<String>>(0), vec![alice.0.clone(), carol.0.clone()], "lowercased, distinct, in text order, code left out");
    assert_eq!(row.get::<_, Option<String>>(1), Some(alice.0.clone()));
    assert_eq!(row.get::<_, Option<String>>(2), Some(alice_fp));
    // no mention, no reply
    let row = sql.query_one("SELECT mentions, reply_to_slug, reply_to_fp FROM feed_posts WHERE id = $1", &[&a1]).await.unwrap();
    assert_eq!((row.get::<_, Vec<String>>(0), row.get::<_, Option<String>>(1), row.get::<_, Option<String>>(2)), (vec![], None, None));
    // the bound: the first 100 distinct addresses
    let many: String = (0..103).map(|i| format!("@net:x{i}.y ")).collect();
    let b2 = id_of(&hub, &bob, "ks", &many).await;
    let m: Vec<String> = sql.query_one("SELECT mentions FROM feed_posts WHERE id = $1", &[&b2]).await.unwrap().get(0);
    assert_eq!((m.len(), m[0].as_str(), m[99].as_str()), (100, "x0.y", "x99.y"));
    // a long text: what the hub delivers of it (its kept preview) is tested
    let late = format!("{} @net:{}", "x".repeat(70_000), alice.0);
    let early = format!("@net:{} {}", alice.0, "x".repeat(70_000));
    let b3 = id_of(&hub, &bob, "ks", &late).await;
    let b4 = id_of(&hub, &bob, "ks", &early).await;
    let m3: Vec<String> = sql.query_one("SELECT mentions FROM feed_posts WHERE id = $1", &[&b3]).await.unwrap().get(0);
    let m4: Vec<String> = sql.query_one("SELECT mentions FROM feed_posts WHERE id = $1", &[&b4]).await.unwrap().get(0);
    assert_eq!((m3, m4), (vec![], vec![alice.0.clone()]), "a mention past the preview isn't delivered, so it doesn't count");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_returned_post_says_reference_to_its_reader() {
    let (_pg, _url, hub) = feed_hub("frmark", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let carol = register(&hub, "carol").await;
    let a1 = id_of(&hub, &alice, "mk", "hello").await;
    let sub = subscribed(&hub, &alice, "mk", json!({ "limit": 0 })).await;
    assert_eq!(sub["posts"], json!([]));
    let rev = rev_of(&feed_state(&hub, &alice, "mk").await);
    let b1 = id_of(&hub, &bob, "mk", &format!("@net:{} look", alice.0)).await;
    let c1 = post_reply(&hub, &carol, "mk", "agreed", &a1).await;
    let c2 = id_of(&hub, &carol, "mk", "plain").await;
    let c3 = id_of(&hub, &carol, "mk", &format!("ping @net:{}", bob.0)).await;
    let a2 = id_of(&hub, &alice, "mk", &format!("me: @net:{}", alice.0)).await;

    // delivery
    let r = feed_post(&hub, &alice, "/api/feeds/delivery", json!({ "feed_id": "mk", "rev": rev, "cursor": "" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(marked(&r.json(), "changes"), vec![b1.clone(), c1.clone()], "{}", r.text());
    // read, and its replay
    let page = feed_read(&hub, &alice, "k-refs", json!({ "feed_id": "mk" })).await;
    assert_eq!(page.code(), 200, "{}", page.text());
    assert_eq!(marked(&page.json(), "posts"), vec![b1.clone(), c1.clone()]);
    let again = feed_read(&hub, &alice, "k-refs", json!({ "feed_id": "mk" })).await.json();
    assert_eq!(marked(&again, "posts"), vec![b1.clone(), c1.clone()], "a replay carries it");
    // another reader: its own references only, whether subscribed or not
    let page = feed_read(&hub, &bob, "k-bob", json!({ "feed_id": "mk" })).await.json();
    assert_eq!(marked(&page, "posts"), vec![c3.clone()], "bob's own post and the reply to alice aren't his");
    // subscribe's page
    let page = subscribed(&hub, &carol, "mk", json!({ "unread_only": false })).await;
    assert_eq!(marked(&page, "posts"), Vec::<String>::new());
    let dave = register(&hub, "dave").await;
    let d1 = post_reply(&hub, &dave, "mk", "hm", &b1).await;
    // a send's returned posts (only a sender that isn't subscribed gets
    // them: bob, who has read everything before d1)
    let r = feed_post(&hub, &bob, "/api/feeds/send", json!({ "feed_id": "mk", "op": op(), "body": "ok", "return_unread": true })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(marked(&r.json(), "posts"), vec![d1.clone()]);
    let _ = (c2, a2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_post_from_before_the_hub_kept_references_is_never_one() {
    let (_pg, url, hub) = feed_hub("frold", &[]).await;
    let alice = register(&hub, "alice").await;
    let bob = register(&hub, "bob").await;
    let a1 = id_of(&hub, &alice, "od", "hello").await;
    let b1 = post_reply(&hub, &bob, "od", &format!("@net:{}", alice.0), &a1).await;
    // what migration 0028 leaves on a post it found
    let sql = sql_client(&url).await;
    sql.execute("UPDATE feed_posts SET mentions = DEFAULT, reply_to_slug = NULL, reply_to_fp = NULL WHERE id = $1", &[&b1]).await.unwrap();
    let page = feed_read(&hub, &alice, "k-old", json!({ "feed_id": "od" })).await.json();
    assert_eq!(refs(&page, "posts"), vec![(a1, false), (b1, false)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_sets_references_only_and_never_moves_rev() {
    let (_pg, _url, hub) = feed_hub("frflag", &[]).await;
    let alice = register(&hub, "alice").await;
    post_text(&hub, &alice, "fl", "hello").await;
    subscribed(&hub, &alice, "fl", json!({ "limit": 0 })).await;
    let s0 = feed_state(&hub, &alice, "fl").await;
    assert_eq!(s0["references_only"], json!(false), "shown while subscribed: {s0}");
    let rev = rev_of(&s0);
    let cursor = sync_news(&hub, &alice, "", 0.0).await["cursor"].as_str().unwrap().to_string();

    let o = op();
    let r = state(&hub, &alice, "fl", &o, json!({ "if_rev": rev, "references_only": true })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json(), json!({ "feed_id": "fl", "mode": "subscribe", "listed": true, "rev": rev, "references_only": true, "duplicate": false }));
    let s1 = feed_state(&hub, &alice, "fl").await;
    assert_eq!((s1["references_only"].clone(), rev_of(&s1)), (json!(true), rev.clone()), "rev unmoved");
    // the account's own devices hear of it
    let news = sync_news(&hub, &alice, &cursor, 5.0).await;
    let kinds: Vec<&str> = news["changes"].as_array().unwrap().iter().filter(|c| c["feed_id"] == json!("fl")).map(|c| c["type"].as_str().unwrap()).collect();
    assert_eq!(kinds, vec!["state"], "{news}");
    // the retry key covers it
    let r = state(&hub, &alice, "fl", &o, json!({ "if_rev": rev, "references_only": true })).await;
    assert_eq!(r.json()["duplicate"], json!(true), "{}", r.text());
    let r = state(&hub, &alice, "fl", &o, json!({ "if_rev": rev, "references_only": false })).await;
    assert_eq!((r.code(), code_of(&r)), (409, "feed_conflict".to_string()), "{}", r.text());
    // with listed in the same call; and back to false
    let r = state(&hub, &alice, "fl", &op(), json!({ "if_rev": rev, "listed": true, "references_only": false })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!((r.json()["references_only"].clone(), r.json()["rev"].clone()), (json!(false), json!(rev)));
    // a stale if_rev is 409 as for every state call
    let r = state(&hub, &alice, "fl", &op(), json!({ "if_rev": "999", "references_only": true })).await;
    assert_eq!(r.code(), 409, "{}", r.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn references_only_needs_a_subscription_to_end_up_true() {
    let (_pg, _url, hub) = feed_hub("froff", &[]).await;
    let alice = register(&hub, "alice").await;
    post_text(&hub, &alice, "of", "hello").await;
    // off (no state yet): true is 422, false changes nothing
    let r = state(&hub, &alice, "of", &op(), json!({ "if_rev": "0", "references_only": true })).await;
    assert_eq!((r.code(), code_of(&r)), (422, "feed_invalid".to_string()), "{}", r.text());
    let r = state(&hub, &alice, "of", &op(), json!({ "if_rev": "0", "references_only": false })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!((r.json()["rev"].clone(), r.json()["mode"].clone()), (json!("0"), json!("off")));
    let r = state(&hub, &alice, "of", &op(), json!({ "if_rev": "0", "references_only": "yes" })).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    // subscribed, but the call turns it off: true is 422
    subscribed(&hub, &alice, "of", json!({ "limit": 0 })).await;
    let rev = rev_of(&feed_state(&hub, &alice, "of").await);
    let r = state(&hub, &alice, "of", &op(), json!({ "if_rev": rev, "mode": "off", "references_only": true })).await;
    assert_eq!(r.code(), 422, "{}", r.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_subscription_starts_with_every_post() {
    let (_pg, _url, hub) = feed_hub("frnew", &[]).await;
    let alice = register(&hub, "alice").await;
    post_text(&hub, &alice, "nw", "hello").await;
    subscribed(&hub, &alice, "nw", json!({ "limit": 0 })).await;
    let rev = rev_of(&feed_state(&hub, &alice, "nw").await);
    let r = state(&hub, &alice, "nw", &op(), json!({ "if_rev": rev, "references_only": true })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    // subscribing again while subscribed (the edge call) leaves it alone
    subscribed(&hub, &alice, "nw", json!({ "limit": 0 })).await;
    assert_eq!(feed_state(&hub, &alice, "nw").await["references_only"], json!(true));
    // unsubscribing with the flag on works and clears it
    let r = state(&hub, &alice, "nw", &op(), json!({ "if_rev": rev, "mode": "off", "listed": false })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["references_only"], json!(false), "{}", r.text());
    let off = feed_state(&hub, &alice, "nw").await;
    assert!(off.get("references_only").is_none(), "left out while off: {off}");
    // a new subscription starts with every post
    subscribed(&hub, &alice, "nw", json!({ "limit": 0 })).await;
    assert_eq!(feed_state(&hub, &alice, "nw").await["references_only"], json!(false));
}
