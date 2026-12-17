//! Feeds core (feature `feeds`, v2.11.0; docs/v2-additions.md "Feeds";
//! client contract A1, A3 List/Resolve/Send/Read, A7). Piece A1, hand-in 1:
//! health and `max_feed_history`, admission, list, resolve, send (create on
//! first post, replies, retries, sizes, simultaneous first posts, retired
//! slugs) and `read` as ordinary paging (counts, cursors, the 256 KiB bound).

mod support;

use std::sync::Arc;

use mailhub::Hub;
use serde_json::{json, Value};
use support::feeds::*;
use support::*;

async fn resolve(hub: &Arc<Hub>, who: &Id, feed: &str) -> Resp {
    feed_get(hub, who, "/api/feeds/resolve", &[("feed_id", feed)]).await
}

async fn read_page(hub: &Arc<Hub>, who: &Id, feed: &str, cursor: Option<&str>, limit: Option<u64>) -> Value {
    let mut body = json!({ "feed_id": feed });
    if let Some(c) = cursor {
        body["cursor"] = json!(c);
    }
    if let Some(l) = limit {
        body["limit"] = json!(l);
    }
    let r = feed_read(hub, who, &op(), body).await;
    assert_eq!(r.code(), 200, "read {feed}: {}", r.text());
    r.json()
}

// ------------------------------------------------------------------ health

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn health_advertises_feeds_and_the_history_maximum() {
    let (_pg, _url, hub) = feed_hub("fdhealth", &[]).await;
    let h = Call::new("GET", "/healthz").send(&hub).await.json();
    assert!(h["features"].as_array().unwrap().contains(&json!("feeds")), "features: {}", h["features"]);
    assert_eq!(h["max_feed_history"], json!(256), "default maximum");
    drop(hub);

    let (_pg2, _url2, hub2) = feed_hub("fdhealth2", &[("HUB_MAX_FEED_HISTORY", "40")]).await;
    assert_eq!(Call::new("GET", "/healthz").send(&hub2).await.json()["max_feed_history"], json!(40));
}

#[test]
fn invalid_startup_history_maximum_is_refused() {
    for bad in ["0", "-3", "abc", "1.5"] {
        let vars: std::collections::HashMap<String, String> = [
            ("HUB_DATABASE_URL", "postgres://x@127.0.0.1/x"),
            ("HUB_DATA", "x"),
            ("HUB_MAX_FEED_HISTORY", bad),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        assert!(mailhub::Config::from_vars(&vars).is_err(), "HUB_MAX_FEED_HISTORY={bad} must be refused");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_history_maximum_overrides_and_an_invalid_one_answers_503() {
    let dir = std::env::temp_dir().join(format!("orgtree-hub-feeds-rt-{}", token_hex16()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("runtime.json");
    let path = file.to_str().unwrap().to_string();
    let (_pg, _url, hub) = feed_hub("fdruntime", &[("HUB_RUNTIME_CONFIG_FILE", &path)]).await;
    // no file: the startup value
    assert_eq!(Call::new("GET", "/healthz").send(&hub).await.json()["max_feed_history"], json!(256));
    // a file without the key: the startup value too
    std::fs::write(&file, json!({ "max_attachment_bytes": 1_000_000 }).to_string()).unwrap();
    assert_eq!(Call::new("GET", "/healthz").send(&hub).await.json()["max_feed_history"], json!(256));
    std::fs::write(&file, json!({ "max_feed_history": 3 }).to_string()).unwrap();
    assert_eq!(Call::new("GET", "/healthz").send(&hub).await.json()["max_feed_history"], json!(3));

    let a = register(&hub, "alice").await;
    for i in 0..5 {
        post_text(&hub, &a, "rt", &format!("p{i}")).await;
    }
    // the default limit is 32 or the maximum when lower
    let page = read_page(&hub, &a, "rt", None, None).await;
    assert_eq!(seqs(&page), vec![3, 4, 5]);
    // above the maximum is refused, not cut down
    let r = feed_read(&hub, &a, &op(), json!({ "feed_id": "rt", "limit": 4 })).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    assert_eq!(code_of(&r), "feed_invalid");

    for bad in [json!(0), json!("7"), json!(2.5), json!(true)] {
        std::fs::write(&file, json!({ "max_feed_history": bad }).to_string()).unwrap();
        let h = Call::new("GET", "/healthz").send(&hub).await;
        assert_eq!(h.code(), 503, "health with max_feed_history={bad}: {}", h.text());
        let r = feed_read(&hub, &a, &op(), json!({ "feed_id": "rt" })).await;
        assert_eq!(r.code(), 503, "read with max_feed_history={bad}: {}", r.text());
        assert_eq!(code_of(&r), "feed_unavailable");
    }
}

// ------------------------------------------------------------------ admission

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_needs_an_identity_the_hub_id_and_one_slug() {
    let (_pg, _url, hub) = feed_hub("fdadmit", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    // no credentials
    let r = Call::new("POST", "/api/feeds/send").json(json!({ "hub_id": hub.hub_id, "feed_id": "x", "op": op(), "body": "hi" })).send(&hub).await;
    assert_eq!(r.code(), 401, "{}", r.text());
    assert_eq!(code_of(&r), "identity_required");
    // missing hub_id
    let r = feed_post_raw(&hub, &a, "/api/feeds/send", json!({ "feed_id": "x", "op": op(), "body": "hi", "create_if_missing": true })).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    // another hub's id: refused before anything is written
    let r = feed_post(&hub, &a, "/api/feeds/send", json!({ "hub_id": "00000000-0000-4000-8000-000000000000", "feed_id": "x", "op": op(), "body": "hi", "create_if_missing": true })).await;
    assert_eq!(r.code(), 409, "{}", r.text());
    assert_eq!(code_of(&r), "feed_conflict");
    assert_eq!(r.json()["reason"], json!("hub"));
    assert_eq!(resolve(&hub, &a, "x").await.code(), 404, "the refused send created nothing");
    // two identities in the header: `slug` selects
    let both = format!("{} {}", pair(&a.0, &a.1), pair(&b.0, &b.1));
    let r = Call::new("POST", "/api/feeds/send")
        .auth(both.clone())
        .json(json!({ "hub_id": hub.hub_id, "feed_id": "x", "op": op(), "body": "hi", "create_if_missing": true }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 422, "several identities without slug: {}", r.text());
    let r = Call::new("POST", "/api/feeds/send")
        .auth(both)
        .json(json!({ "hub_id": hub.hub_id, "slug": b.0, "feed_id": "x", "op": op(), "body": "hi", "create_if_missing": true }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let page = read_page(&hub, &a, "x", None, None).await;
    assert_eq!(page["posts"][0]["from"], json!(b.0));
    // a wrong method on a feed route: the feed envelope
    let r = Call::new("DELETE", "/api/feeds/send").auth(pair(&a.0, &a.1)).send(&hub).await;
    assert_eq!(r.code(), 405, "{}", r.text());
    assert_eq!(code_of(&r), "method_not_allowed");
}

// ------------------------------------------------------------------ send and resolve

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_post_creates_the_feed_only_when_asked() {
    let (_pg, _url, hub) = feed_hub("fdcreate", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    // a lookup creates nothing
    let r = resolve(&hub, &a, "build").await;
    assert_eq!(r.code(), 404, "{}", r.text());
    assert_eq!(code_of(&r), "feed_not_found");
    // a send without create_if_missing creates nothing
    let r = feed_post(&hub, &a, "/api/feeds/send", json!({ "feed_id": "build", "op": op(), "body": "hi" })).await;
    assert_eq!(r.code(), 404, "{}", r.text());
    assert_eq!(resolve(&hub, &a, "build").await.code(), 404);
    // the confirmed first post creates it with its initial name
    let r = feed_post(&hub, &a, "/api/feeds/send", json!({ "feed_id": "build", "name": "Build updates", "create_if_missing": true, "op": "m1", "body": "Starting" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let sent = r.json();
    assert_eq!(sent["feed_id"], json!("build"));
    assert_eq!(sent["seq"], json!("1"));
    assert_eq!(sent["created"], json!(true));
    assert_eq!(sent["duplicate"], json!(false));
    assert!(sent["post_id"].as_str().is_some_and(|p| !p.is_empty()));
    assert!(sent["at"].as_str().is_some_and(|t| t.ends_with('Z')));
    // resolve: the feed, its head, its change position, the hub's time
    let head = resolve(&hub, &b, "build").await;
    assert_eq!(head.code(), 200, "{}", head.text());
    let head = head.json();
    assert_eq!(head["head"], json!("1"));
    assert!(head["changes"].as_str().is_some_and(|c| !c.is_empty()));
    assert!(head["now"].as_str().is_some());
    let feed = &head["feed"];
    assert_eq!(feed["id"], json!("build"));
    assert_eq!(feed["name"], json!("Build updates"));
    assert_eq!(feed["name_by"], json!(a.0));
    assert!(feed["name_at"].as_str().is_some());
    assert_eq!(feed["picture_at"], Value::Null);
    // a first visit: off, unlisted, zero revisions, nothing seen
    assert_eq!(feed["state"], json!({ "mode": "off", "listed": false, "rev": "0", "read_rev": "0", "last_inspected_at": null, "last_seen_post": null }));
    // a racing second "first post" joins the feed and cannot rename it
    let r = feed_post(&hub, &b, "/api/feeds/send", json!({ "feed_id": "build", "name": "Mine now", "create_if_missing": true, "op": op(), "body": "me too" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["created"], json!(false));
    assert_eq!(r.json()["seq"], json!("2"));
    assert_eq!(resolve(&hub, &a, "build").await.json()["feed"]["name"], json!("Build updates"));
    assert_eq!(resolve(&hub, &a, "build").await.json()["head"], json!("2"));
    // an invalid slug
    for bad in ["Build", "-x", "x-", "a--b", "a_b", "", &"a".repeat(65)] {
        let r = resolve(&hub, &a, bad).await;
        assert_eq!(r.code(), 422, "resolve {bad:?}: {}", r.text());
        let r = feed_post(&hub, &a, "/api/feeds/send", json!({ "feed_id": bad, "op": op(), "body": "x", "create_if_missing": true })).await;
        assert_eq!(r.code(), 422, "send {bad:?}: {}", r.text());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_first_posts_join_one_feed() {
    let (_pg, _url, hub) = feed_hub("fdrace", &[]).await;
    let mut ids = Vec::new();
    for i in 0..6 {
        ids.push(register(&hub, &format!("p{i}")).await);
    }
    let mut tasks = Vec::new();
    for who in ids.clone() {
        let hub = hub.clone();
        tasks.push(tokio::spawn(async move {
            feed_post(&hub, &who, "/api/feeds/send", json!({ "feed_id": "race", "name": format!("by {}", who.0), "create_if_missing": true, "op": op(), "body": "first" })).await
        }));
    }
    let mut created = 0;
    let mut seen = Vec::new();
    for t in tasks {
        let r = t.await.unwrap();
        assert_eq!(r.code(), 200, "{}", r.text());
        if r.json()["created"] == json!(true) {
            created += 1;
        }
        seen.push(r.json()["seq"].as_str().unwrap().parse::<u64>().unwrap());
    }
    seen.sort();
    assert_eq!(created, 1, "exactly one send created the feed");
    assert_eq!(seen, vec![1, 2, 3, 4, 5, 6], "consecutive seqs in the hub's order");
    let head = resolve(&hub, &ids[0], "race").await.json();
    assert_eq!(head["head"], json!("6"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn send_rules_replies_retries_and_sizes() {
    let dir = std::env::temp_dir().join(format!("orgtree-hub-feeds-sz-{}", token_hex16()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("runtime.json");
    std::fs::write(&file, json!({ "max_attachment_bytes": 64 }).to_string()).unwrap();
    let (_pg, _url, hub) = feed_hub("fdsend", &[("HUB_RUNTIME_CONFIG_FILE", file.to_str().unwrap())]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    let first = post_text(&hub, &a, "rules", "one").await;
    let p1 = first["post_id"].as_str().unwrap().to_string();

    // body required (no files), no NUL, a string
    for bad in [json!({}), json!({ "body": "" }), json!({ "body": "a\u{0}b" }), json!({ "body": 5 })] {
        let mut body = bad.clone();
        body["feed_id"] = json!("rules");
        body["op"] = json!(op());
        let r = feed_post(&hub, &b, "/api/feeds/send", body).await;
        assert_eq!(r.code(), 422, "{bad}: {}", r.text());
        assert_eq!(code_of(&r), "feed_invalid");
    }
    // op required and well formed
    for bad in [json!(null), json!(""), json!("has space"), json!("x".repeat(65))] {
        let r = feed_post(&hub, &b, "/api/feeds/send", json!({ "feed_id": "rules", "op": bad, "body": "x" })).await;
        assert_eq!(r.code(), 422, "op {bad}: {}", r.text());
    }
    // the hub's message limit bounds the text: 413 with max_message_bytes
    let r = feed_post(&hub, &b, "/api/feeds/send", json!({ "feed_id": "rules", "op": op(), "body": "x".repeat(65) })).await;
    assert_eq!(r.code(), 413, "{}", r.text());
    assert_eq!(code_of(&r), "feed_too_large");
    assert_eq!(r.json()["max_message_bytes"], json!(64));
    let r = feed_post(&hub, &b, "/api/feeds/send", json!({ "feed_id": "rules", "op": op(), "body": "é".repeat(32) })).await;
    assert_eq!(r.code(), 200, "64 bytes fit: {}", r.text());

    // a reply names one visible live post of the same feed
    let r = feed_post(&hub, &b, "/api/feeds/send", json!({ "feed_id": "rules", "op": op(), "body": "re", "reply_to": p1 })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let page = read_page(&hub, &a, "rules", None, None).await;
    let last = page["posts"].as_array().unwrap().last().unwrap().clone();
    assert_eq!(last["reply_to"], json!(p1));
    assert_eq!(page["posts"][0]["reply_to"], Value::Null);
    let r = feed_post(&hub, &b, "/api/feeds/send", json!({ "feed_id": "rules", "op": op(), "body": "re", "reply_to": "nope" })).await;
    assert_eq!(r.code(), 404, "{}", r.text());
    let other = post_text(&hub, &a, "elsewhere", "x").await;
    let r = feed_post(&hub, &b, "/api/feeds/send", json!({ "feed_id": "rules", "op": op(), "body": "re", "reply_to": other["post_id"] })).await;
    assert_eq!(r.code(), 404, "a parent in another feed: {}", r.text());

    // a retry with the same op and arguments answers as the first did
    let r1 = feed_post(&hub, &b, "/api/feeds/send", json!({ "feed_id": "rules", "op": "same-op", "body": "once" })).await;
    assert_eq!(r1.code(), 200, "{}", r1.text());
    let r2 = feed_post(&hub, &b, "/api/feeds/send", json!({ "feed_id": "rules", "op": "same-op", "body": "once" })).await;
    assert_eq!(r2.code(), 200, "{}", r2.text());
    assert_eq!(r2.json()["post_id"], r1.json()["post_id"]);
    assert_eq!(r2.json()["seq"], r1.json()["seq"]);
    assert_eq!(r2.json()["duplicate"], json!(true));
    assert_eq!(r1.json()["duplicate"], json!(false));
    let head = resolve(&hub, &a, "rules").await.json()["head"].clone();
    // different arguments under the same op: 409, nothing written
    let r3 = feed_post(&hub, &b, "/api/feeds/send", json!({ "feed_id": "rules", "op": "same-op", "body": "twice" })).await;
    assert_eq!(r3.code(), 409, "{}", r3.text());
    assert_eq!(r3.json()["reason"], json!("operation"));
    assert_eq!(resolve(&hub, &a, "rules").await.json()["head"], head);
    // the same op by another owner is another operation
    let r4 = feed_post(&hub, &a, "/api/feeds/send", json!({ "feed_id": "rules", "op": "same-op", "body": "twice" })).await;
    assert_eq!(r4.code(), 200, "{}", r4.text());
    assert_eq!(r4.json()["duplicate"], json!(false));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_op_kept_for_two_feeds_is_409_operation_not_a_server_error() {
    // two calls with one op for two different feeds pass `prior` under two
    // different head locks; the second receipt must answer 409, not fail
    let (_pg, _url, hub) = feed_hub("fdopkey", &[]).await;
    let a = register(&hub, "alice").await;
    let me = mailhub::feeds::admission::Account { slug: a.0.clone(), fp: mailhub::auth::fingerprint(&a.1) };
    let args = mailhub::feeds::ops::digest("send", &json!(["x"]));
    let now = mailhub::clock::now();
    let mut conn = hub.db.get().await.unwrap();
    let tx = conn.transaction().await.unwrap();
    mailhub::feeds::ops::keep(&tx, &me, "same-op", "send", "one", &args, &json!({}), now).await.unwrap();
    tx.commit().await.unwrap();
    let tx = conn.transaction().await.unwrap();
    let e = mailhub::feeds::ops::keep(&tx, &me, "same-op", "send", "two", &args, &json!({}), now).await.unwrap_err();
    let e = format!("{e:?}");
    assert!(e.contains("status: 409") && e.contains(r#""reason": String("operation")"#), "409 operation, not a database error: {e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_previous_owners_posts_are_not_the_new_owners_own() {
    let (_pg, _url, hub) = feed_hub("fdowner", &[]).await;
    let old = register(&hub, "alice").await;
    post_text(&hub, &old, "own", "by the old owner 1").await;
    post_text(&hub, &old, "own", "by the old owner 2").await;
    // the address goes to another owner
    let r = Call::new("POST", "/api/unregister").auth(pair(&old.0, &old.1)).json(json!({})).send(&hub).await;
    assert_eq!(r.code(), 200, "unregister: {}", r.text());
    let new: Id = (old.0.clone(), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&new.0, &new.1))
        .json(json!({ "slug": new.0, "org_name": "alice", "username": "alice", "kind": "person" }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "register the new owner: {}", r.text());
    let p = read_page(&hub, &new, "own", None, Some(1)).await;
    assert_eq!(p["posts"][0]["read"], json!(false), "the previous owner's post is unread for the new one: {p}");
    assert_eq!(p["more_unread"], json!(1), "{p}");
    // POSITIVE CONTROL: the new owner's own post is read
    post_text(&hub, &new, "own", "by the new owner").await;
    let p = read_page(&hub, &new, "own", None, Some(1)).await;
    assert_eq!(p["posts"][0]["read"], json!(true), "{p}");
    // the first read marked the old owner's second post: only the first is unread below
    assert_eq!(p["more_unread"], json!(1), "{p}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retired_slug_is_never_recreated() {
    let (_pg, url, hub) = feed_hub("fdretired", &[]).await;
    let a = register(&hub, "alice").await;
    post_text(&hub, &a, "old", "x").await;
    // the operator's removal (piece A3) leaves the row retired; set it here
    let sql = sql_client(&url).await;
    sql.execute("DELETE FROM feed_changes WHERE feed_n = (SELECT n FROM feeds WHERE slug = 'old')", &[]).await.unwrap();
    sql.execute("DELETE FROM feed_posts WHERE feed_n = (SELECT n FROM feeds WHERE slug = 'old')", &[]).await.unwrap();
    sql.execute("UPDATE feeds SET state = 'retired', head_seq = head_seq WHERE slug = 'old'", &[]).await.unwrap();
    let r = resolve(&hub, &a, "old").await;
    assert_eq!(r.code(), 410, "{}", r.text());
    assert_eq!(code_of(&r), "feed_gone");
    let r = feed_post(&hub, &a, "/api/feeds/send", json!({ "feed_id": "old", "op": op(), "body": "back", "create_if_missing": true })).await;
    assert_eq!(r.code(), 410, "{}", r.text());
    let r = feed_read(&hub, &a, &op(), json!({ "feed_id": "old" })).await;
    assert_eq!(r.code(), 410, "{}", r.text());
    let list = feed_get(&hub, &a, "/api/feeds", &[]).await.json();
    assert!(list["items"].as_array().unwrap().is_empty(), "a retired feed is not listed: {list}");
}

// ------------------------------------------------------------------ list

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_searches_pages_and_finds_mine() {
    let (_pg, _url, hub) = feed_hub("fdlist", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    for slug in ["build", "builder", "docs", "zeta", "bu"] {
        post_text(&hub, &a, slug, "x").await;
    }
    let r = feed_post(&hub, &a, "/api/feeds/send", json!({ "feed_id": "release", "name": "Builds Shipped", "create_if_missing": true, "op": op(), "body": "x" })).await;
    assert_eq!(r.code(), 200);
    let ids = |v: &Value| v["items"].as_array().unwrap().iter().map(|f| f["id"].as_str().unwrap().to_string()).collect::<Vec<_>>();
    // all current boards, by slug
    let all = feed_get(&hub, &b, "/api/feeds", &[]).await;
    assert_eq!(all.code(), 200, "{}", all.text());
    assert_eq!(ids(&all.json()), vec!["bu", "build", "builder", "docs", "release", "zeta"]);
    assert_eq!(all.json()["next"], Value::Null);
    // q: a slug prefix, or a display-name prefix case-insensitively
    let q = feed_get(&hub, &b, "/api/feeds", &[("q", "BU")]).await.json();
    assert_eq!(ids(&q), vec!["bu", "build", "builder", "release"]);
    let q = feed_get(&hub, &b, "/api/feeds", &[("q", "builds s")]).await.json();
    assert_eq!(ids(&q), vec!["release"]);
    // pages
    let p1 = feed_get(&hub, &b, "/api/feeds", &[("limit", "4")]).await.json();
    assert_eq!(ids(&p1), vec!["bu", "build", "builder", "docs"]);
    let next = p1["next"].as_str().expect("a continuation").to_string();
    let p2 = feed_get(&hub, &b, "/api/feeds", &[("limit", "4"), ("cursor", &next)]).await.json();
    assert_eq!(ids(&p2), vec!["release", "zeta"]);
    assert_eq!(p2["next"], Value::Null);
    // mine: listed or subscribed only (nothing yet for bob)
    let mine = feed_get(&hub, &b, "/api/feeds", &[("mine", "true")]).await.json();
    assert!(ids(&mine).is_empty(), "{mine}");
    // invalid filters and cursors: 422
    for (k, v) in [("limit", "0"), ("limit", "101"), ("limit", "x"), ("mine", "maybe"), ("cursor", "garbage!")] {
        let r = feed_get(&hub, &b, "/api/feeds", &[(k, v)]).await;
        assert_eq!(r.code(), 422, "{k}={v}: {}", r.text());
    }
    // a continuation belongs to its caller and query
    let r = feed_get(&hub, &a, "/api/feeds", &[("limit", "4"), ("cursor", &next)]).await;
    assert_eq!(r.code(), 409, "another caller's cursor: {}", r.text());
    let r = feed_get(&hub, &b, "/api/feeds", &[("limit", "4"), ("q", "d"), ("cursor", &next)]).await;
    assert_eq!(r.code(), 409, "another query's cursor: {}", r.text());
}

// ------------------------------------------------------------------ read paging

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_pages_backwards_with_counts_and_cursors() {
    let (_pg, _url, hub) = feed_hub("fdpaging", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    for i in 1..=10 {
        post_text(&hub, &a, "pg", &format!("post {i}")).await;
    }
    // the newest page, oldest first inside; no newer counts without a cursor
    let p1 = read_page(&hub, &b, "pg", None, Some(4)).await;
    assert_eq!(seqs(&p1), vec![7, 8, 9, 10]);
    assert_eq!(p1["more"], json!(6));
    assert!(p1.get("newer").is_none() && p1.get("newer_unread").is_none(), "{p1}");
    let c1 = p1["before_cursor"].as_str().expect("before_cursor while more > 0").to_string();
    let post = &p1["posts"][0];
    assert_eq!(post["feed_id"], json!("pg"));
    assert_eq!(post["from"], json!(a.0));
    assert!(post["author_ref"].as_str().is_some_and(|r| !r.is_empty() && r != a.0));
    assert_eq!(post["body"], json!("post 7"));
    assert_eq!(post["files"], json!([]));
    assert_eq!(post["reactions"], json!([]));
    // positioned: strictly older, newer counts present
    let p2 = read_page(&hub, &b, "pg", Some(&c1), Some(4)).await;
    assert_eq!(seqs(&p2), vec![3, 4, 5, 6]);
    assert_eq!(p2["more"], json!(2));
    assert_eq!(p2["newer"], json!(4));
    assert!(p2.get("newer_unread").is_some(), "newer_unread comes with newer: {p2}");
    let c2 = p2["before_cursor"].as_str().unwrap().to_string();
    // new arrivals raise newer but never shift the boundary
    post_text(&hub, &a, "pg", "post 11").await;
    let p3 = read_page(&hub, &b, "pg", Some(&c2), Some(4)).await;
    assert_eq!(seqs(&p3), vec![1, 2]);
    assert_eq!(p3["more"], json!(0));
    assert_eq!(p3["newer"], json!(9));
    assert!(p3.get("before_cursor").is_none(), "no cursor when more is 0: {p3}");
    // the same cursor again reads the same page
    assert_eq!(seqs(&read_page(&hub, &b, "pg", Some(&c1), Some(4)).await), vec![3, 4, 5, 6]);
    // default limit is 32
    assert_eq!(seqs(&read_page(&hub, &b, "pg", None, None).await).len(), 11);

    // limits, types, extra selectors, malformed cursors: 422
    for bad in [json!({ "limit": 0 }), json!({ "limit": 257 }), json!({ "limit": "4" }), json!({ "cursor": 5 }), json!({ "cursor": "zz" }), json!({ "unread_only": "yes" }), json!({ "post_id": "x" })] {
        let mut body = bad.clone();
        body["feed_id"] = json!("pg");
        let r = feed_read(&hub, &b, &op(), body).await;
        assert_eq!(r.code(), 422, "{bad}: {}", r.text());
    }
    // a read needs its Idempotency-Key (clarification K16, as corrected)
    let r = Call::new("POST", "/api/feeds/read").auth(pair(&b.0, &b.1)).json(with_selector(&hub, &b, json!({ "feed_id": "pg", "limit": 2 }))).send(&hub).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    for bad in ["", "has space", &"k".repeat(65)] {
        let r = feed_read(&hub, &b, bad, json!({ "feed_id": "pg" })).await;
        assert_eq!(r.code(), 422, "Idempotency-Key {bad:?}: {}", r.text());
    }
    // a missing feed
    let r = feed_read(&hub, &b, &op(), json!({ "feed_id": "nothing" })).await;
    assert_eq!(r.code(), 404, "{}", r.text());
    // a cursor is bound to its account and feed
    let r = feed_read(&hub, &a, &op(), json!({ "feed_id": "pg", "cursor": c1 })).await;
    assert_eq!(r.code(), 409, "another account's cursor: {}", r.text());
    assert_eq!(r.json()["reason"], json!("scope"));
    post_text(&hub, &a, "pg2", "x").await;
    let r = feed_read(&hub, &b, &op(), json!({ "feed_id": "pg2", "cursor": c1 })).await;
    assert_eq!(r.code(), 409, "another feed's cursor: {}", r.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_page_ends_early_at_the_size_bound_without_skipping() {
    let (_pg, url, hub) = feed_hub("fdbytes", &[]).await;
    let a = register(&hub, "alice").await;
    // 60 KB each, whole (64 KiB or less): four fit in 256 KiB, a fifth does not
    for i in 1..=6 {
        post_text(&hub, &a, "big", &format!("{i}{}", "x".repeat(60_000))).await;
    }
    let p1 = read_page(&hub, &a, "big", None, Some(6)).await;
    assert_eq!(seqs(&p1), vec![3, 4, 5, 6]);
    assert_eq!(p1["more"], json!(2));
    assert_eq!(p1["posts"][0]["body"].as_str().unwrap().len(), 60_001, "whole");
    assert!(p1["posts"][0].get("body_bytes").is_none());
    let c = p1["before_cursor"].as_str().unwrap().to_string();
    let p2 = read_page(&hub, &a, "big", Some(&c), Some(6)).await;
    assert_eq!(seqs(&p2), vec![1, 2]);
    assert!(p2.get("before_cursor").is_none());
    // one post whose encoding alone passes the bound comes whole on its own page
    // (64 KiB of control characters, six bytes each in JSON)
    post_text(&hub, &a, "huge", &"\u{1}".repeat(65_536)).await;
    post_text(&hub, &a, "huge", "small").await;
    let p = read_page(&hub, &a, "huge", None, Some(5)).await;
    assert_eq!(seqs(&p), vec![2]);
    let c = p["before_cursor"].as_str().unwrap().to_string();
    let p = read_page(&hub, &a, "huge", Some(&c), Some(5)).await;
    assert_eq!(seqs(&p), vec![1]);
    assert_eq!(p["posts"][0]["body"].as_str().unwrap().len(), 65_536);
    // a long text (stored by the files piece, A3) comes as its preview and
    // its size (clarification P1); here the stored row is written directly
    let sql = sql_client(&url).await;
    post_text(&hub, &a, "long", "short for now").await;
    sql.execute("UPDATE feed_posts SET body = repeat('é', 20000), body_bytes = 100000 WHERE feed_n = (SELECT n FROM feeds WHERE slug = 'long')", &[]).await.unwrap();
    let p = read_page(&hub, &a, "long", None, None).await;
    let post = &p["posts"][0];
    assert_eq!(post["body"].as_str().unwrap().chars().count(), 20_000);
    assert_eq!(post["body_bytes"], json!("100000"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removals_leave_the_shared_counts_and_blocks_only_the_reader_view() {
    let (_pg, _url, hub) = feed_hub("fdcounts", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    let c = register(&hub, "carol").await;
    // 1..12: carol writes 3, 6, 9, 12; alice the rest
    for i in 1..=12 {
        let who = if i % 3 == 0 { &c } else { &a };
        post_text(&hub, who, "cnt", &format!("p{i}")).await;
    }
    // withdraw 2 and 11 through the removal helper (piece A3's path)
    {
        let mut conn = hub.db.get().await.unwrap();
        let tx = conn.transaction().await.unwrap();
        let n: i64 = tx.query_one("SELECT n FROM feeds WHERE slug = 'cnt' FOR UPDATE", &[]).await.unwrap().get(0);
        for s in [2i64, 11] {
            tx.execute("UPDATE feed_posts SET removed_at = now(), body = '' WHERE feed_n = $1 AND seq = $2", &[&n, &s]).await.unwrap();
            mailhub::feeds::counts::add_removal(&tx, n, s).await.unwrap();
        }
        tx.commit().await.unwrap();
    }
    // bob blocks carol: bob no longer sees carol's posts; alice still does
    block(&hub, &b, &c.0).await;
    let pa = read_page(&hub, &a, "cnt", None, Some(3)).await;
    assert_eq!(seqs(&pa), vec![9, 10, 12]);
    assert_eq!(pa["more"], json!(7), "8 older, less the removal of 2");
    let pb = read_page(&hub, &b, "cnt", None, Some(3)).await;
    assert_eq!(seqs(&pb), vec![7, 8, 10]);
    // `more` is shared and unfiltered: 6 older than 7, less removal 2, carol's 3 and 6 still counted
    assert_eq!(pb["more"], json!(5));
    let cb = pb["before_cursor"].as_str().unwrap().to_string();
    let pb2 = read_page(&hub, &b, "cnt", Some(&cb), Some(2)).await;
    assert_eq!(seqs(&pb2), vec![4, 5]);
    assert_eq!(pb2["more"], json!(2), "1 and 3 older (2 removed; carol's 3 counted)");
    // newer: 12 - 5 = 7 newer than 5, less removal 11, carol's 6, 9, 12 counted
    assert_eq!(pb2["newer"], json!(6));
    // carol is blocked by bob; she does not see bob's posts either way (none here), but sees her own
    let pc = read_page(&hub, &c, "cnt", None, Some(2)).await;
    assert_eq!(seqs(&pc), vec![10, 12]);
    // a visibility change invalidates the reader's cursors
    let r = Call::new("POST", "/api/blocks").auth(pair(&b.0, &b.1)).json(json!({ "address": c.0, "blocked": false })).send(&hub).await;
    assert_eq!(r.code(), 200);
    let r = feed_read(&hub, &b, &op(), json!({ "feed_id": "cnt", "cursor": cb })).await;
    assert_eq!(r.code(), 409, "{}", r.text());
    assert_eq!(r.json()["reason"], json!("scope"));
}
