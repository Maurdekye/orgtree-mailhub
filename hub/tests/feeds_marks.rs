//! Feeds read marks (feature `feeds`, v2.11.0; docs/v2-additions.md
//! "Feeds"; client contract A3 Read and Send, A4 Mark read; clarifications
//! K9, K13, K35, P5, P7). Piece A1, hand-in 2: `read` marks exactly what it
//! returns and replays a retry, `unread_only` and `unread_cursor`,
//! `mark_read` (ids, through, inspected), the caller's position,
//! `read_state`, and `send` with `unread` and `return_unread`.

mod support;

use std::sync::Arc;

use mailhub::Hub;
use serde_json::{json, Value};
use support::feeds::*;
use support::*;

async fn read_with(hub: &Arc<Hub>, who: &Id, key: &str, body: Value) -> Value {
    let r = feed_read(hub, who, key, body).await;
    assert_eq!(r.code(), 200, "read: {}", r.text());
    r.json()
}

async fn mark(hub: &Arc<Hub>, who: &Id, body: Value) -> Resp {
    feed_post(hub, who, "/api/feeds/mark_read", body).await
}

async fn marked(hub: &Arc<Hub>, who: &Id, mut body: Value) -> Value {
    body["op"] = json!(op());
    let r = mark(hub, who, body).await;
    assert_eq!(r.code(), 200, "mark_read: {}", r.text());
    r.json()
}

async fn read_state(hub: &Arc<Hub>, who: &Id, feed: &str, extra: &[(&str, &str)]) -> Resp {
    let mut q = vec![("feed_id", feed)];
    q.extend_from_slice(extra);
    feed_get(hub, who, "/api/feeds/read_state", &q).await
}

async fn marks_of(hub: &Arc<Hub>, who: &Id, feed: &str) -> Value {
    let r = read_state(hub, who, feed, &[]).await;
    assert_eq!(r.code(), 200, "read_state: {}", r.text());
    let v = r.json();
    json!({ "read_through": v["read_through"], "runs": v["runs"] })
}

async fn state_of(hub: &Arc<Hub>, who: &Id, feed: &str) -> Value {
    let r = feed_get(hub, who, "/api/feeds/resolve", &[("feed_id", feed)]).await;
    assert_eq!(r.code(), 200, "resolve: {}", r.text());
    r.json()["feed"]["state"].clone()
}

/// Post `n` texts as `who` to `feed`; their ids, by seq (index 0 is seq 1).
async fn posts(hub: &Arc<Hub>, who: &Id, feed: &str, n: usize) -> Vec<String> {
    let mut ids = Vec::new();
    for i in 1..=n {
        ids.push(post_text(hub, who, feed, &format!("post {i}")).await["post_id"].as_str().unwrap().to_string());
    }
    ids
}

fn flags(page: &Value) -> Vec<bool> {
    page["posts"].as_array().unwrap().iter().map(|p| p["read"].as_bool().unwrap()).collect()
}

// ------------------------------------------------------------------ read marks

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_marks_exactly_what_it_returns_and_a_retry_replays_it() {
    let (_pg, _url, hub) = feed_hub("fmread", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    let ids = posts(&hub, &a, "rm", 6).await;
    let p = read_with(&hub, &b, "k1", json!({ "feed_id": "rm", "limit": 3 })).await;
    assert_eq!(seqs(&p), vec![4, 5, 6]);
    assert_eq!(flags(&p), vec![false, false, false], "the state before this read: {p}");
    assert_eq!(p["more_unread"], json!(3));
    assert_eq!(marks_of(&hub, &b, "rm").await, json!({ "read_through": "0", "runs": [["4", "6"]] }), "exactly the returned posts");
    // a second read sees them read
    let again = read_with(&hub, &b, &op(), json!({ "feed_id": "rm", "limit": 3 })).await;
    assert_eq!(flags(&again), vec![true, true, true]);
    // a retry replays the first selection with its pre-read flags, and reads no second batch
    let retry = read_with(&hub, &b, "k1", json!({ "feed_id": "rm", "limit": 3 })).await;
    assert_eq!(seqs(&retry), vec![4, 5, 6]);
    assert_eq!(flags(&retry), vec![false, false, false], "P5: the flags as they were: {retry}");
    assert_eq!(retry["more_unread"], json!(3), "fresh counts");
    assert_eq!(marks_of(&hub, &b, "rm").await, json!({ "read_through": "0", "runs": [["4", "6"]] }));
    // the same key for a different read: 409 operation
    let r = feed_read(&hub, &b, "k1", json!({ "feed_id": "rm", "limit": 2 })).await;
    assert_eq!(r.code(), 409, "{}", r.text());
    assert_eq!(r.json()["reason"], json!("operation"));
    // K35: the newest page moved the position; read sets no visit
    let s = state_of(&hub, &b, "rm").await;
    assert_eq!(s["last_seen_post"], json!(ids[5]));
    assert_eq!(s["last_inspected_at"], Value::Null, "read alone sets no visit: {s}");
    // an older page marks its posts and leaves the position where it was
    let c = p["before_cursor"].as_str().unwrap().to_string();
    let older = read_with(&hub, &b, &op(), json!({ "feed_id": "rm", "cursor": c, "limit": 3 })).await;
    assert_eq!(seqs(&older), vec![1, 2, 3]);
    assert_eq!(marks_of(&hub, &b, "rm").await, json!({ "read_through": "6", "runs": [] }));
    assert_eq!(state_of(&hub, &b, "rm").await["last_seen_post"], json!(ids[5]), "never backwards");
    // K35: after a read, inspected alone on a feed with posts records the
    // visit, keeps the position and raises read_rev
    let before = state_of(&hub, &b, "rm").await;
    let v = marked(&hub, &b, json!({ "feed_id": "rm", "inspected": true })).await;
    assert!(v["last_inspected_at"].as_str().is_some(), "{v}");
    assert_eq!(v["last_seen_post"], json!(ids[5]), "inspected alone keeps the position");
    let rev = |x: &Value| x["read_rev"].as_str().unwrap().parse::<u64>().unwrap();
    assert!(rev(&v) > rev(&before), "{v} vs {before}");
    let after = state_of(&hub, &b, "rm").await;
    assert_eq!((after["last_inspected_at"].clone(), after["last_seen_post"].clone()), (v["last_inspected_at"].clone(), json!(ids[5])));
    // the author's own posts are read for it, and an empty unread result is exactly this
    let own = read_with(&hub, &a, &op(), json!({ "feed_id": "rm", "unread_only": true })).await;
    assert_eq!(own, json!({ "posts": [], "more_unread": 0, "more": 0 }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unread_only_pages_backwards_through_the_unread_posts() {
    // contract A3 "Unread only": only 4, 8 and 10 unread out of ten
    let (_pg, _url, hub) = feed_hub("fmunread", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    let ids = posts(&hub, &a, "uo", 10).await;
    let read: Vec<String> = [1, 2, 3, 5, 6, 7, 9].iter().map(|s| ids[s - 1].clone()).collect();
    marked(&hub, &b, json!({ "feed_id": "uo", "ids": read })).await;
    let p1 = read_with(&hub, &b, &op(), json!({ "feed_id": "uo", "unread_only": true, "limit": 2 })).await;
    assert_eq!(seqs(&p1), vec![8, 10]);
    assert_eq!((p1["more"].clone(), p1["more_unread"].clone()), (json!(7), json!(1)), "{p1}");
    assert!(p1.get("unread_cursor").is_none() && p1.get("newer").is_none(), "{p1}");
    let c1 = p1["before_cursor"].as_str().expect("a cursor").to_string();
    let p2 = read_with(&hub, &b, &op(), json!({ "feed_id": "uo", "unread_only": true, "limit": 2, "cursor": c1 })).await;
    assert_eq!(seqs(&p2), vec![4]);
    assert_eq!(
        (p2["more"].clone(), p2["more_unread"].clone(), p2["newer"].clone(), p2["newer_unread"].clone()),
        (json!(3), json!(0), json!(6), json!(0)),
        "{p2}"
    );
    // nothing unread is left behind: an empty page and no continuation
    let c2 = p2["before_cursor"].as_str().expect("more > 0 still gives a cursor").to_string();
    let p3 = read_with(&hub, &b, &op(), json!({ "feed_id": "uo", "unread_only": true, "cursor": c2 })).await;
    assert_eq!(seqs(&p3), Vec::<u64>::new());
    assert!(p3.get("before_cursor").is_none(), "{p3}");
    assert_eq!(marks_of(&hub, &b, "uo").await, json!({ "read_through": "10", "runs": [] }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unread_cursor_skips_to_the_nearest_older_unread_post() {
    let (_pg, _url, hub) = feed_hub("fmskip", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    let c = register(&hub, "carol").await;
    let ids = posts(&hub, &a, "sk", 12).await;
    // bob has read 8 and 9; 1 to 7 and 10 to 12 are unread
    marked(&hub, &b, json!({ "feed_id": "sk", "ids": [ids[7], ids[8]] })).await;
    let p = read_with(&hub, &b, &op(), json!({ "feed_id": "sk", "limit": 3 })).await;
    assert_eq!(seqs(&p), vec![10, 11, 12]);
    assert_eq!(p["more_unread"], json!(7));
    let u = p["unread_cursor"].as_str().expect("9 is read, 7 the nearest older unread").to_string();
    let b9 = p["before_cursor"].as_str().unwrap().to_string();
    let skip = read_with(&hub, &b, &op(), json!({ "feed_id": "sk", "cursor": u, "limit": 3 })).await;
    assert_eq!(seqs(&skip), vec![5, 6, 7], "an ordinary page whose newest is 7: {skip}");
    assert_eq!((skip["newer"].clone(), skip["newer_unread"].clone()), (json!(5), json!(0)), "{skip}");
    // 8 and 9 stay reachable through the earlier before_cursor
    assert_eq!(seqs(&read_with(&hub, &b, &op(), json!({ "feed_id": "sk", "cursor": b9, "limit": 2 })).await), vec![8, 9]);
    // POSITIVE CONTROL: when the post just behind the page is unread, no shortcut
    let pc = read_with(&hub, &c, &op(), json!({ "feed_id": "sk", "limit": 3 })).await;
    assert!(pc.get("unread_cursor").is_none(), "{pc}");
    assert!(pc.get("before_cursor").is_some());
    // never on unread_only
    let uo = read_with(&hub, &c, &op(), json!({ "feed_id": "sk", "unread_only": true, "limit": 2 })).await;
    assert!(uo.get("unread_cursor").is_none(), "{uo}");
}

// ------------------------------------------------------------------ mark_read

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mark_read_by_ids_through_and_inspected() {
    let (_pg, _url, hub) = feed_hub("fmmark", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    let c = register(&hub, "carol").await;
    let mut ids = posts(&hub, &a, "mk", 2).await;
    ids.push(post_text(&hub, &c, "mk", "carol 3").await["post_id"].as_str().unwrap().to_string());
    ids.extend(posts(&hub, &a, "mk", 2).await);
    // malformed: K9 and the shapes
    for bad in [
        json!({ "feed_id": "mk" }),
        json!({ "feed_id": "mk", "inspected": false }),
        json!({ "feed_id": "mk", "ids": [] }),
        json!({ "feed_id": "mk", "ids": (0..101).map(|i| format!("p{i}")).collect::<Vec<_>>() }),
        json!({ "feed_id": "mk", "through": 5 }),
        json!({ "feed_id": "mk", "through": "x5" }),
        json!({ "feed_id": "mk", "through": "6" }),
        json!({ "feed_id": "mk", "inspected": true, "cursor": "B1" }),
    ] {
        let mut body = bad.clone();
        body["op"] = json!(op());
        let r = mark(&hub, &b, body).await;
        assert_eq!(r.code(), 422, "{bad}: {}", r.text());
        assert_eq!(code_of(&r), "feed_invalid");
    }
    let mut no_op = json!({ "feed_id": "mk", "ids": [ids[0]] });
    assert_eq!(mark(&hub, &b, no_op.clone()).await.code(), 422, "op is required");
    // K46: ids alone that the caller sees none of: 404
    block(&hub, &b, &c.0).await;
    no_op["op"] = json!(op());
    no_op["ids"] = json!([ids[2]]);
    assert_eq!(mark(&hub, &b, no_op.clone()).await.code(), 404, "carol's post alone, hidden from bob");
    no_op["op"] = json!(op());
    no_op["ids"] = json!(["pnosuchpost"]);
    assert_eq!(mark(&hub, &b, no_op).await.code(), 404);
    // through 5 with carol hidden: 1, 2, 4, 5 read, 3 stays a hole (K13)
    let r = mark(&hub, &b, json!({ "feed_id": "mk", "op": "t1", "through": "5" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let receipt = r.json();
    assert_eq!(receipt["feed_id"], json!("mk"));
    assert_eq!(receipt["last_seen_post"], json!(ids[4]), "K35: through moves the position");
    assert_eq!(receipt["last_inspected_at"], Value::Null);
    assert_eq!(receipt["duplicate"], json!(false));
    assert_eq!(marks_of(&hub, &b, "mk").await, json!({ "read_through": "2", "runs": [["4", "5"]] }));
    // a retry moves nothing; the same op for different marks is 409
    let again = mark(&hub, &b, json!({ "feed_id": "mk", "op": "t1", "through": "5" })).await.json();
    assert_eq!((again["duplicate"].clone(), again["read_rev"].clone()), (json!(true), receipt["read_rev"].clone()));
    let r = mark(&hub, &b, json!({ "feed_id": "mk", "op": "t1", "through": "4" })).await;
    assert_eq!((r.code(), r.json()["reason"].clone()), (409, json!("operation")));
    // the block lifted: exactly carol's post is unread
    let r = Call::new("POST", "/api/blocks").auth(pair(&b.0, &b.1)).json(json!({ "address": c.0, "blocked": false })).send(&hub).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let p = read_with(&hub, &b, &op(), json!({ "feed_id": "mk", "unread_only": true })).await;
    assert_eq!(seqs(&p), vec![3], "{p}");
    // inspected alone records the visit and keeps the position
    let v = marked(&hub, &b, json!({ "feed_id": "mk", "inspected": true })).await;
    assert!(v["last_inspected_at"].as_str().is_some(), "{v}");
    assert_eq!(v["last_seen_post"], json!(ids[4]));
    assert!(v["read_rev"].as_str().unwrap().parse::<u64>().unwrap() > receipt["read_rev"].as_str().unwrap().parse::<u64>().unwrap());
    // ids and through together are a union
    let d = register(&hub, "dave").await;
    let u = marked(&hub, &d, json!({ "feed_id": "mk", "ids": [ids[4]], "through": "2" })).await;
    assert_eq!(u["last_seen_post"], json!(ids[4]));
    assert_eq!(marks_of(&hub, &d, "mk").await, json!({ "read_through": "2", "runs": [["5", "5"]] }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mark_read_skips_the_ids_it_cannot_show() {
    let (_pg, url, hub) = feed_hub("fmskip", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    let c = register(&hub, "carol").await;
    let ids = posts(&hub, &a, "sk", 3).await;
    let carol = post_text(&hub, &c, "sk", "carol 4").await["post_id"].as_str().unwrap().to_string();
    // K46: a batch with one withdrawn post (and an unknown id) marks the others
    let sql = sql_client(&url).await;
    sql.execute("UPDATE feed_posts SET removed_at = now() WHERE id = $1", &[&ids[1]]).await.unwrap();
    let v = marked(&hub, &b, json!({ "feed_id": "sk", "ids": [ids[0], ids[1], ids[2], "pnosuchpost"] })).await;
    assert_eq!(v["last_seen_post"], json!(ids[2]), "{v}");
    assert_eq!(marks_of(&hub, &b, "sk").await, json!({ "read_through": "3", "runs": [] }), "1 and 3 marked; 2, withdrawn, folds");
    // ids the caller sees none of, with inspected: the visit, and nothing marked
    block(&hub, &b, &c.0).await;
    let v = marked(&hub, &b, json!({ "feed_id": "sk", "ids": [carol], "inspected": true })).await;
    assert!(v["last_inspected_at"].as_str().is_some(), "{v}");
    assert_eq!(marks_of(&hub, &b, "sk").await, json!({ "read_through": "3", "runs": [] }), "carol's post stays unread");
    // ids alone, none visible: 404
    let r = mark(&hub, &b, json!({ "feed_id": "sk", "op": op(), "ids": [carol, ids[1]] })).await;
    assert_eq!(r.code(), 404, "{}", r.text());
    assert_eq!(code_of(&r), "feed_not_found");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fold_over_runs_it_did_not_load_leaves_no_overlap() {
    let (_pg, url, hub) = feed_hub("fmover", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    let ids = posts(&hub, &a, "ov", 48).await;
    let pick = |seqs: &[usize]| seqs.iter().map(|s| ids[s - 1].clone()).collect::<Vec<_>>();
    marked(&hub, &b, json!({ "feed_id": "ov", "ids": pick(&[1, 2, 3, 4, 6, 10, 11, 12, 20, 21, 22, 40, 41, 42, 43, 44, 45]) })).await;
    assert_eq!(
        marks_of(&hub, &b, "ov").await,
        json!({ "read_through": "4", "runs": [["6", "6"], ["10", "12"], ["20", "22"], ["40", "45"]] })
    );
    // 7 to 39 withdrawn; 5, 46 and 47 stay unread
    let sql = sql_client(&url).await;
    sql.execute("UPDATE feed_posts SET removed_at = now() WHERE feed_n = (SELECT n FROM feeds WHERE slug = 'ov') AND seq BETWEEN 7 AND 39", &[])
        .await
        .unwrap();
    // marking 48 folds 6 to 45 into one run, the runs it didn't read included
    marked(&hub, &b, json!({ "feed_id": "ov", "ids": pick(&[48]) })).await;
    assert_eq!(marks_of(&hub, &b, "ov").await, json!({ "read_through": "4", "runs": [["6", "45"], ["48", "48"]] }), "P7: no overlapping runs");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removed_numbers_fold_on_the_next_mark() {
    let (_pg, url, hub) = feed_hub("fmfold", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    let ids = posts(&hub, &a, "fd", 5).await;
    marked(&hub, &b, json!({ "feed_id": "fd", "ids": [ids[0], ids[1], ids[2], ids[4]] })).await;
    assert_eq!(marks_of(&hub, &b, "fd").await, json!({ "read_through": "3", "runs": [["5", "5"]] }));
    // post 4 is withdrawn (the remove route is piece A3's; written directly here)
    let sql = sql_client(&url).await;
    sql.execute("UPDATE feed_posts SET removed_at = now() WHERE id = $1", &[&ids[3]]).await.unwrap();
    // K13: it folds when the account next marks
    marked(&hub, &b, json!({ "feed_id": "fd", "inspected": true })).await;
    assert_eq!(marks_of(&hub, &b, "fd").await, json!({ "read_through": "5", "runs": [] }));
    // on an empty feed inspected alone is allowed and leaves the position null
    let only = posts(&hub, &a, "em", 1).await;
    sql.execute("UPDATE feed_posts SET removed_at = now() WHERE id = $1", &[&only[0]]).await.unwrap();
    let v = marked(&hub, &b, json!({ "feed_id": "em", "inspected": true })).await;
    assert!(v["last_inspected_at"].as_str().is_some(), "{v}");
    assert_eq!(v["last_seen_post"], Value::Null);
}

// ------------------------------------------------------------------ read_state

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_state_pages_the_exact_marks_and_restarts_on_a_change() {
    let (_pg, _url, hub) = feed_hub("fmstate", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    let c = register(&hub, "carol").await;
    let ids = posts(&hub, &a, "rs", 14).await;
    // no record at all
    let r = read_state(&hub, &c, "rs", &[]).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json(), json!({ "read_rev": "0", "read_through": "0", "runs": [], "next": null }));
    assert_eq!(r.headers.get("cache-control").map(|v| v.to_str().unwrap().to_string()), Some("private, no-store".to_string()));
    // P7's case: prefix 4, runs 9 to 10 and 13 to 14, limit 1
    let pick = |s: &[usize]| s.iter().map(|s| ids[s - 1].clone()).collect::<Vec<_>>();
    marked(&hub, &b, json!({ "feed_id": "rs", "ids": pick(&[1, 2, 3, 4, 9, 10, 13, 14]) })).await;
    let first = read_state(&hub, &b, "rs", &[("limit", "1")]).await.json();
    assert_eq!((first["read_through"].clone(), first["runs"].clone()), (json!("4"), json!([["9", "10"]])), "{first}");
    let next = first["next"].as_str().expect("a next page").to_string();
    // a second device marks 5 to 8 between the pages
    marked(&hub, &b, json!({ "feed_id": "rs", "ids": pick(&[5, 6, 7, 8]) })).await;
    let r = read_state(&hub, &b, "rs", &[("limit", "1"), ("after", &next)]).await;
    assert_eq!(r.code(), 409, "{}", r.text());
    assert_eq!(r.json()["reason"], json!("revision"));
    let now = read_state(&hub, &b, "rs", &[]).await.json();
    assert_eq!(r.json()["read_rev"], now["read_rev"], "the 409 names the current read_rev");
    assert_eq!((now["read_through"].clone(), now["runs"].clone(), now["next"].clone()), (json!("10"), json!([["13", "14"]]), Value::Null));
    // without a change the pages chain to the end, with the same revision
    let p1 = read_state(&hub, &b, "rs", &[("limit", "1")]).await.json();
    assert_eq!(p1["next"], Value::Null, "one run, one page: {p1}");
    // bad input and another account's continuation
    for (k, v) in [("limit", "0"), ("limit", "101"), ("limit", "x"), ("after", "garbage")] {
        assert_eq!(read_state(&hub, &b, "rs", &[(k, v)]).await.code(), 422, "{k}={v}");
    }
    let r = read_state(&hub, &c, "rs", &[("after", &next)]).await;
    assert_eq!((r.code(), r.json()["reason"].clone()), (409, json!("scope")));
    assert_eq!(read_state(&hub, &b, "nosuch", &[]).await.code(), 404);
}

// ------------------------------------------------------------------ send

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inspecting_sender_learns_what_it_missed() {
    let (_pg, _url, hub) = feed_hub("fmsend", &[("HUB_MAX_FEED_HISTORY", "2")]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    posts(&hub, &a, "sx", 5).await;
    // the plain count, marking nothing
    let r = feed_post(&hub, &b, "/api/feeds/send", json!({ "feed_id": "sx", "op": op(), "body": "hi" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["unread"], json!(5), "{}", r.text());
    assert!(r.json().get("posts").is_none());
    assert_eq!(marks_of(&hub, &b, "sx").await, json!({ "read_through": "0", "runs": [] }));
    // return_unread: the newest up to the hub's maximum, marked; the rest counted
    let body = json!({ "feed_id": "sx", "op": "ru1", "body": "again", "return_unread": true });
    let r = feed_post(&hub, &b, "/api/feeds/send", body.clone()).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let sent = r.json();
    assert_eq!(seqs(&sent), vec![4, 5]);
    assert_eq!(flags(&sent), vec![false, false]);
    assert_eq!((sent["more_unread"].clone(), sent["more"].clone()), (json!(3), json!(3)), "{sent}");
    assert!(sent.get("unread").is_none() && sent.get("before_cursor").is_none(), "{sent}");
    assert_eq!(marks_of(&hub, &b, "sx").await, json!({ "read_through": "0", "runs": [["4", "5"]] }), "exactly the returned posts");
    // a retry replays the selection, no second batch
    let again = feed_post(&hub, &b, "/api/feeds/send", body).await.json();
    assert_eq!((again["duplicate"].clone(), again["post_id"].clone()), (json!(true), sent["post_id"].clone()));
    assert_eq!(seqs(&again), vec![4, 5]);
    assert_eq!(flags(&again), vec![false, false]);
    assert_eq!(again["more_unread"], json!(3));
    // the plain count again: what is left
    let r = feed_post(&hub, &b, "/api/feeds/send", json!({ "feed_id": "sx", "op": op(), "body": "third" })).await.json();
    assert_eq!(r["unread"], json!(3));
    // a first post on a new feed with return_unread
    let r = feed_post(&hub, &b, "/api/feeds/send", json!({ "feed_id": "fresh", "op": op(), "body": "first", "create_if_missing": true, "return_unread": true })).await.json();
    assert_eq!((r["posts"].clone(), r["more_unread"].clone(), r["more"].clone()), (json!([]), json!(0), json!(0)), "{r}");
}
