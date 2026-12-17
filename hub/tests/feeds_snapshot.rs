//! Feeds core (feature `feeds`, v2.11.0; client contract A2): one answer is
//! one snapshot. A post that commits while a `read` is being answered is in
//! none of its counts, or in all of them. Needs the test hook of feature
//! `test-clock` (feeds::page::test_hook):
//!
//!     HUB_TEST_PG=<folder> cargo test --features test-clock --test feeds_snapshot

#![cfg(feature = "test-clock")]

mod support;

use std::sync::Arc;

use serde_json::{json, Value};
use support::feeds::*;
use tokio::sync::Notify;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_post_committed_during_a_read_is_in_none_of_its_counts() {
    let (_pg, _url, hub) = feed_hub("fdsnap", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    for i in 1..=6 {
        post_text(&hub, &a, "snap", &format!("post {i}")).await;
    }
    let p1 = feed_read(&hub, &b, &op(), json!({ "feed_id": "snap", "limit": 3 })).await.json();
    let c1 = p1["before_cursor"].as_str().expect("a cursor").to_string();
    // a positioned read pauses after its first statement; alice posts meanwhile
    let (reached, go) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    mailhub::feeds::page::test_hook::arm("snap", reached.clone(), go.clone());
    let reader = {
        let (hub, b) = (hub.clone(), b.clone());
        tokio::spawn(async move { feed_read(&hub, &b, &op(), json!({ "feed_id": "snap", "cursor": c1, "limit": 3 })).await })
    };
    reached.notified().await;
    post_text(&hub, &a, "snap", "post 7, during the read").await;
    go.notify_one();
    let r = reader.await.unwrap();
    assert_eq!(r.code(), 200, "{}", r.text());
    let p = r.json();
    assert_eq!(seqs(&p), vec![1, 2, 3]);
    // the newer posts as of one snapshot: 4, 5, 6 (read by the first page),
    // and 7 in neither count
    assert_eq!((p["newer"].clone(), p["newer_unread"].clone()), (json!(3), json!(0)), "one snapshot: {p}");
    // the next read sees it in both
    let again = feed_read(&hub, &b, &op(), json!({ "feed_id": "snap", "cursor": p1["before_cursor"], "limit": 3 })).await.json();
    assert_eq!((again["newer"].clone(), again["newer_unread"].clone()), (json!(4), json!(1)), "{again}");
}

/// Two reads of one account that overlap: the first is held after its
/// first statement while the second commits its marks.
async fn overlapping(hub: &Arc<mailhub::Hub>, who: &Id, feed: &str, first_key: &str, second_key: &str) -> (Value, Value) {
    let (reached, go) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    mailhub::feeds::page::test_hook::arm(feed, reached.clone(), go.clone());
    let first = {
        let (hub, who, feed, key) = (hub.clone(), who.clone(), feed.to_string(), first_key.to_string());
        tokio::spawn(async move { feed_read(&hub, &who, &key, json!({ "feed_id": feed, "limit": 3 })).await })
    };
    reached.notified().await;
    let second = feed_read(hub, who, second_key, json!({ "feed_id": feed, "limit": 3 })).await;
    go.notify_one();
    let first = first.await.unwrap();
    assert_eq!(first.code(), 200, "the held read: {}", first.text());
    assert_eq!(second.code(), 200, "the other read: {}", second.text());
    (first.json(), second.json())
}

fn flags(page: &Value) -> Vec<bool> {
    page["posts"].as_array().unwrap().iter().map(|p| p["read"].as_bool().unwrap()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_overlapping_reads_with_one_key_answer_the_same_selection() {
    let (_pg, _url, hub) = feed_hub("fdoverlap", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    for i in 1..=3 {
        post_text(&hub, &a, "ov", &format!("post {i}")).await;
    }
    // one key: the held read finds the other's receipt and replays it
    let (first, second) = overlapping(&hub, &b, "ov", "same-key", "same-key").await;
    assert_eq!(seqs(&first), seqs(&second));
    assert_eq!(flags(&first), vec![false, false, false], "the pre-read flags: {first}");
    assert_eq!(flags(&second), flags(&first));
    // two keys: both succeed, the later one sees the earlier one's marks
    for i in 4..=6 {
        post_text(&hub, &a, "ov", &format!("post {i}")).await;
    }
    let (first, second) = overlapping(&hub, &b, "ov", "key-one", "key-two").await;
    assert_eq!(seqs(&second), vec![4, 5, 6]);
    assert_eq!(flags(&second), vec![false, false, false]);
    assert_eq!(seqs(&first), vec![4, 5, 6]);
    assert_eq!(flags(&first), vec![true, true, true], "retried after the other read committed: {first}");
}

/// A read that collides on every try (SQLSTATE 40001, raised by the test
/// hook) answers 503 `feed_unavailable`, and the same key can be sent
/// again; one that collides fewer times than the bound answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_that_keeps_colliding_answers_503() {
    let (_pg, _url, hub) = feed_hub("fdbusy", &[]).await;
    let a = register(&hub, "alice").await;
    let b = register(&hub, "bob").await;
    post_text(&hub, &a, "busy", "post 1").await;
    // four collisions: the fifth try answers
    mailhub::feeds::page::test_hook::fail("busy", 4);
    let r = feed_read(&hub, &b, "k-four", json!({ "feed_id": "busy" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    // five: every try collides
    mailhub::feeds::page::test_hook::fail("busy", 5);
    let r = feed_read(&hub, &b, "k-five", json!({ "feed_id": "busy" })).await;
    assert_eq!(r.code(), 503, "{}", r.text());
    assert_eq!(code_of(&r), "feed_unavailable");
    // the same key again: it answers
    let r = feed_read(&hub, &b, "k-five", json!({ "feed_id": "busy" })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
}
