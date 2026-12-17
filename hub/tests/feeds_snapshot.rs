//! Feeds core (feature `feeds`, v2.11.0; client contract A2): one answer is
//! one snapshot. A post that commits while a `read` is being answered is in
//! none of its counts, or in all of them. Needs the test hook of feature
//! `test-clock` (feeds::page::test_hook):
//!
//!     HUB_TEST_PG=<folder> cargo test --features test-clock --test feeds_snapshot

#![cfg(feature = "test-clock")]

mod support;

use std::sync::Arc;

use serde_json::json;
use support::feeds::*;
use support::*;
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
    // the newer posts as of one snapshot: 4, 5, 6 (unread), and 7 in neither count
    assert_eq!((p["newer"].clone(), p["newer_unread"].clone()), (json!(3), json!(3)), "one snapshot: {p}");
    // the next read sees it in both
    let again = feed_read(&hub, &b, &op(), json!({ "feed_id": "snap", "cursor": p1["before_cursor"], "limit": 3 })).await.json();
    assert_eq!((again["newer"].clone(), again["newer_unread"].clone()), (json!(4), json!(4)), "{again}");
}
