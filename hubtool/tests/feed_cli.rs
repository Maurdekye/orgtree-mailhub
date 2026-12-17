//! `hubtool feed …` end to end: the built binary, a temporary home and the client crate's
//! mock hub (feature `mock-hub`). The scenarios are shared with
//! `client/tests/hubtool_real_hub.rs`, which runs them against the real hub.

#[path = "support/feed_scenarios.rs"]
mod scenarios;

use mailhub_client::mock::MockHub;
use scenarios::{hubtool, ok};
use std::path::Path;

fn bin() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_hubtool"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_post_is_sent_read_and_reacted_to_through_the_cli() {
    let hub = MockHub::start().await;
    scenarios::a_post_is_sent_read_and_reacted_to(bin(), hub.url()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_is_structured_json_and_a_nonzero_exit() {
    let hub = MockHub::start().await;
    scenarios::a_refusal_is_structured_json_and_a_nonzero_exit(bin(), hub.url()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscribed_feeds_posts_reach_the_listener_as_a_digest() {
    let hub = MockHub::start().await;
    scenarios::a_subscribed_feeds_posts_reach_the_listener_as_a_digest(bin(), hub.url()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ordinary_png_becomes_the_feeds_picture() {
    let hub = MockHub::start().await;
    scenarios::an_ordinary_png_becomes_the_feeds_picture(bin(), hub.url()).await;
}

/// Mock only: the real hub always has `feeds`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hub_without_feeds_is_refused_before_anything_is_sent() {
    let hub = MockHub::start().await;
    let home = scenarios::home();
    let (h, u) = (home.path(), hub.url());
    ok(&hubtool(bin(), h, u, &["register", "alice"]).await, "register alice");
    hub.set_features(&[]); // an older hub: no `feeds` in /healthz
    let before = hub.feed_requests().len();
    let r = hubtool(bin(), h, u, &["feed", "alice", "send", "--feed-id", "build", "--body", "hi", "--create-if-missing"]).await;
    assert_ne!(r.code, 0, "{}", r.out);
    assert_eq!(r.out["code"], "feeds_unsupported", "{}", r.out);
    assert_eq!(hub.feed_requests().len(), before, "nothing reached a feed route");
}
