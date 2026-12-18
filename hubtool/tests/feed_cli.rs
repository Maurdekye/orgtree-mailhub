//! `hubtool feed …` end to end: the built binary, a temporary home and the client crate's
//! mock hub (feature `mock-hub`). The scenarios are shared with
//! `client/tests/hubtool_real_hub.rs`, which runs them against the real hub.

#[path = "support/feed_scenarios.rs"]
mod scenarios;

use mailhub_client::mock::MockHub;
use scenarios::{hubtool, ok};
use std::path::Path;
use std::time::Duration;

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

/// Mock only (the real hub can't be made to answer `reset` on demand). A6: after a news
/// `reset` the listener reconciles history for its subscriptions, so a post whose hint the
/// reset lost still reaches the digest without waiting for the feed's next post.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_post_whose_hint_a_news_reset_lost_still_reaches_the_digest() {
    let hub = MockHub::start().await;
    let home = scenarios::home();
    let (h, u) = (home.path(), hub.url());
    ok(&hubtool(bin(), h, u, &["register", "alice"]).await, "register alice");
    ok(&hubtool(bin(), h, u, &["register", "bob"]).await, "register bob");
    ok(&hubtool(bin(), h, u, &["feed", "alice", "send", "--feed-id", "build", "--body", "before bob came", "--create-if-missing"]).await, "first post");
    ok(&hubtool(bin(), h, u, &["feed", "bob", "subscribe", "--feed-id", "build"]).await, "subscribe");

    // A first listener shows one post, so bob's news cursor is stored past the snapshot.
    let first = scenarios::Listener::start(bin(), h, u, "bob");
    ok(&hubtool(bin(), h, u, &["feed", "alice", "send", "--feed-id", "build", "--body", "shown before the reset"]).await, "shown post");
    first.until(Duration::from_secs(30), |t| t.contains("shown before the reset"));
    drop(first);

    // The next news answer is a reset: the hint of this post is lost with it.
    hub.inject_feed_news_reset_once();
    ok(&hubtool(bin(), h, u, &["feed", "alice", "send", "--feed-id", "build", "--body", "posted in the lost stretch"]).await, "lost-stretch post");

    let second = scenarios::Listener::start(bin(), h, u, "bob");
    let text = second.until(Duration::from_secs(30), |t| t.contains("posted in the lost stretch"));
    assert!(!text.contains("shown before the reset"), "a shown post never comes back: {text}");
    assert!(!text.contains("before bob came"), "no backlog from before the subscription: {text}");
}

/// Mock only (the test says which post is a reference; the hub would decide it). 5b: with
/// `references_only` set through `feed state`, posts that aren't references wait; a
/// reference prints the held posts up to it in one digest, and a later post stays held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn under_references_only_the_listener_waits_for_a_reference() {
    let hub = MockHub::start().await;
    let home = scenarios::home();
    let (h, u) = (home.path(), hub.url());
    ok(&hubtool(bin(), h, u, &["register", "alice"]).await, "register alice");
    let bob = hubtool(bin(), h, u, &["register", "bob"]).await;
    ok(&bob, "register bob");
    let bob_slug = bob.out["slug"].as_str().expect("register prints the slug").to_string();
    ok(&hubtool(bin(), h, u, &["feed", "alice", "send", "--feed-id", "build", "--body", "before bob came", "--create-if-missing"]).await, "first post");
    ok(&hubtool(bin(), h, u, &["feed", "bob", "subscribe", "--feed-id", "build"]).await, "subscribe");
    let set = hubtool(bin(), h, u, &["feed", "bob", "state", "--feed-id", "build", "--references-only", "true"]).await;
    ok(&set, "references-only on");
    assert_eq!(set.out["references_only"], true, "{}", set.out);
    let rec = hub.feed_requests().into_iter().rev().find(|r| r.path == "/api/feeds/state").unwrap();
    assert_eq!(rec.params["references_only"], true);

    ok(&hubtool(bin(), h, u, &["feed", "alice", "send", "--feed-id", "build", "--body", "a plain update"]).await, "plain post");
    let ping = hubtool(bin(), h, u, &["feed", "alice", "send", "--feed-id", "build", "--body", "bob, a question for you"]).await;
    ok(&ping, "the reference");
    assert!(hub.mark_feed_reference("build", ping.out["post_id"].as_str().unwrap(), &bob_slug));
    ok(&hubtool(bin(), h, u, &["feed", "alice", "send", "--feed-id", "build", "--body", "a later plain update"]).await, "later post");

    let listener = scenarios::Listener::start(bin(), h, u, "bob");
    let text = listener.until(Duration::from_secs(30), |t| t.contains("a question for you"));
    assert!(text.contains("a plain update"), "the held post comes with the reference: {text}");
    assert!(text.contains(": 2 new posts."), "{text}");
    assert!(!text.contains("a later plain update"), "a post after the reference stays held: {text}");
    assert!(!text.contains("before bob came"), "no backlog from before the subscription: {text}");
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
