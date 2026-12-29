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

/// The hub's short name (2.14.0) in a mention and in `--hub`, on two hubs that share one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mention_names_its_hub_by_the_short_name() {
    let (a, b) = (MockHub::start().await, MockHub::start().await);
    a.set_hub_id("c4d1e2f3-0a1b-4c2d-8e3f-000000000001");
    b.set_hub_id("7a6b5c4d-3e2f-4a1b-9c0d-000000000002");
    a.set_hub_slug(Some("star-hub"), &[]);
    b.set_hub_slug(Some("office"), &["old-office"]);
    let home = scenarios::home();
    let (h, u) = (home.path(), a.url());
    ok(&hubtool(bin(), h, u, &["register", "alice"]).await, "register");
    ok(&hubtool(bin(), h, u, &["addhub", "alice", b.url()]).await, "addhub");
    let post = |feed: &'static str, body: &'static str| async move { hubtool(bin(), h, u, &["feed", "alice", "send", "--feed-id", feed, "--body", body, "--create-if-missing"]).await };
    let bodies = |hub: &MockHub| -> Vec<String> {
        hub.feed_requests().iter().filter(|r| r.path.ends_with("/send")).map(|r| r.params["body"].as_str().unwrap_or_default().to_string()).collect()
    };

    ok(&post("@feed:star-hub/build", "one").await, "by short name");
    ok(&post("@feed:office/build", "two").await, "the other hub");
    ok(&post("@feed:old-office/build", "three").await, "by an earlier short name");
    ok(&post("@feed:c4d1e2f3/build", "four").await, "by the id, as before");
    ok(&hubtool(bin(), h, u, &["feed", "alice", "send", "--hub", "office", "--feed-id", "build", "--body", "five"]).await, "--hub");
    let r = post("@feed:elsewhere/build", "lost").await;
    assert!(r.code != 0 && r.out.to_string().contains("not on a hub you're connected to"), "{}", r.out);
    let r = hubtool(bin(), h, u, &["feed", "alice", "read", "--hub", "elsewhere", "--feed-id", "build"]).await;
    assert!(r.code != 0 && r.out.to_string().contains("not one of this identity's hubs"), "{}", r.out);

    b.set_hub_slug(Some("star-hub"), &["office"]);
    let r = post("@feed:star-hub/build", "lost").await;
    assert!(r.code != 0 && r.out.to_string().contains("matches more than one of your hubs"), "{}", r.out);
    ok(&post("@feed:star-hub_7a6b5c/build", "six").await, "with id digits");
    assert_eq!(bodies(&a), ["one", "four"]);
    assert_eq!(bodies(&b), ["two", "three", "five", "six"]);

    // what the listener writes can be used as it is
    ok(&hubtool(bin(), h, u, &["register", "bob"]).await, "register bob");
    ok(&hubtool(bin(), h, u, &["addhub", "bob", b.url()]).await, "addhub bob");
    ok(&hubtool(bin(), h, u, &["feed", "bob", "subscribe", "--feed-id", "@feed:star-hub_c4d1e2/build"]).await, "subscribe");
    let l = scenarios::Listener::start(bin(), h, u, "bob");
    ok(&post("@feed:star-hub_c4d1e2/build", Box::leak("long ".repeat(2000).into_boxed_str())).await, "a long post");
    l.until(Duration::from_secs(30), |t| t.contains("--feed-id @feed:star-hub_c4d1e2/build"));
}

/// A hub that doesn't answer may have the same short name: hubtool neither posts to the other
/// one instead, nor writes a mention without id digits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hub_that_does_not_answer_may_be_the_one_that_is_meant() {
    let (a, b) = (MockHub::start().await, MockHub::start().await);
    a.set_hub_id("c4d1e2f3-0a1b-4c2d-8e3f-000000000001");
    b.set_hub_id("7a6b5c4d-3e2f-4a1b-9c0d-000000000002");
    a.set_hub_slug(Some("star-hub"), &[]);
    b.set_hub_slug(Some("star-hub"), &[]);
    let home = scenarios::home();
    let (h, u, gone) = (home.path(), a.url(), b.url().to_string());
    for who in ["alice", "bob"] {
        ok(&hubtool(bin(), h, u, &["register", who]).await, "register");
        ok(&hubtool(bin(), h, u, &["addhub", who, &gone]).await, "addhub");
    }
    ok(&hubtool(bin(), h, u, &["feed", "alice", "send", "--hub", u, "--feed-id", "build", "--body", "first", "--create-if-missing"]).await, "first");
    ok(&hubtool(bin(), h, u, &["feed", "bob", "subscribe", "--hub", u, "--feed-id", "build"]).await, "subscribe");
    drop(b);

    let sent = || a.feed_requests().iter().filter(|r| r.path.ends_with("/send")).count();
    let before = sent();
    for args in [["--feed-id", "@feed:star-hub/build"].as_slice(), &["--hub", "star-hub", "--feed-id", "build"]] {
        let r = hubtool(bin(), h, u, &[&["feed", "alice", "send", "--body", "lost"], args].concat()).await;
        let said = r.out.to_string();
        assert!(r.code != 0 && said.contains("doesn't answer and may be the hub that is meant") && said.contains(gone.trim_start_matches("http://")), "{said}");
    }
    assert_eq!(sent(), before, "nothing was posted to the other hub");
    let l = scenarios::Listener::start(bin(), h, u, "bob");
    ok(&hubtool(bin(), h, u, &["feed", "alice", "send", "--feed-id", "@feed:star-hub_c4d1e2/build", "--body", &"long ".repeat(2000)]).await, "with id digits");
    l.until(Duration::from_secs(60), |t| t.contains("--feed-id @feed:star-hub_c4d1e2/build"));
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

/// 5b, the scenario the real hub runs too (`client/tests/hubtool_real_hub.rs`): the mock
/// has no mention rule, so the test tells it which post mentions bob.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn under_references_only_the_listener_waits_for_a_mention() {
    let hub = MockHub::start().await;
    let mark = |post: &str, address: &str| assert!(hub.mark_feed_reference("build", post, address));
    scenarios::under_references_only_the_listener_waits_for_a_mention(bin(), hub.url(), &mark).await;
    let rec = hub.feed_requests().into_iter().rev().find(|r| r.path == "/api/feeds/state").unwrap();
    assert_eq!(rec.params["references_only"], true, "feed state sends the flag");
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
