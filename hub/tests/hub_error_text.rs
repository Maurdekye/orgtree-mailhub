//! A test that meets a 500 shows why (Orgtree docket
//! mail-hub-tests-a-failing-test-shows-the-hub-s-er). The hub answers every
//! internal error with the fixed body "Internal Server Error" and writes the
//! real error only as a `tracing::error!` event; the test support collects
//! that event for the one request it sends and adds it to `Resp::text()`.
//!
//! The internal error is a real one, with nothing test-only in `hub/src`:
//! `/api/register` reads its body with `Req::json_object`, which answers a
//! body that is not a JSON object with a 500, as v1 did.
//!
//!     HUB_TEST_PG=<folder> cargo test --test hub_error_text -- --nocapture

mod support;

use std::sync::{Arc, Mutex};

use serde_json::json;
use support::*;

const NOT_OBJECT: &str = "request body is JSON but not an object";
const NOT_JSON: &str = "request body is not JSON";

async fn setup(name: &str) -> (TestPg, std::path::PathBuf, Arc<mailhub::Hub>) {
    let pg = TestPg::start();
    let data = std::env::temp_dir().join(format!("orgtree-hub-{name}-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let url = pg.fresh_db(name).await;
    let hub = hub(&url, &data, &[]).await;
    (pg, data, hub)
}

/// A register whose body is `body` (sent as JSON): `[]` and `{` are a 500.
async fn register_raw(hub: &Arc<mailhub::Hub>, body: &'static str) -> Resp {
    Call::new("POST", "/api/register")
        .auth(pair(&format!("me.err.{}", token_hex3()), &token_hex16()))
        .header("content-type", "application/json")
        .content(body)
        .send(hub)
        .await
}

#[tokio::test]
async fn a_500_shows_the_hub_error_of_its_own_request() {
    let (_pg, data, hub) = setup("huberr500").await;

    let r = register_raw(&hub, "[]").await;
    assert_eq!(r.code(), 500, "{}", r.text());
    assert_eq!(r.body.as_ref(), b"Internal Server Error", "the hub's own body is unchanged");
    assert!(r.text().contains(NOT_OBJECT), "the reply's text names the hub's error: {:?}", r.text());
    println!("  ok  a 500's text carries the hub's error: {:?}", r.text());

    // many 500s at once on this runtime, of two kinds: each reply names its
    // own error and never the other kind's
    let calls = (0..16).map(|i| {
        let hub = hub.clone();
        async move { (i, register_raw(&hub, if i % 2 == 0 { "[]" } else { "{" }).await) }
    });
    for (i, r) in futures::future::join_all(calls).await {
        assert_eq!(r.code(), 500, "call {i}: {}", r.text());
        let (own, other) = if i % 2 == 0 { (NOT_OBJECT, NOT_JSON) } else { (NOT_JSON, NOT_OBJECT) };
        assert!(r.text().contains(own), "call {i} names its own error: {:?}", r.text());
        assert!(!r.text().contains(other), "call {i} names another call's error: {:?}", r.text());
        assert_eq!(r.text().matches("request failed").count(), 1, "call {i} carries exactly one error: {:?}", r.text());
    }
    println!("  ok  16 simultaneous 500s of two kinds: each names only its own error");
    let _ = std::fs::remove_dir_all(&data);
}

#[tokio::test]
async fn other_replies_are_unchanged_and_the_callers_subscriber_still_hears_the_hub() {
    use tracing_subscriber::layer::SubscriberExt;

    // the caller's own subscriber (tests/hub_suite.rs records the hub's SQL
    // log this way): the support must not take the hub's events away from it
    struct Errors(Arc<Mutex<usize>>);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Errors {
        fn on_event(&self, e: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
            if *e.metadata().level() == tracing::Level::ERROR {
                *self.0.lock().unwrap() += 1;
            }
        }
    }
    let heard = Arc::new(Mutex::new(0usize));
    let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(Errors(heard.clone())));

    let (_pg, data, hub) = setup("huberrother").await;

    // a refusal (422) and a success (200): the text is the body, byte for byte
    let me = (format!("me.err.{}", token_hex3()), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&me.0, &me.1))
        .json(json!({ "slug": "Not A Slug!", "org_name": "Me" }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 422, "{}", r.text());
    assert_eq!(r.text().as_bytes(), r.body.as_ref(), "a 422's text is its body");
    let r = Call::new("POST", "/api/register")
        .auth(pair(&me.0, &me.1))
        .json(json!({ "slug": me.0, "org_name": "Me", "username": "e", "kind": "person" }))
        .send(&hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.text().as_bytes(), r.body.as_ref(), "a 200's text is its body");
    println!("  ok  a 422 and a 200: the text is the body, unchanged");

    let before = *heard.lock().unwrap();
    let r = register_raw(&hub, "[]").await;
    assert_eq!(r.code(), 500, "{}", r.text());
    // This also fails WITHOUT the support's tee (the red commit dd007a6), for
    // a reason of tracing-core's, not the support's: with exactly one
    // dispatcher registered, a callsite's interest is fixed by the default of
    // the first thread that hits it (callsite.rs, `Rebuilder::JustOne`), and
    // the other test's thread has none, so it becomes "never" for everyone.
    // Each `Call::send` registers a new dispatcher, which rebuilds it.
    assert_eq!(*heard.lock().unwrap(), before + 1, "the caller's subscriber heard the hub's error event");
    println!("  ok  the caller's own subscriber still hears the hub's error event");
    let _ = std::fs::remove_dir_all(&data);
}
