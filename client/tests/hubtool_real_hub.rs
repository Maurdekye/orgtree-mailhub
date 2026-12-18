//! The standalone hubtool's `feed` command and its listener against the REAL hub
//! (`mailhub::server` on loopback, a throwaway PostgreSQL from the hub's own test support:
//! `HUB_TEST_PG` or `HUB_TEST_DATABASE_URL`). The scenarios are hubtool's own
//! (`hubtool/tests/support/feed_scenarios.rs`, which `hubtool/tests/feed_cli.rs` runs
//! against the client crate's mock).
//!
//! The binary comes from `HUBTOOL_BIN` (as `tests/test_hubtool_binary.py` takes it), built
//! from `hubtool/` beforehand; hubtool's own build and lock file stay free of the hub
//! crate. Without `HUBTOOL_BIN` every test here FAILS, never skips:
//!
//! ```text
//! cargo build --locked --manifest-path hubtool/Cargo.toml
//! HUBTOOL_BIN=hubtool/target/debug/hubtool cargo test -p orgtree-mailhub-client --test hubtool_real_hub
//! ```

#![cfg(not(target_arch = "wasm32"))]

#[path = "../../hub/tests/support/mod.rs"]
mod support;

#[path = "../../hubtool/tests/support/feed_scenarios.rs"]
mod scenarios;

use std::path::PathBuf;
use std::sync::Arc;

use mailhub::server;

struct RealHub {
    url: String,
    hub: Arc<mailhub::Hub>,
    _pg: support::TestPg,
}

impl Drop for RealHub {
    fn drop(&mut self) {
        self.hub.shutdown.cancel();
        self.hub.presence.wake_all();
    }
}

async fn real_hub(tag: &str) -> RealHub {
    let (pg, _db_url, hub) = support::feeds::feed_hub(tag, &[]).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind loopback");
    let port = listener.local_addr().unwrap().port();
    let app = server::full_app(hub.clone());
    let stop = hub.shutdown.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).with_graceful_shutdown(stop.cancelled_owned()).await;
    });
    RealHub { url: format!("http://127.0.0.1:{port}"), hub, _pg: pg }
}

fn bin() -> PathBuf {
    let path = std::env::var_os("HUBTOOL_BIN").map(PathBuf::from).expect(
        "HUBTOOL_BIN must name a hubtool binary built from hubtool/ (cargo build --locked --manifest-path hubtool/Cargo.toml)",
    );
    assert!(path.is_file(), "HUBTOOL_BIN names no file: {}", path.display());
    path
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_post_is_sent_read_and_reacted_to_through_the_cli() {
    let bin = bin();
    let hub = real_hub("ht_send").await;
    scenarios::a_post_is_sent_read_and_reacted_to(&bin, &hub.url).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_is_structured_json_and_a_nonzero_exit() {
    let bin = bin();
    let hub = real_hub("ht_refuse").await;
    scenarios::a_refusal_is_structured_json_and_a_nonzero_exit(&bin, &hub.url).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscribed_feeds_posts_reach_the_listener_as_a_digest() {
    let bin = bin();
    let hub = real_hub("ht_listen").await;
    scenarios::a_subscribed_feeds_posts_reach_the_listener_as_a_digest(&bin, &hub.url).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ordinary_png_becomes_the_feeds_picture() {
    let bin = bin();
    let hub = real_hub("ht_picture").await;
    scenarios::an_ordinary_png_becomes_the_feeds_picture(&bin, &hub.url).await;
}

/// 5b: the hub decides the mark from the body, so `mark` does nothing here. A gate for the
/// rebase onto the hub's 5b, not a red.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn under_references_only_the_listener_waits_for_a_mention() {
    let bin = bin();
    let hub = real_hub("ht_refs").await;
    scenarios::under_references_only_the_listener_waits_for_a_mention(&bin, &hub.url, &|_, _| {}).await;
}
