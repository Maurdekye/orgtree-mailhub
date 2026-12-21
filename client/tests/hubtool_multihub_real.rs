//! hubtool as the receiver of a message sent to two REAL hubs with multi-hub delivery on,
//! and the client crate as its sender: observations, planner, copies and route facts.
//! Needs `HUBTOOL_BIN` and PostgreSQL as `hubtool_real_hub.rs`, and the hub's release
//! feature; without any of them it FAILS, never skips:
//!
//! ```text
//! HUBTOOL_BIN=hubtool/target/debug/hubtool cargo test -p orgtree-mailhub-client \
//!   --features orgtree-mailhub/multihub --test hubtool_multihub_real
//! ```

#![cfg(not(target_arch = "wasm32"))]

#[path = "../../hub/tests/support/mod.rs"]
mod support;

#[path = "../../hubtool/tests/support/feed_scenarios.rs"]
mod scenarios;

use std::num::NonZeroU64;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mailhub::server;
use mailhub_client::route_exchange::{Cursor, Exchange};
use mailhub_client::routing::observations::{Observations, Receiver, Selectors};
use mailhub_client::routing::{Mode, Planner, Progress, Rank, Route, Safety};
use mailhub_client::{
    owner_token, Auth, CopyExtension, HistoryQuery, HubClient, Identity, MessageId,
    RegisterRequest, RouteFacts, SendRequest, SyncConfig,
};
use scenarios::{hubtool, ok, Listener};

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
    let (pg, _db_url, hub) = support::feeds::feed_hub(tag, &[("HUB_MULTIHUB", "1")]).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind loopback");
    let port = listener.local_addr().unwrap().port();
    let app = server::full_app(hub.clone());
    let stop = hub.shutdown.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).with_graceful_shutdown(stop.cancelled_owned()).await;
    });
    RealHub { url: format!("http://127.0.0.1:{port}"), hub, _pg: pg }
}

/// What `hub` lets alice see of bob's devices, once it sees any.
async fn observe(c: &HubClient, alice: &Identity, bob_owner: &str, epoch: u64) -> Receiver {
    let clock = Instant::now();
    let now = || clock.elapsed().as_millis() as u64;
    let mut sync = c.sync_stream(SyncConfig::new("desk").wait_secs(0));
    // Well under the 25 s a parked receive takes: a new listener must be seen at once.
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        let sent = now();
        let ask = Exchange::new(alice, epoch).duplicate_safe().routes(Cursor::Reset);
        let batch = sync.next_batch_with_routes(Some(&ask)).await.unwrap();
        let page = batch.routes.expect("a multi-hub hub answers the observation request");
        let mut seen = Observations::<Receiver>::default();
        seen.apply(page.value(), epoch, sent, now()).expect("a complete valid page");
        if let Some(r) = seen.get(bob_owner, epoch, now()).filter(|r| !r.devices.is_empty()) {
            return r.clone();
        }
        assert!(Instant::now() < end, "the hub never showed bob's listener");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hubtool_listener_on_two_real_hubs_is_one_device_and_shows_a_copy_once() {
    let bin = std::env::var_os("HUBTOOL_BIN").map(PathBuf::from).expect("HUBTOOL_BIN must name a hubtool binary");
    let hubs = [real_hub("mh_ht_a").await, real_hub("mh_ht_b").await];
    let home = scenarios::home();
    let h = home.path();
    let reg = hubtool(&bin, h, &hubs[0].url, &["register", "bob"]).await;
    ok(&reg, "register bob");
    let bob = reg.out["slug"].as_str().unwrap().to_string();
    ok(&hubtool(&bin, h, &hubs[0].url, &["addhub", "bob", &hubs[1].url]).await, "addhub");
    let listener = Listener::start(&bin, h, &hubs[0].url, "bob");

    let alice = Identity::generate("alice", None).unwrap();
    let mut clients = vec![];
    for hub in &hubs {
        let c = HubClient::builder(&hub.url).unwrap().auth(Auth::Shared(alice.clone())).build().unwrap();
        c.register(RegisterRequest::new("alice")).await.unwrap();
        clients.push(c);
    }
    let roster = clients[0].roster().await.unwrap().roster;
    let to = roster.into_iter().find(|r| r.slug == bob).unwrap().picture_owner.expect("the hub names bob's owner");
    let from = owner_token(alice.slug(), &alice.fingerprint());

    // Both hubs show the same single device, and nothing unsafe: one hub is enough.
    let mut routes = vec![];
    let mut epoch = 0;
    for c in &clients {
        let caps = c.capabilities().await.unwrap();
        assert!(caps.message_copies_v1 && caps.device_routes_v1 && caps.route_facts_v1);
        epoch = caps.health.now.unwrap() as u64 / 86_400_000;
        let r = observe(c, &alice, &to, epoch).await;
        assert_eq!(r.devices.len(), 1, "one listener is one device");
        assert!(!r.unsafe_live, "the listener promises to show copies once");
        let hub = caps.health.hub_id.unwrap();
        routes.push(Route {
            endpoint: hub.clone(),
            hub,
            rank: Rank::default(),
            eligible: true,
            safety: Safety { single_only: false, unsafe_to: false, unsafe_from: false },
            snapshot: Some(r.snapshot()),
        });
    }
    assert_ne!(routes[0].hub, routes[1].hub);
    assert_eq!(routes[0].snapshot.as_ref().unwrap().devices, routes[1].snapshot.as_ref().unwrap().devices);
    let Progress::Ready(plan) = Planner::new(&routes, None, epoch, 0).step(50_000) else { panic!("two hubs need no long search") };
    assert!(plan.mode == Mode::Cover && plan.selected.len() == 1 && plan.uncovered.is_empty());

    // Sent to both all the same (another device could need it): shown once.
    let req = SendRequest::new(bob.as_str(), "through two hubs")
        .id(MessageId::random())
        .sent_at("2026-12-20T00:00:00Z");
    let id = req.id.clone().unwrap();
    let digest = req.content_digest(&from, &to, None, &[]).unwrap();
    let one = NonZeroU64::MIN;
    let req = req.copy(
        CopyExtension::new(from, to, digest, one, one.saturating_add(1)).push_selectors(Selectors::default()),
    );
    let (a, b) = (clients[0].send(req.clone()).await.unwrap(), clients[1].send(req.clone()).await.unwrap());
    let facts = RouteFacts::union(one, &[&a.route_facts.unwrap(), &b.route_facts.unwrap()], true).unwrap();
    for c in &clients {
        assert_eq!(c.publish_message_routes(id.as_str(), None, &facts).await.unwrap().facts.len(), 2);
        assert!(c.message_routes(id.as_str(), None).await.unwrap().settled);
        assert!(c.send(req.clone()).await.unwrap().duplicate, "a retry is the same acceptance");
    }
    let mut text = listener.until(Duration::from_secs(60), |t| t.contains("through two hubs"));
    let end = Instant::now() + Duration::from_secs(30);
    for c in &clients {
        loop {
            let page = c.history(HistoryQuery::new(bob.as_str())).await.unwrap();
            if page.messages.iter().any(|m| m.id == id.as_str() && m.delivered_at.is_some()) {
                break;
            }
            assert!(Instant::now() < end, "each hub gets the receipt of its own copy");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    text += &listener.quiet(Duration::from_secs(1));
    assert_eq!(text.matches("through two hubs").count(), 1, "{text}");
}
