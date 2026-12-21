//! One message sent to several hubs reaches a hubtool session once (docs/multi-hub-v1.md),
//! with the built binary against two mock hubs.

#[path = "support/feed_scenarios.rs"]
mod scenarios;

use mailhub_client::mock::MockHub;
use mailhub_client::routing::observations::Selectors;
use mailhub_client::{
    owner_token, Auth, CopyExtension, HubClient, Identity, MessageId, RegisterRequest, SendRequest,
};
use scenarios::{hubtool, ok, Listener};
use serde_json::{json, Value};
use std::io::Write;
use std::num::NonZeroU64;
use std::path::Path;
use std::time::{Duration, Instant};

const HUB_A: &str = "00000000-0000-4000-8000-00000000000a";
const HUB_B: &str = "00000000-0000-4000-8000-00000000000b";

fn bin() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_hubtool"))
}

struct Pair {
    home: tempfile::TempDir,
    a: MockHub,
    b: MockHub,
    alice: Identity,
    at_a: HubClient,
    at_b: HubClient,
    bob: String,
    bob_owner: String,
}

impl Pair {
    /// Bob is a hubtool session on both hubs; alice sends with the client crate.
    async fn new(multihub: bool) -> Pair {
        let (a, b) = (MockHub::start().await, MockHub::start().await);
        if multihub {
            a.enable_multihub(HUB_A);
            b.enable_multihub(HUB_B);
        }
        let home = scenarios::home();
        let reg = hubtool(bin(), home.path(), a.url(), &["register", "bob"]).await;
        ok(&reg, "register bob");
        let bob = reg.out["slug"].as_str().unwrap().to_string();
        ok(&hubtool(bin(), home.path(), a.url(), &["addhub", "bob", b.url()]).await, "addhub");
        let alice = Identity::generate("alice", None).unwrap();
        let mut clients = vec![];
        for url in [a.url(), b.url()] {
            let c = HubClient::builder(url).unwrap().auth(Auth::Shared(alice.clone())).build().unwrap();
            c.register(RegisterRequest::new("alice")).await.unwrap();
            clients.push(c);
        }
        let roster = clients[0].roster().await.unwrap().roster;
        let bob_owner = roster.into_iter().find(|r| r.slug == bob).unwrap().picture_owner.unwrap();
        let (at_b, at_a) = (clients.pop().unwrap(), clients.pop().unwrap());
        Pair { home, a, b, alice, at_a, at_b, bob, bob_owner }
    }

    fn copy(&self, id: &str, text: &str) -> SendRequest {
        let from = owner_token(self.alice.slug(), &self.alice.fingerprint());
        let req = SendRequest::new(self.bob.as_str(), text)
            .id(MessageId::new(id).unwrap())
            .sent_at("2026-12-20T00:00:00Z");
        let digest = req.content_digest(&from, &self.bob_owner, None, &[]).unwrap();
        let one = NonZeroU64::MIN;
        req.copy(
            CopyExtension::new(from, self.bob_owner.as_str(), digest, one, one.saturating_add(1))
                .push_selectors(Selectors::default()),
        )
    }

    fn listen(&self) -> Listener {
        Listener::start(bin(), self.home.path(), self.a.url(), "bob")
    }

    async fn settled(&self, id: &str) {
        let end = Instant::now() + Duration::from_secs(20);
        let done = |h: &MockHub| h.acked(id) && h.receipts().iter().any(|r| r["id"] == id);
        while !(done(&self.a) && done(&self.b)) {
            assert!(Instant::now() < end, "both hubs get their own ack and receipt for {id}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_on_two_hubs_prints_once_and_is_acknowledged_on_both() {
    let t = Pair::new(true).await;
    let l = t.listen();
    let req = t.copy("m1", "one logical message");
    t.at_a.send(req.clone()).await.unwrap();
    t.at_b.send(req).await.unwrap();
    let mut text = l.until(Duration::from_secs(30), |x| x.contains("one logical message"));
    t.settled("m1").await;
    text += &l.quiet(Duration::from_secs(1));
    assert_eq!(text.matches("one logical message").count(), 1, "{text}");

    // A late copy after a restart is still the same message.
    drop(l);
    let req = t.copy("m2", "a late copy");
    t.at_a.send(req.clone()).await.unwrap();
    let l = t.listen();
    l.until(Duration::from_secs(30), |x| x.contains("a late copy"));
    drop(l);
    t.at_b.send(req).await.unwrap();
    let l = t.listen();
    t.settled("m2").await;
    let text = l.quiet(Duration::from_secs(1));
    assert!(!text.contains("a late copy"), "{text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn different_messages_under_one_id_both_print() {
    let t = Pair::new(true).await;
    t.at_a.send(t.copy("m1", "the first text")).await.unwrap();
    t.at_b.send(t.copy("m1", "another text")).await.unwrap();
    // ordinary mail has no logical identity across hubs
    for c in [&t.at_a, &t.at_b] {
        c.send(SendRequest::new(t.bob.as_str(), "plain mail").id(MessageId::new("m2").unwrap())).await.unwrap();
    }
    let l = t.listen();
    let text = l.until(Duration::from_secs(30), |x| {
        x.contains("the first text") && x.contains("another text") && x.matches("plain mail").count() == 2
    });
    assert!(text.contains("another text"));
}

fn mcp_read(t: &Pair) -> Value {
    let mut c = scenarios::command(bin(), t.home.path(), t.a.url());
    c.env("MAILHUB_NAME", "bob").stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped());
    let mut child = c.spawn().unwrap();
    let call = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"hub_read","arguments":{}}});
    writeln!(child.stdin.take().unwrap(), "{call}").unwrap();
    let out = child.wait_with_output().unwrap();
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    serde_json::from_str(v["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hub_read_returns_a_copied_message_once() {
    let t = Pair::new(true).await;
    let req = t.copy("m1", "read me once");
    t.at_a.send(req.clone()).await.unwrap();
    t.at_b.send(req).await.unwrap();
    let out = tokio::task::block_in_place(|| mcp_read(&t));
    assert_eq!(out["messages"].as_array().unwrap().len(), 1, "{out}");
    t.settled("m1").await;
    // A one-off read promises to show a copy once; it is not a device that stays reachable.
    for body in t.a.poll_bodies() {
        assert_eq!(body["receiver_dedup_v1"], json!({ (t.bob.as_str()): true }), "{body}");
        assert!(body.get("routes").is_none(), "{body}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_listener_advertises_one_installation_on_capable_hubs_only() {
    let t = Pair::new(true).await;
    let wait_for = |h: &MockHub| {
        let end = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(b) = h.poll_bodies().last() {
                return b.clone();
            }
            assert!(Instant::now() < end, "the listener polls");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    let ad = |h: &MockHub| tokio::task::block_in_place(|| wait_for(h))["routes"][t.bob.as_str()].clone();
    let l = t.listen();
    let (a, b) = (ad(&t.a), ad(&t.b));
    assert_eq!(a["advertise"].as_str().unwrap().len(), 22);
    assert_eq!(a["advertise"], b["advertise"], "one device, whichever hub it is seen on");
    assert!(t.a.poll_bodies().iter().all(|b| b["receiver_dedup_v1"][t.bob.as_str()] == true), "no poll without the promise");
    let generation = |v: &Value| v["generation"].as_str().unwrap().parse::<u64>().unwrap();
    let before = generation(&a);
    drop(l);
    let seen = t.a.poll_bodies().len();
    let _l = t.listen();
    let end = Instant::now() + Duration::from_secs(20);
    while !t.a.poll_bodies()[seen..].iter().any(|b| b["routes"][t.bob.as_str()]["generation"].is_string()
        && generation(&b["routes"][t.bob.as_str()]) > before)
    {
        assert!(Instant::now() < end, "a restarted listener takes a higher generation");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let old = Pair::new(false).await;
    let _o = old.listen();
    let body = tokio::task::block_in_place(|| wait_for(&old.a));
    assert!(body.get("routes").is_none() && body.get("receiver_dedup_v1").is_none(), "{body}");
}
