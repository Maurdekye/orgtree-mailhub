//! Multi-hub copies and route facts (docs/multi-hub-v1.md sections 4 and 5) against the
//! mock hub: one logical message to several hubs, and what each hub answers.

#![cfg(all(feature = "mock-hub", not(target_arch = "wasm32")))]

use std::num::NonZeroU64;

use mailhub_client::mock::MockHub;
use mailhub_client::routing::observations::Selectors;
use mailhub_client::{
    classify_error, owner_token, Auth, CopyErrorKind, CopyExtension, Envelope, Error, HubClient,
    Identity, MessageId, PollConfig, Refusal, RegisterRequest, RouteFacts, SendRequest,
    ThreadSendRequest,
};
use serde_json::{json, Value};

const HUB_A: &str = "00000000-0000-4000-8000-00000000000a";
const HUB_B: &str = "00000000-0000-4000-8000-00000000000b";
const AT: &str = "2026-12-20T00:00:00Z";

fn n(v: u64) -> NonZeroU64 {
    NonZeroU64::new(v).unwrap()
}

async fn join(hub: &MockHub, id: &Identity) -> HubClient {
    let c = HubClient::builder(hub.url())
        .unwrap()
        .auth(Auth::Shared(id.clone()))
        .build()
        .unwrap();
    c.register(RegisterRequest::new("name")).await.unwrap();
    c
}

fn owner(id: &Identity) -> String {
    owner_token(id.slug(), &id.fingerprint())
}

fn message(to: &Identity, id: &str) -> SendRequest {
    SendRequest::new(to.slug(), "hello").id(MessageId::new(id).unwrap()).sent_at(AT)
}

fn copy_of(req: SendRequest, from: &Identity, to: &Identity, legs: u64) -> SendRequest {
    let (from, to) = (owner(from), owner(to));
    let digest = req.content_digest(&from, &to, None, &[]).unwrap();
    let mut copy = CopyExtension::new(from, to, digest, n(1), n(legs));
    if legs > 1 {
        copy = copy.push_selectors(Selectors { to: vec!["s1".into()], from: vec![] });
    }
    req.copy(copy)
}

#[test]
fn owner_token_is_the_hubs_picture_owner() {
    // hub/src/api/pictures.rs: sha256("orgtree-picture-owner-v1\0{slug}\0{fingerprint}")
    use sha2::{Digest, Sha256};
    let want = hex::encode(Sha256::digest(b"orgtree-picture-owner-v1\0alex.1\0ff"));
    assert_eq!(owner_token("alex.1", "ff"), want);
}

#[test]
fn content_digest_matches_the_shared_wire_vector() {
    let v: Value = serde_json::from_str(include_str!("../../docs/routing-wire-v1.json")).unwrap();
    let i = v["input"].as_array().unwrap();
    let s = |k: usize| i[k].as_str().unwrap();
    let file = mailhub_client::routing::wire::FileDigest {
        name: i[11][0][0].as_str().unwrap(),
        bytes: i[11][0][1].as_u64().unwrap(),
        sha256: i[11][0][2].as_str().unwrap(),
    };
    let req = SendRequest::new("peer", v["body"].as_str().unwrap())
        .id(MessageId::new(s(4)).unwrap())
        .kind(s(5))
        .sent_at(s(6))
        .reply_to(s(8))
        .meta(i[9].clone());
    assert_eq!(req.content_digest(s(1), s(2), None, &[file]).unwrap(), v["content_digest"]);
}

#[tokio::test]
async fn health_reports_the_route_key_and_the_four_features() {
    let hub = MockHub::start().await;
    let c = HubClient::builder(hub.url()).unwrap().build().unwrap();
    let caps = c.capabilities().await.unwrap();
    assert!(!caps.message_copies_v1 && !caps.device_routes_v1);
    assert!(caps.health.route_key.is_none());
    hub.enable_multihub(HUB_A);
    let caps = c.refresh_capabilities().await.unwrap();
    assert!(caps.device_routes_v1 && caps.message_copies_v1 && caps.route_facts_v1 && caps.push_ids_v1);
    assert_eq!(caps.health.hub_id.as_deref(), Some(HUB_A));
    assert_eq!(caps.health.route_key.unwrap().version, "1");
    assert_eq!(caps.health.route_keys.len(), 1);
}

#[tokio::test]
async fn one_message_on_two_hubs_settles_with_both_facts() {
    let (a, b) = (MockHub::start().await, MockHub::start().await);
    a.enable_multihub(HUB_A);
    b.enable_multihub(HUB_B);
    let (alice, bob) = (Identity::generate("alice", None).unwrap(), Identity::generate("bob", None).unwrap());
    let (at_a, at_b) = (join(&a, &alice).await, join(&b, &alice).await);
    let (bob_a, _) = (join(&a, &bob).await, join(&b, &bob).await);

    let req = copy_of(message(&bob, "m1"), &alice, &bob, 2);
    let (x, y) = (at_a.send(req.clone()).await.unwrap(), at_b.send(req.clone()).await.unwrap());
    let (fx, fy) = (x.route_facts.clone().unwrap(), y.route_facts.unwrap());
    assert_eq!((x.conversation.as_deref(), x.content_digest.as_deref()), (Some("main"), Some(fx.facts[0].content_digest.as_str())));
    assert!(!fx.settled, "two legs are never settled by one hub alone");

    let all = RouteFacts::union(n(1), &[&fx, &fy], true).unwrap();
    assert_eq!(all.facts.iter().map(|f| f.hub_id.as_str()).collect::<Vec<_>>(), [HUB_A, HUB_B]);
    let stored = at_a.publish_message_routes("m1", None, &all).await.unwrap();
    assert_eq!(stored, all);
    assert_eq!(bob_a.message_routes("m1", None).await.unwrap(), all, "the recipient reads both holders");
    assert_eq!(at_b.message_routes("m1", None).await.unwrap().facts.len(), 1);

    // an identical retry is the same acceptance, other content under the same id is refused
    let again = at_a.send(req).await.unwrap();
    assert!(again.duplicate);
    assert_eq!(again.content_digest, x.content_digest);
    let other = copy_of(SendRequest::new(bob.slug(), "changed").id(MessageId::new("m1").unwrap()).sent_at(AT), &alice, &bob, 2);
    let e = at_a.send(other).await.unwrap_err();
    assert!(matches!(&e, Error::Refused(Refusal::Copy { kind: CopyErrorKind::CopyConflict, status: 409, .. })), "{e:?}");

    let batch = bob_a.poll_stream(PollConfig::default()).next_batch().await.unwrap();
    let m: &Envelope = &batch.messages[0];
    assert_eq!((m.conversation.as_deref(), &m.content_digest), (Some("main"), &x.content_digest));
    assert_eq!(m.route_facts.as_ref().unwrap().facts.len(), 2);
}

#[test]
fn facts_that_disagree_about_one_hub_are_not_merged() {
    let fact = |hub: &str, at: &str| json!({"hub_id":hub,"name":"H","id":"m1","from_owner":"a","to_owner":"b",
        "content_digest":"d","accepted_at":at,"key_version":"1","signature":"s"});
    let facts = |f: Value| -> RouteFacts {
        serde_json::from_value(json!({"generation":"1","settled":false,"facts":[f]})).unwrap()
    };
    let (one, two) = (facts(fact(HUB_A, "t1")), facts(fact(HUB_A, "t2")));
    assert!(RouteFacts::union(n(1), &[&one, &two], false).is_err());
    assert_eq!(RouteFacts::union(n(1), &[&one, &one], false).unwrap().facts.len(), 1);
    assert!(RouteFacts::union(n(1), &[], true).is_err(), "nothing accepted can't be settled");
}

#[tokio::test]
async fn a_malformed_copy_is_refused_before_it_is_sent() {
    let hub = MockHub::start().await;
    let (alice, bob) = (Identity::generate("alice", None).unwrap(), Identity::generate("bob", None).unwrap());
    let c = join(&hub, &alice).await;
    let good = || copy_of(message(&bob, "m1"), &alice, &bob, 1);
    let e = c.send(good()).await.unwrap_err();
    assert!(matches!(e, Error::UnsupportedFeature { feature: "message_copies_v1", .. }), "{e:?}");

    hub.enable_multihub(HUB_A);
    c.refresh_capabilities().await.unwrap();
    let input = |e: Error| matches!(e, Error::InvalidInput(_));
    let mut no_time = good();
    no_time.sent_at = None;
    assert!(input(c.send(no_time).await.unwrap_err()), "sent_at is required");
    let mut no_id = good();
    no_id.id = None;
    assert!(input(c.send(no_id).await.unwrap_err()), "a retry needs the same id");
    let mut bad_id = good();
    bad_id.id = Some(MessageId::new("a/b").unwrap());
    assert!(input(c.send(bad_id).await.unwrap_err()));
    let mut no_push = copy_of(message(&bob, "m1"), &alice, &bob, 2);
    no_push.copy.as_mut().unwrap().push_selectors = None;
    assert!(input(c.send(no_push).await.unwrap_err()), "several legs must say who alerts");
    let thread = ThreadSendRequest::new(bob.slug(), "review", "x").id(MessageId::new("m2").unwrap()).sent_at(AT);
    let digest = thread.content_digest(&owner(&alice), &owner(&bob), None, &[]).unwrap();
    let thread = thread.copy(CopyExtension::new(owner(&alice), owner(&bob), digest, n(1), n(1)));
    assert!(input(c.send_in_thread(thread).await.unwrap_err()), "a thread copy needs this hub's thread_ref");
    assert!(input(c.message_routes("a/b", None).await.unwrap_err()));
    assert!(hub.poll_bodies().is_empty());
}

#[test]
fn a_body_part_needs_its_full_hash_for_the_digest() {
    let req = SendRequest::with_body_part("bob", "part").id(MessageId::new("m").unwrap()).sent_at(AT);
    let h = "0".repeat(64);
    assert!(req.content_digest(&h, &h, None, &[]).is_err());
    assert!(req.content_digest(&h, &h, Some(&h), &[]).is_ok());
}

#[test]
fn copy_refusals_are_typed_and_selectors_are_not_printed() {
    for (status, code, kind) in [
        (409, "copy_conflict", CopyErrorKind::CopyConflict),
        (409, "stale_generation", CopyErrorKind::StaleGeneration),
        (409, "thread_changed", CopyErrorKind::ThreadChanged),
        (409, "owner_changed", CopyErrorKind::OwnerChanged),
        (422, "invalid_copy", CopyErrorKind::InvalidCopy),
        (422, "invalid_facts", CopyErrorKind::InvalidFacts),
    ] {
        match classify_error(status, None, json!({"code":code,"detail":"x"})) {
            Error::Refused(Refusal::Copy { kind: k, status: s, detail }) => {
                assert_eq!((k, s, detail.as_str()), (kind, status, "x"))
            }
            e => panic!("{code}: {e:?}"),
        }
    }
    let c = CopyExtension::new("a", "b", "d", n(1), n(2))
        .push_selectors(Selectors { to: vec!["secret".into()], from: vec![] });
    assert!(!format!("{c:?}").contains("secret"));
}
