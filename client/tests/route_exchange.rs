#![cfg(all(feature = "mock-hub", not(target_arch = "wasm32")))]
use std::num::NonZeroU64;

use mailhub_client::mock::MockHub;
use mailhub_client::route_exchange::{Cursor, Exchange};
use mailhub_client::{
    Auth, HubClient, Identity, PollBatch, PollConfig, RegisterRequest, SyncBatch, SyncConfig,
};
use serde_json::json;

#[cfg(feature = "stream")]
#[tokio::test]
async fn renegotiate_before_writing_any_private_fields() {
    for forbidden in [true, false] {
        for sync in [true, false] {
            let hub = MockHub::start().await;
            let id = Identity::generate("alice", None).unwrap();
            let client = HubClient::builder(hub.url())
                .unwrap()
                .auth(Auth::Shared(id.clone()))
                .build()
                .unwrap();
            client
                .register(RegisterRequest::new("Alice"))
                .await
                .unwrap();
            hub.set_features(&[
                "sync",
                "stream",
                "device_routes_v1",
                "push_ids_v1",
                "route_facts_v1",
            ]);
            client.refresh_capabilities().await.unwrap();
            if forbidden {
                hub.inject_ws_upgrade_status(403, "");
                hub.set_features(&["sync"]);
            } else {
                hub.set_version(Some("2.8.0"));
                hub.set_features(&["sync", "stream"]);
            }
            let nonce = [19; 16];
            let q = Exchange::new(&id, 42)
                .advertise(&nonce, NonZeroU64::new(2).unwrap())
                .routes(Cursor::Revision("private"))
                .push(Cursor::Continue("private"))
                .route_updates("private");
            let mut bodies = if sync {
                client
                    .sync_stream(SyncConfig::new("device"))
                    .next_batch_with_routes(Some(&q))
                    .await
                    .unwrap();
                hub.sync_bodies()
            } else {
                client
                    .poll_stream(PollConfig::default())
                    .next_batch_with_routes(&[q])
                    .await
                    .unwrap();
                hub.poll_bodies()
            };
            assert_eq!(bodies.len(), 1);
            let body = bodies.pop().unwrap();
            for name in ["receiver_dedup_v1", "routes", "push_dedup", "route_updates"] {
                assert!(
                    body.get(name).is_none(),
                    "leaked {name}, sync={sync}, 403={forbidden}"
                );
            }
            assert_eq!(
                hub.http_sync_calls() + hub.http_poll_calls(),
                u64::from(forbidden)
            );
        }
    }
}

#[tokio::test]
async fn oversized_poll_rotates_complete_viewers_and_preserves_each_cursor() {
    let hub = MockHub::start().await;
    hub.set_features(&["route_facts_v1"]);
    let mut ids = vec![];
    for name in ["alice", "bob", "carol", "dave"] {
        let id = Identity::generate(name, None).unwrap();
        let client = HubClient::builder(hub.url())
            .unwrap()
            .auth(Auth::Shared(id.clone()))
            .build()
            .unwrap();
        client.register(RegisterRequest::new(name)).await.unwrap();
        ids.push(id);
    }
    let client = HubClient::builder(hub.url())
        .unwrap()
        .auth(Auth::multiplex(ids.clone()).unwrap())
        .build()
        .unwrap();
    let mut session = client.poll_stream(PollConfig::default());
    let cursors: Vec<_> = ids
        .iter()
        .map(|id| format!("{}{}", id.slug(), "v".repeat(90000)))
        .collect();
    let requests: Vec<_> = ids
        .iter()
        .zip(&cursors)
        .map(|(id, c)| Exchange::new(id, 42).route_updates(c))
        .collect();
    let mut served = std::collections::BTreeSet::new();
    for _ in 0..ids.len() {
        session.next_batch_with_routes(&requests).await.unwrap();
        let body = hub.poll_bodies().pop().unwrap();
        assert!(serde_json::to_vec(&body).unwrap().len() <= 256 * 1024);
        let map = body["route_updates"].as_object().unwrap();
        assert_eq!(map.len(), 2);
        for (id, cursor) in ids.iter().zip(&cursors) {
            if let Some(got) = map.get(id.slug()) {
                assert_eq!(got.as_str(), Some(cursor.as_str()));
                served.insert(id.slug());
            }
        }
    }
    assert_eq!(served.len(), 4);
    let slug = ids[0].slug();
    let empty = json!({"route_updates":{(slug):""}});
    let exact = 256 * 1024 - serde_json::to_vec(&empty).unwrap().len();
    for length in [exact, exact + 1] {
        let cursor = "x".repeat(length);
        session
            .next_batch_with_routes(&[Exchange::new(&ids[0], 42).route_updates(&cursor)])
            .await
            .unwrap();
        let body = hub.poll_bodies().pop().unwrap();
        assert_eq!(body.get("route_updates").is_some(), length == exact);
        if length == exact {
            assert_eq!(serde_json::to_vec(&body).unwrap().len(), 256 * 1024);
        }
    }
}

#[cfg(feature = "stream")]
#[tokio::test]
async fn oversized_frame_uses_http_and_leaves_the_stream_available() {
    let hub = MockHub::start().await;
    hub.set_ws_max_request(8192);
    hub.set_features(&["stream", "sync", "route_facts_v1"]);
    let id = Identity::generate("alice", None).unwrap();
    let client = HubClient::builder(hub.url())
        .unwrap()
        .auth(Auth::Shared(id.clone()))
        .build()
        .unwrap();
    client
        .register(RegisterRequest::new("Alice"))
        .await
        .unwrap();
    let mut session = client.poll_stream(PollConfig::default());
    let long = "r".repeat(8192);
    for cur in [&long[..], "short"] {
        session
            .next_batch_with_routes(&[Exchange::new(&id, 42).route_updates(cur)])
            .await
            .unwrap();
        assert_eq!(
            hub.poll_bodies().last().unwrap()["route_updates"][id.slug()],
            cur
        );
    }
    assert_eq!((hub.http_poll_calls(), hub.ws_poll_calls()), (1, 1));
    let mut sample = hub.poll_bodies().pop().unwrap();
    sample["route_updates"][id.slug()] = json!("");
    let exact = 8192
        - serde_json::to_vec(&json!({"type":"poll","id":2,"body":sample}))
            .unwrap()
            .len();
    for length in [exact, exact + 1] {
        let cursor = "x".repeat(length);
        session
            .next_batch_with_routes(&[Exchange::new(&id, 42).route_updates(&cursor)])
            .await
            .unwrap();
        assert_eq!(hub.ws_poll_calls(), 2);
        assert_eq!(
            hub.poll_bodies().pop().unwrap()["route_updates"][id.slug()].as_str(),
            Some(cursor.as_str())
        );
    }
    assert_eq!(hub.http_poll_calls(), 2);
}

#[test]
fn private_fields_are_readable_but_not_logged_or_serialized() {
    let news = json!({"cursor":"private_cursor","more":false,"reset":true,"changes":[]});
    let v = json!({"name":"mock","cursor":"c","routes":{"rev":"private_value"},"push_dedup":{"rev":"secret_selector"},"route_updates":news});
    let batch: SyncBatch = serde_json::from_value(v).unwrap();
    assert_eq!(
        batch.routes.as_ref().unwrap().value()["rev"],
        "private_value"
    );
    for output in [format!("{batch:?}"), serde_json::to_string(&batch).unwrap()] {
        assert!(
            !output.contains("private_value")
                && !output.contains("secret_selector")
                && !output.contains("private_cursor")
        );
    }
    assert_eq!(batch.route_updates.unwrap().value(), &news);
    let poll: PollBatch =
        serde_json::from_value(json!({"name":"mock","route_updates":{"alice":news}})).unwrap();
    assert!(!format!("{poll:?}").contains("private_cursor"));
    assert_eq!(poll.route_updates.unwrap().for_slug("alice"), Some(&news));
}

#[tokio::test]
async fn route_exchange_follows_features_auth_and_carrier() {
    for stream in [false, true] {
        let hub = MockHub::start().await;
        let alice = Identity::generate("alice", None).unwrap();
        let bob = Identity::generate("bob", None).unwrap();
        let client = HubClient::builder(hub.url())
            .unwrap()
            .auth(Auth::Shared(alice.clone()))
            .build()
            .unwrap();
        client
            .register(RegisterRequest::new("Alice"))
            .await
            .unwrap();
        let mut sync = client.sync_stream(SyncConfig::new("this-device"));
        let nonce = [7; 16];
        let request = Exchange::new(&alice, 42)
            .advertise(&nonce, NonZeroU64::new(1).unwrap())
            .route_updates("")
            .routes(Cursor::Revision("r1"))
            .push(Cursor::Continue("p1"));
        let features = if stream {
            vec!["sync", "stream"]
        } else {
            vec!["sync"]
        };
        hub.set_features(&features);
        client.refresh_capabilities().await.unwrap();
        sync.next_batch_with_routes(Some(&request)).await.unwrap();
        let legacy = hub.sync_bodies().pop().unwrap();
        assert!(legacy.get("routes").is_none() && legacy.get("push_dedup").is_none());
        assert_eq!(legacy["wait"], 55);
        assert!(legacy.get("route_updates").is_none());

        let mut active = features.clone();
        active.extend(["device_routes_v1", "push_ids_v1", "route_facts_v1"]);
        hub.set_features(&active);
        client.refresh_capabilities().await.unwrap();
        sync.next_batch().await.unwrap();
        assert!(hub.sync_bodies().last().unwrap().get("routes").is_none());
        sync.next_batch_with_routes(Some(&request)).await.unwrap();
        let r = hub.sync_bodies().pop().unwrap();
        assert_eq!(r["receiver_dedup_v1"], true);
        assert_eq!(r["routes"]["generation"], "1");
        assert_eq!(r["routes"]["rev"], "r1");
        assert_eq!(r["push_dedup"], json!({"want":true,"epoch":42,"next":"p1"}));
        assert_eq!(r["wait"], 25);
        assert_eq!(r["route_updates"], "");
        let mut poll = client.poll_stream(PollConfig::default());
        poll.next_batch_with_routes(&[
            request,
            Exchange::new(&bob, 42)
                .duplicate_safe()
                .route_updates("other"),
        ])
        .await
        .unwrap();
        let p = hub.poll_bodies().pop().unwrap();
        assert_eq!(p["receiver_dedup_v1"], json!({(alice.slug()):true}));
        assert_eq!(p["routes"][alice.slug()], r["routes"]);
        assert_eq!(p["push_dedup"][alice.slug()], r["push_dedup"]);
        assert_eq!(p["route_updates"], json!({(alice.slug()):""}));
        let stop = Exchange::new(&alice, 42)
            .suspend(&nonce, NonZeroU64::new(1).unwrap())
            .route_updates("applied");
        sync.next_batch_with_routes(Some(&stop)).await.unwrap();
        let s = hub.sync_bodies().pop().unwrap();
        assert_eq!(s["wait"], 0);
        assert_eq!(s["routes"]["suspend"], true);
        assert_eq!(s["routes"]["advertise"], r["routes"]["advertise"]);
        assert_eq!(s["routes"]["generation"], "1");
        assert_eq!(s["receiver_dedup_v1"], true);
        assert_eq!(s["route_updates"], "applied");
        assert!(s["routes"].get("want").is_none());
        poll.next_batch_with_routes(&[stop]).await.unwrap();
        let stopped = hub.poll_bodies().pop().unwrap();
        assert_eq!(stopped["routes"][alice.slug()], s["routes"]);
        if stream {
            assert_eq!(stopped["wait"], 0);
        }
        if stream {
            assert!(hub.ws_sync_calls() > 0 && hub.ws_poll_calls() > 0);
        } else {
            assert!(hub.http_sync_calls() > 0 && hub.http_poll_calls() > 0);
            hub.inject_http_status(422, json!({"detail":"legacy validation"}), None);
            let q = Exchange::new(&alice, 42).duplicate_safe();
            sync.next_batch_with_routes(Some(&q)).await.unwrap();
            assert!(hub
                .sync_bodies()
                .last()
                .unwrap()
                .get("receiver_dedup_v1")
                .is_none());
        }
    }
}
