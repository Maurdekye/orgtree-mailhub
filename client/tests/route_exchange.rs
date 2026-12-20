#![cfg(all(feature = "mock-hub", not(target_arch = "wasm32")))]
use std::num::NonZeroU64;

use mailhub_client::mock::MockHub;
use mailhub_client::route_exchange::{Cursor, Exchange};
use mailhub_client::{
    Auth, HubClient, Identity, PollConfig, RegisterRequest, SyncBatch, SyncConfig,
};
use serde_json::json;

#[test]
fn private_fields_are_readable_but_not_logged_or_serialized() {
    let v = json!({"name":"mock","cursor":"c","routes":{"rev":"private_value"},"push_dedup":{"rev":"secret_selector"}});
    let batch: SyncBatch = serde_json::from_value(v).unwrap();
    assert_eq!(
        batch.routes.as_ref().unwrap().value()["rev"],
        "private_value"
    );
    for output in [format!("{batch:?}"), serde_json::to_string(&batch).unwrap()] {
        assert!(!output.contains("private_value") && !output.contains("secret_selector"));
    }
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

        let mut active = features.clone();
        active.extend(["device_routes_v1", "push_ids_v1"]);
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
        let mut poll = client.poll_stream(PollConfig::default());
        poll.next_batch_with_routes(&[request, Exchange::new(&bob, 42).duplicate_safe()])
            .await
            .unwrap();
        let p = hub.poll_bodies().pop().unwrap();
        assert_eq!(p["receiver_dedup_v1"], json!({(alice.slug()):true}));
        assert_eq!(p["routes"][alice.slug()], r["routes"]);
        assert_eq!(p["push_dedup"][alice.slug()], r["push_dedup"]);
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
