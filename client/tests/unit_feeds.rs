//! Feed methods, sessions and errors of `HubClient` against the in-process mock hub
//! (`mock-hub`): what goes on the wire, local refusals, and the contract's own
//! counting examples (feeds-client-contract.md A3 "Skip to older unread posts" and
//! "Unread only").

#![cfg(all(feature = "mock-hub", not(target_arch = "wasm32")))]

use std::collections::BTreeMap;

use bytes::Bytes;
use mailhub_client::mock::{MockHub, MOCK_HUB_ID};
use mailhub_client::{
    Auth, Error, FeedBodyRequest, FeedDeliveryChange, FeedDeliveryRequest, FeedDownloadRequest,
    FeedErrorKind, FeedListRequest, FeedMarkReadRequest, FeedMode, FeedNameRequest,
    FeedNewsKind, FeedPictureRequest, FeedPictureWrite, FeedReactionAction, FeedReactionRequest,
    FeedReadRequest, FeedReadRun, FeedReadStateRequest, FeedRemoveRequest, FeedResolveRequest, FeedSendRequest, FeedStateRequest,
    FeedSubscribeRequest, FeedSubscribersRequest, FeedUploadRequest, HubClient, Identity,
    PollConfig, PushRegistration, PushRemoval, Refusal, RegisterRequest, StreamConfig,
    SyncConfig, UploadSource,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

async fn client(hub: &MockHub, label: &str) -> (HubClient, Identity) {
    let id = Identity::generate(label, None).unwrap();
    let c = HubClient::builder(hub.url())
        .unwrap()
        .auth(Auth::Shared(id.clone()))
        .stream_config(StreamConfig::default().time_divisor(1000))
        .build()
        .unwrap();
    c.register(RegisterRequest::new(label)).await.unwrap();
    (c, id)
}

fn feed_refusal(e: &Error) -> &mailhub_client::FeedRefusal {
    match e {
        Error::Refused(Refusal::Feed(f)) => f,
        other => panic!("expected a feed refusal, got {other:?}"),
    }
}

/// Ten posts by alice in `build`; returns (alice, bob).
async fn ten_posts(hub: &MockHub) -> (HubClient, HubClient) {
    let (alice, _) = client(hub, "alice").await;
    let (bob, _) = client(hub, "bob").await;
    alice
        .send_feed(FeedSendRequest::new("build", "post 1").create_if_missing(Some("Build updates".into())))
        .await
        .unwrap();
    for i in 2..=10 {
        alice.send_feed(FeedSendRequest::new("build", format!("post {i}"))).await.unwrap();
    }
    (alice, bob)
}

fn seqs(page: &mailhub_client::FeedReadPage) -> Vec<u64> {
    page.posts.iter().map(|p| p.seq).collect()
}

#[tokio::test]
async fn feed_methods_refuse_locally_on_a_hub_without_feeds() {
    let hub = MockHub::start().await;
    let (c, _) = client(&hub, "alice").await;
    hub.set_features(&["sync", "threads", "unifiedpush"]);
    c.refresh_capabilities().await.unwrap();

    let calls: Vec<Error> = vec![
        c.list_feeds(FeedListRequest::new()).await.unwrap_err(),
        c.resolve_feed(FeedResolveRequest::new("build")).await.unwrap_err(),
        c.send_feed(FeedSendRequest::new("build", "hi")).await.unwrap_err(),
        c.read_feed(FeedReadRequest::new("build")).await.unwrap_err(),
        c.subscribe_feed(FeedSubscribeRequest::new("build")).await.unwrap_err(),
        c.mark_feed_read(FeedMarkReadRequest::through("build", 1)).await.unwrap_err(),
        c.feed_picture(FeedPictureRequest::new("build")).await.unwrap_err(),
        c.register_push(PushRegistration::unifiedpush("desk", "https://p.example/x", "k", "a").feeds(true))
            .await
            .unwrap_err(),
    ];
    for e in &calls {
        assert!(matches!(e, Error::UnsupportedFeature { feature: "feeds", .. }), "{e:?}");
    }
    assert!(hub.feed_requests().is_empty(), "nothing is sent to an older hub");
}

#[tokio::test]
async fn local_validation_sends_nothing() {
    let hub = MockHub::start().await;
    let (c, _) = client(&hub, "alice").await;
    let bad = [
        c.send_feed(FeedSendRequest::new("Build", "hi")).await.unwrap_err(),
        c.send_feed(FeedSendRequest::empty("build")).await.unwrap_err(),
        c.send_feed(FeedSendRequest::new("build", "a\0b")).await.unwrap_err(),
        c.send_feed(FeedSendRequest::new("build", "hi").op("bad op")).await.unwrap_err(),
        c.read_feed(FeedReadRequest::new("build").limit(0)).await.unwrap_err(),
        c.mark_feed_read(FeedMarkReadRequest::new("build")).await.unwrap_err(),
        c.mark_feed_read(FeedMarkReadRequest::ids("build", (0..101).map(|i| format!("p{i}")))).await.unwrap_err(),
        c.set_feed_state(FeedStateRequest::new("build", 0).mode(FeedMode::Subscribe)).await.unwrap_err(),
        c.set_feed_state(FeedStateRequest::new("build", 0)).await.unwrap_err(),
    ];
    for e in &bad {
        assert!(matches!(e, Error::InvalidInput(_)), "{e:?}");
    }
    assert!(hub.feed_requests().is_empty());
}

#[tokio::test]
async fn hub_id_is_filled_from_healthz_and_a_different_hub_is_refused() {
    let hub = MockHub::start().await;
    let (c, _) = client(&hub, "alice").await;
    c.send_feed(FeedSendRequest::new("build", "hi").create_if_missing(None)).await.unwrap();
    let reqs = hub.feed_requests();
    assert_eq!(reqs[0].path, "/api/feeds/send");
    assert_eq!(reqs[0].params["hub_id"], json!(MOCK_HUB_ID));

    let n = hub.feed_requests().len();
    let e = c
        .resolve_feed(FeedResolveRequest::new("build").hub_id("another-hub"))
        .await
        .unwrap_err();
    assert!(
        matches!(&e, Error::HubIdMismatch { expected, actual } if expected == "another-hub" && actual == MOCK_HUB_ID),
        "{e:?}"
    );
    assert_eq!(hub.feed_requests().len(), n, "a mismatched hub id sends nothing");
    c.resolve_feed(FeedResolveRequest::new("build").hub_id(MOCK_HUB_ID)).await.unwrap();
}

#[tokio::test]
async fn send_create_resolve_name_list_and_unread_receipts() {
    let hub = MockHub::start().await;
    let (alice, _) = client(&hub, "alice").await;
    let (bob, _) = client(&hub, "bob").await;

    let missing = alice.send_feed(FeedSendRequest::new("build", "hi")).await.unwrap_err();
    assert_eq!(feed_refusal(&missing).kind, FeedErrorKind::NotFound, "a mistyped name creates nothing");

    let first = alice
        .send_feed(FeedSendRequest::new("build", "Starting").create_if_missing(Some("Build updates".into())).op("m1"))
        .await
        .unwrap();
    assert!(first.created && first.seq == 1);
    assert_eq!(first.unread, Some(0));
    let again = alice
        .send_feed(FeedSendRequest::new("build", "Starting").create_if_missing(Some("Build updates".into())).op("m1"))
        .await
        .unwrap();
    assert!(again.duplicate, "resending the same op replays the receipt");
    assert_eq!(again.post_id, first.post_id);
    let clash = alice
        .send_feed(FeedSendRequest::new("build", "Other").op("m1"))
        .await
        .unwrap_err();
    assert_eq!(feed_refusal(&clash).reason.as_deref(), Some("operation"));

    alice.send_feed(FeedSendRequest::new("build", "Ready")).await.unwrap();
    let sent = bob.send_feed(FeedSendRequest::new("build", "Hello")).await.unwrap();
    assert_eq!(sent.unread, Some(2), "an inspecting sender learns its unread count");

    let head = bob.resolve_feed(FeedResolveRequest::new("build")).await.unwrap();
    assert_eq!(head.head, 3);
    assert_eq!(head.feed.name.as_deref(), Some("Build updates"));
    assert_eq!(head.feed.state.mode, FeedMode::Off);

    let named = bob.set_feed_name(FeedNameRequest::clear("build")).await.unwrap();
    assert_eq!(named.name, None);
    let reqs = hub.feed_requests();
    assert_eq!(reqs.last().unwrap().params["name"], Value::Null, "the clear goes as an explicit null");

    alice.send_feed(FeedSendRequest::new("shop-app", "x").create_if_missing(None)).await.unwrap();
    let all = bob.list_feeds(FeedListRequest::new()).await.unwrap();
    assert_eq!(all.items.iter().map(|f| f.id.as_str()).collect::<Vec<_>>(), ["build", "shop-app"]);
    let mine = bob.list_feeds(FeedListRequest::new().mine(true)).await.unwrap();
    assert!(mine.items.is_empty());
    let q = bob.list_feeds(FeedListRequest::new().query("sh").limit(1)).await.unwrap();
    assert_eq!(q.items.len(), 1);
    let list_req = hub.feed_requests().into_iter().rev().find(|r| r.path == "/api/feeds").unwrap();
    assert_eq!(list_req.params["q"], json!("sh"));
    assert!(list_req.params.get("mine").is_none(), "mine false is not sent (K8)");
}

#[tokio::test]
async fn send_with_return_unread_marks_what_it_returns() {
    let hub = MockHub::start().await;
    let (_alice, bob) = ten_posts(&hub).await;
    hub.set_max_feed_history(Some(4));
    bob.refresh_capabilities().await.unwrap();
    let sent = bob.send_feed(FeedSendRequest::new("build", "me too").return_unread(true)).await.unwrap();
    let posts = sent.posts.as_ref().unwrap();
    assert_eq!(posts.iter().map(|p| p.seq).collect::<Vec<_>>(), [7, 8, 9, 10], "newest up to the maximum, oldest first");
    assert!(posts.iter().all(|p| p.read == Some(false)));
    assert_eq!((sent.more_unread, sent.more, sent.unread), (Some(6), Some(6), None));
    let again = bob.send_feed(FeedSendRequest::new("build", "again")).await.unwrap();
    assert_eq!(again.unread, Some(6), "exactly the returned posts were marked");
}

#[tokio::test]
async fn read_marks_returns_flags_and_replays_with_the_same_key() {
    let hub = MockHub::start().await;
    let (_alice, bob) = ten_posts(&hub).await;
    let req = FeedReadRequest::new("build").limit(3);
    let key = req.idempotency_key.clone();
    let page = bob.read_feed(req.clone()).await.unwrap();
    assert_eq!(seqs(&page), [8, 9, 10]);
    assert!(page.posts.iter().all(|p| p.read == Some(false)));
    assert_eq!((page.more, page.more_unread), (7, 7));
    assert_eq!(page.before_cursor.as_deref(), Some("B8"));
    assert!(page.newer.is_none(), "newer counts only on a positioned read");

    let rec = hub.feed_requests().into_iter().rev().find(|r| r.path == "/api/feeds/read").unwrap();
    assert_eq!(rec.idempotency_key.as_deref(), Some(key.as_str()));
    assert!(rec.params.get("idempotency_key").is_none());

    let replay = bob.read_feed(req).await.unwrap();
    assert_eq!(replay, page, "resending the same request replays the original selection");

    let next = bob.read_feed(FeedReadRequest::new("build").limit(3)).await.unwrap();
    assert!(next.posts.iter().all(|p| p.read == Some(true)), "a fresh read sees them as read");
    let older = bob
        .read_feed(FeedReadRequest::new("build").cursor(page.before_cursor.clone().unwrap()).limit(3))
        .await
        .unwrap();
    assert_eq!(seqs(&older), [5, 6, 7]);
    assert_eq!((older.newer, older.newer_unread), (Some(3), Some(0)));
}

#[tokio::test]
async fn contract_example_skip_to_older_unread_posts() {
    let hub = MockHub::start().await;
    let (_alice, bob) = ten_posts(&hub).await;
    // Posts 7 and 8 read; the first page shows 9 and 10.
    bob.mark_feed_read(FeedMarkReadRequest::ids("build", ["p7", "p8"])).await.unwrap();
    let page = bob.read_feed(FeedReadRequest::new("build").limit(2)).await.unwrap();
    assert_eq!(seqs(&page), [9, 10]);
    assert_eq!((page.more, page.more_unread), (8, 6));
    assert_eq!(page.before_cursor.as_deref(), Some("B9"));
    assert_eq!(page.unread_cursor.as_deref(), Some("U6"), "post 8 is read, the nearest older unread is 6");

    let jump = bob
        .read_feed(FeedReadRequest::new("build").cursor("U6").limit(3))
        .await
        .unwrap();
    assert_eq!(seqs(&jump), [4, 5, 6]);
    assert_eq!((jump.newer, jump.newer_unread), (Some(4), Some(0)));
    assert_eq!((jump.more, jump.more_unread), (3, 3));
    assert!(jump.unread_cursor.is_none(), "post 3 is unread: only the normal continuation");

    let sub = bob.subscribe_feed(FeedSubscribeRequest::new("build").unread_only(false).limit(2)).await.unwrap();
    assert!(sub.unread_cursor.is_none() && sub.newer.is_none(), "subscribe never returns them");
}

#[tokio::test]
async fn contract_example_unread_only() {
    let hub = MockHub::start().await;
    let (_alice, bob) = ten_posts(&hub).await;
    // Only 4, 8 and 10 unread out of ten.
    bob.mark_feed_read(FeedMarkReadRequest::ids("build", ["p1", "p2", "p3", "p5", "p6", "p7", "p9"]))
        .await
        .unwrap();
    let first = bob
        .read_feed(FeedReadRequest::new("build").unread_only(true).limit(2))
        .await
        .unwrap();
    assert_eq!(seqs(&first), [8, 10]);
    assert_eq!((first.more, first.more_unread), (7, 1));
    let cursor = first.before_cursor.clone().expect("a cursor");
    let next = bob
        .read_feed(FeedReadRequest::new("build").unread_only(true).cursor(cursor).limit(2))
        .await
        .unwrap();
    assert_eq!(seqs(&next), [4]);
    assert_eq!((next.more, next.more_unread), (3, 0));
    assert_eq!((next.newer, next.newer_unread), (Some(6), Some(0)));
    let none = bob
        .read_feed(FeedReadRequest::new("build").unread_only(true))
        .await
        .unwrap();
    assert!(none.posts.is_empty() && none.more == 0 && none.more_unread == 0 && none.before_cursor.is_none());
}

#[tokio::test]
async fn p7_read_state_restarts_when_marks_change_between_pages() {
    let hub = MockHub::start().await;
    let (alice, _) = client(&hub, "alice").await;
    let bob_id = Identity::generate("bob", None).unwrap();
    let device = |hub: &MockHub| {
        HubClient::builder(hub.url())
            .unwrap()
            .auth(Auth::Shared(bob_id.clone()))
            .build()
            .unwrap()
    };
    let (bob, bob2) = (device(&hub), device(&hub));
    bob.register(RegisterRequest::new("bob")).await.unwrap();
    alice.send_feed(FeedSendRequest::new("build", "1").create_if_missing(None)).await.unwrap();
    for i in 2..=14 {
        alice.send_feed(FeedSendRequest::new("build", i.to_string())).await.unwrap();
    }
    bob.mark_feed_read(FeedMarkReadRequest::through("build", 4)).await.unwrap();
    bob.mark_feed_read(FeedMarkReadRequest::ids("build", ["p9", "p10", "p13", "p14"])).await.unwrap();

    let first = bob.feed_read_state(FeedReadStateRequest::new("build").limit(1)).await.unwrap();
    assert_eq!(first.read_through, 4);
    assert_eq!(first.runs, [FeedReadRun { first: 9, last: 10 }]);
    let after = first.next.clone().expect("more runs");

    bob2.mark_feed_read(FeedMarkReadRequest::ids("build", ["p5", "p6", "p7", "p8"])).await.unwrap();
    let e = bob
        .feed_read_state(FeedReadStateRequest::new("build").after(after).limit(1))
        .await
        .unwrap_err();
    let f = feed_refusal(&e);
    assert_eq!((f.status, f.reason.as_deref()), (409, Some("revision")));

    let again = bob.feed_read_state(FeedReadStateRequest::new("build").limit(1)).await.unwrap();
    assert_eq!(again.read_through, 10);
    assert_eq!(again.runs, [FeedReadRun { first: 13, last: 14 }], "11 and 12 are still unread");
    assert!(again.next.is_none());
    assert!(again.read_rev > first.read_rev);
}

#[tokio::test]
async fn subscribe_delivery_reactions_state_and_news() {
    let hub = MockHub::start().await;
    let (alice, bob) = ten_posts(&hub).await;

    let mut sync = bob.sync_stream(SyncConfig::new("desk").wait_secs(0).feeds_cursor(Some(String::new())));
    let snap = sync.next_batch().await.unwrap();
    assert!(snap.feeds.as_ref().unwrap().changes.is_empty());
    let news_cursor = sync.feeds_cursor().unwrap().to_string();

    let sub = bob.subscribe_feed(FeedSubscribeRequest::new("build").limit(3)).await.unwrap();
    assert_eq!(seqs(&sub), [8, 9, 10], "a plain subscribe returns unread posts (A8)");
    assert_eq!((sub.more, sub.more_unread), (7, 7));
    assert_eq!(sub.before_cursor.as_deref(), Some("B8"));
    let rec = hub.feed_requests().into_iter().rev().find(|r| r.path == "/api/feeds/subscribe").unwrap();
    assert_eq!(rec.params, json!({"hub_id": MOCK_HUB_ID, "feed_id": "build", "limit": 3}));
    assert!(rec.idempotency_key.is_some());

    let head = bob.resolve_feed(FeedResolveRequest::new("build")).await.unwrap();
    assert_eq!(head.feed.state.mode, FeedMode::Subscribe);
    assert_eq!(head.feed.state.start, Some(10));
    let rev = head.feed.state.rev;

    let p11 = alice.send_feed(FeedSendRequest::new("build", "eleven")).await.unwrap();
    alice
        .react_feed(FeedReactionRequest::new("build", p11.post_id.clone(), FeedReactionAction::Add, "👍"))
        .await
        .unwrap();
    let news = sync.next_batch().await.unwrap();
    let kinds: Vec<FeedNewsKind> = news.feeds.as_ref().unwrap().changes.iter().map(|c| c.kind).collect();
    assert!(kinds.contains(&FeedNewsKind::Dirty), "{kinds:?}");
    assert_ne!(sync.feeds_cursor().unwrap(), news_cursor, "the session advanced its feed cursor");

    let page = bob.feed_delivery(FeedDeliveryRequest::new("build", rev, "")).await.unwrap();
    assert!(matches!(&page.changes[0], FeedDeliveryChange::Post { post } if post.seq == 11 && post.read == Some(false)));
    match &page.changes[1] {
        FeedDeliveryChange::Reactions { post_id, reactions } => {
            assert_eq!(*post_id, p11.post_id);
            let r = reactions.as_ref().unwrap();
            assert_eq!(r[0].emoji, "👍");
            assert_eq!(r[0].count, 1);
            assert_eq!(r[0].actors.as_ref().unwrap().len(), 1);
        }
        other => panic!("{other:?}"),
    }
    assert!(!page.more && !page.reset && !page.truncated);
    let later = bob.feed_delivery(FeedDeliveryRequest::new("build", rev, page.cursor.clone())).await.unwrap();
    assert!(later.changes.is_empty());
    let after = bob.read_feed(FeedReadRequest::new("build").limit(1)).await.unwrap();
    assert_eq!(after.posts[0].read, Some(false), "delivery marks nothing read");

    let unlist = bob.set_feed_state(FeedStateRequest::new("build", rev).listed(false)).await.unwrap_err();
    assert_eq!(
        feed_refusal(&unlist).status,
        422,
        "K28: listed false while subscribed is the hub's refusal, not a local one"
    );
    let listed = bob.set_feed_state(FeedStateRequest::new("build", rev).listed(true)).await.unwrap();
    bob.feed_delivery(FeedDeliveryRequest::new("build", listed.rev, page.cursor.clone()))
        .await
        .expect("a listing change alone never makes the consumer stale (K4)");

    let subs = alice.feed_subscribers(FeedSubscribersRequest::new("build")).await.unwrap();
    assert_eq!(subs.count, 1);

    // K49: `listed(true)` while listed changed nothing, so `rev` is unchanged; a stale
    // `rev` is one from before a real change.
    let off = bob.set_feed_state(FeedStateRequest::unsubscribe("build", listed.rev)).await.unwrap();
    assert_eq!(off.mode, FeedMode::Off);
    let stale = bob.set_feed_state(FeedStateRequest::new("build", rev).listed(true)).await.unwrap_err();
    let f = feed_refusal(&stale);
    assert_eq!((f.kind, f.reason.as_deref()), (FeedErrorKind::Conflict, Some("revision")));
    assert_eq!(f.rev.as_deref(), Some(off.rev.to_string().as_str()));
    let unlisted = bob.set_feed_state(FeedStateRequest::new("build", off.rev).listed(false)).await.unwrap();
    assert!(!unlisted.listed && unlisted.mode == FeedMode::Off, "K28: listed false alone is accepted while off");
    let gone = bob.feed_delivery(FeedDeliveryRequest::new("build", off.rev, "")).await.unwrap_err();
    assert_eq!(feed_refusal(&gone).kind, FeedErrorKind::Conflict);

    let rm = alice.remove_feed_post(FeedRemoveRequest::new("build", p11.post_id.clone())).await.unwrap();
    assert!(rm.removed);
    let not_mine = bob.remove_feed_post(FeedRemoveRequest::new("build", "p1")).await.unwrap_err();
    assert_eq!(feed_refusal(&not_mine).kind, FeedErrorKind::NotFound);
}

#[tokio::test]
async fn unset_feed_cursors_send_exactly_todays_requests() {
    let hub = MockHub::start().await;
    let (c, id) = client(&hub, "alice").await;
    let mut sync = c.sync_stream(SyncConfig::new("desk").wait_secs(0));
    let batch = sync.next_batch().await.unwrap();
    assert!(batch.feeds.is_none());
    assert!(hub.sync_bodies().iter().all(|b| b.get("feeds").is_none()));
    let mut poll = c.poll_stream(PollConfig::new().wait_secs(0));
    let pb = poll.next_batch().await.unwrap();
    assert!(pb.feeds.is_none());
    assert!(hub.poll_bodies().iter().all(|b| b.get("feeds").is_none()));

    // A hub without `feeds`: a configured cursor is left out quietly (K11).
    hub.set_features(&["sync", "threads"]);
    c.refresh_capabilities().await.unwrap();
    let mut sync = c.sync_stream(SyncConfig::new("desk").wait_secs(0).feeds_cursor(Some(String::new())));
    assert!(sync.next_batch().await.unwrap().feeds.is_none());
    let mut cursors = BTreeMap::new();
    cursors.insert(id.slug().to_string(), String::new());
    let mut poll = c.poll_stream(PollConfig::new().wait_secs(0).feeds_cursors(Some(cursors)));
    assert!(poll.next_batch().await.unwrap().feeds.is_none());
    assert!(hub.sync_bodies().iter().all(|b| b.get("feeds").is_none()));
    assert!(hub.poll_bodies().iter().all(|b| b.get("feeds").is_none()));
}

#[tokio::test]
async fn poll_session_carries_feed_cursors_per_identity() {
    let hub = MockHub::start().await;
    let (alice, _) = client(&hub, "alice").await;
    let (bob, bob_id) = client(&hub, "bob").await;
    alice.send_feed(FeedSendRequest::new("build", "one").create_if_missing(None)).await.unwrap();
    bob.subscribe_feed(FeedSubscribeRequest::new("build").limit(0)).await.unwrap();

    let mut cursors = BTreeMap::new();
    cursors.insert(bob_id.slug().to_string(), String::new());
    cursors.insert("not-mine.000000".to_string(), String::new());
    let mut poll = bob.poll_stream(PollConfig::new().wait_secs(0).feeds_cursors(Some(cursors)));
    let first = poll.next_batch().await.unwrap();
    let news = &first.feeds.as_ref().unwrap()[bob_id.slug()];
    assert_eq!(news.changes[0].feed_id, "build");
    assert_eq!(news.changes[0].kind, FeedNewsKind::State);
    let sent = hub.poll_bodies().last().unwrap().clone();
    assert_eq!(sent["feeds"], json!({ bob_id.slug(): "" }), "only proved identities are asked for");

    alice.send_feed(FeedSendRequest::new("build", "two")).await.unwrap();
    let second = poll.next_batch().await.unwrap();
    let news = &second.feeds.as_ref().unwrap()[bob_id.slug()];
    assert_eq!(news.changes[0].kind, FeedNewsKind::Dirty);
    assert_eq!(poll.feeds_cursors().unwrap()[bob_id.slug()], news.cursor);
    let sent = hub.poll_bodies().last().unwrap().clone();
    assert_ne!(sent["feeds"][bob_id.slug()], json!(""), "the next poll resumed from the returned cursor");
}

#[tokio::test]
async fn upload_send_download_and_long_body() {
    let hub = MockHub::start().await;
    let (alice, _) = client(&hub, "alice").await;
    let (bob, _) = client(&hub, "bob").await;
    let data: Vec<u8> = (0..5000u32).map(|i| (i % 251) as u8).collect();
    let sha = hex::encode(Sha256::digest(&data));

    let up = alice
        .upload_feed_file(
            FeedUploadRequest::new("build", "plan.bin").mime("application/octet-stream").create_if_missing(true),
            UploadSource::Bytes(Bytes::from(data.clone())),
        )
        .await
        .unwrap();
    assert_eq!((up.file.bytes, up.file.sha256.as_str()), (5000, sha.as_str()));
    let rec = hub.feed_requests().into_iter().rev().find(|r| r.path == "/api/feeds/files").unwrap();
    assert_eq!(rec.params["bytes"], json!("5000"));
    assert_eq!(rec.params["sha256"], json!(sha));
    assert_eq!(rec.params["create_if_missing"], json!("true"));
    assert_eq!(rec.params["hub_id"], json!(MOCK_HUB_ID), "hub_id goes in the query beside slug");

    let long = "é".repeat(40_000); // 80,000 bytes
    let part = alice
        .upload_feed_file(FeedUploadRequest::new("build", "body.txt").create_if_missing(true), UploadSource::Bytes(Bytes::from(long.clone())))
        .await
        .unwrap();
    let sent = alice
        .send_feed(FeedSendRequest::empty("build").body_part(part.file.id.clone()).file(up.file.id.clone()).create_if_missing(None))
        .await
        .unwrap();

    let page = bob.read_feed(FeedReadRequest::new("build")).await.unwrap();
    let post = &page.posts[0];
    assert_eq!(post.body_bytes, Some(80_000), "a long text comes cut, with its size (P1)");
    assert_eq!(post.body.as_ref().unwrap().chars().count(), 20_000);

    let mut text = Vec::new();
    let got = bob.feed_body(FeedBodyRequest::new("build", sent.post_id.clone()), &mut text).await.unwrap();
    assert_eq!(String::from_utf8(text).unwrap(), long);
    assert_eq!((got.size, got.streamed, got.status), (80_000, 80_000, 200));

    let mut full = Vec::new();
    let d = bob
        .download_feed_file(FeedDownloadRequest::new("build", sent.post_id.clone(), up.file.id.clone()), &mut full)
        .await
        .unwrap();
    assert_eq!(full, data);
    assert_eq!((d.status, d.streamed, d.size, d.sha256.as_str()), (200, 5000, 5000, sha.as_str()));

    let mut tail = data[..1000].to_vec();
    let r = bob
        .download_feed_file(FeedDownloadRequest::new("build", sent.post_id.clone(), up.file.id.clone()).offset(1000), &mut tail)
        .await
        .unwrap();
    assert_eq!((r.status, r.streamed, r.size), (206, 4000, 5000));
    assert_eq!(tail, data, "a resumed download completes the file");

    let wrong = bob
        .download_feed_file(FeedDownloadRequest::new("build", "p9", up.file.id.clone()), &mut Vec::new())
        .await
        .unwrap_err();
    assert_eq!(feed_refusal(&wrong).kind, FeedErrorKind::NotFound);
    let range = bob
        .download_feed_file(FeedDownloadRequest::new("build", sent.post_id.clone(), up.file.id.clone()).offset(5000), &mut Vec::new())
        .await
        .unwrap_err();
    assert_eq!(feed_refusal(&range).kind, FeedErrorKind::Range);
}

#[tokio::test]
async fn picture_set_get_clear() {
    let hub = MockHub::start().await;
    let (alice, _) = client(&hub, "alice").await;
    alice.send_feed(FeedSendRequest::new("build", "x").create_if_missing(None)).await.unwrap();
    let none = alice.feed_picture(FeedPictureRequest::new("build")).await.unwrap();
    assert!(none.data.is_none() && none.revision.is_none() && none.width == 0);

    let png = encode_png(64, 64, png::ColorType::Rgba, png::BitDepth::Eight, false);
    let set = alice.set_feed_picture(FeedPictureWrite::png("build", &png)).await.unwrap();
    let got = alice.feed_picture(FeedPictureRequest::new("build")).await.unwrap();
    assert_eq!(got.revision, set.revision);
    assert_eq!((got.width, got.height, got.bytes), (64, 64, png.len() as u64));

    alice.set_feed_picture(FeedPictureWrite::clear("build")).await.unwrap();
    let cleared = alice.feed_picture(FeedPictureRequest::new("build")).await.unwrap();
    assert!(cleared.data.is_none());
    assert!(cleared.at.is_some(), "a clear keeps its time");
}

fn encode_png(width: u32, height: u32, color: png::ColorType, depth: png::BitDepth, text: bool) -> Vec<u8> {
    let channels = match color {
        png::ColorType::Rgba => 4,
        png::ColorType::Rgb => 3,
        png::ColorType::GrayscaleAlpha => 2,
        _ => 1,
    };
    let per = if depth == png::BitDepth::Sixteen { 2 } else { 1 };
    let mut bytes = Vec::new();
    {
        let mut enc = png::Encoder::new(&mut bytes, width, height);
        enc.set_color(color);
        enc.set_depth(depth);
        if text {
            enc.add_text_chunk("Software".into(), "an editor".into()).unwrap();
        }
        let mut w = enc.write_header().unwrap();
        w.write_image_data(&vec![90u8; (width * height * channels * per) as usize]).unwrap();
    }
    bytes
}

#[tokio::test]
async fn k51_the_mock_accepts_only_what_the_hubs_picture_validator_accepts() {
    let hub = MockHub::start().await;
    let (alice, _) = client(&hub, "alice").await;
    alice.send_feed(FeedSendRequest::new("build", "x").create_if_missing(None)).await.unwrap();
    let good = encode_png(64, 64, png::ColorType::Rgba, png::BitDepth::Eight, false);
    alice.set_feed_picture(FeedPictureWrite::png("build", &good)).await.expect("a square 8-bit RGBA PNG");
    let rgb = encode_png(32, 32, png::ColorType::Rgb, png::BitDepth::Eight, false);
    alice.set_feed_picture(FeedPictureWrite::png("build", &rgb)).await.expect("a square 8-bit RGB PNG");
    let refused = [
        ("not square", encode_png(128, 64, png::ColorType::Rgba, png::BitDepth::Eight, false)),
        ("over 512", encode_png(513, 513, png::ColorType::Rgb, png::BitDepth::Eight, false)),
        ("a text chunk", encode_png(64, 64, png::ColorType::Rgba, png::BitDepth::Eight, true)),
        ("16-bit", encode_png(16, 16, png::ColorType::Rgba, png::BitDepth::Sixteen, false)),
        ("grey levels", encode_png(16, 16, png::ColorType::Grayscale, png::BitDepth::Eight, false)),
        ("not a PNG", b"GIF89a not a png at all".to_vec()),
    ];
    for (why, data) in refused {
        let e = alice.set_feed_picture(FeedPictureWrite::png("build", &data)).await.unwrap_err();
        let r = feed_refusal(&e);
        assert_eq!((r.status, r.kind), (422, FeedErrorKind::Invalid), "{why}: {r:?}");
        assert_eq!(r.code, "feed_invalid", "{why}");
    }
}

#[tokio::test]
async fn push_registration_with_and_without_feeds() {
    let hub = MockHub::start().await;
    let (c, _) = client(&hub, "alice").await;
    c.register_push(PushRegistration::unifiedpush("desk", "https://p.example/x", "k", "a")).await.unwrap();
    c.register_push(PushRegistration::unifiedpush("desk", "https://p.example/x", "k", "a").feeds(true))
        .await
        .unwrap();
    let bodies = hub.push_bodies();
    assert!(bodies[0].get("feeds").is_none(), "without feeds the registration is as before");
    assert_eq!(bodies[1]["feeds"], json!(true));
    let off = c.unregister_push(PushRemoval::new("desk")).await.unwrap();
    assert!(!off.registered);
    let rec = hub.feed_requests().into_iter().rev().find(|r| r.method == "DELETE").unwrap();
    assert_eq!(rec.params, json!({"device_id": "desk"}));
}

#[tokio::test]
async fn structured_errors_reach_the_caller() {
    let hub = MockHub::start().await;
    let (c, _) = client(&hub, "alice").await;
    let e = c.read_feed(FeedReadRequest::new("nothing-here")).await.unwrap_err();
    let f = feed_refusal(&e);
    assert_eq!((f.status, f.code.as_str(), f.kind), (404, "feed_not_found", FeedErrorKind::NotFound));

    hub.inject_http_status(401, json!({"code":"identity_required","detail":"no valid org credentials"}), None);
    let e = c.read_feed(FeedReadRequest::new("build")).await.unwrap_err();
    assert!(matches!(e, Error::Unauthorized { .. }), "auth loss is never empty history: {e:?}");

    hub.inject_http_status(429, json!({"detail":"slow down","retry_after":3}), Some("3"));
    let e = c
        .react_feed(FeedReactionRequest::new("build", "p1", FeedReactionAction::Add, "👍"))
        .await
        .unwrap_err();
    assert!(matches!(e, Error::RateLimited { .. }), "{e:?}");

    hub.inject_http_status(403, json!({"code":"hub_token_revoked","detail":"revoked"}), None);
    let e = c.list_feeds(FeedListRequest::new()).await.unwrap_err();
    assert!(matches!(e, Error::HubToken(_)), "{e:?}");
}

/// Review mc0c85983608d A2: the change log keeps one coalesced change per post, so a
/// consumer that is behind receives only the tombstone of a withdrawn post.
#[tokio::test]
async fn delivery_sends_only_the_tombstone_of_a_withdrawn_post() {
    let hub = MockHub::start().await;
    let (alice, bob) = ten_posts(&hub).await;
    bob.subscribe_feed(FeedSubscribeRequest::new("build").limit(0)).await.unwrap();
    let rev = bob.resolve_feed(FeedResolveRequest::new("build")).await.unwrap().feed.state.rev;
    let p11 = alice.send_feed(FeedSendRequest::new("build", "eleven")).await.unwrap();
    let p12 = alice.send_feed(FeedSendRequest::new("build", "twelve")).await.unwrap();
    alice.remove_feed_post(FeedRemoveRequest::new("build", p11.post_id.clone())).await.unwrap();
    let page = bob.feed_delivery(FeedDeliveryRequest::new("build", rev, "")).await.unwrap();
    assert_eq!(page.changes.len(), 2, "{:?}", page.changes);
    assert!(matches!(&page.changes[0], FeedDeliveryChange::Post { post } if post.id == p12.post_id));
    assert!(matches!(&page.changes[1], FeedDeliveryChange::Removed { post } if post.id == p11.post_id));
    let again = bob.feed_delivery(FeedDeliveryRequest::new("build", rev, page.cursor.clone())).await.unwrap();
    assert!(again.changes.is_empty());
}

/// A6: changes queued from an old subscription are dropped after unsubscribe.
#[tokio::test]
async fn news_drops_dirty_hints_of_an_ended_subscription() {
    let hub = MockHub::start().await;
    let (alice, bob) = ten_posts(&hub).await;
    let mut sync = bob.sync_stream(SyncConfig::new("desk").wait_secs(0).feeds_cursor(Some(String::new())));
    sync.next_batch().await.unwrap();
    bob.subscribe_feed(FeedSubscribeRequest::new("build").limit(0)).await.unwrap();
    let rev = bob.resolve_feed(FeedResolveRequest::new("build")).await.unwrap().feed.state.rev;
    alice.send_feed(FeedSendRequest::new("build", "eleven")).await.unwrap();
    bob.set_feed_state(FeedStateRequest::unsubscribe("build", rev)).await.unwrap();
    let news = sync.next_batch().await.unwrap();
    let kinds: Vec<FeedNewsKind> = news.feeds.as_ref().unwrap().changes.iter().map(|c| c.kind).collect();
    assert!(!kinds.contains(&FeedNewsKind::Dirty), "{kinds:?}");
    assert!(kinds.contains(&FeedNewsKind::State), "{kinds:?}");
}

/// Retry keys are scoped by owner and key, not by route: the same op elsewhere is 409.
#[tokio::test]
async fn an_op_reused_on_another_route_is_an_operation_conflict() {
    let hub = MockHub::start().await;
    let (alice, _) = client(&hub, "alice").await;
    alice
        .send_feed(FeedSendRequest::new("build", "one").create_if_missing(None).op("op-shared-1"))
        .await
        .unwrap();
    let e = alice
        .set_feed_name(FeedNameRequest::set("build", "Build").op("op-shared-1"))
        .await
        .unwrap_err();
    let f = feed_refusal(&e);
    assert_eq!((f.status, f.reason.as_deref()), (409, Some("operation")));
}

/// A wrong method on a feed route is 405 `method_not_allowed` with `Allow`, as the hub.
#[tokio::test]
async fn a_wrong_method_is_405_with_allow() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let hub = MockHub::start().await;
    let addr = hub.url().trim_start_matches("http://").trim_end_matches('/').to_string();
    let mut sock = tokio::net::TcpStream::connect(&addr).await.unwrap();
    let req = format!("GET /api/feeds/send HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    sock.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    sock.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf).to_ascii_lowercase();
    assert!(text.starts_with("http/1.1 405"), "{text}");
    assert!(text.contains("\r\nallow: post\r\n"), "{text}");
    assert!(text.contains("\"code\":\"method_not_allowed\""), "{text}");
}

/// K46: `mark_read` skips the ids the caller can't see; 404 only when ids alone mark nothing.
#[tokio::test]
async fn k46_mark_read_skips_a_withdrawn_id_and_marks_the_others() {
    let hub = MockHub::start().await;
    let (alice, bob) = ten_posts(&hub).await;
    alice.remove_feed_post(FeedRemoveRequest::new("build", "p5")).await.unwrap();
    bob.mark_feed_read(FeedMarkReadRequest::ids("build", ["p3", "p5", "p7", "p99"]))
        .await
        .expect("one withdrawn id and one unknown id don't refuse the batch");
    let unread = bob
        .read_feed(FeedReadRequest::new("build").unread_only(true).limit(50))
        .await
        .unwrap();
    assert_eq!(seqs(&unread), vec![1, 2, 4, 6, 8, 9, 10], "p3 and p7 are marked; p5 is gone");

    for alone in [vec!["p5"], vec!["p99"], vec!["p5", "p99"]] {
        let e = bob.mark_feed_read(FeedMarkReadRequest::ids("build", alone.clone())).await.unwrap_err();
        let f = feed_refusal(&e);
        assert_eq!((f.status, f.code.as_str()), (404, "feed_not_found"), "{alone:?}");
    }
    bob.mark_feed_read(FeedMarkReadRequest::ids("build", ["p5"]).inspected(true))
        .await
        .expect("with inspected it isn't ids alone");
}

/// K49: a `state` call that leaves the subscription and the listing as they were keeps
/// `rev` and answers 200 with the current one.
#[tokio::test]
async fn k49_a_state_call_that_changes_nothing_keeps_rev() {
    let hub = MockHub::start().await;
    let (_alice, bob) = ten_posts(&hub).await;
    bob.subscribe_feed(FeedSubscribeRequest::new("build").limit(0)).await.unwrap();
    let rev = bob.resolve_feed(FeedResolveRequest::new("build")).await.unwrap().feed.state.rev;
    let same = bob.set_feed_state(FeedStateRequest::new("build", rev).listed(true)).await.unwrap();
    assert_eq!(same.rev, rev, "listed true while listed changes nothing");
    let off = bob.set_feed_state(FeedStateRequest::unsubscribe("build", rev)).await.expect("rev is still current");
    assert!(off.rev > rev);
    let again = bob.set_feed_state(FeedStateRequest::unsubscribe("build", off.rev)).await.unwrap();
    assert_eq!(again.rev, off.rev, "off while off changes nothing");
    let unlisted = bob.set_feed_state(FeedStateRequest::new("build", off.rev).listed(false)).await.unwrap();
    assert!(unlisted.rev > off.rev, "a real change still moves rev");
}

// ------------------------------------------------------------------------------ 5b references

fn news_kinds(batch: &mailhub_client::SyncBatch) -> Vec<FeedNewsKind> {
    batch.feeds.as_ref().map(|n| n.changes.iter().map(|c| c.kind).collect()).unwrap_or_default()
}

fn marked(posts: &[mailhub_client::FeedPost]) -> Vec<u64> {
    posts.iter().filter(|p| p.reference).map(|p| p.seq).collect()
}

/// 5b addendum section 3: the mark is on every post the hub returns to the reader it
/// references, and nowhere else. The mock has no mention rule: the test says which posts
/// are references (`MockHub::mark_feed_reference`).
#[tokio::test]
async fn b5_the_mark_follows_the_reader_on_every_path() {
    let hub = MockHub::start().await;
    let (alice, alice_id) = client(&hub, "alice").await;
    let (bob, bob_id) = client(&hub, "bob").await;
    let (carol, _) = client(&hub, "carol").await;
    alice
        .send_feed(FeedSendRequest::new("build", "post 1").create_if_missing(Some("Build updates".into())))
        .await
        .unwrap();
    bob.subscribe_feed(FeedSubscribeRequest::new("build").limit(0)).await.unwrap();
    let rev = bob.resolve_feed(FeedResolveRequest::new("build")).await.unwrap().feed.state.rev;
    let p2 = alice.send_feed(FeedSendRequest::new("build", "for bob")).await.unwrap();
    alice.send_feed(FeedSendRequest::new("build", "for nobody")).await.unwrap();
    hub.mark_feed_reference("build", &p2.post_id, bob_id.slug());
    hub.mark_feed_reference("build", &p2.post_id, alice_id.slug());

    let page = bob.feed_delivery(FeedDeliveryRequest::new("build", rev, "")).await.unwrap();
    let delivered: Vec<mailhub_client::FeedPost> = page
        .changes
        .iter()
        .filter_map(|c| match c {
            FeedDeliveryChange::Post { post } => Some((**post).clone()),
            _ => None,
        })
        .collect();
    assert_eq!(marked(&delivered), [2], "delivery");
    let all = || FeedReadRequest::new("build").unread_only(false);
    assert_eq!(marked(&bob.read_feed(all()).await.unwrap().posts), [2], "read");
    assert!(marked(&alice.read_feed(all()).await.unwrap().posts).is_empty(), "never on the reader's own post");
    assert!(marked(&carol.read_feed(all()).await.unwrap().posts).is_empty(), "another reader sees no mark");
    let (dave, dave_id) = client(&hub, "dave").await;
    hub.mark_feed_reference("build", &p2.post_id, dave_id.slug());
    let sub = dave.subscribe_feed(FeedSubscribeRequest::new("build").unread_only(false).limit(10)).await.unwrap();
    assert_eq!(marked(&sub.posts), [2], "subscribe");
}

/// 5b addendum section 4: the flag on `state`.
#[tokio::test]
async fn b5_references_only_follows_the_state_rules() {
    let hub = MockHub::start().await;
    let (alice, _) = client(&hub, "alice").await;
    let (bob, _) = client(&hub, "bob").await;
    alice
        .send_feed(FeedSendRequest::new("build", "post 1").create_if_missing(Some("Build updates".into())))
        .await
        .unwrap();
    let mut sync = bob.sync_stream(SyncConfig::new("desk").wait_secs(0).feeds_cursor(Some(String::new())));
    sync.next_batch().await.unwrap();

    // off: true is refused, false is accepted and changes nothing
    let off_true = bob.set_feed_state(FeedStateRequest::new("build", 0).references_only(true)).await.unwrap_err();
    assert_eq!(feed_refusal(&off_true).status, 422, "true on an account that is off");
    let off_false = bob.set_feed_state(FeedStateRequest::new("build", 0).references_only(false)).await.unwrap();
    assert_eq!((off_false.mode, off_false.rev, off_false.references_only), (FeedMode::Off, 0, false));
    assert!(news_kinds(&sync.next_batch().await.unwrap()).is_empty(), "nothing changed, no hint");

    bob.subscribe_feed(FeedSubscribeRequest::new("build").limit(0)).await.unwrap();
    let rev = bob.resolve_feed(FeedResolveRequest::new("build")).await.unwrap().feed.state.rev;
    sync.next_batch().await.unwrap();

    // on: rev unmoved, the hint sent, the state shows it, the receipt says it
    let on = bob.set_feed_state(FeedStateRequest::new("build", rev).op("q1").references_only(true)).await.unwrap();
    assert_eq!((on.mode, on.rev, on.references_only), (FeedMode::Subscribe, rev, true));
    assert!(news_kinds(&sync.next_batch().await.unwrap()).contains(&FeedNewsKind::State));
    let head = bob.resolve_feed(FeedResolveRequest::new("build")).await.unwrap();
    assert!(head.feed.state.references_only);
    assert_eq!(head.feed.state.rev, rev);
    bob.feed_delivery(FeedDeliveryRequest::new("build", rev, "")).await.expect("delivery keeps its rev");
    let rec = hub.feed_requests().into_iter().rev().find(|r| r.path == "/api/feeds/state").unwrap();
    assert_eq!(
        rec.params,
        json!({"hub_id": MOCK_HUB_ID, "feed_id": "build", "op": "q1", "if_rev": rev.to_string(), "references_only": true})
    );

    // the retry key covers the input
    let replay = bob.set_feed_state(FeedStateRequest::new("build", rev).op("q1").references_only(true)).await.unwrap();
    assert!(replay.duplicate);
    let other = bob.set_feed_state(FeedStateRequest::new("build", rev).op("q1").references_only(false)).await.unwrap_err();
    assert_eq!(feed_refusal(&other).reason.as_deref(), Some("operation"));

    // the same value again: no change, no hint
    bob.set_feed_state(FeedStateRequest::new("build", rev).references_only(true)).await.unwrap();
    assert!(news_kinds(&sync.next_batch().await.unwrap()).is_empty());

    // true on a call that ends off is refused; K48's edge subscribe leaves the flag alone
    let off_and_true = bob
        .set_feed_state(FeedStateRequest::unsubscribe("build", rev).references_only(true))
        .await
        .unwrap_err();
    assert_eq!(feed_refusal(&off_and_true).status, 422, "true on a call that ends off");
    bob.subscribe_feed(FeedSubscribeRequest::new("build").limit(0)).await.unwrap();
    let edge = bob.resolve_feed(FeedResolveRequest::new("build")).await.unwrap().feed.state;
    assert!(edge.references_only, "an edge subscribe keeps it");
    assert_eq!(edge.rev, rev);

    // unsubscribe clears it; a new subscription starts with every post
    let off = bob.set_feed_state(FeedStateRequest::unsubscribe("build", rev)).await.unwrap();
    assert!(!off.references_only);
    assert!(!bob.resolve_feed(FeedResolveRequest::new("build")).await.unwrap().feed.state.references_only);
    bob.subscribe_feed(FeedSubscribeRequest::new("build").limit(0)).await.unwrap();
    assert!(!bob.resolve_feed(FeedResolveRequest::new("build")).await.unwrap().feed.state.references_only);
}

/// 5b addendum sections 1 and 7: the input alone is a valid `state` call, and a hub
/// without `feed_references` is refused locally (as K11 does for `feeds`).
#[tokio::test]
async fn b5_the_flag_needs_the_capability() {
    let hub = MockHub::start().await;
    let (alice, _) = client(&hub, "alice").await;
    alice
        .send_feed(FeedSendRequest::new("build", "post 1").create_if_missing(Some("Build updates".into())))
        .await
        .unwrap();
    assert!(alice.capabilities().await.unwrap().feed_references, "the mock lists it");
    hub.set_features(&["sync", "threads", "feeds"]);
    alice.refresh_capabilities().await.unwrap();
    let before = hub.feed_requests().len();
    for v in [true, false] {
        let e = alice.set_feed_state(FeedStateRequest::new("build", 0).references_only(v)).await.unwrap_err();
        assert!(matches!(e, Error::UnsupportedFeature { feature: "feed_references", .. }), "{e:?}");
    }
    assert_eq!(hub.feed_requests().len(), before, "nothing is sent");
    alice
        .set_feed_state(FeedStateRequest::new("build", 0).listed(true))
        .await
        .expect("the other inputs still go to that hub");
}
