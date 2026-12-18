//! Feed methods and sessions of `HubClient` against the REAL hub (`mailhub::server` on
//! loopback), on a throwaway PostgreSQL from the hub's own test support (`HUB_TEST_PG` or
//! `HUB_TEST_DATABASE_URL`; neither set is a failure, not a skip). Milestone 3 of the
//! feeds client piece: the same contract the mock tests (`unit_feeds.rs`) check, without
//! what only the mock can see (recorded requests). Post ids and cursors are the hub's own
//! opaque strings here, so the tests take them from answers and never spell them.
//!
//! The extras (files, long bodies, name, picture, reactions, withdrawal) are at the end.

#![cfg(not(target_arch = "wasm32"))]

#[path = "../../hub/tests/support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use mailhub::server;
use bytes::Bytes;
use mailhub_client::{
    Auth, Error, FeedBodyRequest, FeedDeliveryChange, FeedDeliveryRequest, FeedDownloadRequest,
    FeedErrorKind, FeedListRequest, FeedMarkReadRequest, FeedMode, FeedNameRequest,
    FeedNewsKind, FeedPictureRequest, FeedPictureWrite, FeedReactionAction, FeedReactionRequest,
    FeedReadPage, FeedReadRequest, FeedReadRun, FeedReadStateRequest, FeedRemoveRequest,
    FeedResolveRequest, FeedSendRequest, FeedStateRequest, FeedSubscribeRequest,
    FeedSubscribersRequest, FeedUploadRequest, HubClient, Identity, PollConfig, Refusal,
    RegisterRequest, StreamConfig, SyncConfig, UploadSource,
};
use sha2::{Digest, Sha256};

/// A real hub served on loopback; dropping it stops the server (the database goes with
/// the `TestPg`).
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

fn device(hub: &RealHub, id: &Identity) -> HubClient {
    HubClient::builder(&hub.url)
        .unwrap()
        .auth(Auth::Shared(id.clone()))
        .client_label("feeds-real-hub-test/0.1")
        .stream_config(StreamConfig::default().time_divisor(200))
        .build()
        .unwrap()
}

async fn client(hub: &RealHub, label: &str) -> (HubClient, Identity) {
    let id = Identity::generate(label, None).unwrap();
    let c = device(hub, &id);
    c.register(RegisterRequest::new(label)).await.unwrap();
    (c, id)
}

fn feed_refusal(e: &Error) -> &mailhub_client::FeedRefusal {
    match e {
        Error::Refused(Refusal::Feed(f)) => f,
        other => panic!("expected a feed refusal, got {other:?}"),
    }
}

fn seqs(page: &FeedReadPage) -> Vec<u64> {
    page.posts.iter().map(|p| p.seq).collect()
}

/// Ten posts by alice in `build`; returns (alice, bob, the post ids by seq, index 0 = p1).
async fn ten_posts(hub: &RealHub) -> (HubClient, HubClient, Vec<String>) {
    let (alice, _) = client(hub, "alice").await;
    let (bob, _) = client(hub, "bob").await;
    let mut ids = vec![];
    let first = alice
        .send_feed(FeedSendRequest::new("build", "post 1").create_if_missing(Some("Build updates".into())))
        .await
        .unwrap();
    ids.push(first.post_id);
    for i in 2..=10 {
        ids.push(alice.send_feed(FeedSendRequest::new("build", format!("post {i}"))).await.unwrap().post_id);
    }
    (alice, bob, ids)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn send_create_resolve_list_and_unread_receipts() {
    let hub = real_hub("fc_send").await;
    let (alice, _) = client(&hub, "alice").await;
    let (bob, _) = client(&hub, "bob").await;

    let missing = alice.send_feed(FeedSendRequest::new("build", "hi")).await.unwrap_err();
    assert_eq!(feed_refusal(&missing).kind, FeedErrorKind::NotFound, "a mistyped name creates nothing");

    let first = alice
        .send_feed(FeedSendRequest::new("build", "Starting").create_if_missing(Some("Build updates".into())).op("m1"))
        .await
        .unwrap();
    assert!(first.created && first.seq == 1, "{first:?}");
    assert_eq!(first.unread, Some(0));
    let again = alice
        .send_feed(FeedSendRequest::new("build", "Starting").create_if_missing(Some("Build updates".into())).op("m1"))
        .await
        .unwrap();
    assert!(again.duplicate, "resending the same op replays the receipt");
    assert_eq!(again.post_id, first.post_id);
    let clash = alice.send_feed(FeedSendRequest::new("build", "Other").op("m1")).await.unwrap_err();
    assert_eq!(feed_refusal(&clash).reason.as_deref(), Some("operation"));

    alice.send_feed(FeedSendRequest::new("build", "Ready")).await.unwrap();
    let sent = bob.send_feed(FeedSendRequest::new("build", "Hello")).await.unwrap();
    assert_eq!(sent.unread, Some(2), "an inspecting sender learns its unread count");

    let head = bob.resolve_feed(FeedResolveRequest::new("build")).await.unwrap();
    assert_eq!(head.head, 3);
    assert_eq!(head.feed.name.as_deref(), Some("Build updates"));
    assert_eq!(head.feed.state.mode, FeedMode::Off);

    alice.send_feed(FeedSendRequest::new("shop-app", "x").create_if_missing(None)).await.unwrap();
    let all = bob.list_feeds(FeedListRequest::new()).await.unwrap();
    let mut names: Vec<&str> = all.items.iter().map(|f| f.id.as_str()).collect();
    names.sort();
    assert_eq!(names, ["build", "shop-app"]);
    let q = bob.list_feeds(FeedListRequest::new().query("sh").limit(1)).await.unwrap();
    assert_eq!(q.items.iter().map(|f| f.id.as_str()).collect::<Vec<_>>(), ["shop-app"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_marks_what_it_returns_and_replays_with_the_same_key() {
    let hub = real_hub("fc_read").await;
    let (_alice, bob, _) = ten_posts(&hub).await;
    let req = FeedReadRequest::new("build").limit(3);
    let page = bob.read_feed(req.clone()).await.unwrap();
    assert_eq!(seqs(&page), [8, 9, 10]);
    assert!(page.posts.iter().all(|p| p.read == Some(false)));
    assert_eq!((page.more, page.more_unread), (7, 7));
    assert!(page.before_cursor.is_some());
    assert!(page.newer.is_none(), "newer counts only on a positioned read");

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn contract_example_skip_to_older_unread_posts() {
    let hub = real_hub("fc_skip").await;
    let (_alice, bob, ids) = ten_posts(&hub).await;
    // Posts 7 and 8 read; the first page shows 9 and 10.
    bob.mark_feed_read(FeedMarkReadRequest::ids("build", [ids[6].clone(), ids[7].clone()])).await.unwrap();
    let page = bob.read_feed(FeedReadRequest::new("build").limit(2)).await.unwrap();
    assert_eq!(seqs(&page), [9, 10]);
    assert_eq!((page.more, page.more_unread), (8, 6));
    let jump_to = page.unread_cursor.clone().expect("post 8 is read: a cursor to the nearest older unread");

    let jump = bob.read_feed(FeedReadRequest::new("build").cursor(jump_to).limit(3)).await.unwrap();
    assert_eq!(seqs(&jump), [4, 5, 6]);
    assert_eq!((jump.newer, jump.newer_unread), (Some(4), Some(0)));
    assert_eq!((jump.more, jump.more_unread), (3, 3));
    assert!(jump.unread_cursor.is_none(), "post 3 is unread: only the normal continuation");

    let sub = bob.subscribe_feed(FeedSubscribeRequest::new("build").unread_only(false).limit(2)).await.unwrap();
    assert!(sub.unread_cursor.is_none() && sub.newer.is_none(), "subscribe never returns them");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn contract_example_unread_only() {
    let hub = real_hub("fc_unread").await;
    let (_alice, bob, ids) = ten_posts(&hub).await;
    // Only 4, 8 and 10 unread out of ten.
    let read: Vec<String> = [1, 2, 3, 5, 6, 7, 9].iter().map(|n| ids[n - 1].clone()).collect();
    bob.mark_feed_read(FeedMarkReadRequest::ids("build", read)).await.unwrap();
    let first = bob.read_feed(FeedReadRequest::new("build").unread_only(true).limit(2)).await.unwrap();
    assert_eq!(seqs(&first), [8, 10]);
    assert_eq!((first.more, first.more_unread), (7, 1));
    let cursor = first.before_cursor.clone().expect("a cursor");
    let next = bob.read_feed(FeedReadRequest::new("build").unread_only(true).cursor(cursor).limit(2)).await.unwrap();
    assert_eq!(seqs(&next), [4]);
    assert_eq!((next.more, next.more_unread), (3, 0));
    assert_eq!((next.newer, next.newer_unread), (Some(6), Some(0)));
    let none = bob.read_feed(FeedReadRequest::new("build").unread_only(true)).await.unwrap();
    assert!(none.posts.is_empty() && none.more == 0 && none.more_unread == 0 && none.before_cursor.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mark_read_and_read_state_runs() {
    let hub = real_hub("fc_marks").await;
    let (alice, _) = client(&hub, "alice").await;
    let bob_id = Identity::generate("bob", None).unwrap();
    let (bob, bob2) = (device(&hub, &bob_id), device(&hub, &bob_id));
    bob.register(RegisterRequest::new("bob")).await.unwrap();
    let mut ids = vec![alice.send_feed(FeedSendRequest::new("build", "1").create_if_missing(None)).await.unwrap().post_id];
    for i in 2..=14 {
        ids.push(alice.send_feed(FeedSendRequest::new("build", i.to_string())).await.unwrap().post_id);
    }
    let by_seq = |ns: &[usize]| ns.iter().map(|n| ids[n - 1].clone()).collect::<Vec<_>>();
    bob.mark_feed_read(FeedMarkReadRequest::through("build", 4)).await.unwrap();
    bob.mark_feed_read(FeedMarkReadRequest::ids("build", by_seq(&[9, 10, 13, 14]))).await.unwrap();

    let first = bob.feed_read_state(FeedReadStateRequest::new("build").limit(1)).await.unwrap();
    assert_eq!(first.read_through, 4);
    assert_eq!(first.runs, [FeedReadRun { first: 9, last: 10 }]);
    let after = first.next.clone().expect("more runs");

    bob2.mark_feed_read(FeedMarkReadRequest::ids("build", by_seq(&[5, 6, 7, 8]))).await.unwrap();
    let e = bob.feed_read_state(FeedReadStateRequest::new("build").after(after).limit(1)).await.unwrap_err();
    let f = feed_refusal(&e);
    assert_eq!((f.status, f.reason.as_deref()), (409, Some("revision")), "P7: marks changed between pages");

    let again = bob.feed_read_state(FeedReadStateRequest::new("build").limit(1)).await.unwrap();
    assert_eq!(again.read_through, 10);
    assert_eq!(again.runs, [FeedReadRun { first: 13, last: 14 }], "11 and 12 are still unread");
    assert!(again.next.is_none());
    assert!(again.read_rev > first.read_rev);

    // K46: an id that names no post of this feed is skipped among others, and 404 alone.
    bob.mark_feed_read(FeedMarkReadRequest::ids("build", [ids[10].clone(), "pnosuchpost".to_string()]))
        .await
        .expect("an unknown id among visible ones doesn't refuse the batch (K46)");
    let alone = bob.mark_feed_read(FeedMarkReadRequest::ids("build", ["pnosuchpost"])).await.unwrap_err();
    let f = feed_refusal(&alone);
    assert_eq!((f.status, f.code.as_str()), (404, "feed_not_found"));
    let state = bob.feed_read_state(FeedReadStateRequest::new("build")).await.unwrap();
    assert_eq!(state.read_through, 11, "post 11 was marked by the mixed batch");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscribe_delivery_state_subscribers_and_news_on_sync() {
    let hub = real_hub("fc_sub").await;
    let (alice, bob, _) = ten_posts(&hub).await;

    let mut sync = bob.sync_stream(SyncConfig::new("desk").wait_secs(0).feeds_cursor(Some(String::new())));
    let snap = sync.next_batch().await.unwrap();
    assert!(snap.feeds.is_some(), "a hub with feeds answers the feed cursor");
    let news_cursor = sync.feeds_cursor().unwrap().to_string();

    let sub = bob.subscribe_feed(FeedSubscribeRequest::new("build").limit(3)).await.unwrap();
    assert_eq!(seqs(&sub), [8, 9, 10], "a plain subscribe returns unread posts (A8)");
    assert_eq!((sub.more, sub.more_unread), (7, 7));

    let head = bob.resolve_feed(FeedResolveRequest::new("build")).await.unwrap();
    assert_eq!(head.feed.state.mode, FeedMode::Subscribe);
    assert_eq!(head.feed.state.start, Some(10));
    let rev = head.feed.state.rev;

    alice.send_feed(FeedSendRequest::new("build", "eleven")).await.unwrap();
    let mut kinds = vec![];
    for _ in 0..20 {
        let news = sync.next_batch().await.unwrap();
        kinds.extend(news.feeds.iter().flat_map(|f| f.changes.iter().map(|c| c.kind)));
        if kinds.contains(&FeedNewsKind::Dirty) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(kinds.contains(&FeedNewsKind::Dirty), "{kinds:?}");
    assert_ne!(sync.feeds_cursor().unwrap(), news_cursor, "the session advanced its feed cursor");

    let page = bob.feed_delivery(FeedDeliveryRequest::new("build", rev, "")).await.unwrap();
    assert!(
        page.changes.iter().any(|c| matches!(c, FeedDeliveryChange::Post { post } if post.seq == 11 && post.read == Some(false))),
        "{:?}",
        page.changes
    );
    assert!(!page.more && !page.reset && !page.truncated);
    let later = bob.feed_delivery(FeedDeliveryRequest::new("build", rev, page.cursor.clone())).await.unwrap();
    assert!(later.changes.is_empty());
    let after = bob.read_feed(FeedReadRequest::new("build").limit(1)).await.unwrap();
    assert_eq!(after.posts[0].read, Some(false), "delivery marks nothing read");

    let unlist = bob.set_feed_state(FeedStateRequest::new("build", rev).listed(false)).await.unwrap_err();
    assert_eq!(feed_refusal(&unlist).status, 422, "K28: listed false while subscribed is the hub's refusal");
    let listed = bob.set_feed_state(FeedStateRequest::new("build", rev).listed(true)).await.unwrap();
    assert_eq!(listed.rev, rev, "K49: listed true while listed changes nothing and keeps rev");
    bob.feed_delivery(FeedDeliveryRequest::new("build", listed.rev, page.cursor.clone()))
        .await
        .expect("a listing change alone never makes the consumer stale (K4)");

    let subs = alice.feed_subscribers(FeedSubscribersRequest::new("build")).await.unwrap();
    assert_eq!(subs.count, 1);

    let off = bob.set_feed_state(FeedStateRequest::unsubscribe("build", listed.rev)).await.unwrap();
    assert_eq!(off.mode, FeedMode::Off);
    assert!(off.rev > rev);
    let stale = bob.set_feed_state(FeedStateRequest::new("build", rev).listed(true)).await.unwrap_err();
    let f = feed_refusal(&stale);
    assert_eq!((f.kind, f.reason.as_deref()), (FeedErrorKind::Conflict, Some("revision")));
    assert_eq!(f.rev.as_deref(), Some(off.rev.to_string().as_str()), "409 carries the current rev");
    let unlisted = bob.set_feed_state(FeedStateRequest::new("build", off.rev).listed(false)).await.unwrap();
    assert!(!unlisted.listed && unlisted.mode == FeedMode::Off, "K28: listed false alone is accepted while off");
    let gone = bob.feed_delivery(FeedDeliveryRequest::new("build", off.rev, "")).await.unwrap_err();
    assert_eq!(feed_refusal(&gone).kind, FeedErrorKind::Conflict);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poll_session_carries_feed_cursors_per_identity() {
    let hub = real_hub("fc_poll").await;
    let (alice, _) = client(&hub, "alice").await;
    let (bob, bob_id) = client(&hub, "bob").await;
    alice.send_feed(FeedSendRequest::new("build", "one").create_if_missing(None)).await.unwrap();
    bob.subscribe_feed(FeedSubscribeRequest::new("build").limit(0)).await.unwrap();

    let mut cursors = BTreeMap::new();
    cursors.insert(bob_id.slug().to_string(), String::new());
    let mut poll = bob.poll_stream(PollConfig::new().wait_secs(0).feeds_cursors(Some(cursors)));
    let first = poll.next_batch().await.unwrap();
    let news = &first.feeds.as_ref().expect("feed news on poll")[bob_id.slug()];
    assert!(
        news.changes.iter().any(|c| c.feed_id == "build" && c.kind == FeedNewsKind::State),
        "the subscription is news: {:?}",
        news.changes
    );

    alice.send_feed(FeedSendRequest::new("build", "two")).await.unwrap();
    let mut dirty = false;
    for _ in 0..20 {
        let b = poll.next_batch().await.unwrap();
        if let Some(n) = b.feeds.as_ref().and_then(|f| f.get(bob_id.slug())) {
            dirty |= n.changes.iter().any(|c| c.feed_id == "build" && c.kind == FeedNewsKind::Dirty);
            assert_eq!(poll.feeds_cursors().unwrap()[bob_id.slug()], n.cursor, "the session keeps the returned cursor");
        }
        if dirty {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(dirty, "a post in a subscribed feed is dirty news on poll");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wrong_hub_id_is_refused_and_an_unknown_feed_is_not_found() {
    let hub = real_hub("fc_errors").await;
    let (alice, _) = client(&hub, "alice").await;
    let e = alice.read_feed(FeedReadRequest::new("nowhere")).await.unwrap_err();
    let f = feed_refusal(&e);
    assert_eq!((f.status, f.code.as_str()), (404, "feed_not_found"));
    let e = alice
        .resolve_feed(FeedResolveRequest::new("build").hub_id("00000000-0000-0000-0000-000000000000"))
        .await
        .unwrap_err();
    assert!(matches!(e, Error::HubIdMismatch { .. }), "{e:?}");
}

fn png(width: u32, height: u32) -> Vec<u8> {
    let mut bytes = Vec::new();
    {
        let mut enc = png::Encoder::new(&mut bytes, width, height);
        enc.set_color(png::ColorType::Rgba);
        enc.set_depth(png::BitDepth::Eight);
        let mut w = enc.write_header().unwrap();
        w.write_image_data(&vec![200u8; (width * height * 4) as usize]).unwrap();
    }
    bytes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upload_send_download_and_long_body() {
    let hub = real_hub("fc_files").await;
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
    assert_eq!(up.file.mime, "application/octet-stream");

    let long = "\u{e9}".repeat(40_000); // 80,000 bytes
    let part = alice
        .upload_feed_file(FeedUploadRequest::new("build", "body.txt").create_if_missing(true), UploadSource::Bytes(Bytes::from(long.clone())))
        .await
        .unwrap();
    let sent = alice
        .send_feed(FeedSendRequest::empty("build").body_part(part.file.id.clone()).file(up.file.id.clone()).create_if_missing(None))
        .await
        .unwrap();

    let page = bob.read_feed(FeedReadRequest::new("build")).await.unwrap();
    let post = page.posts.iter().find(|p| p.id == sent.post_id).expect("the post");
    assert_eq!(post.body_bytes, Some(80_000), "a long text comes cut, with its size (P1)");
    assert!(post.body.as_ref().unwrap().len() < 80_000, "the inline text is cut");
    assert_eq!(post.files.iter().map(|f| f.id.as_str()).collect::<Vec<_>>(), [up.file.id.as_str()]);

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

    let range = bob
        .download_feed_file(FeedDownloadRequest::new("build", sent.post_id.clone(), up.file.id.clone()).offset(5000), &mut Vec::new())
        .await
        .unwrap_err();
    assert_eq!(feed_refusal(&range).kind, FeedErrorKind::Range);
    let wrong = bob
        .download_feed_file(FeedDownloadRequest::new("build", "pnosuchpost", up.file.id.clone()), &mut Vec::new())
        .await
        .unwrap_err();
    assert_eq!(feed_refusal(&wrong).kind, FeedErrorKind::NotFound);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn name_and_picture_set_get_clear() {
    let hub = real_hub("fc_pic").await;
    let (alice, _) = client(&hub, "alice").await;
    alice.send_feed(FeedSendRequest::new("build", "x").create_if_missing(Some("Build updates".into()))).await.unwrap();

    let set = alice.set_feed_name(FeedNameRequest::set("build", "Nightly builds")).await.unwrap();
    assert_eq!(set.name.as_deref(), Some("Nightly builds"));
    let head = alice.resolve_feed(FeedResolveRequest::new("build")).await.unwrap();
    assert_eq!(head.feed.name.as_deref(), Some("Nightly builds"));
    let named = alice.set_feed_name(FeedNameRequest::clear("build")).await.unwrap();
    assert_eq!(named.name, None);
    let head = alice.resolve_feed(FeedResolveRequest::new("build")).await.unwrap();
    assert_eq!(head.feed.name, None, "the clear went as an explicit null");

    let none = alice.feed_picture(FeedPictureRequest::new("build")).await.unwrap();
    assert!(none.data.is_none() && none.revision.is_none(), "a feed that never had a picture");

    let pic = png(64, 64);
    let set = alice.set_feed_picture(FeedPictureWrite::png("build", &pic)).await.unwrap();
    let got = alice.feed_picture(FeedPictureRequest::new("build")).await.unwrap();
    assert_eq!(got.revision, set.revision);
    assert_eq!((got.width, got.height), (64, 64));
    assert!(got.data.is_some());

    let clear = alice.set_feed_picture(FeedPictureWrite::clear("build")).await.unwrap();
    let cleared = alice.feed_picture(FeedPictureRequest::new("build")).await.unwrap();
    assert!(cleared.data.is_none());
    assert!(cleared.at.is_some(), "a clear keeps its time (K29)");
    assert_eq!(cleared.revision, clear.revision, "a clear has its own revision (K29)");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reactions_and_a_withdrawal_reach_delivery() {
    let hub = real_hub("fc_react").await;
    let (alice, bob, ids) = ten_posts(&hub).await;
    bob.subscribe_feed(FeedSubscribeRequest::new("build").limit(0)).await.unwrap();
    let rev = bob.resolve_feed(FeedResolveRequest::new("build")).await.unwrap().feed.state.rev;
    let p11 = alice.send_feed(FeedSendRequest::new("build", "eleven")).await.unwrap();
    let p12 = alice.send_feed(FeedSendRequest::new("build", "twelve")).await.unwrap();
    let r = bob
        .react_feed(FeedReactionRequest::new("build", p12.post_id.clone(), FeedReactionAction::Add, "\u{1f44d}"))
        .await
        .unwrap();
    assert!(r.changed);
    let rm = alice.remove_feed_post(FeedRemoveRequest::new("build", p11.post_id.clone())).await.unwrap();
    assert!(rm.removed);
    let not_mine = bob.remove_feed_post(FeedRemoveRequest::new("build", ids[0].clone())).await.unwrap_err();
    assert_eq!(feed_refusal(&not_mine).kind, FeedErrorKind::NotFound, "only the poster withdraws");

    let page = bob.feed_delivery(FeedDeliveryRequest::new("build", rev, "")).await.unwrap();
    assert!(
        page.changes.iter().any(|c| matches!(c, FeedDeliveryChange::Removed { post } if post.id == p11.post_id)),
        "the withdrawal reaches the subscriber as a tombstone: {:?}",
        page.changes
    );
    assert!(
        !page.changes.iter().any(|c| matches!(c, FeedDeliveryChange::Post { post } if post.id == p11.post_id)),
        "only the tombstone of a withdrawn post: {:?}",
        page.changes
    );
    assert!(
        page.changes.iter().any(|c| matches!(c, FeedDeliveryChange::Reactions { post_id, .. } if *post_id == p12.post_id)
            || matches!(c, FeedDeliveryChange::Post { post } if post.id == p12.post_id && !post.reactions.is_empty())),
        "the reaction reaches the subscriber: {:?}",
        page.changes
    );

    // K46: the withdrawn post is skipped among others.
    bob.mark_feed_read(FeedMarkReadRequest::ids("build", [p11.post_id.clone(), p12.post_id.clone()]))
        .await
        .expect("a withdrawn id doesn't refuse the batch (K46)");
    let alone = bob.mark_feed_read(FeedMarkReadRequest::ids("build", [p11.post_id.clone()])).await.unwrap_err();
    assert_eq!(feed_refusal(&alone).code, "feed_not_found");
}

// ------------------------------------------------------------------ 5b against the real hub

/// 5b (addendum sections 1, 3 and 4): the crate reads the real hub's capability, the mark
/// on posts and the choice, and the hub's refusal; the choice never moves `rev`. A gate
/// for the rebase onto the hub's 5b, not a red.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn references_only_and_the_reference_mark_on_the_real_hub() {
    let hub = real_hub("fc_refs").await;
    let (alice, _) = client(&hub, "alice").await;
    let (bob, _) = client(&hub, "bob").await;
    assert!(alice.capabilities().await.unwrap().feed_references, "the real hub lists feed_references");

    let own = alice
        .send_feed(FeedSendRequest::new("build", "alice's own post").create_if_missing(Some("Build updates".into())))
        .await
        .unwrap();
    let alice_page = alice.read_feed(FeedReadRequest::new("build").limit(1)).await.unwrap();
    let address = alice_page.posts[0].from.clone();
    assert!(!alice_page.posts[0].reference, "her own post is never a reference for her");

    alice.subscribe_feed(FeedSubscribeRequest::new("build")).await.unwrap();
    let head = alice.resolve_feed(FeedResolveRequest::new("build")).await.unwrap();
    let rev = head.feed.state.rev;
    assert!(!head.feed.state.references_only, "a new subscription starts with every post");
    let on = alice.set_feed_state(FeedStateRequest::new("build", rev).references_only(true)).await.unwrap();
    assert!(on.references_only);
    assert_eq!(on.rev, rev, "the choice never moves rev");
    let head = alice.resolve_feed(FeedResolveRequest::new("build")).await.unwrap();
    assert!(head.feed.state.references_only, "resolve shows the choice");
    assert_eq!(head.feed.state.rev, rev);

    let plain = bob.send_feed(FeedSendRequest::new("build", "a plain post")).await.unwrap();
    let mention = bob
        .send_feed(FeedSendRequest::new("build", format!("@net:{address} does the build pass?")))
        .await
        .unwrap();
    let reply = bob.send_feed(FeedSendRequest::new("build", "a reply").reply_to(own.post_id.clone())).await.unwrap();
    let expect = [(plain.post_id.clone(), false), (mention.post_id.clone(), true), (reply.post_id.clone(), true)];

    let page = alice.feed_delivery(FeedDeliveryRequest::new("build", rev, "")).await.unwrap();
    let delivered: Vec<(String, bool)> = page
        .changes
        .iter()
        .filter_map(|c| match c {
            FeedDeliveryChange::Post { post } => Some((post.id.clone(), post.reference)),
            _ => None,
        })
        .collect();
    assert_eq!(delivered, expect, "delivery carries the mark per post");
    let read = alice.read_feed(FeedReadRequest::new("build").limit(3)).await.unwrap();
    let marks: Vec<(String, bool)> = read.posts.iter().map(|p| (p.id.clone(), p.reference)).collect();
    assert_eq!(marks, expect, "a read page carries the mark per post");

    let off_with_flag = alice
        .set_feed_state(FeedStateRequest::unsubscribe("build", rev).references_only(true))
        .await
        .unwrap_err();
    assert_eq!(feed_refusal(&off_with_flag).status, 422, "true on a call that leaves the account off");

    let off = alice.set_feed_state(FeedStateRequest::new("build", rev).references_only(false)).await.unwrap();
    assert!(!off.references_only);
    assert_eq!(off.rev, rev);
    let head = alice.resolve_feed(FeedResolveRequest::new("build")).await.unwrap();
    assert!(!head.feed.state.references_only, "resolve shows it off");
    assert_eq!(head.feed.state.rev, rev, "no rev moved through any of it");
    assert_eq!(head.feed.state.mode, FeedMode::Subscribe);
}
