//! End-to-end contract tests against the REAL `mailhub::server` backed by a disposable
//! private PostgreSQL database (`HUB_TEST_DATABASE_URL`).

#![cfg(not(target_arch = "wasm32"))]

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use mailhub::server;
use mailhub_client::{
    new_picture_revision, Auth, CancelRejectReason, CancelToken, ClientKind, ConnectorConfig,
    ConnectorRunner, ConversationScope, ConversationsQuery, CreateThreadOutcome,
    CreateThreadRequest, CursorStore, DeviceActiveRequest, DeviceThreadTarget, DirectoryQuery,
    DownloadCheckpoint, DownloadOptions, Error, FileCursorStore, GetThreadPictureRequest,
    HistoryQuery, HubClient, Identity, LockdownAllowInput, LockdownPolicy, MessageId,
    PictureRecord, PollConfig, PresenceUpdate, ProfileUpdate, ReceiptBatch, Refusal,
    RegisterRequest, SendRequest, SetThreadPictureRequest, Status, StreamConfig, SyncChange,
    SyncConfig, ThreadActivePatch, ThreadActiveReport, ThreadListQuery, ThreadSendRequest,
    ThreadState, ThreadStateRequest, TransportKind, TypingRequest, UploadSource,
};
use serde_json::json;

struct LiveFixtureHub {
    url: String,
    hub: Arc<mailhub::Hub>,
    _data: tempfile::TempDir,
}

impl Drop for LiveFixtureHub {
    fn drop(&mut self) {
        self.hub.shutdown.cancel();
        self.hub.presence.wake_all();
    }
}

fn replace_db(url: &str, db: &str) -> String {
    match url.rfind('/') {
        Some(i) => {
            let (head, tail) = url.split_at(i + 1);
            let query = tail.find('?').map(|q| &tail[q..]).unwrap_or("");
            format!("{head}{db}{query}")
        }
        None => url.to_string(),
    }
}

async fn start_real_hub(tag: &str, extra: &[(&str, &str)]) -> LiveFixtureHub {
    let admin_url = std::env::var("HUB_TEST_DATABASE_URL").expect(
        "set HUB_TEST_DATABASE_URL (a disposable private PostgreSQL server where CREATE DATABASE is allowed) to run fixture_hub tests",
    );
    let pg = mailhub::db::Db::pg_config(&admin_url).expect("parse HUB_TEST_DATABASE_URL");
    let (client, conn) = pg
        .connect(tokio_postgres::NoTls)
        .await
        .expect("connect to fixture PostgreSQL");
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let suffix = &uuid::Uuid::new_v4().simple().to_string()[..10];
    let db_name = format!("mhclient_{tag}_{suffix}");
    client
        .batch_execute(&format!("CREATE DATABASE {db_name}"))
        .await
        .expect("create per-test database");
    let db_url = replace_db(&admin_url, &db_name);

    let data = tempfile::tempdir().expect("temp data dir");
    let mut vars: HashMap<String, String> = [
        ("HUB_DATABASE_URL", db_url.as_str()),
        ("HUB_DATA", data.path().to_str().unwrap()),
        ("HUB_NAME", "fixture-hub"),
        ("HUB_RETENTION_DAYS", "30"),
        ("HUB_DB_POOL", "16"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    for (k, v) in extra {
        vars.insert((*k).to_string(), (*v).to_string());
    }
    let cfg = mailhub::Config::from_vars(&vars).expect("build hub Config");
    let hub = server::prepare(cfg).await.expect("prepare real hub");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let port = listener.local_addr().unwrap().port();
    let app = server::full_app(hub.clone());
    let stop = hub.shutdown.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(stop.cancelled_owned())
            .await;
    });

    LiveFixtureHub {
        url: format!("http://127.0.0.1:{port}"),
        hub,
        _data: data,
    }
}

fn make_canonical_png(size: u32, rgba: [u8; 4]) -> Vec<u8> {
    let mut bytes = Vec::new();
    {
        let mut enc = png::Encoder::new(&mut bytes, size, size);
        enc.set_color(png::ColorType::Rgba);
        enc.set_depth(png::BitDepth::Eight);
        let mut w = enc.write_header().unwrap();
        let mut pixels = Vec::with_capacity((size * size * 4) as usize);
        for _ in 0..(size * size) {
            pixels.extend_from_slice(&rgba);
        }
        w.write_image_data(&pixels).unwrap();
    }
    bytes
}

fn client_for(url: &str, id: &Identity) -> HubClient {
    HubClient::builder(url)
        .unwrap()
        .auth(Auth::Shared(id.clone()))
        .client_label("fixture-test/0.1")
        .stream_config(StreamConfig::default().time_divisor(200))
        .build()
        .unwrap()
}

#[tokio::test]
async fn fixture_capabilities_register_kinds_roster_and_directory() {
    let fx = start_real_hub("kinds", &[]).await;

    let anon = HubClient::builder(&fx.url).unwrap().build().unwrap();
    let caps = anon.capabilities().await.unwrap();
    assert_eq!(caps.health.name, "fixture-hub");
    assert!(caps.sync);
    assert!(caps.threads);
    assert!(caps.thread_pictures);
    assert!(caps.cancel_send);
    assert!(caps.client_kinds);
    assert!(caps.private_read);
    assert!(caps.reactions);
    assert!(caps.stream);
    assert!(caps.clock_offset_ms().is_some());

    let person_id = Identity::generate("alice", None).unwrap();
    let agent_id = Identity::generate("helper", None).unwrap();
    let org_id = Identity::generate("acme", None).unwrap();
    let sys_id = Identity::generate("ping", None).unwrap();
    let custom_id = Identity::generate("weather", None).unwrap();

    let c_person = client_for(&fx.url, &person_id);
    let c_agent = client_for(&fx.url, &agent_id);
    let c_org = client_for(&fx.url, &org_id);
    let c_sys = client_for(&fx.url, &sys_id);
    let c_custom = client_for(&fx.url, &custom_id);

    c_person
        .register(RegisterRequest::new("Alice").kind(ClientKind::Person(None)))
        .await
        .unwrap();
    c_agent
        .register(RegisterRequest::new("Helper").kind(ClientKind::Agent(Some("cloud".into()))))
        .await
        .unwrap();
    c_org
        .register(RegisterRequest::new("Acme").kind(ClientKind::AgentOrg(None)))
        .await
        .unwrap();
    c_sys
        .register(RegisterRequest::new("Ping Bot").kind(ClientKind::System(Some("ping".into()))))
        .await
        .unwrap();
    c_custom
        .register(RegisterRequest::new("Weather").kind(ClientKind::Custom("Weather-Feed".into())))
        .await
        .unwrap();

    let roster = c_person.roster().await.unwrap();
    let find_kind = |slug: &str| {
        roster
            .roster
            .iter()
            .find(|r| r.slug == slug)
            .map(|r| r.kind.as_str())
    };
    assert_eq!(find_kind(person_id.slug()), Some("person"));
    assert_eq!(find_kind(agent_id.slug()), Some("agent/cloud"));
    assert_eq!(find_kind(org_id.slug()), Some("agent/org"));
    assert_eq!(find_kind(sys_id.slug()), Some("system/ping"));
    assert_eq!(find_kind(custom_id.slug()), Some("Weather-Feed"));

    // Directory search
    let dir = c_person
        .directory(DirectoryQuery::new().query("Ping Bot").limit(10))
        .await
        .unwrap();
    assert_eq!(dir.entries.len(), 1);
    assert_eq!(dir.entries[0].slug, sys_id.slug());

    // Wrong secret on existing slug -> SlugOwnedByAnother
    let hijack = Identity::from_parts(person_id.slug(), "wrong-secret-0123456789").unwrap();
    let err = client_for(&fx.url, &hijack)
        .register(RegisterRequest::new("Hijack"))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Refused(Refusal::SlugOwnedByAnother { .. })));

    // Unregister
    let unreg = c_custom.unregister().await.unwrap();
    assert_eq!(unreg.unregistered, vec![custom_id.slug().to_string()]);
}

#[tokio::test]
async fn fixture_messaging_long_body_history_delete_and_cancel_send() {
    let fx = start_real_hub("mail", &[]).await;
    let alice = Identity::generate("alice", None).unwrap();
    let bob = Identity::generate("bob", None).unwrap();
    let c_alice = client_for(&fx.url, &alice);
    let c_bob = client_for(&fx.url, &bob);
    c_alice.register(RegisterRequest::new("Alice")).await.unwrap();
    c_bob.register(RegisterRequest::new("Bob")).await.unwrap();

    // 1. Idempotent send with reply_to + meta
    let mid = MessageId::deterministic("test", "first");
    let s1 = c_alice
        .send(
            SendRequest::new(bob.slug(), "hello world")
                .id(mid.clone())
                .reply_to("prior-msg")
                .meta(json!({"card": "v1"})),
        )
        .await
        .unwrap();
    assert!(!s1.duplicate);
    let s2 = c_alice
        .send(SendRequest::new(bob.slug(), "hello world").id(mid.clone()))
        .await
        .unwrap();
    assert!(s2.duplicate);
    assert_eq!(s1.received_at, s2.received_at);

    // 2. Long body (> 64 KiB) fetched whole via GET /api/messages/{id}/body
    let long_text = "x".repeat(70_000);
    let s_long = c_alice
        .send(SendRequest::new(bob.slug(), long_text.clone()))
        .await
        .unwrap();
    let fetched_body = c_bob.message_body(&s_long.id, None, 200_000).await.unwrap();
    assert_eq!(fetched_body.len(), 70_000);
    assert_eq!(fetched_body, long_text);

    // 3. Conversations & history pagination
    let convs = c_bob.conversations(ConversationsQuery::new()).await.unwrap();
    assert_eq!(convs.conversations.len(), 1);
    assert_eq!(convs.conversations[0].with, alice.slug());
    let hist = c_bob
        .history(HistoryQuery::new(alice.slug()).limit(1))
        .await
        .unwrap();
    assert_eq!(hist.messages.len(), 1);
    assert!(hist.before.is_some());

    // 4. cancel_send: unsend an unread message, idempotent retry, late send conflict
    let cancel_id = MessageId::random();
    c_alice
        .send(SendRequest::new(bob.slug(), "oops").id(cancel_id.clone()))
        .await
        .unwrap();
    let co1 = c_alice.cancel_message(cancel_id.as_str(), None).await.unwrap();
    assert!(co1.cancelled);
    assert!(!co1.already_cancelled);
    let co2 = c_alice.cancel_message(cancel_id.as_str(), None).await.unwrap();
    assert!(co2.cancelled);
    assert!(co2.already_cancelled);
    let late = c_alice
        .send(SendRequest::new(bob.slug(), "oops").id(cancel_id))
        .await
        .unwrap_err();
    assert!(matches!(late, Error::Refused(Refusal::MessageUnsent { .. })));

    // 5. cancel_send refused after read (AlreadyRead) and after delivered(read_receipts=false) (AlreadyDelivered)
    c_bob.send_receipts(ReceiptBatch::new().read([mid.as_str()])).await.unwrap();
    let err_read = c_alice.cancel_message(mid.as_str(), None).await.unwrap_err();
    assert!(matches!(
        err_read,
        Error::Refused(Refusal::CancelRejected {
            reason: CancelRejectReason::AlreadyRead,
            ..
        })
    ));

    let m_norr = c_alice
        .send(SendRequest::new(bob.slug(), "no rr"))
        .await
        .unwrap();
    c_bob
        .send_receipts(ReceiptBatch::new().delivered_with_read_receipts([&m_norr.id], false))
        .await
        .unwrap();
    let err_deliv = c_alice.cancel_message(&m_norr.id, None).await.unwrap_err();
    assert!(matches!(
        err_deliv,
        Error::Refused(Refusal::CancelRejected {
            reason: CancelRejectReason::AlreadyDelivered,
            ..
        })
    ));

    // 6. Delete message & delete conversation
    let del1 = c_bob.delete_message(&m_norr.id, None).await.unwrap();
    assert_eq!(del1.deleted, 1);
    let del_conv = c_bob
        .delete_conversation(alice.slug(), ConversationScope::Pair, None)
        .await
        .unwrap();
    assert!(del_conv.deleted >= 1);
}

#[tokio::test]
async fn fixture_threads_and_thread_pictures_end_to_end() {
    let fx = start_real_hub("threads", &[]).await;
    let alice = Identity::generate("alice", None).unwrap();
    let bob = Identity::generate("bob", None).unwrap();
    let carol = Identity::generate("carol", None).unwrap();
    let c_alice = client_for(&fx.url, &alice);
    let c_bob = client_for(&fx.url, &bob);
    let c_carol = client_for(&fx.url, &carol);
    c_alice.register(RegisterRequest::new("Alice")).await.unwrap();
    c_bob.register(RegisterRequest::new("Bob")).await.unwrap();
    c_carol.register(RegisterRequest::new("Carol")).await.unwrap();

    // Create with op idempotency + duplicate conflict -> Exists
    let created = c_alice
        .create_thread(CreateThreadRequest::new(bob.slug(), "design-review").op("op-1"))
        .await
        .unwrap();
    let thread = match created {
        CreateThreadOutcome::Created { thread, duplicate } => {
            assert!(!duplicate);
            thread
        }
        other => panic!("expected Created, got {other:?}"),
    };
    let retry = c_alice
        .create_thread(CreateThreadRequest::new(bob.slug(), "design-review").op("op-1"))
        .await
        .unwrap();
    assert!(matches!(retry, CreateThreadOutcome::Created { duplicate: true, .. }));
    let conflict = c_bob
        .create_thread(CreateThreadRequest::new(alice.slug(), "design-review"))
        .await
        .unwrap();
    assert!(matches!(conflict, CreateThreadOutcome::Exists(t) if t.id == thread.id));

    // Close, hit if_rev conflict, hit stale thread_ref UnknownThread, then reopen via send_in_thread
    let closed = c_alice
        .set_thread_state(
            ThreadStateRequest::new(bob.slug(), "design-review", ThreadState::Closed)
                .if_rev(thread.rev)
                .thread_ref(&thread.id),
        )
        .await
        .unwrap();
    assert_eq!(closed.thread.state, ThreadState::Closed);

    let rev_err = c_alice
        .set_thread_state(
            ThreadStateRequest::new(bob.slug(), "design-review", ThreadState::Open)
                .if_rev(thread.rev),
        )
        .await
        .unwrap_err();
    assert!(matches!(rev_err, Error::Refused(Refusal::ThreadConflict { .. })));

    let ref_err = c_alice
        .set_thread_state(
            ThreadStateRequest::new(bob.slug(), "design-review", ThreadState::Open)
                .thread_ref("999999"),
        )
        .await
        .unwrap_err();
    assert!(matches!(ref_err, Error::Refused(Refusal::UnknownThread { .. })));

    // Sending into a closed thread reopens it automatically
    c_alice
        .send_in_thread(
            ThreadSendRequest::new(bob.slug(), "design-review", "reopen please")
                .thread_ref(&thread.id),
        )
        .await
        .unwrap();
    let listed = c_bob
        .list_threads(ThreadListQuery::new().with_peer(alice.slug()))
        .await
        .unwrap();
    assert_eq!(listed.threads.len(), 1);
    assert_eq!(listed.threads[0].state, ThreadState::Open);

    // Thread pictures (2.9.0 `thread_pictures`)
    let pic0 = c_alice
        .get_thread_picture(GetThreadPictureRequest::new(bob.slug(), "design-review"))
        .await
        .unwrap();
    assert!(pic0.picture.is_none());

    // Non-participant Carol is refused
    let non_part = c_carol
        .get_thread_picture(GetThreadPictureRequest::new(bob.slug(), "design-review"))
        .await
        .unwrap_err();
    assert!(matches!(non_part, Error::Refused(Refusal::UnknownThread { .. })));

    let png1 = make_canonical_png(4, [20, 120, 220, 255]);
    let rev1 = new_picture_revision(100);
    let rec1 = PictureRecord::from_normalized_png(&rev1, 4, 4, &png1).unwrap();
    let set1 = c_alice
        .set_thread_picture(
            SetThreadPictureRequest::new(bob.slug(), "design-review", rec1.clone())
                .thread_ref(&thread.id),
        )
        .await
        .unwrap();
    assert!(set1.changed);
    assert_eq!(
        set1.thread.picture.as_ref().map(|p| p.revision.as_str()),
        Some(rev1.as_str())
    );

    // Same revision with different content -> PictureRevisionConflict (409)
    let png2 = make_canonical_png(4, [220, 40, 40, 255]);
    let rec_conflict = PictureRecord::from_normalized_png(&rev1, 4, 4, &png2).unwrap();
    let pic_err = c_bob
        .set_thread_picture(SetThreadPictureRequest::new(
            alice.slug(),
            "design-review",
            rec_conflict,
        ))
        .await
        .unwrap_err();
    assert!(matches!(
        pic_err,
        Error::Refused(Refusal::PictureRevisionConflict { .. })
    ));

    // Participant Bob reads picture bytes back & removes with higher revision tombstone
    let got = c_bob
        .get_thread_picture(GetThreadPictureRequest::new(alice.slug(), "design-review"))
        .await
        .unwrap();
    assert_eq!(got.picture.unwrap().decode_bytes().unwrap(), Some(png1));

    let rev2 = new_picture_revision(200);
    let tomb = PictureRecord::removal(&rev2).unwrap();
    let set2 = c_bob
        .set_thread_picture(SetThreadPictureRequest::new(alice.slug(), "design-review", tomb))
        .await
        .unwrap();
    assert!(set2.changed);
    assert!(set2.picture.data.is_none());
}

#[tokio::test]
async fn fixture_ws_stream_sync_http_fallback_and_multiplex_poll_ack() {
    let fx_ws = start_real_hub("stream", &[]).await;
    let alice = Identity::generate("alice", None).unwrap();
    let org1 = Identity::generate("org1", None).unwrap();
    let org2 = Identity::generate("org2", None).unwrap();

    let c_alice = client_for(&fx_ws.url, &alice);
    c_alice.register(RegisterRequest::new("Alice")).await.unwrap();

    // Multiplexed multi-identity client (Orgtree pattern)
    let c_multi = HubClient::builder(&fx_ws.url)
        .unwrap()
        .auth(Auth::multiplex(vec![org1.clone(), org2.clone()]).unwrap())
        .client_label("orgtree-multiplex-test/0.1")
        .build()
        .unwrap();
    c_multi
        .register(RegisterRequest::new("Org 1").slug(org1.slug()))
        .await
        .unwrap();
    c_multi
        .register(RegisterRequest::new("Org 2").slug(org2.slug()))
        .await
        .unwrap();

    c_alice.send(SendRequest::new(org1.slug(), "hello org1")).await.unwrap();
    c_alice.send(SendRequest::new(org2.slug(), "hello org2")).await.unwrap();

    // PollSession over real /api/stream WS receives BOTH orgs' messages in one batch
    let mut poll = c_multi.poll_stream(PollConfig::new().wait_secs(2).threads(true));
    let batch = poll.next_batch().await.unwrap();
    assert_eq!(poll.transport_status().transport, TransportKind::Stream);
    assert_eq!(batch.messages.len(), 2);
    assert!(batch.threads.as_ref().is_some_and(|t| t.contains_key(org1.slug()) && t.contains_key(org2.slug())));

    let ack_ids: Vec<&str> = batch.messages.iter().map(|m| m.id.as_str()).collect();
    let acked = poll.ack(&ack_ids).await.unwrap();
    assert_eq!(acked.acked, 2);

    // SyncSession for Alice over real /api/stream WS
    let mut sync = c_alice.sync_stream(SyncConfig::new("alice-dev-1").wait_secs(2).threads(true));
    let sbatch = sync.next_batch().await.unwrap();
    assert_eq!(sync.transport_status().transport, TransportKind::Stream);
    assert!(sbatch.changes.len() >= 2);
    c_alice.close_stream().await;
    c_multi.close_stream().await;

    // Second real hub with HUB_STREAM_MAX=0 proves automatic HTTP long-poll fallback
    let fx_http = start_real_hub("nostream", &[("HUB_STREAM_MAX", "0")]).await;
    let c_http = client_for(&fx_http.url, &alice);
    c_http.register(RegisterRequest::new("Alice HTTP")).await.unwrap();
    let mut sync_http = c_http.sync_stream(SyncConfig::new("alice-http-1").wait_secs(1));
    let _ = sync_http.next_batch().await.unwrap();
    let st = sync_http.transport_status();
    assert_eq!(st.transport, TransportKind::LongPoll);
    assert_eq!(st.fallback_reason.as_deref(), Some("no_feature"));
}

#[tokio::test]
async fn fixture_transfers_presence_status_profile_pictures_and_safety() {
    let fx = start_real_hub("allops", &[]).await;
    let alice = Identity::generate("alice", None).unwrap();
    let bob = Identity::generate("bob", None).unwrap();
    let c_alice = client_for(&fx.url, &alice);
    let c_bob = client_for(&fx.url, &bob);
    c_alice.register(RegisterRequest::new("Alice")).await.unwrap();
    c_bob.register(RegisterRequest::new("Bob")).await.unwrap();

    // 1. Transfers: upload_small, upload_resumable, upload_status, cancel_upload, copy, download_resumable_file
    let small = c_alice
        .upload_small("note.txt", Bytes::from_static(b"hello attachment"))
        .await
        .unwrap();
    let copied = c_alice.copy_attachment(&small.id).await.unwrap();
    assert_eq!(copied.bytes, 16);

    let big_data: Vec<u8> = (0..12_345).map(|i| (i % 253) as u8).collect();
    let up = c_alice
        .upload_resumable(
            "big.bin",
            UploadSource::Bytes(Bytes::from(big_data.clone())),
            None,
            Some(4096),
            None,
            None,
        )
        .await
        .unwrap();
    assert!(up.complete);
    assert_eq!(up.bytes, 12_345);
    assert_eq!(c_alice.upload_status(&up.id, None).await.unwrap().complete, true);

    // Download resumable + partial Range/If-Range + last-byte EOF rewind guard against real hub
    let tmp = tempfile::tempdir().unwrap();
    let dest = tmp.path().join("big.part");
    let cp = Arc::new(Mutex::new(DownloadCheckpoint::default()));
    let cp_w = cp.clone();
    let d1 = c_alice
        .download_resumable_file(
            &up.id,
            &dest,
            DownloadOptions::new(65_536).expected_total(12_345),
            Arc::new(move |c| {
                *cp_w.lock().unwrap() = c.clone();
                Ok(())
            }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), big_data);

    // Truncate half & resume with valid ETag
    std::fs::write(&dest, &big_data[..5000]).unwrap();
    let half_cp = DownloadCheckpoint {
        confirmed: 5000,
        validator: d1.checkpoint.validator.clone(),
        updated_ms: d1.checkpoint.updated_ms,
    };
    let cp_w = cp.clone();
    let d2 = c_alice
        .download_resumable_file(
            &up.id,
            &dest,
            DownloadOptions::new(65_536)
                .expected_total(12_345)
                .checkpoint(half_cp),
            Arc::new(move |c| {
                *cp_w.lock().unwrap() = c.clone();
                Ok(())
            }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(d2.bytes, 12_345);
    assert_eq!(std::fs::read(&dest).unwrap(), big_data);

    // 2. Presence, status, device active, typing
    let created = c_alice
        .create_thread(CreateThreadRequest::new(bob.slug(), "ops"))
        .await
        .unwrap();
    let tid = match created {
        CreateThreadOutcome::Created { thread, .. } => thread.id,
        CreateThreadOutcome::Exists(t) => t.id,
        other => panic!("unexpected CreateThreadOutcome: {other:?}"),
    };
    let mut ta = BTreeMap::new();
    ta.insert(
        bob.slug().to_string(),
        BTreeMap::from([(
            "ops".to_string(),
            ThreadActiveReport::new(true).thread_ref(&tid),
        )]),
    );
    let pr = c_alice
        .set_presence(
            PresenceUpdate::new(true)
                .dnd(true)
                .active(true)
                .thread_active(ThreadActivePatch::Set(ta)),
        )
        .await
        .unwrap();
    assert!(pr.busy && pr.dnd);
    assert_eq!(pr.thread_active.as_ref().map(|t| t.active), Some(1));

    let st = c_alice.set_status(Status::Invisible, None).await.unwrap();
    assert_eq!(st.status, Status::Invisible);
    let _ = c_alice.set_status(Status::Auto, None).await.unwrap();

    let da = c_alice
        .set_device_active(
            DeviceActiveRequest::new("dev-a", true)
                .thread(DeviceThreadTarget::new(bob.slug(), "ops").thread_ref(&tid)),
        )
        .await
        .unwrap();
    assert!(da.active);

    let typ = c_alice
        .send_typing(TypingRequest::new([bob.slug()]).thread("ops"))
        .await
        .unwrap();
    assert!(typ.ok);

    // 3. Profile LWW timestamps + profile pictures
    let p1 = c_alice
        .update_profile(
            ProfileUpdate::new()
                .name("Alice New")
                .about("Hello")
                .language(Some("en".into()))
                .kind(ClientKind::Person(Some("lead".into())))
                .at(2_000_000_000_000),
        )
        .await
        .unwrap();
    assert!(!p1.stale);
    let p_stale = c_alice
        .update_profile(ProfileUpdate::new().name("Alice Old").name_at(1_000_000_000_000))
        .await
        .unwrap();
    assert!(p_stale.stale);

    let avatar = make_canonical_png(4, [10, 200, 90, 255]);
    let pic_rev = new_picture_revision(10);
    let set_pic = c_alice
        .set_profile_picture(
            PictureRecord::from_normalized_png(&pic_rev, 4, 4, &avatar).unwrap(),
            None,
        )
        .await
        .unwrap();
    assert!(set_pic.changed);
    assert_eq!(set_pic.picture_owner, alice.picture_owner());
    let get_pic = c_bob.get_profile_picture(alice.slug()).await.unwrap();
    assert_eq!(get_pic.picture.unwrap().decode_bytes().unwrap(), Some(avatar));

    // 4. Blocks & Lockdown refusals
    let bl = c_bob.set_block(alice.slug(), true, None).await.unwrap();
    assert_eq!(bl.blocked, vec![alice.slug().to_string()]);
    assert_eq!(c_bob.get_blocks(None).await.unwrap().blocked, bl.blocked);

    let blocked_err = c_alice
        .send(SendRequest::new(bob.slug(), "hi"))
        .await
        .unwrap_err();
    assert!(matches!(
        blocked_err,
        Error::Refused(Refusal::BlockedBy { peer, .. }) if peer == bob.slug()
    ));
    let blocking_err = c_bob
        .send(SendRequest::new(alice.slug(), "hi"))
        .await
        .unwrap_err();
    assert!(matches!(
        blocking_err,
        Error::Refused(Refusal::Blocking { peer, .. }) if peer == alice.slug()
    ));
    c_bob.set_block(alice.slug(), false, None).await.unwrap();

    let ld = c_bob
        .set_lockdown(LockdownPolicy::on().allow(Vec::<LockdownAllowInput>::new()).rev(5))
        .await
        .unwrap();
    assert!(ld.on);
    assert_eq!(ld.rev, Some(5));
    let ld_err = c_alice
        .send(SendRequest::new(bob.slug(), "knock"))
        .await
        .unwrap_err();
    assert!(matches!(
        ld_err,
        Error::Refused(Refusal::Locked { peer, .. }) if peer == bob.slug()
    ));
    let ld_conflict = c_bob
        .set_lockdown(LockdownPolicy::off().rev(2))
        .await
        .unwrap_err();
    assert!(matches!(
        ld_conflict,
        Error::Refused(Refusal::LockdownConflict { current_rev: 5, .. })
    ));
    let ld_lifted = c_bob.set_lockdown(LockdownPolicy::off().rev(6)).await.unwrap();
    assert!(!ld_lifted.on);
    assert!(!c_bob.get_lockdown(None).await.unwrap().on);
}

#[tokio::test]
async fn fixture_command_bot_round_trip_main_and_thread() {
    let fx = start_real_hub("bot", &[]).await;
    let bot_id = Identity::generate("ping-bot", None).unwrap();
    let user_id = Identity::generate("user", None).unwrap();

    let cancel = CancelToken::new();
    let c_bot = HubClient::builder(&fx.url)
        .unwrap()
        .auth(Auth::Shared(bot_id.clone()))
        .cancel_token(cancel.clone())
        .build()
        .unwrap();
    let c_user = client_for(&fx.url, &user_id);

    c_bot
        .register(
            RegisterRequest::new("Ping Bot")
                .kind(ClientKind::System(Some("ping".into())))
                .about("Deterministic /ping bot"),
        )
        .await
        .unwrap();
    c_user
        .register(RegisterRequest::new("User").kind(ClientKind::Person(None)))
        .await
        .unwrap();

    // User creates a thread and sends /ping in both main and thread
    c_user
        .create_thread(CreateThreadRequest::new(bot_id.slug(), "checks"))
        .await
        .unwrap();
    c_user.send(SendRequest::new(bot_id.slug(), "/ping")).await.unwrap();
    c_user
        .send_in_thread(ThreadSendRequest::new(bot_id.slug(), "checks", "/ping"))
        .await
        .unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let cursor_path = tmp.path().join("bot-cursors.json");
    let replied = Arc::new(AtomicUsize::new(0));
    let replied_clone = replied.clone();
    let bot_slug = bot_id.slug().to_string();
    let cancel_clone = cancel.clone();

    let runner = ConnectorRunner::new(
        c_bot.clone(),
        ConnectorConfig::new(SyncConfig::new("ping-bot-1").wait_secs(2).threads(true)),
        FileCursorStore::new(&cursor_path),
    );

    let bot_task = tokio::spawn(async move {
        runner
            .run(move |client, batch| {
                let bot_slug = bot_slug.clone();
                let replied_clone = replied_clone.clone();
                let cancel_clone = cancel_clone.clone();
                let hub_name = batch.name.clone();
                let changes = batch.changes.clone();
                async move {
                    for ch in &changes {
                        let SyncChange::Message(msg) = ch else { continue };
                        if msg.from == bot_slug {
                            continue;
                        }
                        if msg.body.trim() == "/ping" {
                            let reply_id = MessageId::deterministic("pong", &msg.id);
                            let text = format!("pong (hub={hub_name})");
                            match &msg.thread {
                                Some(t) => {
                                    client
                                        .send_in_thread(
                                            ThreadSendRequest::new(&msg.from, t, text)
                                                .id(reply_id)
                                                .reply_to(&msg.id),
                                        )
                                        .await?;
                                }
                                None => {
                                    client
                                        .send(
                                            SendRequest::new(&msg.from, text)
                                                .id(reply_id)
                                                .reply_to(&msg.id),
                                        )
                                        .await?;
                                }
                            }
                            if replied_clone.fetch_add(1, Ordering::Relaxed) + 1 >= 2 {
                                cancel_clone.cancel();
                            }
                        }
                    }
                    Ok(())
                }
            })
            .await
    });

    tokio::time::timeout(Duration::from_secs(15), bot_task)
        .await
        .expect("bot should finish within 15s")
        .unwrap()
        .unwrap();

    assert_eq!(replied.load(Ordering::Relaxed), 2);
    let saved = FileCursorStore::new(&cursor_path).load().unwrap();
    assert!(saved.cursor.is_some());

    // User verifies both replies landed in the exact right scopes (main vs "checks" thread)
    let hist_main = c_user
        .history(
            HistoryQuery::new(bot_id.slug())
                .scope(ConversationScope::MainOnly)
                .include_threads(true),
        )
        .await
        .unwrap();
    assert!(hist_main
        .messages
        .iter()
        .any(|m| m.from == bot_id.slug() && m.body == "pong (hub=fixture-hub)" && m.thread.is_none()));

    let hist_thread = c_user
        .history(
            HistoryQuery::new(bot_id.slug())
                .scope(ConversationScope::Thread("checks".into()))
                .include_threads(true),
        )
        .await
        .unwrap();
    assert!(hist_thread.messages.iter().any(|m| {
        m.from == bot_id.slug()
            && m.body == "pong (hub=fixture-hub)"
            && m.thread.as_deref() == Some("checks")
    }));
}
