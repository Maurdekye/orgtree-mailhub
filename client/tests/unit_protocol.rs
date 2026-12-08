//! Hermetic protocol, TLS, redirect-refusal, stream state-machine, transfer-recovery,
//! legacy-downgrade, and ConnectorRunner tests driven by `mock-hub` (zero PostgreSQL needed).

#![cfg(all(feature = "mock-hub", not(target_arch = "wasm32")))]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use mailhub_client::mock::MockHub;
use mailhub_client::{
    Auth, CancelToken, ClientKind, ConnectorConfig, ConnectorRunner, CursorStore,
    DownloadCheckpoint, DownloadOptions, Error, FileCursorStore, HubClient, Identity,
    MemoryCursorStore, PollConfig, ProxyPolicy, ReceiptBatch, RegisterRequest, SendRequest,
    StreamConfig, SyncChange, SyncConfig, TlsConfig, TransportKind, UploadSource,
};
use serde_json::json;

#[test]
fn native_hub_client_is_send_sync_clone() {
    fn assert_bounds<T: Send + Sync + Clone>() {}
    assert_bounds::<HubClient>();
}

#[tokio::test]
async fn redirects_are_unconditionally_refused() {
    let hub = MockHub::start().await;
    hub.inject_redirect("/healthz", 302, "http://127.0.0.1:9/evil");
    let client = HubClient::builder(hub.url()).unwrap().build().unwrap();

    let err = client.healthz().await.unwrap_err();
    assert!(matches!(err, Error::RedirectRefused { status: 302 }), "got {err:?}");

    hub.inject_redirect("/api/register", 307, "http://127.0.0.1:9/steal-auth");
    let id = Identity::generate("bot", None).unwrap();
    let authed = HubClient::builder(hub.url())
        .unwrap()
        .auth(Auth::Shared(id))
        .build()
        .unwrap();
    // Prime capabilities first cleanly
    let _ = authed.healthz().await.unwrap();
    let err = authed.register(RegisterRequest::new("Bot")).await.unwrap_err();
    assert!(matches!(err, Error::RedirectRefused { status: 307 }), "got {err:?}");
}

#[tokio::test]
async fn https_custom_ca_verification_rejects_untrusted_and_accepts_pinned() {
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_rustls::TlsAcceptor;

    // Generate a private CA and leaf cert for localhost
    let mut ca_params = rcgen::CertificateParams::new(vec![]).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_pem = ca_cert.pem().into_bytes();
    let ca_der = ca_cert.der().to_vec();

    let leaf_params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    let leaf_key = rcgen::KeyPair::generate().unwrap();
    let leaf_cert = leaf_params.signed_by(&leaf_key, &ca_cert, &ca_key).unwrap();

    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let server_cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![
                CertificateDer::from(leaf_cert.der().to_vec()),
                CertificateDer::from(ca_der.clone()),
            ],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_key.serialize_der())),
        )
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(server_cfg));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break };
                    let acceptor = acceptor.clone();
                    tokio::spawn(async move {
                        if let Ok(mut tls_stream) = acceptor.accept(stream).await {
                            let mut buf = [0u8; 1024];
                            let _ = tls_stream.read(&mut buf).await;
                            let body = r#"{"ok":true,"name":"tls-mock","version":"2.9.0","features":[]}"#;
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            );
                            let _ = tls_stream.write_all(resp.as_bytes()).await;
                            let _ = tls_stream.shutdown().await;
                        }
                    });
                }
            }
        }
    });

    let url = format!("https://localhost:{port}");

    // 1. WebpkiOnly MUST reject self-signed CA
    let untrusted = HubClient::builder(&url)
        .unwrap()
        .tls(TlsConfig::WebpkiOnly)
        .proxy(ProxyPolicy::NoProxy)
        .build()
        .unwrap();
    assert!(untrusted.healthz().await.is_err());

    // 2. CustomCaPem MUST accept
    let pinned = HubClient::builder(&url)
        .unwrap()
        .tls(TlsConfig::CustomCaPem(ca_pem.clone()))
        .proxy(ProxyPolicy::NoProxy)
        .build()
        .unwrap();
    let h = pinned.healthz().await.unwrap();
    assert_eq!(h.name, "tls-mock");

    // 3. CustomCaPemOnly MUST accept
    let strict = HubClient::builder(&url)
        .unwrap()
        .tls(TlsConfig::CustomCaPemOnly(ca_pem))
        .proxy(ProxyPolicy::NoProxy)
        .build()
        .unwrap();
    assert_eq!(strict.healthz().await.unwrap().name, "tls-mock");

    // 4. WebpkiAndDeviceRoots callback (Android shell pattern) MUST accept
    let android_like = HubClient::builder(&url)
        .unwrap()
        .tls(TlsConfig::WebpkiAndDeviceRoots(Arc::new(move || {
            Some(vec![ca_der.clone()])
        })))
        .proxy(ProxyPolicy::NoProxy)
        .build()
        .unwrap();
    assert_eq!(android_like.healthz().await.unwrap().name, "tls-mock");

    let _ = stop_tx.send(());
}

#[tokio::test]
async fn ws_stream_sync_multiplex_poll_and_clean_close_1000() {
    let hub = MockHub::start().await;
    let alice = Identity::generate("alice", None).unwrap();
    let bob = Identity::generate("bob", None).unwrap();
    let carol = Identity::generate("carol", None).unwrap();

    let c_alice = HubClient::builder(hub.url())
        .unwrap()
        .auth(Auth::Shared(alice.clone()))
        .stream_config(StreamConfig::default().time_divisor(1000))
        .build()
        .unwrap();
    c_alice.register(RegisterRequest::new("Alice")).await.unwrap();

    let c_multi = HubClient::builder(hub.url())
        .unwrap()
        .auth(Auth::multiplex(vec![bob.clone(), carol.clone()]).unwrap())
        .stream_config(StreamConfig::default().time_divisor(1000))
        .build()
        .unwrap();
    c_multi
        .register(RegisterRequest::new("Bob").slug(bob.slug()))
        .await
        .unwrap();
    c_multi
        .register(RegisterRequest::new("Carol").slug(carol.slug()))
        .await
        .unwrap();

    // Alice sends to both Bob and Carol
    c_alice.send(SendRequest::new(bob.slug(), "hi bob")).await.unwrap();
    c_alice.send(SendRequest::new(carol.slug(), "hi carol")).await.unwrap();

    // Multiplexed PollSession over /api/stream receives both in one batch
    let mut poll = c_multi.poll_stream(PollConfig::new().wait_secs(1));
    let pbatch = poll.next_batch().await.unwrap();
    assert_eq!(pbatch.messages.len(), 2);
    assert_eq!(poll.transport_status().transport, TransportKind::Stream);
    assert_eq!(hub.ws_poll_calls(), 1);
    assert_eq!(hub.http_poll_calls(), 0);

    let ids: Vec<&str> = pbatch.messages.iter().map(|m| m.id.as_str()).collect();
    let acked = poll.ack(&ids).await.unwrap();
    assert_eq!(acked.acked, 2);

    // SyncSession over /api/stream
    let mut sync = c_alice.sync_stream(SyncConfig::new("alice-dev").wait_secs(1));
    let sbatch = sync.next_batch().await.unwrap();
    assert_eq!(sync.transport_status().transport, TransportKind::Stream);
    assert_eq!(hub.ws_sync_calls(), 1);
    assert!(sbatch.changes.len() >= 2);

    // Updating multiplexed auth recycles the open WS cleanly (code 1000) and opens a fresh socket
    let opens_before = hub.ws_opens();
    let dave = Identity::generate("dave", None).unwrap();
    c_multi.set_auth(Auth::multiplex(vec![bob.clone(), carol.clone(), dave.clone()]).unwrap());
    c_multi
        .register(RegisterRequest::new("Dave").slug(dave.slug()))
        .await
        .unwrap();
    let _ = poll.next_batch().await.unwrap();
    assert_eq!(hub.ws_opens(), opens_before + 1);

    // Cleanly closing streams must send close code 1000
    c_alice.close_stream().await;
    c_multi.close_stream().await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(hub.ws_clean_closes(), 3);
}

#[tokio::test]
async fn ws_stream_state_machine_fallbacks_and_reconnects() {
    let hub = MockHub::start().await;
    let id = Identity::generate("wsbot", None).unwrap();

    // Register first
    let client = HubClient::builder(hub.url())
        .unwrap()
        .auth(Auth::Shared(id.clone()))
        .stream_config(StreamConfig::default().time_divisor(2000))
        .build()
        .unwrap();
    client.register(RegisterRequest::new("WS Bot")).await.unwrap();

    // 1. 403 empty body triggers healthz re-probe; if stream is removed, falls back to HTTP no_feature
    hub.inject_ws_upgrade_status(403, "");
    hub.set_features(&["sync", "client_kinds"]);
    let mut sync = client.sync_stream(SyncConfig::new("dev-1").wait_secs(1));
    let _ = sync.next_batch().await.unwrap();
    assert_eq!(sync.transport_status().transport, TransportKind::LongPoll);
    assert_eq!(
        sync.transport_status().fallback_reason.as_deref(),
        Some("no_feature")
    );
    assert_eq!(hub.http_sync_calls(), 1);

    // 2. 4400 protocol error forces permanent HTTP fallback
    let hub2 = MockHub::start().await;
    let c2 = HubClient::builder(hub2.url())
        .unwrap()
        .auth(Auth::Shared(id.clone()))
        .stream_config(StreamConfig::default().time_divisor(2000))
        .build()
        .unwrap();
    c2.register(RegisterRequest::new("WS Bot 2")).await.unwrap();
    hub2.inject_ws_close_on_request(4400);
    let mut s2 = c2.sync_stream(SyncConfig::new("dev-2").wait_secs(1));
    let _ = s2.next_batch().await.unwrap();
    assert_eq!(s2.transport_status().transport, TransportKind::LongPoll);
    assert_eq!(
        s2.transport_status().fallback_reason.as_deref(),
        Some("protocol_4400")
    );
    assert_eq!(hub2.http_sync_calls(), 1);

    // 3. 4429 limit falls back with reason "limit"
    let hub3 = MockHub::start().await;
    let c3 = HubClient::builder(hub3.url())
        .unwrap()
        .auth(Auth::Shared(id.clone()))
        .stream_config(StreamConfig::default().time_divisor(2000))
        .build()
        .unwrap();
    c3.register(RegisterRequest::new("WS Bot 3")).await.unwrap();
    hub3.inject_ws_close_on_hello(4429);
    let mut s3 = c3.sync_stream(SyncConfig::new("dev-3").wait_secs(1));
    let _ = s3.next_batch().await.unwrap();
    assert_eq!(s3.transport_status().transport, TransportKind::LongPoll);
    assert_eq!(
        s3.transport_status().fallback_reason.as_deref(),
        Some("limit")
    );

    // 4. 401 on WS surfaces Unauthorized ONCE, then falls back on second consecutive 401
    let hub4 = MockHub::start().await;
    let c4 = HubClient::builder(hub4.url())
        .unwrap()
        .auth(Auth::Shared(id.clone()))
        .stream_config(StreamConfig::default().time_divisor(2000))
        .build()
        .unwrap();
    c4.register(RegisterRequest::new("WS Bot 4")).await.unwrap();
    hub4.inject_ws_upgrade_status(401, "bad");
    hub4.inject_ws_upgrade_status(401, "bad");
    let mut s4 = c4.sync_stream(SyncConfig::new("dev-4").wait_secs(1));
    let first = s4.next_batch().await;
    assert!(matches!(first, Err(Error::Unauthorized { .. })), "got {first:?}");
    let second = s4.next_batch().await;
    assert!(second.is_ok(), "second call should fall back to HTTP: {second:?}");
    assert_eq!(
        s4.transport_status().fallback_reason.as_deref(),
        Some("handshake_401")
    );

    // 5. Three consecutive short unanswered drops trigger "unstable" HTTP fallback
    let hub5 = MockHub::start().await;
    let c5 = HubClient::builder(hub5.url())
        .unwrap()
        .auth(Auth::Shared(id.clone()))
        .stream_config(StreamConfig::default().time_divisor(5000))
        .build()
        .unwrap();
    c5.register(RegisterRequest::new("WS Bot 5")).await.unwrap();
    hub5.inject_ws_drop_after_welcome();
    hub5.inject_ws_drop_after_welcome();
    hub5.inject_ws_drop_after_welcome();
    let mut s5 = c5.sync_stream(SyncConfig::new("dev-5").wait_secs(1));
    let _ = s5.next_batch().await.unwrap();
    assert_eq!(s5.transport_status().transport, TransportKind::LongPoll);
    assert_eq!(
        s5.transport_status().fallback_reason.as_deref(),
        Some("unstable")
    );
    assert_eq!(hub5.ws_opens(), 3);
    assert_eq!(hub5.http_sync_calls(), 1);

    // 6. 1012 server restart reconnects cleanly over WS without falling back
    let hub6 = MockHub::start().await;
    let c6 = HubClient::builder(hub6.url())
        .unwrap()
        .auth(Auth::Shared(id))
        .stream_config(StreamConfig::default().time_divisor(5000))
        .build()
        .unwrap();
    c6.register(RegisterRequest::new("WS Bot 6")).await.unwrap();
    hub6.inject_ws_close_on_request(1012);
    let mut s6 = c6.sync_stream(SyncConfig::new("dev-6").wait_secs(1));
    let _ = s6.next_batch().await.unwrap();
    assert_eq!(s6.transport_status().transport, TransportKind::Stream);
    assert_eq!(hub6.ws_opens(), 2);
    assert_eq!(hub6.http_sync_calls(), 0);
}

#[tokio::test]
async fn resumable_upload_recovers_from_409_offset_and_422_sha256_mismatch() {
    let hub = MockHub::start().await;
    let id = Identity::generate("uploader", None).unwrap();
    let client = HubClient::builder(hub.url())
        .unwrap()
        .auth(Auth::Shared(id))
        .build()
        .unwrap();
    client.register(RegisterRequest::new("Uploader")).await.unwrap();

    let payload = Bytes::from(vec![b'A'; 4096]);
    hub.inject_upload_409_once(0);
    hub.inject_upload_422_sha_once();

    let progress_hits = Arc::new(AtomicUsize::new(0));
    let p_clone = progress_hits.clone();
    let status = client
        .upload_resumable(
            "sample.bin",
            UploadSource::Bytes(payload.clone()),
            None,
            Some(1024),
            None,
            Some(Arc::new(move |_done, _total| {
                p_clone.fetch_add(1, Ordering::Relaxed);
            })),
        )
        .await
        .unwrap();

    assert!(status.complete);
    assert_eq!(status.bytes, 4096);
    assert!(progress_hits.load(Ordering::Relaxed) >= 4);

    let got = client.download_attachment_bytes(&status.id, 8192).await.unwrap();
    assert_eq!(got, payload);
}

#[tokio::test]
async fn resumable_download_range_if_range_and_last_byte_eof_rewind() {
    let hub = MockHub::start().await;
    let id = Identity::generate("dl", None).unwrap();
    let client = HubClient::builder(hub.url())
        .unwrap()
        .auth(Auth::Shared(id))
        .build()
        .unwrap();
    client.register(RegisterRequest::new("DL")).await.unwrap();

    let payload: Vec<u8> = (0..1024).map(|i| (i % 251) as u8).collect();
    let uploaded = client.upload_small("blob.bin", payload.clone()).await.unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let dest = tmp.path().join("partial.bin");
    let saved_cp = Arc::new(Mutex::new(DownloadCheckpoint::default()));

    // First full download establishes validator
    let cp_writer = saved_cp.clone();
    let out1 = client
        .download_resumable_file(
            &uploaded.id,
            &dest,
            DownloadOptions::new(4096).expected_total(1024),
            Arc::new(move |cp| {
                *cp_writer.lock().unwrap() = cp.clone();
                Ok(())
            }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(out1.bytes, 1024);
    assert_eq!(std::fs::read(&dest).unwrap(), payload);

    // 1. Last-byte EOF rewind guard: resuming when confirmed == total must send bytes=1023-, NOT 1024-
    let cp_writer = saved_cp.clone();
    let out_eof = client
        .download_resumable_file(
            &uploaded.id,
            &dest,
            DownloadOptions::new(4096)
                .expected_total(1024)
                .checkpoint(out1.checkpoint.clone()),
            Arc::new(move |cp| {
                *cp_writer.lock().unwrap() = cp.clone();
                Ok(())
            }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(out_eof.bytes, 1024);
    assert_eq!(hub.range_headers().last().map(String::as_str), Some("bytes=1023-"));

    // 2. Partial resume from byte 512 with valid ETag -> 206 Partial Content
    std::fs::write(&dest, &payload[..512]).unwrap();
    let partial_cp = DownloadCheckpoint {
        confirmed: 512,
        validator: out1.checkpoint.validator.clone(),
        updated_ms: out1.checkpoint.updated_ms,
    };
    let cp_writer = saved_cp.clone();
    let out_resumed = client
        .download_resumable_file(
            &uploaded.id,
            &dest,
            DownloadOptions::new(4096)
                .expected_total(1024)
                .checkpoint(partial_cp),
            Arc::new(move |cp| {
                *cp_writer.lock().unwrap() = cp.clone();
                Ok(())
            }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(out_resumed.bytes, 1024);
    assert_eq!(std::fs::read(&dest).unwrap(), payload);
    assert_eq!(hub.range_headers().last().map(String::as_str), Some("bytes=512-"));

    // 3. ETag changed on server -> If-Range triggers 200 OK full rewind
    let replacement: Vec<u8> = vec![0x77; 1024];
    hub.mutate_attachment_etag(&uploaded.id, replacement.clone(), "\"new-etag-999\"");
    std::fs::write(&dest, &payload[..512]).unwrap();
    let stale_cp = DownloadCheckpoint {
        confirmed: 512,
        validator: out1.checkpoint.validator.clone(),
        updated_ms: out1.checkpoint.updated_ms,
    };
    let cp_writer = saved_cp.clone();
    let out_rewound = client
        .download_resumable_file(
            &uploaded.id,
            &dest,
            DownloadOptions::new(4096)
                .expected_total(1024)
                .checkpoint(stale_cp),
            Arc::new(move |cp| {
                *cp_writer.lock().unwrap() = cp.clone();
                Ok(())
            }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(out_rewound.bytes, 1024);
    assert_eq!(std::fs::read(&dest).unwrap(), replacement);

    // 4. Size cap enforcement
    let err = client.download_attachment_bytes(&uploaded.id, 100).await.unwrap_err();
    assert!(matches!(err, Error::SizeLimitExceeded { limit: 100 }));
}

#[tokio::test]
async fn legacy_v1_and_pre_2_8_downgrade_behavior() {
    let hub = MockHub::start().await;
    hub.set_legacy_v1();
    let id = Identity::generate("legacy", None).unwrap();
    let client = HubClient::builder(hub.url())
        .unwrap()
        .auth(Auth::Shared(id.clone()))
        .build()
        .unwrap();

    // Registering System kind on v1 hub fails unless allow_legacy_fallback(true)
    let err = client
        .register(RegisterRequest::new("Legacy").kind(ClientKind::System(Some("bot".into()))))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::UnsupportedFeature { feature: "client_kinds", .. }));

    // With allow_legacy_fallback(true), succeeds and omits kind
    let reg = client
        .register(
            RegisterRequest::new("Legacy")
                .kind(ClientKind::System(Some("bot".into())))
                .allow_legacy_fallback(true),
        )
        .await
        .unwrap();
    assert!(reg.ok);
    assert!(hub.register_bodies().last().unwrap().get("kind").is_none());

    // v2 features cleanly return UnsupportedFeature
    let mut sync = client.sync_stream(SyncConfig::new("dev-1").wait_secs(1));
    assert!(matches!(
        sync.next_batch().await,
        Err(Error::UnsupportedFeature { feature: "sync", .. })
    ));
    assert!(matches!(
        client.cancel_message("m1", None).await,
        Err(Error::UnsupportedFeature { feature: "cancel_send", .. })
    ));

    // PollSession works cleanly over HTTP on v1 hubs
    let mut poll = client.poll_stream(PollConfig::new().wait_secs(1));
    let batch = poll.next_batch().await.unwrap();
    assert_eq!(batch.name, "mock-hub");
    assert_eq!(poll.transport_status().transport, TransportKind::LongPoll);

    // `seen` receipt omitted gracefully when !private_read
    let r = client.send_receipts(ReceiptBatch::new().seen(["m1"])).await.unwrap();
    assert_eq!(r.recorded, 0);
    assert_eq!(hub.receipts_recorded(), 0);
}

#[tokio::test]
async fn connector_runner_checkpoints_after_handler_retries_429_and_cancels() {
    let hub = MockHub::start().await;
    let bot = Identity::generate("bot", None).unwrap();
    let user = Identity::generate("user", None).unwrap();

    let cancel = CancelToken::new();
    let bot_client = HubClient::builder(hub.url())
        .unwrap()
        .auth(Auth::Shared(bot.clone()))
        .stream_config(StreamConfig::default().force_http_long_poll(true))
        .cancel_token(cancel.clone())
        .build()
        .unwrap();
    let user_client = HubClient::builder(hub.url())
        .unwrap()
        .auth(Auth::Shared(user.clone()))
        .build()
        .unwrap();

    bot_client.register(RegisterRequest::new("Bot")).await.unwrap();
    user_client.register(RegisterRequest::new("User")).await.unwrap();
    user_client.send(SendRequest::new(bot.slug(), "/ping")).await.unwrap();

    // 1. Handler failure must NOT advance cursor
    let mem_store = MemoryCursorStore::new();
    let runner_fail = ConnectorRunner::new(
        bot_client.clone(),
        ConnectorConfig::new(SyncConfig::new("bot-dev").wait_secs(1)),
        mem_store,
    );
    let res = runner_fail
        .run(|_c, _batch| async { Err(Error::InvalidInput("simulated crash".into())) })
        .await;
    assert!(res.is_err());
    assert_eq!(runner_fail.store().snapshot().cursor, None);

    // 2. Inject a 429 on first sync; runner retries, delivers message, sends delivered receipt, saves FileCursorStore, cancels cleanly
    hub.inject_http_status(429, json!({"detail": "rate limited", "retry_after": 0}), Some("0"));
    let tmp = tempfile::tempdir().unwrap();
    let cursor_file = tmp.path().join("cursors.json");
    let runner_ok = ConnectorRunner::new(
        bot_client.clone(),
        ConnectorConfig::new(SyncConfig::new("bot-dev").wait_secs(1))
            .retry_backoff(Duration::from_millis(10), Duration::from_millis(50)),
        FileCursorStore::new(&cursor_file),
    );
    let seen_ping = Arc::new(AtomicUsize::new(0));
    let seen_clone = seen_ping.clone();
    let cancel_clone = cancel.clone();
    runner_ok
        .run(move |_c, batch| {
            let seen_clone = seen_clone.clone();
            let cancel_clone = cancel_clone.clone();
            let has_ping = batch.changes.iter().any(|ch| {
                matches!(ch, SyncChange::Message(m) if m.body == "/ping")
            });
            async move {
                if has_ping {
                    seen_clone.fetch_add(1, Ordering::Relaxed);
                    cancel_clone.cancel();
                }
                Ok(())
            }
        })
        .await
        .unwrap();

    assert_eq!(seen_ping.load(Ordering::Relaxed), 1);
    assert_eq!(hub.receipts_recorded(), 1);
    let saved = runner_ok.store().load().unwrap();
    assert!(saved.cursor.is_some());
}
