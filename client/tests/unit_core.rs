//! Core unit tests for address normalization, auth/secret redaction, client kinds,
//! capabilities/clock-offset parsing, message id derivation, and structured hub refusals.

use std::time::Duration;

use mailhub_client::{
    classify_error, valid_slug, valid_thread_name, Auth, CancelRejectReason, Capabilities,
    ClientKind, Error, Health, HubAddress, Identity, MessageId, Refusal, Secret, Slug, ThreadState,
    LEGACY_MAX_ATTACHMENT_BYTES,
};
use serde_json::json;

#[test]
fn hub_address_normalization_candidates_and_ws_url() {
    assert_eq!(
        HubAddress::parse("hub.example.test").unwrap().as_str(),
        "http://hub.example.test:7370"
    );
    assert_eq!(
        HubAddress::parse("http://hub.example.test:80/").unwrap().as_str(),
        "http://hub.example.test"
    );
    assert_eq!(
        HubAddress::parse("https://hub.example.ts.net/prefix/").unwrap().as_str(),
        "https://hub.example.ts.net/prefix"
    );
    assert_eq!(
        HubAddress::parse("http://127.0.0.1:7378").unwrap().stream_url(),
        "ws://127.0.0.1:7378/api/stream"
    );
    assert_eq!(
        HubAddress::parse("https://hub.example.ts.net/sub").unwrap().stream_url(),
        "wss://hub.example.ts.net/sub/api/stream"
    );

    let cands: Vec<String> = HubAddress::candidates("myhub.local")
        .unwrap()
        .into_iter()
        .map(|a| a.to_string())
        .collect();
    assert_eq!(
        cands,
        vec![
            "http://myhub.local:7370",
            "http://myhub.local:7378",
            "http://myhub.local:7371",
            "https://myhub.local",
        ]
    );
    // Explicit scheme/port stays single candidate
    assert_eq!(HubAddress::candidates("https://myhub.local").unwrap().len(), 1);
    assert_eq!(HubAddress::candidates("myhub.local:8443").unwrap().len(), 1);

    // Rejects invalid schemes, empty strings, embedded credentials, query/fragment
    for bad in [
        "",
        "   ",
        "ftp://hub.local",
        "http://user:pass@hub.local:7370",
        "https://hub.local?secret=1",
        "https://hub.local#frag",
    ] {
        assert!(HubAddress::parse(bad).is_err(), "expected error for {bad:?}");
    }
}

#[test]
fn secret_redaction_and_identity_generation_and_multiplex_auth() {
    let secret = Secret::new("super-secret-value-12345").unwrap();
    let dbg = format!("{secret:?}");
    let disp = format!("{secret}");
    assert!(!dbg.contains("super-secret"), "Debug leaked secret: {dbg}");
    assert!(!disp.contains("super-secret"), "Display leaked secret: {disp}");
    assert_eq!(secret, Secret::new("super-secret-value-12345").unwrap());
    assert_ne!(secret, Secret::new("super-secret-value-99999").unwrap());

    assert!(Secret::new("").is_err());
    assert!(Secret::new("has space").is_err());
    assert!(Secret::new("has\nnewline").is_err());

    assert!(valid_slug("ping.bot.abc123"));
    assert!(valid_slug(&"a".repeat(128)));
    assert!(!valid_slug(""));
    assert!(!valid_slug("UPPER.case"));
    assert!(!valid_slug(".leading-dot"));
    assert!(!valid_slug(&"a".repeat(129)));
    assert!(Slug::parse("bad slug").is_err());

    let id1 = Identity::generate("Ping Bot!", None).unwrap();
    assert!(id1.slug().starts_with("ping-bot."));
    assert_eq!(id1.secret().expose_secret().len(), 64);
    assert_eq!(id1.fingerprint().len(), 64);
    assert_eq!(id1.picture_owner().len(), 64);
    assert!(id1.slug().ends_with(&id1.fingerprint()[..6]));
    assert!(!format!("{id1:?}").contains(id1.secret().expose_secret()));

    let id2 = Identity::generate("kit", Some("Alice_Org")).unwrap();
    assert!(id2.slug().starts_with("kit.alice-org."));
    assert!(id2.slug().ends_with(&id2.fingerprint()[..6]));

    let auth_single = Auth::Shared(id1.clone());
    assert_eq!(auth_single.sole_slug(), Some(id1.slug()));
    assert_eq!(
        auth_single.header_value().unwrap(),
        format!("{}:{}", id1.slug(), id1.secret().expose_secret())
    );

    let auth_multi = Auth::multiplex(vec![id1.clone(), id2.clone()]).unwrap();
    assert_eq!(auth_multi.sole_slug(), None);
    assert_eq!(auth_multi.slugs(), vec![id1.slug(), id2.slug()]);
    assert_eq!(
        auth_multi.header_value().unwrap(),
        format!(
            "{}:{} {}:{}",
            id1.slug(),
            id1.secret().expose_secret(),
            id2.slug(),
            id2.secret().expose_secret()
        )
    );
    assert_eq!(
        auth_multi.header_for_slug(id2.slug()).unwrap(),
        format!("{}:{}", id2.slug(), id2.secret().expose_secret())
    );
    assert!(auth_multi.header_for_slug("unknown.slug").is_err());
    assert_ne!(auth_single.auth_fingerprint(), auth_multi.auth_fingerprint());

    // Empty or duplicate slug multiplex rejected
    assert!(Auth::multiplex(vec![]).is_err());
    assert!(Auth::multiplex(vec![id1.clone(), id1.clone()]).is_err());
}

#[test]
fn client_kind_parsing_canonicalization_and_hub_negotiation() {
    assert_eq!(ClientKind::parse("person").unwrap(), ClientKind::Person(None));
    assert_eq!(ClientKind::parse("PERSON/QA Lead").unwrap(), ClientKind::Person(Some("QA Lead".into())));
    assert_eq!(ClientKind::parse("chat").unwrap(), ClientKind::Agent(None));
    assert_eq!(ClientKind::parse("chat/Claude Code").unwrap(), ClientKind::Agent(Some("Claude Code".into())));
    assert_eq!(ClientKind::parse("org").unwrap(), ClientKind::AgentOrg(None));
    assert_eq!(ClientKind::parse("AGENT/ORG/Support").unwrap(), ClientKind::AgentOrg(Some("Support".into())));
    assert_eq!(ClientKind::parse("system").unwrap(), ClientKind::System(None));
    assert_eq!(ClientKind::parse("SYSTEM/PingBot").unwrap(), ClientKind::System(Some("PingBot".into())));
    assert_eq!(ClientKind::parse("  Weather-Bot  ").unwrap(), ClientKind::Custom("Weather-Bot".into()));

    assert_eq!(ClientKind::AgentOrg(None).as_canonical_str(), "agent/org");
    assert_eq!(ClientKind::System(Some("echo".into())).as_canonical_str(), "system/echo");
    assert_eq!(ClientKind::System(Some("echo".into())).base_kind(), Some("system"));
    assert_eq!(ClientKind::AgentOrg(Some("ops".into())).base_kind(), Some("agent"));
    assert_eq!(ClientKind::Custom("Bridge".into()).base_kind(), None);

    // Rejects malformed / empty subtype / control / bidi / > 64 chars
    for bad in [
        "",
        "   ",
        "person/",
        "agent/",
        "agent/org/",
        "system/",
        "chat/",
        "org/",
        "foo\nbar",
        "foo\u{202E}bar",
        &"a".repeat(65),
    ] {
        assert!(ClientKind::parse(bad).is_err(), "expected error for {bad:?}");
    }

    // Wire negotiation on 2.8+ hub (client_kinds = true)
    let sys = ClientKind::System(Some("ping".into()));
    assert_eq!(sys.wire_for_hub(true, false, Some("2.8.0".into())).unwrap(), Some("system/ping".into()));

    // Wire negotiation on pre-2.8 hub (client_kinds = false)
    assert_eq!(ClientKind::Person(None).wire_for_hub(false, false, Some("2.7.0".into())).unwrap(), Some("person".into()));
    assert_eq!(ClientKind::Agent(None).wire_for_hub(false, false, Some("2.7.0".into())).unwrap(), Some("chat".into()));
    assert_eq!(ClientKind::AgentOrg(None).wire_for_hub(false, false, Some("2.7.0".into())).unwrap(), None);

    // Non-legacy kind refused on pre-2.8 unless allow_legacy_fallback=true
    let err = sys.wire_for_hub(false, false, Some("2.7.0".into())).unwrap_err();
    assert!(matches!(err, Error::UnsupportedFeature { feature: "client_kinds", .. }));
    assert_eq!(sys.wire_for_hub(false, true, Some("2.7.0".into())).unwrap(), None);
    assert_eq!(
        ClientKind::Agent(Some("cloud".into())).wire_for_hub(false, true, Some("2.7.0".into())).unwrap(),
        Some("chat".into())
    );
}

#[test]
fn structured_refusal_classification_covers_all_hub_contracts() {
    // 401
    assert!(matches!(
        classify_error(401, None, json!({"detail": "no valid org credentials"})),
        Error::Unauthorized { .. }
    ));

    // 429 via header or body retry_after
    match classify_error(429, Some("42"), json!({"detail": "slow down"})) {
        Error::RateLimited { retry_after, .. } => assert_eq!(retry_after, Duration::from_secs(42)),
        other => panic!("expected RateLimited, got {other:?}"),
    }
    match classify_error(429, None, json!({"detail": "too many", "retry_after": 17})) {
        Error::RateLimited { retry_after, .. } => assert_eq!(retry_after, Duration::from_secs(17)),
        other => panic!("expected RateLimited, got {other:?}"),
    }

    // 403 blocking / blocked_by / locked / owned-by-another
    assert!(matches!(
        classify_error(403, None, json!({"detail": "blocked", "blocked_by": "bob.123"})),
        Error::Refused(Refusal::BlockedBy { peer, .. }) if peer == "bob.123"
    ));
    assert!(matches!(
        classify_error(403, None, json!({"detail": "blocking", "blocking": "bob.123"})),
        Error::Refused(Refusal::Blocking { peer, .. }) if peer == "bob.123"
    ));
    assert!(matches!(
        classify_error(403, None, json!({"detail": "locked", "locked": "bob.123"})),
        Error::Refused(Refusal::Locked { peer, .. }) if peer == "bob.123"
    ));
    assert!(matches!(
        classify_error(403, None, json!({"detail": "slug is owned by another identity"})),
        Error::Refused(Refusal::SlugOwnedByAnother { .. })
    ));

    // 413 payload limits
    assert!(matches!(
        classify_error(413, None, json!({"detail": "too big", "max_message_bytes": 1048576})),
        Error::Refused(Refusal::PayloadTooLarge { max_bytes: Some(1048576), .. })
    ));
    assert!(matches!(
        classify_error(413, None, json!({"detail": "too big", "max_attachment_bytes": 2048})),
        Error::Refused(Refusal::PayloadTooLarge { max_bytes: Some(2048), .. })
    ));

    // 422 unknown_thread, max_threads_per_pair, upload sha256 mismatch
    assert!(matches!(
        classify_error(422, None, json!({"detail": "no thread", "unknown_thread": "design"})),
        Error::Refused(Refusal::UnknownThread { thread, .. }) if thread == "design"
    ));
    assert!(matches!(
        classify_error(422, None, json!({"detail": "limit", "max_threads_per_pair": 500})),
        Error::Refused(Refusal::ThreadLimitReached { max_per_pair: 500, .. })
    ));
    assert!(matches!(
        classify_error(422, None, json!({"detail": "the bytes received do not match the upload's sha256; send them again from 0", "offset": 0})),
        Error::Refused(Refusal::UploadHashMismatch { .. })
    ));

    // 409 conflicts: thread, lockdown rev, upload offset, cancel_send reasons, duplicate id, unsent, picture rev
    let thread_json = json!({
        "detail": "a thread named 'ops' already exists with bob",
        "thread": {
            "id": "9", "with": "bob", "peer_owner": "abc", "thread": "ops",
            "state": "open", "rev": 2, "created_by": "alice", "created_at": "2026-12-06T00:00:00Z",
            "state_by": "alice", "state_at": "2026-12-06T00:00:00Z"
        }
    });
    match classify_error(409, None, thread_json) {
        Error::Refused(Refusal::ThreadConflict { current, .. }) => {
            assert_eq!(current.thread, "ops");
            assert_eq!(current.state, ThreadState::Open);
            assert_eq!(current.rev, 2);
        }
        other => panic!("expected ThreadConflict, got {other:?}"),
    }
    assert!(matches!(
        classify_error(409, None, json!({"detail": "newer rev", "rev": 7})),
        Error::Refused(Refusal::LockdownConflict { current_rev: 7, .. })
    ));
    assert!(matches!(
        classify_error(409, None, json!({"detail": "offset", "offset": 4096})),
        Error::Refused(Refusal::UploadOffsetMismatch { offset: Some(4096), .. })
    ));
    assert!(matches!(
        classify_error(409, None, json!({"detail": "Already read", "reason": "already_read"})),
        Error::Refused(Refusal::CancelRejected { reason: CancelRejectReason::AlreadyRead, .. })
    ));
    assert!(matches!(
        classify_error(409, None, json!({"detail": "Already delivered", "reason": "already_delivered"})),
        Error::Refused(Refusal::CancelRejected { reason: CancelRejectReason::AlreadyDelivered, .. })
    ));
    assert!(matches!(
        classify_error(409, None, json!({"detail": "this message id is already used by another message"})),
        Error::Refused(Refusal::DuplicateIdConflict { .. })
    ));
    assert!(matches!(
        classify_error(409, None, json!({"detail": "this message was unsent"})),
        Error::Refused(Refusal::MessageUnsent { .. })
    ));
    assert!(matches!(
        classify_error(409, None, json!({"detail": "picture revision already has different content"})),
        Error::Refused(Refusal::PictureRevisionConflict { .. })
    ));
}

#[test]
fn capabilities_parsing_clock_offset_and_message_id_determinism() {
    let health_29: Health = serde_json::from_value(json!({
        "ok": true,
        "name": "test-hub",
        "version": "2.9.0",
        "max_attachment_bytes": 50_000_000,
        "max_message_bytes": 50_000_000,
        "max_threads_per_pair": 500,
        "now": 1_700_000_005_000i64,
        "features": [
            "sync", "threads", "thread_pictures", "cancel_send", "client_kinds",
            "private_read", "stream", "blocking", "lockdown", "attachment-copy",
            "future_2_10_flag"
        ]
    }))
    .unwrap();
    let caps = Capabilities::from_health(health_29, 1_700_000_000_000, 1_700_000_000_200);
    assert!(caps.sync);
    assert!(caps.threads);
    assert!(caps.thread_pictures);
    assert!(caps.cancel_send);
    assert!(caps.client_kinds);
    assert!(caps.private_read);
    assert!(caps.stream);
    assert!(caps.attachment_copy);
    assert!(!caps.reactions);
    assert!(caps.has("future_2_10_flag"));
    assert_eq!(caps.clock_offset_ms(), Some(4_900));
    assert_eq!(caps.max_attachment_bytes(), 50_000_000);

    // Legacy v1 hub (no features, no version, no max_attachment_bytes)
    let health_v1: Health = serde_json::from_value(json!({
        "ok": true,
        "name": "legacy-v1"
    }))
    .unwrap();
    let v1_caps = Capabilities::from_health(health_v1, 1000, 1100);
    assert!(!v1_caps.sync);
    assert!(!v1_caps.stream);
    assert!(!v1_caps.threads);
    assert_eq!(v1_caps.clock_offset_ms(), None);
    assert_eq!(v1_caps.max_attachment_bytes(), LEGACY_MAX_ATTACHMENT_BYTES);

    // Deterministic message IDs for crash-safe bot replies
    let a = MessageId::deterministic("reply", "msg-123");
    let b = MessageId::deterministic("reply", "msg-123");
    let c = MessageId::deterministic("reply", "msg-124");
    assert_eq!(a, b);
    assert_ne!(a, c);
    assert!(!a.as_str().is_empty());
    assert!(valid_thread_name("release-notes-2"));
    assert!(!valid_thread_name("Bad_Name"));
}
