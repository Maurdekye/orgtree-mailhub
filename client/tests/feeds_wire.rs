//! Feeds wire shapes against the contract's own JSON examples
//! (feeds-client-contract.md A2 to A7 and contract-clarifications.md K/P entries).

#![cfg(not(target_arch = "wasm32"))]

use mailhub_client::{
    classify_error, new_feed_op, valid_feed_id, valid_feed_op, Capabilities, Error, Feed,
    FeedDeliveryChange, FeedDeliveryPage, FeedDeliveryRequest, FeedErrorKind, FeedFile,
    FeedHead, FeedListRequest, FeedMarkReadRequest, FeedMode, FeedNameRequest, FeedNamed,
    FeedNews, FeedNewsKind, FeedPage, FeedPicture, FeedPictureChanged, FeedPictureWrite,
    FeedPost, FeedReactionAction, FeedReactionRequest, FeedReacted, FeedReadPage,
    FeedReadRequest, FeedReadRun, FeedReadState, FeedReadStatePage, FeedReadStateRequest, FeedRemoval, FeedRemoveRequest, FeedRemoved,
    FeedSendRequest, FeedSent, FeedStateChanged, FeedStateRequest, FeedSubscribeRequest,
    FeedSubscribersPage, FeedUploaded, Health, HubTokenErrorKind, PollBatch,
    PushRegistration, PushRemoval, Refusal, SyncBatch,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{json, Value};

const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

/// Parse a contract example and check that serializing it gives the same JSON back.
fn round<T: DeserializeOwned + Serialize>(v: Value) -> T {
    let t: T = serde_json::from_value(v.clone()).unwrap_or_else(|e| panic!("parse {v}: {e}"));
    assert_eq!(serde_json::to_value(&t).unwrap(), v, "round trip");
    t
}

fn ser(v: &impl Serialize) -> Value {
    serde_json::to_value(v).unwrap()
}

fn feed_json() -> Value {
    json!({"id":"build","name":"Build updates","name_at":"2026-12-17T11:00:00Z","name_by":"team.123abc","picture_at":null,"state":{"mode":"off","listed":true,"rev":"4","read_rev":"9","last_inspected_at":"2026-12-17T11:00:00Z","last_seen_post":"p8"}})
}

fn post_json(id: &str, seq: &str, read: bool) -> Value {
    json!({"id":id,"feed_id":"build","seq":seq,"from":"team.123abc","author_ref":"u2","at":"2026-12-17T11:10:00Z","body":"Ready","reply_to":"p8","files":[],"reactions":[{"emoji":"👍","count":2}],"read":read})
}

// ------------------------------------------------------------------------------ A2 objects

#[test]
fn a2_shared_objects_round_trip() {
    let feed: Feed = round(feed_json());
    assert_eq!(feed.id, "build");
    assert_eq!(feed.state.mode, FeedMode::Off);
    assert_eq!(feed.state.rev, 4);
    assert_eq!(feed.state.read_rev, 9);
    assert_eq!(feed.state.start, None);

    let file: FeedFile = round(json!({"id":"a1","name":"plan.pdf","bytes":"1040","mime":"application/pdf","sha256":SHA}));
    assert_eq!(file.bytes, 1040);

    let post: FeedPost = round(post_json("p9", "9", false));
    assert_eq!(post.seq, 9);
    assert_eq!(post.read, Some(false));
    assert_eq!(post.reply_to.as_deref(), Some("p8"));
    assert_eq!(post.reactions[0].count, 2);
    assert_eq!(post.reactions[0].actors, None);
    assert_eq!(post.body_bytes, None);

    let removal: FeedRemoval = round(json!({"id":"p8","feed_id":"build","seq":"8","removed":true}));
    assert_eq!(removal.seq, 8);

    let pic: FeedPicture = round(json!({"revision":"00000000000000000001-1234567890abcdef1234567890abcdef","by":"team.123abc","at":"2026-12-17T11:00:00Z","sha256":SHA,"width":128,"height":128,"bytes":"1024","data":"iVBORw0KGgo="}));
    assert_eq!((pic.width, pic.height, pic.bytes), (128, 128, 1024));
    assert!(!format!("{pic:?}").contains("iVBORw0KGgo="), "Debug must not print picture bytes");
}

#[test]
fn a2_feed_states_first_visit_and_subscribed() {
    let first: Feed = round(json!({"id":"build","name":null,"name_at":null,"name_by":null,"picture_at":null,"state":{"mode":"off","listed":false,"rev":"0","read_rev":"0","last_inspected_at":null,"last_seen_post":null}}));
    assert_eq!(first.name, None);
    assert!(!first.state.listed);
    assert_eq!(first.state.last_inspected_at, None);

    let sub: Feed = round(json!({"id":"build","name":null,"name_at":null,"name_by":null,"picture_at":null,"state":{"mode":"subscribe","listed":true,"rev":"5","read_rev":"9","last_inspected_at":null,"last_seen_post":null,"start":"10"}}));
    assert_eq!(sub.state.mode, FeedMode::Subscribe);
    assert_eq!(sub.state.start, Some(10));

    let newer_mode: Feed = serde_json::from_value(json!({"id":"build","state":{"mode":"later","listed":true,"rev":"1","read_rev":"0"}})).unwrap();
    assert_eq!(newer_mode.state.mode, FeedMode::Unknown, "a mode from a newer hub is tolerated");
}

#[test]
fn decimal_strings_are_strict_and_unknown_fields_tolerated() {
    let mut bad = post_json("p9", "9", false);
    bad["seq"] = json!(9);
    assert!(serde_json::from_value::<FeedPost>(bad).is_err(), "a sequence travels as a decimal string");
    let mut bad = post_json("p9", "09", false);
    bad["seq"] = json!("09");
    assert!(serde_json::from_value::<FeedPost>(bad).is_err(), "no leading zeros");
    let mut extra = post_json("p9", "9", false);
    extra["future_field"] = json!({"x": 1});
    let p: FeedPost = serde_json::from_value(extra).unwrap();
    assert_eq!(p.id, "p9");
    let big: FeedFile = serde_json::from_value(json!({"id":"a1","name":"x","bytes":"18446744073709551615","mime":"m","sha256":SHA})).unwrap();
    assert_eq!(big.bytes, u64::MAX, "no JavaScript rounding");
}

#[test]
fn p1_long_body_carries_body_bytes() {
    let mut v = post_json("p9", "9", true);
    v["body"] = json!("x".repeat(20));
    v["body_bytes"] = json!("70000");
    let p: FeedPost = round(v);
    assert_eq!(p.body_bytes, Some(70000));
}

#[test]
fn p5_actors_on_read_posts() {
    let mut v = post_json("p9", "9", false);
    v["reactions"] = json!([{"emoji":"👍","count":2,"actors":["team.123abc","dev.11abcd"]}]);
    let p: FeedPost = round(v);
    assert_eq!(p.reactions[0].actors.as_deref().unwrap().len(), 2);
    let mut v = post_json("p9", "9", false);
    v.as_object_mut().unwrap().remove("read");
    let p: FeedPost = round(v);
    assert_eq!(p.read, None, "an absent read flag is never taken for unread");
}

// ------------------------------------------------------------------------------ A3

#[test]
fn a3_list_resolve_name() {
    let req = FeedListRequest::new().query("bu").mine(true).limit(50).cursor("L1");
    assert_eq!(ser(&req), json!({"q":"bu","mine":true,"limit":50,"cursor":"L1"}));
    assert_eq!(ser(&FeedListRequest::new()), json!({}), "mine false is left out (K8)");

    let page: FeedPage = round(json!({"items":[feed_json()],"next":"L2"}));
    assert_eq!(page.next.as_deref(), Some("L2"));

    let head: FeedHead = round(json!({"feed":feed_json(),"head":"10","changes":"M17","now":"2026-12-17T11:15:00Z"}));
    assert_eq!(head.head, 10);
    assert_eq!(head.changes, "M17");

    let set = FeedNameRequest::set("build", "Build updates").op("n1");
    assert_eq!(ser(&set), json!({"feed_id":"build","name":"Build updates","op":"n1"}));
    let clear = FeedNameRequest::clear("build").op("n2");
    assert_eq!(ser(&clear), json!({"feed_id":"build","name":null,"op":"n2"}), "a clear sends an explicit null (K10)");
    let named: FeedNamed = round(json!({"feed_id":"build","name":"Build updates","by":"team.123abc","at":"2026-12-17T11:00:00Z","duplicate":false}));
    assert!(!named.duplicate);
}

#[test]
fn a3_send_requests_and_receipts() {
    let existing = FeedSendRequest::new("build", "Ready").op("m2").reply_to("p8").file("a1");
    assert_eq!(ser(&existing), json!({"feed_id":"build","op":"m2","body":"Ready","reply_to":"p8","files":["a1"]}));

    let first = FeedSendRequest::new("build", "Starting")
        .create_if_missing(Some("Build updates".into()))
        .op("m1");
    assert_eq!(ser(&first), json!({"feed_id":"build","name":"Build updates","create_if_missing":true,"op":"m1","body":"Starting"}));

    let ret = FeedSendRequest::new("build", "Ready").op("m3").return_unread(true);
    assert_eq!(ser(&ret)["return_unread"], json!(true));

    let inspecting: FeedSent = round(json!({"feed_id":"build","post_id":"p9","seq":"9","at":"2026-12-17T11:10:00Z","created":false,"duplicate":false,"unread":3}));
    assert_eq!(inspecting.unread, Some(3));
    assert!(inspecting.posts.is_none());

    let caught_up: FeedSent = round(json!({"feed_id":"build","post_id":"p9","seq":"9","at":"2026-12-17T11:10:00Z","created":false,"duplicate":false,"unread":0}));
    assert_eq!(caught_up.unread, Some(0), "zero is present, not absent");

    let with_posts: FeedSent = round(json!({"feed_id":"build","post_id":"p9","seq":"9","at":"2026-12-17T11:10:00Z","created":false,"duplicate":false,"posts":[post_json("p7","7",false),post_json("p8","8",false)],"more_unread":1,"more":6}));
    assert_eq!(with_posts.posts.as_ref().unwrap().len(), 2);
    assert_eq!((with_posts.more_unread, with_posts.more), (Some(1), Some(6)));

    let subscribed: FeedSent = round(json!({"feed_id":"build","post_id":"p9","seq":"9","at":"2026-12-17T11:10:00Z","created":false,"duplicate":false}));
    assert!(subscribed.unread.is_none() && subscribed.posts.is_none() && subscribed.more.is_none() && subscribed.more_unread.is_none());

    let new_feed: FeedSent = round(json!({"feed_id":"build","post_id":"p1","seq":"1","at":"2026-12-17T11:10:00Z","created":true,"duplicate":false,"posts":[],"more_unread":0,"more":0}));
    assert!(new_feed.created);
}

#[test]
fn a3_read_request_and_pages() {
    let req = FeedReadRequest::new("build").cursor("B51").limit(32).idempotency_key("k1");
    assert_eq!(ser(&req), json!({"feed_id":"build","cursor":"B51","limit":32}), "the Idempotency-Key never goes in the body");
    assert_eq!(req.idempotency_key, "k1");
    let unread = FeedReadRequest::new("build").unread_only(true);
    assert_eq!(ser(&unread), json!({"feed_id":"build","unread_only":true}));
    assert!(valid_feed_op(&FeedReadRequest::new("build").idempotency_key), "a key is made with the request (K11)");

    let positioned: FeedReadPage = round(json!({"posts":[post_json("p41","41",false)],"more_unread":3,"more":38,"newer":9,"newer_unread":4,"before_cursor":"B41","unread_cursor":"U37"}));
    assert_eq!((positioned.more, positioned.more_unread), (38, 3));
    assert_eq!((positioned.newer, positioned.newer_unread), (Some(9), Some(4)));
    assert_eq!(positioned.unread_cursor.as_deref(), Some("U37"));

    let empty: FeedReadPage = round(json!({"posts":[],"more_unread":0,"more":0}));
    assert!(empty.before_cursor.is_none() && empty.newer.is_none());

    let subscribed: FeedReadPage = round(json!({"posts":[post_json("p10","10",false)],"more":8,"more_unread":2,"before_cursor":"B9"}));
    assert_eq!(subscribed.before_cursor.as_deref(), Some("B9"));

    let subs: FeedSubscribersPage = round(json!({"items":[{"from":"team.123abc","author_ref":"u2"},{"from":"dev.11abcd","author_ref":"u5"}],"count":2,"next":null}));
    assert_eq!(subs.count, 2);
}

// ------------------------------------------------------------------------------ A4

#[test]
fn a4_subscribe_state_delivery_mark_read() {
    let sub = FeedSubscribeRequest::new("build").unread_only(true).limit(32);
    assert_eq!(ser(&sub), json!({"feed_id":"build","unread_only":true,"limit":32}));
    assert_eq!(ser(&FeedSubscribeRequest::new("build")), json!({"feed_id":"build"}), "hub defaults apply");
    assert_eq!(ser(&FeedSubscribeRequest::new("build").unread_only(false))["unread_only"], json!(false), "false is sent explicitly on subscribe");

    let state = FeedStateRequest::unsubscribe("build", 5).op("s1").listed(true);
    assert_eq!(ser(&state), json!({"feed_id":"build","op":"s1","if_rev":"5","mode":"off","listed":true}));
    // K28: if_rev is always sent ("0" for an account with no state yet), and
    // `listed: false` alone goes to the hub, which knows the mode.
    let unlist = FeedStateRequest::new("build", 0).op("s2").listed(false);
    assert_eq!(ser(&unlist), json!({"feed_id":"build","op":"s2","if_rev":"0","listed":false}));
    let changed: FeedStateChanged = round(json!({"feed_id":"build","mode":"off","listed":true,"rev":"6","duplicate":false}));
    assert_eq!(changed.rev, 6);

    let del = FeedDeliveryRequest::new("build", 5, "M17").limit(50);
    assert_eq!(ser(&del), json!({"feed_id":"build","rev":"5","cursor":"M17","limit":50}));
    assert_eq!(ser(&FeedDeliveryRequest::new("build", 5, "")), json!({"feed_id":"build","rev":"5","cursor":""}));

    let page: FeedDeliveryPage = round(json!({"changes":[
        {"type":"post","post":post_json("p9","9",false)},
        {"type":"removed","post":{"id":"p7","feed_id":"build","seq":"7","removed":true}},
        {"type":"reactions","post_id":"p9","reactions":[{"emoji":"👍","count":2,"actors":["team.123abc"]}]},
        {"type":"name","at":"2026-12-17T11:12:00Z"},
        {"type":"picture","revision":"r1","at":"2026-12-17T11:13:00Z"}
    ],"cursor":"M21","more":false,"reset":false,"truncated":false}));
    assert_eq!(page.changes.len(), 5);
    assert!(matches!(&page.changes[0], FeedDeliveryChange::Post { post } if post.seq == 9));
    assert!(matches!(&page.changes[1], FeedDeliveryChange::Removed { post } if post.seq == 7));
    match &page.changes[2] {
        FeedDeliveryChange::Reactions { post_id, reactions } => {
            assert_eq!(post_id, "p9");
            assert_eq!(reactions.as_ref().unwrap()[0].actors.as_ref().unwrap()[0], "team.123abc");
        }
        other => panic!("{other:?}"),
    }
    assert!(matches!(&page.changes[3], FeedDeliveryChange::Name { at } if at.ends_with("11:12:00Z")));
    assert!(matches!(&page.changes[4], FeedDeliveryChange::Picture { revision, .. } if revision.as_deref() == Some("r1")));

    let future: FeedDeliveryPage = serde_json::from_value(json!({"changes":[{"type":"poll","x":1}],"cursor":"M22"})).unwrap();
    assert!(matches!(&future.changes[0], FeedDeliveryChange::Other(v) if v["type"] == "poll"));
    assert_eq!(ser(&future.changes[0]), json!({"type":"poll","x":1}));

    let ids = FeedMarkReadRequest::ids("build", ["p9", "p10"]).op("r1").inspected(true);
    assert_eq!(ser(&ids), json!({"feed_id":"build","op":"r1","ids":["p9","p10"],"inspected":true}));
    let through = FeedMarkReadRequest::through("build", 10).op("r2");
    assert_eq!(ser(&through), json!({"feed_id":"build","op":"r2","through":"10"}));
    let st: FeedReadState = round(json!({"feed_id":"build","read_rev":"10","last_inspected_at":"2026-12-17T11:20:00Z","last_seen_post":"p10","duplicate":false}));
    assert_eq!(st.read_rev, 10);
}

#[test]
fn p7_read_state_shapes() {
    let req = FeedReadStateRequest::new("build").after("R1").limit(100);
    assert_eq!(ser(&req), json!({"feed_id":"build","after":"R1","limit":100}));
    let page: FeedReadStatePage = round(json!({"read_rev":"10","read_through":"120","runs":[["125","130"],["140","141"]],"next":null}));
    assert_eq!(page.read_through, 120);
    assert_eq!(page.runs, [FeedReadRun { first: 125, last: 130 }, FeedReadRun { first: 140, last: 141 }]);
    let none: FeedReadStatePage = round(json!({"read_rev":"0","read_through":"0","runs":[],"next":null}));
    assert!(none.runs.is_empty());
    assert!(serde_json::from_value::<FeedReadStatePage>(json!({"read_rev":"1","read_through":"0","runs":[["5","4"]]})).is_err());
}

// ------------------------------------------------------------------------------ A5

#[test]
fn a5_remove_react_upload_picture() {
    assert_eq!(ser(&FeedRemoveRequest::new("build", "p9").op("d1")), json!({"feed_id":"build","post_id":"p9","op":"d1"}));
    let removed: FeedRemoved = round(json!({"feed_id":"build","post_id":"p9","removed":true,"duplicate":false}));
    assert!(removed.removed);

    let react = FeedReactionRequest::new("build", "p9", FeedReactionAction::Add, "👍").op("e1");
    assert_eq!(ser(&react), json!({"feed_id":"build","post_id":"p9","action":"add","emoji":"👍","op":"e1"}));
    let reacted: FeedReacted = round(json!({"post_id":"p9","changed":true,"reactions":[{"emoji":"👍","count":2}],"duplicate":false}));
    assert!(reacted.changed);
    let replay: FeedReacted = round(json!({"post_id":"p9","changed":true,"duplicate":true}));
    assert!(replay.reactions.is_none(), "reactions may be omitted on replay (K10)");

    let up: FeedUploaded = round(json!({"file":{"id":"a1","name":"plan.pdf","bytes":"1040","mime":"application/pdf","sha256":SHA},"expires_at":"2026-12-24T11:00:00Z","duplicate":false}));
    assert_eq!(up.file.bytes, 1040);

    let none: FeedPicture = serde_json::from_value(json!({"revision":null,"by":null,"at":null,"sha256":null,"width":0,"height":0,"bytes":"0","data":null})).unwrap();
    assert!(none.data.is_none() && none.revision.is_none() && none.bytes == 0);

    let clear = FeedPictureWrite::clear("build").op("i2");
    assert_eq!(ser(&clear), json!({"feed_id":"build","op":"i2","data":null}), "a clear sends an explicit null (K10)");
    let set = FeedPictureWrite::png("build", b"\x89PNG").op("i1");
    assert_eq!(ser(&set)["data"], json!("iVBORw=="));
    assert!(!format!("{set:?}").contains("iVBORw=="), "Debug must not print picture bytes");
    let changed: FeedPictureChanged = round(json!({"feed_id":"build","revision":"00000000000000000001-1234567890abcdef1234567890abcdef","at":"2026-12-17T11:30:00Z","by":"team.123abc","duplicate":false}));
    assert_eq!(changed.by, "team.123abc");
}

// ------------------------------------------------------------------------------ A6

#[test]
fn a6_sync_and_poll_news() {
    let news: FeedNews = round(json!({"cursor":"N2","changes":[{"feed_id":"build","type":"dirty"}],"more":false,"reset":false}));
    assert_eq!(news.changes[0].kind, FeedNewsKind::Dirty);
    for (t, k) in [("refresh", FeedNewsKind::Refresh), ("gone", FeedNewsKind::Gone), ("state", FeedNewsKind::State), ("later", FeedNewsKind::Unknown)] {
        let n: FeedNews = serde_json::from_value(json!({"cursor":"N3","changes":[{"feed_id":"build","type":t}]})).unwrap();
        assert_eq!(n.changes[0].kind, k);
    }

    let sync: SyncBatch = serde_json::from_value(json!({"name":"hub","cursor":"c1","feeds":{"cursor":"N2","changes":[{"feed_id":"build","type":"dirty"}],"more":false,"reset":false}})).unwrap();
    assert_eq!(sync.feeds.as_ref().unwrap().cursor, "N2");
    let plain: SyncBatch = serde_json::from_value(json!({"name":"hub","cursor":"c1"})).unwrap();
    assert!(plain.feeds.is_none());
    assert!(serde_json::to_value(&plain).unwrap().get("feeds").is_none());

    let poll: PollBatch = serde_json::from_value(json!({"name":"hub","feeds":{"team.123abc":{"cursor":"N3","changes":[{"feed_id":"build","type":"state"}],"more":false,"reset":false}}})).unwrap();
    assert_eq!(poll.feeds.as_ref().unwrap()["team.123abc"].changes[0].kind, FeedNewsKind::State);
}

#[test]
fn a6_push_registration_shapes() {
    let up = PushRegistration::unifiedpush("desk", "https://push.example/id", "PUBKEY", "AUTHSECRET").feeds(true);
    assert_eq!(ser(&up), json!({"device_id":"desk","endpoint":"https://push.example/id","p256dh":"PUBKEY","auth":"AUTHSECRET","feeds":true}));
    let plain = PushRegistration::unifiedpush("desk", "https://push.example/id", "PUBKEY", "AUTHSECRET");
    assert!(ser(&plain).get("feeds").is_none(), "without feeds the body is byte for byte as before");
    let dbg = format!("{up:?}");
    for secret in ["PUBKEY", "AUTHSECRET", "push.example"] {
        assert!(!dbg.contains(secret), "Debug leaks {secret}: {dbg}");
    }
    let web = PushRegistration::webpush("desk", "https://push.example/id", "PUBKEY", "AUTHSECRET", "VAPIDKEY", "https://app.example/");
    assert_eq!(ser(&web)["kind"], json!("webpush"));
    assert!(!format!("{web:?}").contains("VAPIDKEY"));
    assert_eq!(ser(&PushRemoval::new("desk")), json!({"device_id":"desk"}));
}

// ------------------------------------------------------------------------------ A1 health, A7 errors

#[test]
fn a1_health_max_feed_history() {
    let h: Health = serde_json::from_value(json!({"ok":true,"name":"hub","hub_id":"h1","features":["feeds"],"max_feed_history":256})).unwrap();
    let caps = Capabilities::from_health(h, 0, 0);
    assert!(caps.feeds);
    assert_eq!(caps.max_feed_history(), Some(256));
    let old: Health = serde_json::from_value(json!({"ok":true,"name":"hub","features":["threads"]})).unwrap();
    let caps = Capabilities::from_health(old, 0, 0);
    assert!(!caps.feeds);
    assert_eq!(caps.max_feed_history(), None, "missing is unknown, never a built-in number");
}

#[test]
fn a7_feed_errors_classify() {
    let e = classify_error(409, None, json!({"code":"feed_conflict","reason":"revision","rev":"6","detail":"stale"}));
    match e {
        Error::Refused(Refusal::Feed(f)) => {
            assert_eq!(f.kind, FeedErrorKind::Conflict);
            assert_eq!(f.status, 409);
            assert_eq!(f.reason.as_deref(), Some("revision"));
            assert_eq!(f.rev.as_deref(), Some("6"));
            assert_eq!(f.detail, "stale");
        }
        other => panic!("{other:?}"),
    }
    for (status, code, kind) in [
        (400, "feed_malformed", FeedErrorKind::Malformed),
        (403, "feed_forbidden", FeedErrorKind::Forbidden),
        (404, "feed_not_found", FeedErrorKind::NotFound),
        (405, "method_not_allowed", FeedErrorKind::MethodNotAllowed),
        (410, "feed_gone", FeedErrorKind::Gone),
        (413, "feed_too_large", FeedErrorKind::TooLarge),
        (416, "feed_range", FeedErrorKind::Range),
        (422, "feed_invalid", FeedErrorKind::Invalid),
        (503, "feed_unavailable", FeedErrorKind::Unavailable),
    ] {
        match classify_error(status, None, json!({"code":code,"detail":"x"})) {
            Error::Refused(Refusal::Feed(f)) => assert_eq!((f.status, f.kind), (status, kind)),
            other => panic!("{code}: {other:?}"),
        }
    }
    match classify_error(413, None, json!({"code":"feed_too_large","detail":"x","max_message_bytes":1000})) {
        Error::Refused(Refusal::Feed(f)) => assert_eq!(f.max_bytes, Some(1000)),
        other => panic!("{other:?}"),
    }
    // Existing classifications are preserved.
    assert!(matches!(classify_error(401, None, json!({"code":"identity_required","detail":"x"})), Error::Unauthorized { .. }), "auth loss stays Unauthorized");
    assert!(matches!(classify_error(429, Some("7"), json!({"detail":"slow","retry_after":7})), Error::RateLimited { .. }));
    match classify_error(403, None, json!({"code":"hub_token_expired","detail":"x"})) {
        Error::HubToken(t) => assert_eq!(t.kind, HubTokenErrorKind::Expired),
        other => panic!("{other:?}"),
    }
    assert!(matches!(classify_error(409, None, json!({"rev":3,"detail":"lockdown"})), Error::Refused(Refusal::LockdownConflict { current_rev: 3, .. })));
    assert!(matches!(classify_error(404, None, json!({"detail":"x"})), Error::Refused(Refusal::NotFound { .. })));
}

#[test]
fn feed_ids_and_ops() {
    for ok in ["build", "shop-app", "a", "a1-b2-c3", &"a".repeat(64)] {
        assert!(valid_feed_id(ok), "{ok}");
    }
    for bad in ["", "Build", "-build", "build-", "bu--ild", "bu_ild", "#build", &"a".repeat(65)] {
        assert!(!valid_feed_id(bad), "{bad}");
    }
    assert!(valid_feed_op("m1") && valid_feed_op("A-z_9") && !valid_feed_op("") && !valid_feed_op("a b") && !valid_feed_op(&"x".repeat(65)));
    let (a, b) = (new_feed_op(), new_feed_op());
    assert!(valid_feed_op(&a) && a != b);
}

/// K29: a delivery `picture` change reads `revision` as optional (a hub that leaves it
/// out, or sends null, must not fail the whole page).
#[test]
fn a4_picture_change_revision_is_optional() {
    let at = "2026-12-17T11:13:00Z";
    for v in [json!({"type":"picture","revision":null,"at":at}), json!({"type":"picture","at":at})] {
        let c: FeedDeliveryChange = serde_json::from_value(v.clone()).unwrap_or_else(|e| panic!("{v}: {e}"));
        assert_eq!(c, FeedDeliveryChange::Picture { revision: None, at: at.into() }, "{v}");
    }
    let page: FeedDeliveryPage = serde_json::from_value(json!({"changes":[
        {"type":"picture","revision":null,"at":at},
        {"type":"post","post":post_json("p9","9",false)}
    ],"cursor":"M3","more":false,"reset":false,"truncated":false})).unwrap();
    assert_eq!(page.changes.len(), 2, "one picture change without a revision keeps the page");
    let set: FeedDeliveryChange = round(json!({"type":"picture","revision":"r1","at":at}));
    assert_eq!(set, FeedDeliveryChange::Picture { revision: Some("r1".into()), at: at.into() });
}

// ------------------------------------------------------------------------------ 5b references

/// 5b addendum section 3: `FeedPost.reference` is `true` or left out.
#[test]
fn b5_reference_mark_on_a_post() {
    let marked: FeedPost = round(json!({"id":"p43","feed_id":"build","seq":"43","from":"lee.0b93f2","author_ref":"u7","at":"2026-12-18T12:06:00Z","body":"@net:acme.4f1e2d does your checkout send the tax line?","reply_to":"p38","files":[],"reactions":[],"read":false,"reference":true}));
    assert!(marked.reference);
    let plain: FeedPost = round(post_json("p9", "9", false));
    assert!(!plain.reference, "left out is not a reference");
    let explicit: FeedPost = serde_json::from_value(json!({"id":"p9","feed_id":"build","seq":"9","from":"team.123abc","author_ref":"u2","at":"2026-12-17T11:10:00Z","body":"Ready","reference":false})).unwrap();
    assert!(!explicit.reference);
    assert!(ser(&explicit).get("reference").is_none(), "false is never written");
}

/// 5b addendum section 4: the flag in `Feed.state`, the `state` input and its receipt.
#[test]
fn b5_references_only_state_request_and_receipt() {
    let sub: Feed = round(json!({"id":"build","name":null,"name_at":null,"name_by":null,"picture_at":null,"state":{"mode":"subscribe","listed":true,"rev":"5","read_rev":"9","last_inspected_at":null,"last_seen_post":null,"start":"40","references_only":true}}));
    assert!(sub.state.references_only);
    let older: Feed = round(feed_json());
    assert!(!older.state.references_only, "an older hub leaves it out");

    let req = FeedStateRequest::new("build", 5).op("s7").references_only(true);
    assert_eq!(ser(&req), json!({"feed_id":"build","op":"s7","if_rev":"5","references_only":true}));
    let clear = FeedStateRequest::new("build", 5).op("s8").references_only(false);
    assert_eq!(ser(&clear)["references_only"], json!(false), "false is sent explicitly");
    assert!(ser(&FeedStateRequest::unsubscribe("build", 5).op("s9")).get("references_only").is_none(), "not sent unless asked");

    let receipt: FeedStateChanged = round(json!({"feed_id":"build","mode":"subscribe","listed":true,"rev":"5","references_only":true,"duplicate":false}));
    assert!(receipt.references_only);
    assert_eq!(receipt.rev, 5);
    let old: FeedStateChanged = round(json!({"feed_id":"build","mode":"off","listed":true,"rev":"6","duplicate":false}));
    assert!(!old.references_only);
}

/// 5b addendum section 1: the capability `feed_references`.
#[test]
fn b5_capability_feed_references() {
    let h: Health = serde_json::from_value(json!({"ok":true,"name":"hub","hub_id":"h1","features":["feeds","feed_references"],"max_feed_history":256})).unwrap();
    assert!(Capabilities::from_health(h, 0, 0).feed_references);
    let old: Health = serde_json::from_value(json!({"ok":true,"name":"hub","hub_id":"h1","features":["feeds"]})).unwrap();
    assert!(!Capabilities::from_health(old, 0, 0).feed_references);
}
