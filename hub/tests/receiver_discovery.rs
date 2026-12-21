//! F1 decision vectors only. Inert labels stand in for credentials. No token
//! issuance, DB, health handler, advertisement, route or client authorization.
//! A current, independent lookup and a validated public listing are supplied
//! inputs. A positive decision is scoped to this one modeled request.
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use ed25519_dalek::{Signature, VerifyingKey};
use http::{HeaderMap, HeaderValue};
use mailhub::{
    api::ops::FEATURES,
    tokens::{header_token, TokenKind, HEADER_NAME},
};
use orgtree_mailhub_routing::wire::{canonical, sha256};
use serde_json::{json, Value};

const LABEL: &str = "fixture-member";

#[derive(Clone, Copy, PartialEq, Eq)]
struct Admission {
    id: u64,
    kind: TokenKind,
    expiry: Option<u64>,
}

#[derive(Clone, PartialEq, Eq)]
struct Listing {
    instance: String,
    root: String,
    keys: Vec<Value>,
    tip: Value,
}

// Independent oracle for exactly the public v1 -> v2 example. Verify the
// published rotation with the existing library. No general history loader.
fn reference() -> Listing {
    let v: Value = serde_json::from_str(include_str!("../../docs/routing-wire-v1.json")).unwrap();
    let r = &v["rotation"];
    let msg = &r["input"];
    let instance = msg[1].as_str().unwrap().to_owned();
    assert_eq!(
        uuid::Uuid::parse_str(&instance).unwrap().to_string(),
        instance
    );
    assert_eq!(
        msg,
        &json!(["mailhub/rotation/v1", instance, "1", "2", msg[4]])
    );
    let key = |s: &Value| {
        let bytes: [u8; 32] = B64.decode(s.as_str().unwrap()).unwrap().try_into().unwrap();
        let k = VerifyingKey::from_bytes(&bytes).unwrap();
        assert!(!k.is_weak());
        k
    };
    let first = key(&r["public_key"]);
    let second = key(&msg[4]);
    assert_ne!(first, second);
    let sig =
        Signature::from_slice(&B64.decode(r["signature"].as_str().unwrap()).unwrap()).unwrap();
    first.verify_strict(&canonical(msg).unwrap(), &sig).unwrap();
    Listing {
        instance,
        root: sha256(first.as_bytes()),
        keys: vec![
            json!({"version":"1","public_key":r["public_key"]}),
            json!({"version":"2","public_key":msg[4],"previous":"1","endorsement":r["signature"]}),
        ],
        tip: json!({"version":"2","public_key":msg[4]}),
    }
}

#[derive(Clone)]
struct Current {
    request: u64,
    policy: u64,
    secure: bool,
    label: &'static str,
    member: Admission,
    revoked: bool,
    verified: Option<Listing>,
}

#[derive(Clone)]
struct Probe {
    receiver_read: bool,
    private_mode: bool,
    test_features: u8,
    request: u64,
    now: u64,
    policy: u64,
    secure: bool,
    headers: HeaderMap,
    admitted: Option<Admission>,
    public: Listing,
    // Ok(None) = no authoritative match. Err = unavailable lookup.
    lookup: Result<Option<Current>, ()>,
}

fn fields(values: &[&str]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for value in values {
        headers.append(
            HEADER_NAME,
            HeaderValue::from_bytes(value.as_bytes()).unwrap(),
        );
    }
    headers
}

impl Probe {
    fn active() -> Self {
        let member = Admission {
            id: 7,
            kind: TokenKind::Member,
            expiry: Some(101),
        };
        let public = reference();
        let current = Current {
            request: 2,
            policy: 3,
            secure: true,
            label: LABEL,
            member,
            revoked: false,
            verified: Some(public.clone()),
        };
        Self {
            receiver_read: true,
            private_mode: true,
            test_features: 0,
            request: 2,
            now: 100,
            policy: 3,
            secure: true,
            headers: fields(&[LABEL]),
            admitted: Some(member),
            public,
            lookup: Ok(Some(current)),
        }
    }

    fn row(&mut self) -> &mut Current {
        self.lookup.as_mut().unwrap().as_mut().unwrap()
    }

    // Single decision only. No unread, scoped poll, write or action grant.
    fn eligible(&self) -> bool {
        if !self.receiver_read || !self.private_mode || self.test_features != 0 || !self.secure {
            return false;
        }
        let all = self.headers.get_all(HEADER_NAME);
        let mut values = all.iter();
        let Some(raw) = values.next().and_then(|v| v.to_str().ok()) else {
            return false;
        };
        if values.next().is_some() || raw.is_empty() || raw.contains(',') || raw.trim() != raw {
            return false;
        }
        let (Some(admitted), Ok(Some(current))) = (self.admitted, &self.lookup) else {
            return false;
        };
        current.request == self.request
            && current.secure
            && current.policy == self.policy
            && current.label == raw
            && current.member == admitted
            && admitted.kind == TokenKind::Member
            && !current.revoked
            && !admitted.expiry.is_some_and(|end| end <= self.now)
            && !self.public.keys.is_empty()
            && current.verified.as_ref() == Some(&self.public)
    }
}

#[test]
fn explicit_receiver_only_excludes_every_test_profile() {
    let mut p = Probe::active();
    // Model the receiver-read switch, separate private opt-in, and all
    // subsets of route-test, copy-test, push-test, test-clock, translate-test.
    let mut positives = 0;
    for mask in 0u8..128 {
        p.receiver_read = mask & 1 != 0;
        p.private_mode = mask & 2 != 0;
        p.test_features = mask >> 2;
        assert_eq!(p.eligible(), mask == 3, "mask {mask}");
        positives += usize::from(p.eligible());
    }
    assert_eq!(positives, 1);
}

#[test]
fn exactly_one_unambiguous_member_field() {
    let mut p = Probe::active();
    assert!(p.eligible());
    for bad in [
        &[][..],
        &[""],
        &[" "],
        &[" fixture-member "],
        &["different"],
        &[LABEL, LABEL],
        &[LABEL, "different"],
        &["different", LABEL],
        &[LABEL, ""],
        &["", LABEL],
        &["fixture-member, different"],
        &["different,fixture-member"],
        &["fixture-member,"],
    ] {
        p.headers = fields(bad);
        assert!(!p.eligible());
    }
    // Isolate syntax from the lookup result. Even a matching supplied
    // record cannot legitimize a blank, padded or combined field.
    for malformed in ["", " ", " fixture-member ", "fixture-member,different"] {
        p.headers = fields(&[malformed]);
        p.row().label = malformed;
        assert!(!p.eligible());
    }
    p.row().label = LABEL;
    p.headers = fields(&[LABEL, LABEL]);
    assert_eq!(header_token(&p.headers), Some(LABEL));
    assert!(!p.eligible());
    p.headers
        .insert(HEADER_NAME, HeaderValue::from_bytes(&[0xff]).unwrap());
    assert_eq!(header_token(&p.headers), Some(""));
    assert!(!p.eligible());
}

#[test]
fn stale_admission_cannot_outlive_current_authority() {
    let positive = Probe::active();
    assert!(positive.eligible());
    for change in 0..10 {
        let mut p = positive.clone();
        match change {
            0 => p.row().revoked = true,
            1 => p.lookup = Err(()),
            2 => p.lookup = Ok(None),
            3 => p.row().member.id += 1,
            4 => p.row().member.kind = TokenKind::Operator,
            5 => p.row().label = "different",
            6 => p.row().member.expiry = Some(100),
            7 => p.row().request -= 1,
            8 => p.row().policy += 1,
            9 => p.row().secure = false,
            _ => unreachable!(),
        }
        assert!(p.admitted == positive.admitted && p.public == positive.public);
        assert!(!p.eligible(), "authority variation {change}");
    }
    let mut p = positive;
    p.now = 101;
    assert!(!p.eligible());
    p.now += 1;
    assert!(!p.eligible());
    p.admitted.as_mut().unwrap().expiry = None;
    p.row().member.expiry = None;
    assert!(p.eligible());
}

#[test]
fn history_must_match_the_current_verified_snapshot() {
    let positive = Probe::active();
    assert!(positive.eligible());
    for change in 0..10 {
        let mut p = positive.clone();
        match change {
            0 => p.row().verified = None,
            1 => p.public.instance = uuid::Uuid::nil().to_string(),
            2 => p.public.root.clear(),
            3 => p.public.keys.clear(),
            4 => p.public.keys.swap(0, 1),
            5 => {
                p.public.keys.remove(0);
            }
            6 => p.public.keys[1]["previous"] = json!("2"),
            7 => p.public.keys[1]["endorsement"] = json!("invalid"),
            8 => p.public.tip["version"] = json!("1"),
            9 => p.public.tip["public_key"] = p.public.keys[0]["public_key"].clone(),
            _ => unreachable!(),
        }
        assert!(!p.eligible(), "history variation {change}");
    }
    // Blank stores have no validated keys, even if both views are empty.
    let mut blank = positive;
    blank.public.keys.clear();
    blank.public.tip = Value::Null;
    let empty = blank.public.clone();
    blank.row().verified = Some(empty);
    assert!(!blank.eligible());
}

#[test]
fn ordinary_health_visibility_never_implies_authority() {
    // Model just the redaction and main-port operator predicates of ops.rs.
    // Check the actual static feature list separately from those predicates.
    let visibility = |p: &Probe| {
        let redacted = p.secure && p.admitted.is_none();
        let operator = p.admitted.is_some_and(|a| a.kind == TokenKind::Operator);
        (redacted, operator)
    };
    let mut p = Probe::active();
    assert_eq!(visibility(&p), (false, false));
    assert!(p.eligible());
    p.admitted.as_mut().unwrap().kind = TokenKind::Operator;
    assert!(!p.eligible());
    p.row().member.kind = TokenKind::Operator;
    assert_eq!(visibility(&p), (false, true));
    assert!(!p.eligible());
    p.admitted = None;
    assert_eq!(visibility(&p), (true, false));
    assert!(!p.eligible());
    p.headers.clear();
    assert_eq!(header_token(&p.headers), None);
    assert_eq!(visibility(&p), (true, false));
    assert!(!p.eligible());

    let mut open = Probe::active();
    open.secure = false;
    open.row().secure = false;
    assert_eq!(visibility(&open), (false, false));
    assert!(!open.eligible());
    open.admitted = None;
    open.headers.clear();
    assert_eq!(visibility(&open), (false, false));
    assert!(!open.eligible());

    assert!(FEATURES.contains(&"cancel_send") && FEATURES.contains(&"secure_hubs"));
    for absent in [
        "retained_copy_reads_v1",
        "unread_membership_v1",
        "retained_poll_v1",
        "message_copies_v1",
        "route_facts_v1",
        "receiver_dedup_v1",
    ] {
        assert!(!FEATURES.contains(&absent));
    }
}
