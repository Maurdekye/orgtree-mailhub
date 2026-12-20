use super::*;
use serde_json::json;
fn vector() -> Value {
    serde_json::from_str(include_str!("../../../docs/routing-wire-v1.json")).unwrap()
}

#[test]
fn matches_wire_vectors_and_scopes_pseudonyms() {
    let v = vector();
    let n = Nonce::decode(&v["nonce"]).unwrap();
    let key = URL_SAFE_NO_PAD
        .decode(v["p256dh"].as_str().unwrap())
        .unwrap();
    let scope = Scope::new(
        v["owner"].as_str().unwrap(),
        v["viewer"].as_str().unwrap(),
        42,
        42 * DAY,
    )
    .unwrap();
    assert_eq!(scope.alias(&n), v["alias"]);
    assert_eq!(scope.browser_group(&key).unwrap(), v["group"]);
    assert!(scope.browser_group(&key[..64]).is_none());
    for other in [
        Scope::new(scope.viewer, scope.owner, 42, 42 * DAY),
        Scope::new(scope.owner, scope.owner, 42, 42 * DAY),
        Scope::new(scope.owner, scope.viewer, 43, 43 * DAY),
    ] {
        let other = other.unwrap();
        assert_ne!(other.alias(&n), scope.alias(&n));
        assert_ne!(other.browser_group(&key), scope.browser_group(&key));
    }
}

#[test]
fn validate_before_updating_any_lease() {
    let n = vector()["nonce"].clone();
    assert!(Advertisement::parse(&json!({"want":true}), false)
        .unwrap()
        .is_none());
    for v in [
        json!({"generation":"1"}),
        json!({"advertise":n}),
        json!({"suspend":true}),
        json!({"advertise":n,"generation":"1","suspend":"yes"}),
        json!({"advertise":"AA","generation":"7"}),
    ] {
        assert!(Advertisement::parse(&v, true).is_err());
    }
    for g in [
        json!(1),
        Value::Null,
        json!(""),
        json!("01"),
        json!("+1"),
        json!("0"),
        json!("18446744073709551616"),
    ] {
        assert!(Advertisement::parse(&json!({"advertise":n,"generation":g}), true).is_err());
    }
    let good = json!({"advertise":n,"generation":"7","suspend":true});
    assert!(Advertisement::parse(&good, false).is_err());
    let ad = Advertisement::parse(&good, true).unwrap().unwrap();
    assert_eq!(ad.generation, 7);
    assert!(ad.suspend);
    assert_eq!(ad.nonce.key(), Nonce::decode(&n).unwrap().key());
}

#[test]
fn stale_disconnect_completion_and_suspend_cannot_modify_live_route() {
    let mut lease = Lease::default();
    let old = lease.begin(1).unwrap();
    let current = lease.begin(1).unwrap();
    assert!(!lease.finish(&old, 100));
    assert_eq!(lease.ttl(100), 0);
    assert!(lease.finish(&current, 100));
    assert!(!lease.disconnect(&old, 150));
    assert_eq!(lease.ttl(150), 89950);
    let second = lease.begin(2).unwrap();
    assert!(!lease.suspend(1));
    assert!(lease.begin(1).is_none());
    assert!(lease.finish(&second, 200));
    assert!(!lease.disconnect(&current, 201));
    assert!(lease.disconnect(&second, 210));
    assert!(!lease.finish(&second, 211));
    assert_eq!(lease.ttl(211), 9999);
    assert_eq!(lease.ttl(10210), 0);
    let resumed = lease.begin(2).unwrap();
    assert!(lease.finish(&resumed, 12000));
    assert!(lease.suspend(2));
    assert_eq!(lease.ttl(12001), 0);
    assert!(lease.begin(2).is_none());
    let fresh = lease.begin(3).unwrap();
    assert!(lease.finish(&fresh, 13000));
    assert!(!lease.finish(&fresh, 14000));
    assert_eq!(lease.ttl(103000), 0);
}

#[test]
fn push_needs_same_hub_sync_and_current_authorization() {
    let registered = Push {
        last_sync_ms: Some(100),
        valid_until_ms: None,
        confirmed: true,
    };
    assert_eq!(registered.ttl(99), 0);
    assert_eq!(registered.ttl(100), LIVE);
    assert_eq!(registered.ttl(100 + DAY - 1), 1);
    assert_eq!(registered.ttl(100 + DAY), 0);
    assert_eq!(
        Push {
            last_sync_ms: None,
            ..registered
        }
        .ttl(101),
        0
    );
    assert_eq!(
        Push {
            confirmed: false,
            ..registered
        }
        .ttl(101),
        0
    );
    assert_eq!(
        Push {
            valid_until_ms: Some(106),
            ..registered
        }
        .ttl(101),
        5
    );
    assert_eq!(
        Push {
            valid_until_ms: Some(99),
            ..registered
        }
        .ttl(101),
        0
    );
}

#[test]
fn projection_deduplicates_filters_and_fails_closed_on_overflow() {
    let v = vector();
    let s = Scope::new(
        v["owner"].as_str().unwrap(),
        v["viewer"].as_str().unwrap(),
        42,
        42 * DAY,
    )
    .unwrap();
    let n = Nonce::decode(&v["nonce"]).unwrap();
    let evidence = [
        Evidence::Device(&n, 10),
        Evidence::Device(&n, LIVE),
        Evidence::Legacy {
            safe: false,
            ttl: 100,
        },
    ];
    let row = s.row("a", Visibility::Visible, &evidence).unwrap().unwrap();
    assert_eq!(row["devices"], json!([{"alias":v["alias"],"ttl_ms":LIVE}]));
    assert_eq!(row["ttl_ms"], 100);
    assert_eq!(row["legacy_present"], true);
    assert_eq!(row["all_duplicate_safe"], false);
    assert!(!row.to_string().contains(v["nonce"].as_str().unwrap()));
    assert!(s.row("a", Visibility::Denied, &evidence).unwrap().is_none());
    assert_eq!(
        s.row("a", Visibility::Invisible, &evidence),
        s.row("a", Visibility::Visible, &[])
    );
    let nodes: Vec<_> = (0..101u8).map(|i| Nonce([i; 16])).collect();
    let entries: Vec<_> = nodes.iter().map(|n| Evidence::Device(n, 5)).collect();
    assert!(s.row("a", Visibility::Visible, &entries[..100]).is_ok());
    assert!(s.row("a", Visibility::Visible, &entries).is_err());
    assert!(s.row("a", Visibility::Invisible, &entries).is_ok());
}

#[test]
fn epoch_skew_window_is_limited_to_midnight() {
    let v = vector();
    let a = v["owner"].as_str().unwrap();
    assert!(Scope::new(a, a, 41, 42 * DAY + 900_000).is_some());
    assert!(Scope::new(a, a, 41, 42 * DAY + 900_001).is_none());
    assert!(Scope::new(a, a, 43, 43 * DAY - 900_000).is_some());
    assert!(Scope::new(a, a, 43, 43 * DAY - 900_001).is_none());
    assert!(Scope::new(a, a, u64::MAX, 42 * DAY).is_none());
    assert!(Scope::new("bad", a, 42, 42 * DAY).is_none());
}
