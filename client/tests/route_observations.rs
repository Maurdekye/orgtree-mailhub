use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use mailhub_client::routing::observations::*;
use mailhub_client::routing::{Mode, Plan, Target};
use serde_json::json;

fn token(b: u8) -> String {
    URL_SAFE_NO_PAD.encode([b; 16])
}

fn page(rev: &str, base: Option<&str>, peer: u8) -> serde_json::Value {
    json!({"epoch":42,"rev":rev,"base":base,"reset":base.is_none(),
        "next":null,"peers":[{"address":"peer","owner":"a".repeat(64),
        "ttl_ms":100,"legacy_present":true,"all_duplicate_safe":false,
        "devices":[{"ttl_ms":80,"alias":token(peer)}]}]})
}

#[test]
fn current_epoch_expiry_and_private_reset() {
    let mut c = Observations::<Receiver>::default();
    let mut v = page("first", None, 1);
    assert_eq!(c.apply(&v, 42, 100, 130), Ok(()));
    let owner = "a".repeat(64);
    let row = c.get(&owner, 42, 179).unwrap();
    assert_eq!(row.devices, [token(1)]);
    assert!(row.unsafe_live);
    assert_eq!(row.expires_ms, 180);
    assert!(c.get(&owner, 42, 180).is_none());
    assert!(c.get(&owner, 43, 179).is_none());
    v["base"] = json!("first");
    v["reset"] = json!(false);
    v["rev"] = json!("next");
    v["peers"] = json!([]);
    v["renew"] = json!([{"owner":owner,"ttl_ms":90}]);
    assert_eq!(c.apply(&v, 42, 150, 155), Ok(()));
    assert_eq!(c.get(&owner, 42, 200).unwrap().expires_ms, 240);
    v["base"] = json!("lost");
    assert!(c.apply(&v, 42, 201, 205).is_err());
    assert!(c.get(&owner, 42, 205).is_none());
    assert!(c.revision().is_none());
}

#[test]
fn a_page_is_never_a_snapshot_and_rejections_fail_closed() {
    let mut c = Observations::<Receiver>::default();
    let owner = "a".repeat(64);
    c.apply(&page("1", None, 1), 42, 100, 110).unwrap();
    let mut first = page("2", Some("1"), 2);
    first["next"] = json!("here");
    c.apply(&first, 42, 110, 120).unwrap();
    assert_eq!(c.get(&owner, 42, 121).unwrap().devices, [token(1)]);
    assert_eq!(c.continuation(), Some("here"));
    let mut tail = page("2", Some("1"), 2);
    tail["peers"] = json!([]);
    c.apply(&tail, 42, 121, 125).unwrap();
    assert_eq!(c.get(&owner, 42, 125).unwrap().devices, [token(2)]);
    assert_eq!(c.revision(), Some("2"));
    assert!(c.continuation().is_none());
    let mut remove = page("3", Some("2"), 0);
    remove["peers"] = json!([]);
    remove["removed"] = json!([owner]);
    c.apply(&remove, 42, 126, 127).unwrap();
    assert!(c.get(&owner, 42, 127).is_none());
    for (field, value) in [
        ("epoch", json!(41)),
        ("peers", json!([{}])),
        ("rev", json!("")),
    ] {
        let mut v = page("4", None, 3);
        v[field] = value;
        assert!(c.apply(&v, 42, 130, 135).is_err());
        assert!(c.revision().is_none());
    }
    let mut v = page("5", None, 1);
    v["peers"][0]["devices"][0]["alias"] = json!("not base64url");
    assert!(c.apply(&v, 42, 130, 135).is_err());
    let mut v = page("6", None, 1);
    v["peers"][0]["devices"][0]["ttl_ms"] = json!(4);
    c.apply(&v, 42, 130, 135).unwrap();
    assert!(c.get(&owner, 42, 135).is_none());
}

#[test]
fn push_uses_selected_legs_and_separate_roles() {
    let mut plan = Plan {
        mode: Mode::Cover,
        selected: vec![],
        unknown: false,
        uncovered: vec![],
    };
    let mut hints = std::collections::BTreeMap::new();
    let from = "b".repeat(64);
    let to = "a".repeat(64);
    for (i, id) in ["A", "B", "C"].iter().enumerate() {
        if i < 2 {
            plan.selected.push(Target {
                hub: id.to_string(),
                endpoint: id.to_string(),
            });
        }
        let mut c = Observations::<Browser>::default();
        let mut v = page("1", None, 1);
        v["peers"] = json!([
            {"address":"to","owner":to,"entries":[{"group":token(1),"selector":token(10+i as u8)}],"ttl_ms":100},
            {"address":"from","owner":from,"entries":[{"group":token(1),"selector":token(20+i as u8)}],"ttl_ms":100}]);
        if i == 1 {
            v["peers"][0]["entries"]
                .as_array_mut()
                .unwrap()
                .push(json!({"group":token(2),"selector":token(31)}));
        }
        c.apply(&v, 42, 100, 110).unwrap();
        hints.insert(id.to_string(), c);
    }
    let a = assign_browser_push(&plan, &hints, &from, &to, 42, 120).unwrap();
    assert!(a.complete);
    assert_eq!(a.legs.len(), 2);
    assert_eq!(a.legs["A"].to, [token(10)]);
    assert_eq!(a.legs["B"].to, [token(31)]);
    assert_eq!(a.legs["A"].from, [token(20)]);
    assert!(a.legs["B"].from.is_empty());
    hints.get_mut("A").unwrap().invalidate();
    let b = assign_browser_push(&plan, &hints, &from, &to, 42, 120).unwrap();
    assert!(!b.complete);
    assert_eq!(b.legs["B"].to, [token(11), token(31)]);
    assert!(b.legs["A"].to.is_empty());
    let c = assign_browser_push(&plan, &hints, &from, &to, 43, 120).unwrap();
    assert!(!c.complete);
    assert!(c
        .legs
        .values()
        .all(|r| r.from.is_empty() && r.to.is_empty()));
    plan.selected.pop();
    assert!(assign_browser_push(&plan, &hints, &from, &to, 42, 120).is_none());
}
