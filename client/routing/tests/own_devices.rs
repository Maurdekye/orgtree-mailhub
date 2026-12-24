//! The sender's own other devices when hubs are chosen (user 2026-12-24 maf2c32124b93).
//! RED: written before the rule. `a` sends, `b` receives.
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use orgtree_mailhub_routing::sender::*;
use serde_json::{json, Value};
use std::num::NonZeroU64;

const DAY: u64 = 42;
/// The device that sends; it has the message already.
const THIS: u8 = 7;

fn token(b: u8) -> String {
    URL_SAFE_NO_PAD.encode([b; 16])
}
fn owner(c: char) -> String {
    c.to_string().repeat(64)
}
/// What `hub` says: the contact's open devices there, and our own.
fn see(b: &mut Book, hub: &str, theirs: &[u8], ours: &[u8]) {
    let page = |peers: Value| json!({"epoch": DAY, "rev": "r1", "reset": true, "next": null, "peers": peers});
    let row = |o: char, d: &[u8]| {
        let devices: Vec<_> = d.iter().map(|d| json!({"alias": token(*d), "ttl_ms": 90_000})).collect();
        json!({"owner": owner(o), "ttl_ms": 90_000, "devices": devices, "legacy_present": false, "all_duplicate_safe": true})
    };
    let none = |o: char| json!({"owner": owner(o), "ttl_ms": 90_000, "entries": []});
    let device = Device { nonce: &[THIS; 16], generation: NonZeroU64::MIN };
    let (_, asked) = b.ask(hub, 1, device, true, DAY, 1_000);
    assert!(!b.heard(&asked, Some(&page(json!([row('b', theirs), row('a', ours)]))), Some(&page(json!([none('b'), none('a')]))), 1_010));
}
fn way<'a>(hub: &'a str, to: Option<&'a str>) -> Way<'a> {
    Way { hub, endpoint: hub, usable: true, quoted: false, recent: false, to_owner: to, limit: Some(1000) }
}
fn choose(b: &Book, ways: &[Way<'_>]) -> String {
    match b.choose(ways, 10, None, &owner('a'), DAY, 1_020) {
        Choice::Usual => "usual".into(),
        Choice::One { hub, .. } => hub,
        Choice::Several { legs, .. } => legs.iter().map(|l| l.hub.clone()).collect::<Vec<_>>().join("+"),
    }
}

#[test]
fn of_two_hubs_that_reach_the_contact_the_one_with_our_other_devices_takes_it() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "public", &[1], &[THIS]);
    see(&mut b, "star", &[1], &[THIS, 5, 6]);
    assert_eq!(choose(&b, &[way("public", Some(&to)), way("star", Some(&to))]), "star");
}

#[test]
fn our_devices_get_a_copy_on_a_hub_where_the_contact_is_not_open() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "public", &[1], &[THIS]);
    see(&mut b, "star", &[], &[THIS, 5, 6]);
    assert_eq!(choose(&b, &[way("public", Some(&to)), way("star", Some(&to))]), "public+star");
}

/// The user's case: star's setting for several hubs is off, so it names no devices. The contact
/// is online there, and so are our other devices.
#[test]
fn a_hub_that_names_no_devices_does_not_lose_to_one_that_does() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "public", &[1], &[THIS]);
    assert_eq!(choose(&b, &[way("star", None), way("public", Some(&to))]), "star");
}

/// The answer to it: the contact's app can't know our devices on star, only that we wrote there.
#[test]
fn an_answer_goes_back_through_a_hub_that_names_no_devices() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "public", &[1], &[THIS]);
    assert_eq!(choose(&b, &[way("public", Some(&to)), Way { recent: true, ..way("star", None) }]), "star");
}
