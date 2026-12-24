//! The sender's own other devices when hubs are chosen (user 2026-12-24 maf2c32124b93).
//! `a` sends, `b` receives. docs/multi-hub-v1.md, section 3, "The sender's own devices".
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use orgtree_mailhub_routing::sender::*;
use serde_json::{json, Value};
use std::num::NonZeroU64;

const DAY: u64 = 42;

fn token(b: u8) -> String {
    URL_SAFE_NO_PAD.encode([b; 16])
}
fn owner(c: char) -> String {
    c.to_string().repeat(64)
}
/// What `hub` says about the contact's devices: open, and closed.
fn hears(b: &mut Book, hub: &str, open: &[u8], closed: &[u8], old_app: bool) {
    let page = |peers: Value| json!({"epoch": DAY, "rev": "r1", "reset": true, "next": null, "peers": peers});
    let row = |o: char, d: &[u8], shut: &[u8], old: bool| {
        let devices: Vec<_> = d.iter().map(|d| json!({"alias": token(*d), "ttl_ms": 90_000})).collect();
        let shut: Vec<_> = shut.iter().map(|d| token(*d)).collect();
        json!({"owner": owner(o), "ttl_ms": 90_000, "devices": devices, "legacy_present": old, "all_duplicate_safe": !old, "closed": shut})
    };
    let none = |o: char| json!({"owner": owner(o), "ttl_ms": 90_000, "entries": []});
    let device = Device { nonce: &[7; 16], generation: NonZeroU64::MIN };
    let (_, asked) = b.ask(hub, 1, device, true, DAY, 1_000);
    assert!(!b.heard(&asked, Some(&page(json!([row('b', open, closed, old_app), row('a', &[7], &[], false)]))), Some(&page(json!([none('b'), none('a')]))), 1_010));
}
fn see(b: &mut Book, hub: &str, theirs: &[u8]) {
    hears(b, hub, theirs, &[], false);
}

const MINUTE: u64 = 60_000;
const HOUR: u64 = 60 * MINUTE;
const A_DAY: u64 = 24 * HOUR;

fn dev(id: &str, seen_ago_ms: u64) -> OwnDevice<'_> {
    OwnDevice { id, seen_ago_ms, signed_out_ago_ms: None }
}
fn out(id: &str, seen_ago_ms: u64, signed_out: u64) -> OwnDevice<'_> {
    OwnDevice { signed_out_ago_ms: Some(signed_out), ..dev(id, seen_ago_ms) }
}
/// Our devices on `hub`, the sending one ("desktop") too.
fn ours(b: &mut Book, hub: &str, list: &[OwnDevice<'_>]) {
    let list: Vec<_> = list.iter().copied().chain([dev("desktop", 0)]).collect();
    b.own_devices(hub, "desktop", &list, 0, 1_010);
}
fn way<'a>(hub: &'a str, to: Option<&'a str>) -> Way<'a> {
    Way { hub, endpoint: hub, usable: true, quoted: false, recent: false, wrote_here: false, online: Online::No, to_owner: to, limit: Some(1000) }
}
/// A hub that names no devices, and shows the contact like this.
fn mute(hub: &str, online: Online) -> Way<'_> {
    Way { online, ..way(hub, None) }
}
fn choose_with(b: &Book, ways: &[Way<'_>], priority: Option<&str>) -> String {
    let all = |hubs: String, complete: bool| if complete { hubs } else { hubs + " short" };
    match b.choose(ways, 10, priority, &owner('a'), DAY, 1_020) {
        Choice::Usual => "usual".into(),
        Choice::One { hub, complete, .. } => all(hub, complete),
        Choice::Several { legs, complete } => {
            all(legs.iter().map(|l| if l.owed { format!("({})", l.hub) } else { l.hub.clone() }).collect::<Vec<_>>().join("+"), complete)
        }
    }
}
fn choose(b: &Book, ways: &[Way<'_>]) -> String {
    choose_with(b, ways, None)
}

/// The user's case of 2026-12-24, with several hubs turned on at both.
#[test]
fn of_two_hubs_that_reach_the_contact_the_one_with_our_other_devices_takes_it() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "public", &[1]);
    see(&mut b, "star", &[1]);
    let ways = [Way { quoted: true, recent: true, wrote_here: true, ..way("public", Some(&to)) }, way("star", Some(&to))];
    // CONTROL: without the lists it goes as before
    assert_eq!(choose(&b, &ways), "public");
    ours(&mut b, "public", &[]);
    ours(&mut b, "star", &[dev("steam", 0), dev("frame", 3 * A_DAY)]);
    assert_eq!(choose(&b, &ways), "star", "although the last message went through the public hub");
    assert!(b.misses_own(&ways, &["public"], 1_020) && !b.misses_own(&ways, &["star"], 1_020));
    // our devices are on both: the usual order decides
    ours(&mut b, "public", &[dev("steam", 0), dev("frame", 3 * A_DAY)]);
    assert_eq!(choose(&b, &ways), "public");
}

#[test]
fn our_devices_get_a_copy_on_a_hub_where_the_contact_is_not_open() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "public", &[1]);
    see(&mut b, "star", &[]);
    ours(&mut b, "public", &[]);
    ours(&mut b, "star", &[dev("steam", 0)]);
    let ways = [way("public", Some(&to)), way("star", Some(&to))];
    assert_eq!(choose(&b, &ways), "public+star");
    // a closed one too, for 30 days
    ours(&mut b, "star", &[dev("steam", 30 * A_DAY - HOUR)]);
    assert_eq!(choose(&b, &ways), "public+star");
    ours(&mut b, "star", &[dev("steam", 30 * A_DAY)]);
    assert_eq!(choose(&b, &ways), "public");
    // on both, it adds nothing
    ours(&mut b, "public", &[dev("steam", 2 * HOUR)]);
    ours(&mut b, "star", &[dev("steam", 0)]);
    assert_eq!(choose(&b, &ways), "public");
    // it left the public hub two days ago
    ours(&mut b, "public", &[dev("steam", 2 * A_DAY)]);
    assert_eq!(choose(&b, &ways), "public+star");
    // it is on a hub the contact isn't on, and long gone from this one: no copy helps
    ours(&mut b, "public", &[]);
    ours(&mut b, "star", &[dev("steam", 2 * A_DAY)]);
    ours(&mut b, "third", &[dev("steam", 0)]);
    assert_eq!(choose(&b, &ways), "public");
    assert!(!b.misses_own(&ways, &["public"], 1_020));
}

/// star's setting for several hubs is off, so it names no devices.
#[test]
fn an_organization_that_is_online_on_a_hub_that_names_no_devices_is_reached_there() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "public", &[1]);
    ours(&mut b, "public", &[]);
    ours(&mut b, "star", &[dev("steam", 0), dev("frame", 0)]);
    for ways in [[mute("star", Online::All), way("public", Some(&to))], [way("public", Some(&to)), mute("star", Online::All)]] {
        assert_eq!(choose(&b, &ways), "star");
    }
    // not for a person, who may have other devices, nor when it isn't online there
    for online in [Online::Some, Online::No] {
        assert_eq!(choose(&b, &[mute("star", online), way("public", Some(&to))]), "public");
    }
    // nor when it is two devices after all
    see(&mut b, "public", &[1, 2]);
    assert_eq!(choose(&b, &[mute("star", Online::All), way("public", Some(&to))]), "public");
    // the public hub remembers it as closed: it is the same device
    hears(&mut b, "public", &[], &[1], false);
    assert_eq!(choose(&b, &[way("public", Some(&to)), mute("star", Online::All)]), "star");
    assert_eq!(choose(&b, &[way("public", Some(&to)), mute("star", Online::No)]), "public", "it would miss it there");
}

#[test]
fn where_no_hub_names_devices_the_contact_has_to_be_online_on_the_hub() {
    let mut b = Book::default();
    ours(&mut b, "h1", &[]);
    ours(&mut b, "h2", &[dev("steam", 0)]);
    let ways = |one, two| [mute("h1", one), mute("h2", two)];
    assert_eq!(choose(&b, &ways(Online::Some, Online::Some)), "h2");
    assert_eq!(choose(&b, &ways(Online::Some, Online::No)), "usual");
    assert_eq!(choose(&b, &ways(Online::No, Online::Some)), "h2");
    assert_eq!(choose(&b, &ways(Online::No, Online::No)), "h2", "online nowhere");
    assert!(b.misses_own(&ways(Online::Some, Online::No), &["h1"], 1_020));
}

/// The answer to it: the contact's app can't know our devices on star, only that we wrote there.
#[test]
fn an_answer_goes_back_through_a_hub_that_names_no_devices() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "public", &[1]);
    let ways = |online, wrote_here| [way("public", Some(&to)), Way { wrote_here, ..mute("star", online) }];
    assert_eq!(choose(&b, &ways(Online::Some, true)), "star");
    assert_eq!(choose(&b, &ways(Online::Some, false)), "public");
    assert_eq!(choose(&b, &ways(Online::No, true)), "public");
    assert_eq!(choose_with(&b, &ways(Online::Some, true), Some("public")), "public", "the priority hub");
    let full = [way("public", Some(&to)), Way { wrote_here: true, limit: Some(9), ..mute("star", Online::Some) }];
    assert_eq!(choose(&b, &full), "public", "too big for it");
}

/// The answer when both hubs name devices: the ordinary rule. The organization has no other
/// device of its own.
#[test]
fn an_answer_reaches_all_devices_of_a_person_when_the_hubs_name_them() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "public", &[1]);
    see(&mut b, "star", &[1, 2, 3]);
    let ways = [Way { recent: true, wrote_here: true, online: Online::Some, ..way("public", Some(&to)) }, way("star", Some(&to))];
    assert_eq!(choose(&b, &ways), "star");
    // closed ones too
    hears(&mut b, "public", &[1], &[], false);
    hears(&mut b, "star", &[1], &[2, 3], false);
    assert_eq!(choose(&b, &ways), "public+star");
}

#[test]
fn a_device_that_was_signed_out_never_counts() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "public", &[1]);
    see(&mut b, "star", &[1]);
    let ways = [way("star", Some(&to)), way("public", Some(&to))];
    ours(&mut b, "star", &[]);
    ours(&mut b, "public", &[dev("browser", HOUR)]);
    assert_eq!(choose(&b, &ways), "public", "CONTROL: it counts");
    ours(&mut b, "public", &[out("browser", HOUR, HOUR)]);
    assert_eq!(choose(&b, &ways), "star");
    // the public hub couldn't be told that it was signed out
    ours(&mut b, "star", &[out("browser", HOUR, HOUR)]);
    ours(&mut b, "public", &[dev("browser", HOUR)]);
    assert_eq!(choose(&b, &ways), "star");
    // it only left star, and is still on the public hub
    ours(&mut b, "public", &[dev("browser", MINUTE)]);
    assert_eq!(choose(&b, &ways), "public");
    // a request that was still under way when it was signed out
    ours(&mut b, "star", &[]);
    ours(&mut b, "public", &[out("browser", MINUTE, HOUR)]);
    assert_eq!(choose(&b, &ways), "star");
    // taken off the list
    ours(&mut b, "public", &[]);
    assert_eq!(choose(&b, &ways), "star");
}

#[test]
fn without_a_current_list_the_message_goes_as_before() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "public", &[1]);
    see(&mut b, "star", &[1]);
    let ways = [way("public", Some(&to)), way("star", Some(&to))];
    ours(&mut b, "star", &[dev("steam", 0)]);
    assert_eq!(choose(&b, &ways), "public", "the public hub hasn't said: steam may be there too");
    assert!(!b.misses_own(&ways, &["public"], 1_020));
    b.own_devices("public", "desktop", &[], HOUR - MINUTE, 1_010);
    assert_eq!(choose(&b, &ways), "star");
    b.own_devices("public", "desktop", &[], HOUR + MINUTE, 1_010);
    assert_eq!(choose(&b, &ways), "public", "too old");
    // the last list of a hub that is down is all there is
    let away = [way("public", Some(&to)), Way { usable: false, ..way("star", Some(&to)) }];
    b.own_devices("public", "desktop", &[], 0, 1_010);
    b.own_devices("star", "desktop", &[dev("steam", 0)], 5 * A_DAY, 1_010);
    assert_eq!(choose(&b, &away), "public+(star)", "owed");
    b.own_devices("star", "desktop", &[dev("steam", 0)], 30 * A_DAY, 1_010);
    assert_eq!(choose(&b, &away), "public");
    // a removed hub
    ours(&mut b, "star", &[dev("steam", 0)]);
    b.forget("star");
    assert_eq!(choose(&b, &[way("public", Some(&to))]), "public");
}

#[test]
fn a_priority_hub_stays_the_only_one_for_our_devices() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "public", &[1]);
    see(&mut b, "star", &[1]);
    ours(&mut b, "public", &[]);
    ours(&mut b, "star", &[dev("steam", 0)]);
    let ways = [way("public", Some(&to)), way("star", Some(&to))];
    assert_eq!(choose_with(&b, &ways, Some("public")), "public");
    assert!(b.misses_own(&ways, &["public"], 1_020));
    // the recipient's devices still add one
    see(&mut b, "star", &[1, 2]);
    assert_eq!(choose_with(&b, &ways, Some("public")), "public+star");
}

#[test]
fn the_recipients_devices_come_before_ours() {
    let to = owner('b');
    // both would need a copy each, and star takes none
    let mut b = Book::default();
    see(&mut b, "public", &[1]);
    ours(&mut b, "public", &[]);
    ours(&mut b, "star", &[dev("steam", 0)]);
    let ways = [mute("star", Online::Some), way("public", Some(&to))];
    assert_eq!(choose(&b, &ways), "public");
    assert!(b.misses_own(&ways, &["public"], 1_020));
    // an old app of theirs on both could show it twice: one hub, as before, not the one with ours
    for (star, want) in [(&[1u8, 2][..], "public"), (&[3], "public short")] {
        let mut b = Book::default();
        hears(&mut b, "public", &[1, 2], &[], true);
        hears(&mut b, "star", star, &[], true);
        ours(&mut b, "public", &[]);
        ours(&mut b, "star", &[dev("steam", 0)]);
        assert_eq!(choose(&b, &[way("public", Some(&to)), way("star", Some(&to))]), want);
    }
    // an old app has no name: the hub it is open on stays
    let mut b = Book::default();
    hears(&mut b, "public", &[], &[], true);
    see(&mut b, "star", &[]);
    ours(&mut b, "public", &[]);
    ours(&mut b, "star", &[dev("steam", 0)]);
    assert_eq!(choose(&b, &[way("public", Some(&to)), way("star", Some(&to))]), "public+star");
    // of several hubs that would do, as many of ours as possible
    let mut b = Book::default();
    see(&mut b, "public", &[1]);
    ours(&mut b, "public", &[dev("phone", 0)]);
    ours(&mut b, "star", &[dev("steam", 0), dev("frame", 0)]);
    assert_eq!(choose(&b, &[way("public", Some(&to)), mute("star", Online::All)]), "star");
}

#[test]
fn a_hub_added_for_ours_does_not_stand_in() {
    let to = owner('b');
    let mut b = Book::default();
    for hub in ["h1", "h2", "h3"] {
        see(&mut b, hub, &[1]);
    }
    ours(&mut b, "h1", &[dev("steam", 0)]);
    ours(&mut b, "h2", &[]);
    ours(&mut b, "h3", &[dev("frame", 0)]);
    let ways = ["h1", "h2", "h3"].map(|h| way(h, Some(&to)));
    let legs = b.stand_in(&ways, 10, &["h1"], None, &owner('a'), &to, DAY, 1_020);
    assert_eq!(legs.iter().map(|l| l.hub.as_str()).collect::<Vec<_>>(), ["h2"], "one hub that reaches the recipient");
}

/// A hub that is down, for a contact who was there.
fn down<'a>(hub: &'a str, to: &'a str) -> Way<'a> {
    Way { usable: false, ..way(hub, Some(to)) }
}

#[test]
fn a_hub_for_ours_never_takes_the_place_of_one_for_theirs() {
    let to = owner('b');
    let mut b = Book::default();
    hears(&mut b, "h1", &[], &[1], false);
    hears(&mut b, "h2", &[], &[], true);
    hears(&mut b, "h3", &[1], &[], true);
    b.lost("h3", 1_010);
    let ways = [way("h1", Some(&to)), way("h2", Some(&to)), down("h3", &to)];
    assert_eq!(choose(&b, &ways), "h1+(h3)", "CONTROL: without the lists");
    ours(&mut b, "h1", &[]);
    ours(&mut b, "h2", &[dev("steam", 0)]);
    assert_eq!(choose(&b, &ways), "h1+(h3)");
}

#[test]
fn a_message_that_takes_the_usual_hub_starts_from_it() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "h2", &[]);
    see(&mut b, "h3", &[]);
    let ways = [mute("h1", Online::All), Way { recent: true, ..way("h2", Some(&to)) }, way("h3", Some(&to))];
    assert_eq!(choose(&b, &ways), "usual");
    ours(&mut b, "h1", &[]);
    ours(&mut b, "h2", &[dev("steam", 0)]);
    ours(&mut b, "h3", &[dev("frame", 0)]);
    assert_eq!(choose(&b, &ways), "usual", "the organization is online only there");
}

#[test]
fn a_usual_hub_that_is_too_small_gets_no_copy() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "h1", &[]);
    see(&mut b, "h2", &[]);
    ours(&mut b, "h1", &[dev("phone", 0)]);
    ours(&mut b, "h2", &[dev("steam", 0)]);
    let small = Way { limit: Some(9), ..way("h1", Some(&to)) };
    assert_eq!(choose(&b, &[small, way("h2", Some(&to))]), "h2");
    assert_eq!(choose(&b, &[way("h1", Some(&to)), way("h2", Some(&to))]), "h1+h2", "CONTROL: big enough");
}

#[test]
fn a_choice_that_is_short_already_loses_nobody_else() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "h1", &[]);
    see(&mut b, "h2", &[1, 2]);
    see(&mut b, "h3", &[3]);
    b.lost("h3", 1_010);
    let ways = [way("h1", Some(&to)), Way { limit: Some(9), ..way("h2", Some(&to)) }, down("h3", &to), mute("h4", Online::Some)];
    assert_eq!(choose(&b, &ways), "h1+(h3) short", "CONTROL: without the lists");
    ours(&mut b, "h1", &[]);
    ours(&mut b, "h2", &[]);
    ours(&mut b, "h4", &[dev("steam", 0)]);
    assert_eq!(choose(&b, &ways), "h1+(h3) short");
}
