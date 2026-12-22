//! The glue around the planner, with hub answers in the shapes of docs/multi-hub-v1.md.
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use orgtree_mailhub_routing::sender::*;
use serde_json::{json, Value};
use std::num::NonZeroU64;

const ONE: NonZeroU64 = NonZeroU64::MIN;
const DAY: u64 = 42;

fn token(b: u8) -> String {
    URL_SAFE_NO_PAD.encode([b; 16])
}
fn owner(c: char) -> String {
    c.to_string().repeat(64)
}

fn page(peers: Value) -> Value {
    json!({"epoch": DAY, "rev": "r1", "reset": true, "next": null, "peers": peers})
}
/// The recipient `b` with these devices, and the sender `a` with none.
fn devices(there: &[u8], old_client: bool) -> Value {
    let all: Vec<_> = there.iter().map(|d| json!({"alias": token(*d), "ttl_ms": 90_000})).collect();
    let row = |o: char, devices: Value, legacy: bool| {
        json!({"owner": owner(o), "ttl_ms": 90_000, "devices": devices, "legacy_present": legacy, "all_duplicate_safe": !legacy})
    };
    page(json!([row('b', json!(all), old_client), row('a', json!([]), false)]))
}
fn browsers(selector: u8) -> Value {
    let row = |o: char, entries: Value| json!({"owner": owner(o), "ttl_ms": 90_000, "entries": entries});
    page(json!([row('b', json!([{"group": token(200), "selector": token(selector)}])), row('a', json!([]))]))
}

fn see(b: &mut Book, hub: &str, routes: &Value, push: Option<&Value>) {
    let device = Device { nonce: &[7; 16], generation: ONE };
    let (_, asked) = b.ask(hub, 1, device, true, DAY, 1_000);
    assert!(!b.heard(&asked, Some(routes), push, 1_010));
}
fn way<'a>(hub: &'a str, to: Option<&'a str>) -> Way<'a> {
    Way { hub, endpoint: hub, quoted: false, recent: false, to_owner: to, limit: Some(1000) }
}
fn choose(b: &Book, ways: &[Way<'_>], priority: Option<&str>) -> String {
    choose_sized(b, ways, 10, priority)
}
fn choose_sized(b: &Book, ways: &[Way<'_>], size: u64, priority: Option<&str>) -> String {
    match b.choose(ways, size, priority, &owner('a'), DAY, 1_020) {
        Choice::Usual => "usual".into(),
        Choice::One { hub, complete, .. } => format!("{hub} {complete}"),
        Choice::Several { legs, complete } => {
            let hubs = legs.iter().map(|l| l.hub.as_str()).collect::<Vec<_>>().join("+");
            if complete { hubs } else { format!("{hubs} false") }
        }
    }
}

#[test]
fn a_request_promises_names_the_device_and_continues_where_it_was() {
    let mut b = Book::default();
    let device = Device { nonce: &[7; 16], generation: ONE };
    let (m, asked) = b.ask("h1", 1, device, true, DAY, 0);
    assert_eq!(m["receiver_dedup_v1"], true);
    assert_eq!(m["routes"], json!({"want": true, "epoch": DAY, "advertise": token(7), "generation": "1"}));
    assert_eq!(m["push_dedup"], json!({"want": true, "epoch": DAY}));

    let mut first = devices(&[1], false);
    first["next"] = json!("more");
    assert!(b.heard(&asked, Some(&first), None, 5), "a page to continue is fetched at once");
    let (m, _) = b.ask("h1", 1, device, false, DAY, 6);
    assert_eq!(m["routes"]["next"], "more");
    assert!(m.get("push_dedup").is_none());

    let (m, late) = b.ask("h1", 2, device, false, DAY, 7);
    assert!(m["routes"].get("next").is_none() && m["routes"].get("rev").is_none(), "a new session starts over");
    assert!(!b.heard(&asked, Some(&devices(&[1], false)), None, 8), "an answer of the old session is dropped");
    assert!(!b.heard(&late, Some(&json!({"error": "epoch_skew", "now": 1})), None, 10));
    let (m, _) = b.ask("h1", 2, device, true, DAY, 11);
    assert_eq!(m["routes"], json!({"advertise": token(7), "generation": "1"}), "asking pauses, the device stays named");
    assert_eq!(m["receiver_dedup_v1"], true);
    let (m, _) = b.ask("h1", 2, device, true, DAY, 60_011);
    assert_eq!(m["routes"]["want"], true);
}

#[test]
fn one_hub_when_it_reaches_everyone_several_when_none_does() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "h1", &devices(&[1, 2], false), Some(&browsers(11)));
    see(&mut b, "h2", &devices(&[2], false), Some(&browsers(12)));
    let ways = [way("h2", Some(&to)), way("h1", Some(&to))];
    assert_eq!(choose(&b, &ways, None), "h1 true");
    assert_eq!(choose(&b, &ways, Some("h2")), "h2+h1", "the priority hub is always included");

    let mut b = Book::default();
    see(&mut b, "h1", &devices(&[1], false), Some(&browsers(11)));
    see(&mut b, "h2", &devices(&[2], false), Some(&browsers(12)));
    assert_eq!(choose(&b, &ways, None), "h2+h1");
    let Choice::Several { legs, .. } = b.choose(&ways, 10, None, &owner('a'), DAY, 1_020) else { panic!() };
    assert_eq!(legs[0].push.to, [token(12)], "the browser on both hubs is alerted by the first");
    assert!(legs[1].push.to.is_empty() && legs[1].push.from.is_empty());
    assert_eq!(
        legs[1].copy("main", "d", ONE, 2),
        json!({"v": 1, "from_owner": owner('a'), "to_owner": to, "conversation": "main", "content_digest": "d",
            "generation": "1", "intended_legs": 2, "push_selectors": {"to": [], "from": []}})
    );
}

#[test]
fn a_hub_too_small_for_the_message_is_left_out_and_its_devices_are_missed() {
    let to = owner('b');
    let mut b = Book::default();
    see(&mut b, "big", &devices(&[1, 2], false), Some(&browsers(11)));
    see(&mut b, "small", &devices(&[2, 3], false), Some(&browsers(12)));
    see(&mut b, "other", &devices(&[4], false), Some(&browsers(13)));
    let at = |hub, limit| Way { limit, ..way(hub, Some(&to)) };
    let ways = [at("big", Some(1000)), at("small", Some(100))];
    assert_eq!(choose_sized(&b, &ways, 100, None), "big+small", "exactly the limit fits");
    assert_eq!(choose_sized(&b, &ways, 101, None), "big false");
    assert_eq!(choose_sized(&b, &ways, 101, Some("small")), "big false", "not even as the priority hub");
    assert_eq!(choose_sized(&b, &ways, 1001, None), "usual", "too big for every hub");
    let ways = [at("big", Some(1000)), at("small", Some(0)), at("other", None)];
    assert_eq!(choose_sized(&b, &ways, 101, None), "big+other false", "one full, one with the old limit");
    assert_eq!(choose_sized(&b, &ways, 26 << 20, None), "usual");
    let Choice::Several { legs, .. } = b.choose(&ways, 101, None, &owner('a'), DAY, 1_020) else { panic!() };
    assert_eq!(legs.iter().map(|l| l.reaches).collect::<Vec<_>>(), [2, 1]);
}

#[test]
fn never_several_when_someone_could_see_the_message_twice() {
    let (to, other) = (owner('b'), owner('c'));
    let mut b = Book::default();
    see(&mut b, "h1", &devices(&[1], true), Some(&browsers(11)));
    see(&mut b, "h2", &devices(&[2], true), Some(&browsers(12)));
    assert_eq!(choose(&b, &[way("h1", Some(&to)), way("h2", Some(&to))], None), "h1 false", "old clients on both");

    let mut b = Book::default();
    see(&mut b, "h1", &devices(&[1], false), Some(&browsers(11)));
    see(&mut b, "h2", &devices(&[2], false), None);
    assert_eq!(choose(&b, &[way("h1", Some(&to)), way("h2", Some(&to))], None), "usual", "browsers of one hub unknown");
    assert_eq!(choose(&b, &[way("h1", Some(&to)), way("h2", Some(&other))], None), "usual", "another owner on one hub");
    assert_eq!(choose(&b, &[way("h1", Some(&to)), way("old", None)], None), "h1 true", "a hub without copies adds nothing");
    assert_eq!(choose(&b, &[way("h3", Some(&to))], None), "usual", "nothing seen there yet");
    b.forget("h1");
    assert_eq!(choose(&b, &[way("h1", Some(&to))], None), "usual");
}

#[test]
fn the_list_of_holders_is_final_once_nothing_is_open() {
    let fact = |h: &str, at: u8| json!({"hub_id": h, "accepted_at": at});
    let (a, b, changed) = (fact("a", 1), fact("b", 1), fact("a", 2));
    use Outcome::*;
    assert_eq!(manifest(ONE, &[Open, Refused]), Ok(None));
    let m = manifest(ONE, &[Accepted(&b), Open]).unwrap().unwrap();
    assert_eq!(m, json!({"generation": "1", "settled": false, "facts": [b]}));
    let m = manifest(ONE, &[Accepted(&b), Refused, Accepted(&a)]).unwrap().unwrap();
    assert_eq!(m, json!({"generation": "1", "settled": true, "facts": [a, b]}));
    assert_eq!(manifest(ONE, &[Accepted(&a), Accepted(&changed)]), Err(BadFacts::Conflict));
}

#[test]
fn the_day_follows_the_hubs_not_one_wrong_clock() {
    assert_eq!(day(86_400_000 * 42 - 1, vec![]), 41);
    assert_eq!(day(86_400_000 * 42 - 1, vec![9_999_999_999, 5, 0]), 42);
}
