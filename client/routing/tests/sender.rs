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
    Way { hub, endpoint: hub, usable: true, quoted: false, recent: false, wrote_here: false, online: Online::No, to_owner: to, limit: Some(1000) }
}
fn choose(b: &Book, ways: &[Way<'_>], priority: Option<&str>) -> String {
    choose_sized(b, ways, 10, priority)
}
fn choose_sized(b: &Book, ways: &[Way<'_>], size: u64, priority: Option<&str>) -> String {
    match b.choose(ways, size, priority, &owner('a'), DAY, 1_020) {
        Choice::Usual => "usual".into(),
        Choice::One { hub, complete, .. } => format!("{hub} {complete}"),
        Choice::Several { legs, complete } => {
            let hubs = legs.iter().map(|l| if l.owed { format!("({})", l.hub) } else { l.hub.clone() }).collect::<Vec<_>>().join("+");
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
    assert_eq!(choose(&b, &[way("h1", Some(&to)), way("h2", Some(&to))], None), "h1+h2", "browsers of one hub unknown");
    assert_eq!(choose(&b, &[way("h1", Some(&to)), way("h2", Some(&other))], None), "usual", "another owner on one hub");
    assert_eq!(choose(&b, &[way("h1", Some(&to)), way("old", None)], None), "h1 true", "a hub without copies adds nothing");
    assert_eq!(choose(&b, &[way("h3", Some(&to))], None), "usual", "nothing seen there yet");
    b.forget("h1");
    assert_eq!(choose(&b, &[way("h1", Some(&to))], None), "usual");
}

#[test]
fn a_hub_that_has_not_said_which_browsers_it_alerts_still_gets_its_copy() {
    let (to, from) = (owner('b'), owner('a'));
    let ways = [way("h1", Some(&to)), way("h2", Some(&to))];
    let mut b = Book::default();
    see(&mut b, "h1", &devices(&[1], false), None);
    see(&mut b, "h2", &devices(&[2], false), Some(&browsers(12)));
    // h2 is first, so the browser it alerts isn't given to h1 too, should h1 name it in time
    let Choice::Several { legs, complete } = b.choose(&ways, 10, None, &from, DAY, 1_020) else { panic!("one hub's devices would miss it") };
    assert!(complete);
    assert_eq!(legs.iter().map(|l| (l.hub.as_str(), l.push.to.len())).collect::<Vec<_>>(), [("h2", 1), ("h1", 0)]);
    assert!(b.late_push("h1", &["h2"], &from, &to, DAY, 1_020).is_none(), "still unknown: it keeps the empty list");
    let mut both = browsers(11);
    both["peers"][0]["entries"].as_array_mut().unwrap().push(json!({"group": token(201), "selector": token(21)}));
    see(&mut b, "h1", &devices(&[1], false), Some(&both));
    assert_eq!(b.late_push("h1", &["h2"], &from, &to, DAY, 1_020).unwrap().to, [token(21)], "only the browser h2 doesn't alert");
    assert_eq!(b.late_push("h2", &[], &from, &to, DAY, 1_020).unwrap().to, [token(12)]);
    // POSITIVE CONTROL: with both known, the usual order
    assert_eq!(choose(&b, &ways, None), "h1+h2");
    // neither has said so
    let mut b = Book::default();
    see(&mut b, "h1", &devices(&[1], false), None);
    see(&mut b, "h2", &devices(&[2], false), None);
    assert_eq!(choose(&b, &ways, None), "h1+h2");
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

// ---------------------------------------------------------------- a hub that is down, or just back

const MINUTE: u64 = 60_000;
const HOUR: u64 = 60 * MINUTE;

fn down<'a>(hub: &'a str, to: &'a str) -> Way<'a> {
    Way { usable: false, ..way(hub, Some(to)) }
}
/// Session `session` of `hub` answers at `now`.
fn hear(b: &mut Book, hub: &str, session: u64, routes: Value, day: u64, now: u64) {
    let (_, asked) = b.ask(hub, session, Device { nonce: &[7; 16], generation: ONE }, true, day, now);
    let mut push = browsers(hub.as_bytes()[1]);
    let mut routes = routes;
    routes["epoch"] = json!(day);
    push["epoch"] = json!(day);
    b.heard(&asked, Some(&routes), Some(&push), now);
}
fn plan(b: &Book, ways: &[Way<'_>], day: u64, now: u64) -> (String, bool) {
    match b.choose(ways, 10, None, &owner('a'), day, now) {
        Choice::Usual => ("usual".into(), true),
        Choice::One { hub, complete, .. } => (hub, complete),
        Choice::Several { legs, complete } => (legs.iter().map(|l| if l.owed { format!("({})", l.hub) } else { l.hub.clone() }).collect::<Vec<_>>().join("+"), complete),
    }
}
/// The contact has device 1 on h1 and device 2 on h2; h2 goes down at `at`.
fn one_down(at: u64) -> Book {
    let mut b = Book::default();
    hear(&mut b, "h1", 1, devices(&[1], false), DAY, at);
    hear(&mut b, "h2", 1, devices(&[2], false), DAY, at);
    b.lost("h2", 0);
    b
}

#[test]
fn a_hub_that_is_down_is_owed_a_copy_for_the_devices_only_it_reached() {
    let to = owner('b');
    let ways = [way("h1", Some(&to)), down("h2", &to)];
    let mut b = one_down(0);
    assert_eq!(plan(&b, &ways, DAY, 10), ("h1+(h2)".into(), true));
    let Choice::Several { legs, .. } = b.choose(&ways, 10, None, &owner('a'), DAY, 10) else { panic!() };
    assert_eq!((legs[0].push.to.len(), legs[1].push.to.len()), (1, 0), "the browser both know is alerted by the hub that is there");
    assert_eq!(legs[1].reaches, 1);
    // the connection may be known to be down before the app says so, or the app may never say so
    let mut quiet = Book::default();
    hear(&mut quiet, "h1", 1, devices(&[1], false), DAY, 0);
    hear(&mut quiet, "h2", 1, devices(&[2], false), DAY, 0);
    assert_eq!(plan(&quiet, &ways, DAY, 10).0, "h1+(h2)");
    // for 30 days, as long as the other hub goes on answering
    hear(&mut b, "h1", 1, devices(&[1], false), DAY, 29 * 24 * HOUR);
    assert_eq!(plan(&b, &ways, DAY, 29 * 24 * HOUR + 1).0, "h1+(h2)");
    hear(&mut b, "h1", 1, devices(&[1], false), DAY, 30 * 24 * HOUR);
    assert_eq!(plan(&b, &ways, DAY, 30 * 24 * HOUR), ("h1".into(), true));
    // the device shows up on the hub that is there: nothing is owed
    let mut b = one_down(0);
    hear(&mut b, "h1", 1, devices(&[1, 2], false), DAY, 100);
    assert_eq!(plan(&b, &ways, DAY, 110), ("h1".into(), true));
    // the contact is on no hub that is there: the message goes to one that is, and is owed to the other
    let mut b = one_down(0);
    hear(&mut b, "h1", 1, page(json!([])), DAY, 100);
    assert_eq!(plan(&b, &ways, DAY, 110).0, "h1+(h2)");
    // no hub is there: the message waits, and is planned again then
    assert_eq!(plan(&b, &[down("h1", &to), down("h2", &to)], DAY, 110).0, "usual");
    // a removed hub is owed nothing
    b.forget("h2");
    assert_eq!(plan(&b, &ways, DAY, 110).0, "usual");
}

#[test]
fn a_hub_that_is_back_is_counted_until_its_devices_had_time_to_return() {
    let to = owner('b');
    let ways = [way("h1", Some(&to)), way("h2", Some(&to))];
    for session in [1, 2] {
        let mut b = one_down(0);
        assert_eq!(plan(&b, &ways, DAY, 10), ("h1+h2".into(), true), "connected, not answered yet: an ordinary leg");
        // a hub that restarted knows nobody at first
        hear(&mut b, "h2", session, page(json!([])), DAY, 20);
        assert_eq!(plan(&b, &ways, DAY, 30), ("h1+h2".into(), true));
        // it goes down again before the device was back
        b.lost("h2", 0);
        assert_eq!(plan(&b, &[way("h1", Some(&to)), down("h2", &to)], DAY, 40).0, "h1+(h2)");
        hear(&mut b, "h2", session + 2, page(json!([])), DAY, 50);
        hear(&mut b, "h1", 1, devices(&[1], false), DAY, 5 * MINUTE + 50);
        assert_eq!(plan(&b, &ways, DAY, 5 * MINUTE + 49).0, "h1+h2");
        // then it is believed
        assert_eq!(plan(&b, &ways, DAY, 5 * MINUTE + 50), ("h1".into(), true));
    }
    // POSITIVE CONTROL: a hub that was never lost is believed at once
    let mut b = one_down(0);
    let mut c = Book::default();
    for x in [&mut b, &mut c] {
        hear(x, "h1", 1, devices(&[1], false), DAY, 0);
    }
    hear(&mut c, "h2", 1, devices(&[2], false), DAY, 0);
    hear(&mut c, "h2", 1, devices(&[], false), DAY, 10);
    assert_eq!(plan(&c, &ways, DAY, 20), ("h1".into(), true));
}

/// An answer that says how long the hub has been listening for devices.
fn listened(mut routes: Value, listening: Value) -> Value {
    routes["listening_ms"] = listening;
    routes
}

#[test]
fn a_hub_that_has_listened_long_enough_is_believed_at_its_first_answer() {
    let to = owner('b');
    let ways = [way("h1", Some(&to)), way("h2", Some(&to))];
    let nobody = || page(json!([]));
    // the app lost the connection, the hub ran on: its devices had their time already
    for long in [5 * MINUTE, 5 * MINUTE + 1, 400 * 24 * HOUR, u64::MAX] {
        let mut b = one_down(0);
        hear(&mut b, "h2", 2, listened(nobody(), json!(long)), DAY, 20);
        assert_eq!(plan(&b, &ways, DAY, 30), ("h1".into(), true), "listening {long}");
    }
    // it started two minutes ago: three minutes are left
    let mut b = one_down(0);
    hear(&mut b, "h2", 2, listened(nobody(), json!(2 * MINUTE)), DAY, 20);
    assert_eq!(plan(&b, &ways, DAY, 30).0, "h1+h2");
    // a later answer's longer time doesn't move the first one's
    hear(&mut b, "h2", 2, listened(nobody(), json!(5 * MINUTE)), DAY, 3 * MINUTE);
    hear(&mut b, "h1", 1, devices(&[1], false), DAY, 3 * MINUTE + 20);
    assert_eq!(plan(&b, &ways, DAY, 3 * MINUTE + 19).0, "h1+h2");
    assert_eq!(plan(&b, &ways, DAY, 3 * MINUTE + 20), ("h1".into(), true));
    // lost twice: each first answer counts by its own time, and a hub that restarted starts over
    let mut b = one_down(0);
    hear(&mut b, "h2", 2, listened(nobody(), json!(4 * MINUTE)), DAY, 20);
    b.lost("h2", 30);
    hear(&mut b, "h2", 3, listened(nobody(), json!(10)), DAY, 40);
    hear(&mut b, "h1", 1, devices(&[1], false), DAY, 5 * MINUTE + 30);
    assert_eq!(plan(&b, &ways, DAY, 5 * MINUTE + 29).0, "h1+h2", "it restarted");
    assert_eq!(plan(&b, &ways, DAY, 5 * MINUTE + 30).0, "h1");
    // POSITIVE CONTROL: a time that can't be read is no time, and the answer is still used
    for bad in [json!("300000"), json!(-1), json!(300000.5), json!(null), json!([300000]), json!(true)] {
        let mut b = one_down(0);
        hear(&mut b, "h2", 2, listened(nobody(), bad.clone()), DAY, 20);
        assert_eq!(plan(&b, &ways, DAY, 30).0, "h1+h2", "{bad}");
        hear(&mut b, "h1", 1, devices(&[1], false), DAY, 5 * MINUTE + 20);
        hear(&mut b, "h2", 2, nobody(), DAY, 5 * MINUTE + 20);
        assert_eq!(plan(&b, &ways, DAY, 5 * MINUTE + 20).0, "h1", "{bad}: the answer itself counted");
    }
}

#[test]
fn a_long_listening_hub_still_gets_the_copy_of_a_device_it_names_as_closed() {
    // The hub ran on while nothing reached it (its tunnel was down, the PC slept): every
    // device's time ran out, and it names them as closed. Its long time forgets none of them.
    let to = owner('b');
    let ways = [way("h1", Some(&to)), way("h2", Some(&to))];
    let mut b = one_down(0);
    hear(&mut b, "h2", 2, listened(known(&[], &[2], false), json!(9 * HOUR)), DAY, 20);
    assert_eq!(plan(&b, &ways, DAY, 30), ("h1+h2".into(), true));
    // a device without a name there
    let mut b = one_down(0);
    hear(&mut b, "h2", 2, listened(known(&[], &[], true), json!(9 * HOUR)), DAY, 20);
    assert_eq!(plan(&b, &ways, DAY, 30), ("h1+h2".into(), true));
    // an answer that can't be used forgets nobody, whatever time it carries
    let mut b = one_down(0);
    hear(&mut b, "h2", 2, listened(json!({"error": "reset"}), json!(9 * HOUR)), DAY, 20);
    assert_eq!(plan(&b, &ways, DAY, 30).0, "h1+h2");
    // nor does a page that isn't the last one
    let mut b = one_down(0);
    let mut first = listened(page(json!([])), json!(9 * HOUR));
    first["next"] = json!("more");
    hear(&mut b, "h2", 2, first, DAY, 20);
    assert_eq!(plan(&b, &ways, DAY, 30).0, "h1+h2");
}

#[test]
fn after_a_restart_a_long_listening_hub_is_believed_at_its_first_answer() {
    let to = owner('b');
    let on = [way("h1", Some(&to)), way("h2", Some(&to))];
    let was = two(all(&[1], false), all(&[2], false));
    let nobody = || page(json!([]));
    // the device left h2 while the app was closed: no extra copy from the first answer on
    let mut b = restarted(&was, 10);
    hear(&mut b, "h1", 5, listened(all(&[1], false), json!(HOUR)), DAY, 10);
    hear(&mut b, "h2", 5, listened(nobody(), json!(HOUR)), DAY, 10);
    assert_eq!(plan(&b, &on, DAY, 20), ("h1".into(), true));
    assert!(b.people("h2", DAY, 20).is_empty());
    // it is closed there: the hub says so, and gets its copy
    let mut b = restarted(&was, 10);
    hear(&mut b, "h1", 5, listened(all(&[1], false), json!(HOUR)), DAY, 10);
    hear(&mut b, "h2", 5, listened(known(&[], &[2], false), json!(HOUR)), DAY, 10);
    assert_eq!(plan(&b, &on, DAY, 20), ("h1+h2".into(), true));
    // POSITIVE CONTROL: a hub that says no time is waited for as before
    let mut b = restarted(&was, 10);
    hear(&mut b, "h1", 5, all(&[1], false), DAY, 10);
    hear(&mut b, "h2", 5, nobody(), DAY, 10);
    assert_eq!(plan(&b, &on, DAY, 20).0, "h1+h2");
}

#[test]
fn an_answer_that_could_not_be_used_forgets_nobody() {
    let to = owner('b');
    let ways = [way("h1", Some(&to)), way("h2", Some(&to))];
    let mut b = Book::default();
    hear(&mut b, "h1", 1, devices(&[1], false), DAY, 0);
    hear(&mut b, "h2", 1, devices(&[2], false), DAY, 0);
    let (_, asked) = b.ask("h2", 1, Device { nonce: &[7; 16], generation: ONE }, true, DAY, 10);
    b.heard(&asked, Some(&json!({"error": "epoch_skew", "now": 1})), None, 20);
    assert_eq!(plan(&b, &ways, DAY, 30).0, "h1+h2");
    // rows that ran out without a new answer: the hub said nothing, not that nobody is there
    let mut b = Book::default();
    hear(&mut b, "h1", 1, devices(&[1], false), DAY, 0);
    hear(&mut b, "h2", 1, devices(&[2], false), DAY, 0);
    hear(&mut b, "h1", 1, devices(&[1], false), DAY, 2 * MINUTE);
    assert_eq!(plan(&b, &ways, DAY, 2 * MINUTE + 1).0, "h1+h2");
}

#[test]
fn devices_named_by_another_day_cannot_be_matched_and_are_owed() {
    let to = owner('b');
    let mut b = one_down(0);
    // the same device may be on h1 by now, under today's name
    hear(&mut b, "h1", 1, devices(&[8, 9], false), DAY + 1, HOUR);
    assert_eq!(plan(&b, &[way("h1", Some(&to)), down("h2", &to)], DAY + 1, HOUR + 1), ("h1+(h2)".into(), true));
    // back, and it already names as many as before: settled
    hear(&mut b, "h2", 2, devices(&[8], false), DAY + 1, HOUR);
    assert_eq!(plan(&b, &[way("h1", Some(&to)), way("h2", Some(&to))], DAY + 1, HOUR + 1), ("h1".into(), true));
}

#[test]
fn nothing_is_owed_where_an_old_app_could_show_the_message_twice() {
    let to = owner('b');
    let ways = [way("h1", Some(&to)), down("h2", &to)];
    for (one, two, want) in [(true, true, ("h1", false)), (true, false, ("h1+(h2)", true)), (false, true, ("h1+(h2)", true))] {
        let mut b = Book::default();
        hear(&mut b, "h1", 1, devices(&[1], one), DAY, 0);
        hear(&mut b, "h2", 1, devices(&[2], two), DAY, 0);
        b.lost("h2", 0);
        assert_eq!(plan(&b, &ways, DAY, 10), (want.0.into(), want.1), "old app on h1 {one}, on h2 {two}");
    }
    let b = one_down(0);
    // the contact is somebody else there, the hub takes too little, or the usable one takes no copies
    let other = owner('c');
    assert_eq!(plan(&b, &[way("h1", Some(&to)), down("h2", &other)], DAY, 10).0, "h1");
    assert_eq!(plan(&b, &[way("h1", Some(&to)), Way { limit: Some(5), ..down("h2", &to) }], DAY, 10), ("h1".into(), false));
    assert_eq!(plan(&b, &[way("old", None), down("h2", &to)], DAY, 10).0, "usual");
}

#[test]
fn an_owed_copy_gets_its_browser_alerts_when_the_hub_is_back() {
    let to = owner('b');
    let (from, others) = (owner('a'), ["h1"]);
    let mut b = one_down(0);
    let entries = |list: Value| page(json!([{"owner": to, "ttl_ms": 90_000, "entries": list}, {"owner": from, "ttl_ms": 90_000, "entries": []}]));
    assert!(b.late_push("h2", &others, &from, &to, DAY, 10).is_none(), "not back yet");
    let (_, asked) = b.ask("h2", 2, Device { nonce: &[7; 16], generation: ONE }, true, DAY, 20);
    b.heard(&asked, None, Some(&entries(json!([{"group": token(200), "selector": token(1)}, {"group": token(201), "selector": token(2)}]))), 30);
    let push = b.late_push("h2", &others, &from, &to, DAY, 40).unwrap();
    assert_eq!(push.to, [token(2)], "only the browser no other hub of the message knows");
    assert!(b.late_push("h2", &["h3"], &from, &to, DAY, 40).is_none(), "that hub's browsers are unknown");
}

#[test]
fn a_remembered_device_never_makes_the_hub_it_is_on_now_unnecessary() {
    let to = owner('b');
    // the phone was on both; h2 went away and came back, and the phone never returned to it
    let mut b = Book::default();
    hear(&mut b, "h1", 1, devices(&[1], false), DAY, 0);
    hear(&mut b, "h2", 1, devices(&[1, 2], false), DAY, 0);
    b.lost("h2", 10);
    hear(&mut b, "h2", 1, page(json!([])), DAY, 20);
    let ways = [way("h2", Some(&to)), way("h1", Some(&to))];
    for priority in [None, Some("h2")] {
        let Choice::Several { legs, .. } = b.choose(&ways, 10, priority, &owner('a'), DAY, 30) else { panic!("{priority:?}") };
        let mut hubs: Vec<_> = legs.iter().map(|l| (l.hub.as_str(), l.owed)).collect();
        hubs.sort();
        assert_eq!(hubs, [("h1", false), ("h2", false)], "{priority:?}");
    }
    // remembered on two hubs that are down: nobody can say on which it will be
    let mut b = Book::default();
    hear(&mut b, "h1", 1, devices(&[1], false), DAY, 0);
    for h in ["h2", "h3"] {
        hear(&mut b, h, 1, devices(&[2], false), DAY, 0);
        b.lost(h, 10);
    }
    assert_eq!(plan(&b, &[way("h1", Some(&to)), down("h2", &to), down("h3", &to)], DAY, 20).0, "h1+(h2)+(h3)");
}

fn open(b: &Book, ways: &[Way<'_>]) -> Option<Leg> {
    match b.choose(ways, 10, None, &owner('a'), DAY, 1_020) {
        Choice::One { open, .. } => open,
        _ => panic!("not one hub"),
    }
}
fn added(b: &Book, ways: &[Way<'_>], tried: &[&str]) -> Vec<(String, usize)> {
    let legs = b.stand_in(ways, 10, tried, None, &owner('a'), &owner('b'), DAY, 1_030);
    legs.into_iter().map(|l| (l.hub, l.push.to.len())).collect()
}

#[test]
fn a_message_through_one_hub_stays_open_only_where_another_could_take_over() {
    let r = owner('b');
    let mut b = Book::default();
    see(&mut b, "h1", &devices(&[1, 2], false), Some(&browsers(1)));
    assert!(open(&b, &[way("h1", Some(&r))]).is_none(), "nobody to take over");
    see(&mut b, "h2", &devices(&[9], false), Some(&browsers(2)));
    let ways = [way("h1", Some(&r)), way("h2", Some(&r))];
    assert_eq!(choose(&b, &ways, None), "h1+h2", "another device");
    see(&mut b, "h2", &devices(&[2], false), Some(&browsers(2)));
    let leg = open(&b, &ways).expect("h2 reaches one of them");
    assert_eq!((leg.hub.as_str(), leg.push.to.len(), leg.owed), ("h1", 1, false));
    let copy = leg.copy("main", "d", ONE, OPEN_LEGS);
    assert_eq!((&copy["intended_legs"], copy["push_selectors"]["to"][0].as_str()), (&json!(2), Some(token(1).as_str())));

    // no browser list, an old app on both hubs, too small a hub: as before
    let mut quiet = Book::default();
    see(&mut quiet, "h1", &devices(&[1], false), None);
    see(&mut quiet, "h2", &devices(&[1], false), Some(&browsers(2)));
    assert!(open(&quiet, &ways).is_none());
    let mut old = Book::default();
    see(&mut old, "h1", &devices(&[1], true), Some(&browsers(1)));
    see(&mut old, "h2", &devices(&[1], true), Some(&browsers(2)));
    assert!(open(&old, &ways).is_none());
    assert!(open(&b, &[way("h1", Some(&r)), Way { limit: Some(5), ..way("h2", Some(&r)) }]).is_none());
}

#[test]
fn the_smallest_set_of_other_hubs_takes_over_and_nobody_is_alerted_twice() {
    let r = owner('b');
    let mut b = Book::default();
    see(&mut b, "h1", &devices(&[1, 2], false), Some(&browsers(1)));
    see(&mut b, "h2", &devices(&[1], false), Some(&browsers(2)));
    see(&mut b, "h3", &devices(&[1, 2], false), Some(&browsers(3)));
    let ways = [way("h1", Some(&r)), way("h2", Some(&r)), way("h3", Some(&r))];
    // the browser all three know stays with the hub that may have the message
    assert_eq!(added(&b, &ways, &["h1"]), [("h3".to_owned(), 0)]);
    // silent, then gone: what it last said still counts
    b.lost("h1", 1_025);
    let gone = [Way { usable: false, ..ways[0] }, ways[1], ways[2]];
    assert_eq!(added(&b, &gone, &["h1"]), [("h3".to_owned(), 0)]);
    assert_eq!(added(&b, &gone, &["h1", "h3"]), [("h2".to_owned(), 0)], "and again when that one is silent too");
    assert!(added(&b, &gone, &["h1", "h2", "h3"]).is_empty());
    // its own retry alerts that browser, with a selector of today
    see(&mut b, "h1", &devices(&[1, 2], false), Some(&browsers(4)));
    let push = b.late_push("h1", &[], &owner('a'), &r, DAY, 1_030).unwrap();
    assert_eq!(push.to, [token(4)]);
}

#[test]
fn nobody_takes_over_where_the_message_could_show_twice() {
    let r = owner('b');
    let mut b = Book::default();
    see(&mut b, "h1", &devices(&[1], true), Some(&browsers(1)));
    see(&mut b, "h2", &devices(&[1], true), Some(&browsers(2)));
    let ways = [way("h1", Some(&r)), way("h2", Some(&r))];
    assert!(added(&b, &ways, &["h1"]).is_empty());
    assert!(added(&b, &ways[1..], &["h1"]).is_empty(), "nothing known of the silent hub");
    let c = owner('c');
    assert!(added(&b, &[ways[0], way("h2", Some(&c))], &["h1"]).is_empty(), "somebody else there");
}

/// The recipient `b` with devices that are open here and devices that aren't.
fn known(open: &[u8], closed: &[u8], old_closed: bool) -> Value {
    let mut v = devices(open, false);
    v["peers"][0]["closed"] = json!(closed.iter().map(|d| token(*d)).collect::<Vec<_>>());
    if old_closed {
        v["peers"][0]["closed_legacy"] = json!(true);
    }
    v
}
/// h1 and h2, both connected, with these answers.
fn two(one: Value, other: Value) -> Book {
    let mut b = Book::default();
    hear(&mut b, "h1", 1, one, DAY, 0);
    hear(&mut b, "h2", 1, other, DAY, 0);
    b
}

#[test]
fn a_closed_device_gets_its_copy_on_every_hub_that_names_it() {
    let to = owner('b');
    let ways = [way("h1", Some(&to)), way("h2", Some(&to))];
    let go = |one, other| plan(&two(one, other), &ways, DAY, 10);
    // the PC is open on h1, the phone is only on h2 and closed
    let b = two(known(&[1], &[], false), known(&[], &[2], false));
    assert_eq!(plan(&b, &ways, DAY, 10), ("h1+h2".into(), true));
    let Choice::Several { legs, .. } = b.choose(&ways, 10, None, &owner('a'), DAY, 10) else { panic!() };
    assert_eq!((legs[0].reaches, legs[1].reaches, legs[1].owed), (1, 0, false), "the hubs of open devices come first");
    assert_eq!((legs[0].push.to.len(), legs[1].push.to.len()), (1, 0));
    // also when the usual order has the closed one's hub first, or somebody set it as the first
    let turned = [way("h2", Some(&to)), way("h1", Some(&to))];
    assert_eq!(plan(&b, &turned, DAY, 10).0, "h1+h2");
    // closed on both: the hub it still uses isn't known, so both get it
    assert_eq!(go(known(&[1], &[2], false), known(&[], &[2], false)).0, "h1+h2");
    // nobody is open anywhere
    assert_eq!(go(known(&[], &[], false), known(&[], &[2], false)).0, "h1+h2");
    assert_eq!(go(known(&[], &[2], false), known(&[], &[], false)).0, "h1", "that hub alone, not whichever is usual");
    // it left h2 for good and is open on h1: h2 doesn't make h1 unnecessary, and needs no copy
    assert_eq!(go(known(&[1], &[], false), known(&[], &[1], false)).0, "h1");
    let phone = two(known(&[2], &[], false), known(&[1], &[2], false));
    for priority in [None, Some("h2")] {
        let Choice::Several { legs, .. } = phone.choose(&ways, 10, priority, &owner('a'), DAY, 10) else { panic!("{priority:?}") };
        assert_eq!(legs.len(), 2, "{priority:?}");
    }
    // POSITIVE CONTROL: signed out, it is on no list, and one hub is enough
    assert_eq!(go(known(&[1], &[], false), known(&[], &[], false)).0, "h1");
}

#[test]
fn a_closed_device_counts_while_its_hub_is_down() {
    let to = owner('b');
    let ways = [way("h1", Some(&to)), down("h2", &to)];
    let mut b = two(known(&[1], &[], false), known(&[], &[2], false));
    assert_eq!(plan(&b, &ways, DAY, 10).0, "h1+(h2)", "the app may not have said that it is down");
    b.lost("h2", 10);
    assert_eq!(plan(&b, &ways, DAY, 20), ("h1+(h2)".into(), true));
    // named by another day: not comparable, so owed; back with as many as before, only today's names count
    hear(&mut b, "h1", 1, known(&[8], &[], false), DAY + 1, HOUR);
    assert_eq!(plan(&b, &ways, DAY + 1, HOUR + 1).0, "h1+(h2)");
    hear(&mut b, "h2", 2, known(&[], &[8], false), DAY + 1, HOUR);
    assert_eq!(plan(&b, &[way("h1", Some(&to)), way("h2", Some(&to))], DAY + 1, HOUR + 1).0, "h1");
}

#[test]
fn a_closed_old_app_never_costs_another_device_its_message() {
    let to = owner('b');
    let ways = [way("h1", Some(&to)), way("h2", Some(&to))];
    let go = |one, other| plan(&two(one, other), &ways, DAY, 10);
    // it may show the message twice, but the closed phone gets it
    assert_eq!(go(known(&[1], &[], true), known(&[], &[2], true)), ("h1+h2".into(), true));
    // the old app is only on h2, and has no name there
    assert_eq!(go(known(&[1], &[], false), known(&[], &[], true)), ("h1+h2".into(), true));
    // a hub can't name a device it hasn't seen since its update: the ones on h1 and h2 may be two
    assert_eq!(go(known(&[1], &[], true), known(&[], &[], true)), ("h1+h2".into(), true));
    let old_open = |mut v: Value| {
        v["peers"][0]["legacy_present"] = json!(true);
        v["peers"][0]["all_duplicate_safe"] = json!(false);
        v
    };
    assert_eq!(go(old_open(known(&[1], &[], false)), known(&[], &[], true)), ("h1+h2".into(), true));
    // open on both, as before
    assert_eq!(go(old_open(known(&[1], &[], false)), old_open(known(&[], &[2], false))), ("h1".into(), false));
    // POSITIVE CONTROL: what open devices need is chosen as before
    assert_eq!(go(known(&[1], &[], true), known(&[2], &[], true)), ("h1+h2".into(), true));
    // a list that isn't one is a bad answer
    let mut b = Book::default();
    let mut bad = known(&[1], &[], false);
    bad["peers"][0]["closed"] = json!(["x"]);
    hear(&mut b, "h1", 1, bad, DAY, 0);
    assert_eq!(plan(&b, &ways, DAY, 10).0, "usual");
}

/// [`devices`], where the sender `a` has a device as well.
fn all(there: &[u8], old_client: bool) -> Value {
    let mut v = devices(there, old_client);
    v["peers"][1]["devices"] = json!([{"alias": token(7), "ttl_ms": 90_000}]);
    v
}
/// The app restarted: `was` with only what it stored, given back at 0.
fn restarted(was: &Book, now: u64) -> Book {
    let mut b = Book::default();
    for h in ["h1", "h2"] {
        for (o, old_app) in was.people(h, DAY, now) {
            b.restore(h, &o, old_app, 0);
        }
    }
    b
}

#[test]
fn a_hub_that_is_off_when_the_app_restarts_is_still_owed_a_copy() {
    let to = owner('b');
    let off = [way("h1", Some(&to)), down("h2", &to)];
    let on = [way("h1", Some(&to)), way("h2", Some(&to))];
    let was = two(all(&[1], false), all(&[2], false));
    assert_eq!(was.people("h2", DAY, 10), [(owner('a'), false), (to.clone(), false)], "this account too");
    // right after the start: h1 is connected and hasn't answered
    let mut b = restarted(&was, 10);
    assert_eq!(plan(&b, &off, DAY, 5).0, "h1+(h2)");
    let _ = b.ask("h1", 5, Device { nonce: &[7; 16], generation: ONE }, true, DAY, 5);
    assert_eq!(plan(&b, &off, DAY, 5).0, "h1+(h2)");
    // it answers; on another day as well
    hear(&mut b, "h1", 5, all(&[1], false), DAY, 10);
    assert_eq!(plan(&b, &off, DAY, 20), ("h1+(h2)".into(), true));
    hear(&mut b, "h1", 5, all(&[1], false), DAY + 1, 20 * HOUR);
    assert_eq!(plan(&b, &off, DAY + 1, 20 * HOUR), ("h1+(h2)".into(), true));
    assert_eq!(b.people("h2", DAY + 1, 20 * HOUR).len(), 2, "and again after another restart");
    // POSITIVE CONTROL: without what was stored, h1 alone
    let mut c = Book::default();
    hear(&mut c, "h1", 5, all(&[1], false), DAY, 10);
    assert_eq!(plan(&c, &off, DAY, 20).0, "h1");
    // h2 is back and doesn't know them yet; five minutes later it is believed
    let nobody = || page(json!([]));
    hear(&mut b, "h2", 1, nobody(), DAY + 1, 20 * HOUR);
    assert_eq!(plan(&b, &on, DAY + 1, 20 * HOUR + 1).0, "h1+h2");
    let later = 20 * HOUR + 5 * MINUTE;
    hear(&mut b, "h1", 5, all(&[1], false), DAY + 1, later);
    hear(&mut b, "h2", 1, nobody(), DAY + 1, later);
    assert_eq!(plan(&b, &on, DAY + 1, later).0, "h1");
    assert!(b.people("h2", DAY + 1, later).is_empty());
    b.lost("h2", later);
    assert_eq!(plan(&b, &off, DAY + 1, later + 1).0, "h1");
    // it never comes back
    let mut b = restarted(&was, 10);
    let month = 30 * 24 * HOUR;
    hear(&mut b, "h1", 5, all(&[1], false), DAY, month);
    assert_eq!((plan(&b, &off, DAY, month - 1).0, plan(&b, &off, DAY, month).0), ("h1+(h2)".into(), "h1".into()));
    b.forget("h2");
    assert!(b.people("h2", DAY, 20).is_empty());
}

#[test]
fn a_restart_never_shows_an_old_app_the_message_twice() {
    let to = owner('b');
    let off = [way("h1", Some(&to)), down("h2", &to)];
    for (one, other, want) in [(true, true, "h1"), (true, false, "h1+(h2)"), (false, true, "h1+(h2)")] {
        let was = two(all(&[1], one), all(&[2], other));
        assert!(was.people("h2", DAY, 10).contains(&(to.clone(), other)));
        let mut b = restarted(&was, 10);
        assert_eq!(plan(&b, &off, DAY, 5).0, want, "old app on h1 {one}, on h2 {other}");
        hear(&mut b, "h1", 5, all(&[1], one), DAY, 10);
        assert_eq!(plan(&b, &off, DAY, 20).0, want, "answered; old app on h1 {one}, on h2 {other}");
    }
    // a closed one isn't an old app that is open: another device's copy comes first
    let was = two(known(&[1], &[], true), known(&[], &[2], true));
    assert_eq!(was.people("h2", DAY, 10), [(to.clone(), false)]);
}