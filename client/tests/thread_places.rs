//! Which hubs still need a thread.
use mailhub_client::routing::threads::{need, Copy, Need, Place};

fn at<'a>(hub: &'a str, owner: Option<&'a str>, copy: Option<(bool, i64)>) -> Place<'a> {
    Place { hub, able: Some(true), owner, copy: copy.map(|(open, t)| Copy { open, state_at_ms: Some(t) }) }
}

#[test]
fn an_open_thread_is_needed_on_every_able_hub_that_lists_the_same_contact() {
    let places = [
        at("a", Some("X"), Some((true, 10))),
        at("b", Some("X"), None),
        at("stranger", Some("Y"), None),
        at("absent", None, None),
        Place { able: Some(false), ..at("old", Some("X"), None) },
        Place { able: None, ..at("down", None, None) },
    ];
    let all: Vec<_> = places.iter().map(|p| need(p.hub, &places)).collect();
    assert_eq!(all, [Need::Nothing, Need::Make, Need::Nothing, Need::Nothing, Need::Nothing, Need::Wait]);
    assert_eq!(need("unknown", &places), Need::Nothing);
}

#[test]
fn a_closed_thread_waits_and_the_newest_state_counts() {
    for (a, b, want) in [((false, 10), (true, 5), Need::Wait), ((false, 5), (true, 10), Need::Make), ((false, 7), (true, 7), Need::Make)] {
        let places = [at("a", Some("X"), Some(a)), at("b", Some("X"), Some(b)), at("c", Some("X"), None)];
        assert_eq!(need("c", &places), want, "{a:?} {b:?}");
    }
    // a holder without a time decides only when none has one
    let untimed = |open| Place { copy: Some(Copy { open, state_at_ms: None }), ..at("u", Some("X"), None) };
    assert_eq!(need("c", &[untimed(true), at("a", Some("X"), Some((false, 1))), at("c", Some("X"), None)]), Need::Wait);
    assert_eq!(need("c", &[untimed(true), at("c", Some("X"), None)]), Need::Make);
}

#[test]
fn without_a_holder_or_a_verified_contact_nothing_is_needed() {
    assert_eq!(need("b", &[at("b", Some("X"), None)]), Need::Nothing);
    assert_eq!(need("b", &[at("a", None, Some((true, 1))), at("b", Some("X"), None)]), Need::Nothing);
    // two holders name different people under one address
    let split = [at("a", Some("X"), Some((true, 1))), at("c", Some("Y"), Some((true, 1))), at("b", Some("X"), None)];
    assert_eq!(need("b", &split), Need::Nothing);
}
