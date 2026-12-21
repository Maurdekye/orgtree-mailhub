//! Q3.2 appendix A. Offline examples with supplied decisions and proof labels.
//! No issuer, real locks, persistence, transport, or general-purpose codec.
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Position {
    Fresh,
    Pending(&'static str, &'static str, &'static str),
    Complete(&'static str, &'static str, &'static str),
}
use Position::{Complete, Fresh, Pending};

const T1: Position = Complete("P", "K1", "C1");
const HOLD: Position = Pending("P", "K2", "H2");

// A synthetic issuer's *given* current record. The request supplies only
// its position, current authenticated context and a fresh request number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Current {
    owner: u8,
    binding: u8,
    issued_by: u8,
    position: Position,
}

impl Current {
    fn accepts(self, owner: u8, binding: u8, request: u8, input: Position) -> bool {
        (owner, binding) == (self.owner, self.binding)
            && request != self.issued_by // fresh synthetic ID, no ordering assumption
            && input == self.position
    }
}

#[test]
fn origin_is_distinct_from_proved_zero() {
    let fresh = Current {
        owner: 1,
        binding: 2,
        issued_by: 0,
        position: Fresh,
    };
    let zero = Pending("0", "K0", "H0");
    assert!(fresh.accepts(1, 2, 1, Fresh));
    assert!(!fresh.accepts(1, 2, 1, zero));
    let held = Current {
        issued_by: 1,
        position: zero,
        ..fresh
    };
    assert!(held.accepts(1, 2, 2, zero));
    assert!(!held.accepts(1, 2, 2, Fresh));
    assert!(!held.accepts(1, 2, 2, Complete("0", "K0", "H0")));
}

#[test]
fn equal_cursor_cannot_splice_or_reuse_authority() {
    let held = Current {
        owner: 1,
        binding: 2,
        issued_by: 3,
        position: HOLD,
    };
    assert!(!held.accepts(9, 2, 4, HOLD));
    assert!(!held.accepts(1, 9, 4, HOLD));
    assert!(!held.accepts(1, 2, 3, HOLD));
    for stale in [
        T1,
        Complete("P", "K2", "C1"),
        Complete("P", "K2", "H2"),
        Pending("P", "K3", "H2"),
        Pending("P", "K2", "H3"),
    ] {
        assert!(!held.accepts(1, 2, 4, stale));
    }
    assert!(held.accepts(1, 2, 4, HOLD));
    let rotated = Current {
        issued_by: 4,
        position: Pending("P", "K2", "H4"),
        ..held
    };
    assert!(!rotated.accepts(1, 2, 5, HOLD));
    assert!(rotated.accepts(1, 2, 5, rotated.position));
    // Terminal branch with one verified event. The same hold cannot complete twice.
    let end = Current {
        issued_by: 5,
        position: Complete("Q", "K2", "C2"),
        ..held
    };
    assert!(!end.accepts(1, 2, 6, rotated.position));
    assert!(end.accepts(1, 2, 6, end.position));
    // Independent empty scan directly after T1, with no held event.
    let empty = Current {
        position: Complete("P", "K2", "C2"),
        ..held
    };
    assert!(empty.accepts(1, 2, 4, empty.position));
    assert!(!empty.accepts(1, 2, 4, T1));
    assert!(!empty.accepts(1, 2, 4, HOLD));
}

// One fixed event per owner. A successful local commit records the page
// and the effect together. The release/wake counts model local effects only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Saved {
    last: Position,
    pending: Option<Position>,
    applied: Option<u8>,
    wakes: usize,
    releases: usize,
}
const PRIOR: Saved = Saved {
    last: T1,
    pending: None,
    applied: None,
    wakes: 0,
    releases: 0,
};

fn page(saved: &mut Saved, result: Position, event: u8, verified: bool, persisted: bool) -> bool {
    if !verified || !persisted {
        return false;
    }
    match result {
        Fresh => unreachable!(),
        Pending(..) => saved.pending = Some(result),
        Complete(..) => {
            saved.last = result;
            saved.pending = None;
            if saved.applied != Some(event) {
                saved.applied = Some(event);
                saved.wakes += 1;
                saved.releases += 1;
            }
        }
    }
    true
}

// A supplied committed snapshot survives. Authority does not.
fn rebind(old: Current) -> Current {
    Current {
        binding: old.binding + 1,
        issued_by: 0,
        position: Fresh,
        ..old
    }
}

#[test]
fn restart_and_lost_success_preserve_evidence_only() {
    let server = Current {
        owner: 1,
        binding: 2,
        issued_by: 3,
        position: HOLD,
    };
    for received in [true, false] {
        let mut saved = PRIOR;
        if received {
            assert!(page(&mut saved, HOLD, 0, true, true));
        }
        assert!(!server.accepts(1, 2, 4, saved.last));
        let rebound = rebind(server);
        assert!(rebound.accepts(1, 3, 1, Fresh));
        for old in [saved.last, HOLD] {
            assert!(!rebound.accepts(1, 2, 4, old));
            assert!(!rebound.accepts(1, 3, 1, old));
        }
        assert_eq!(
            saved,
            Saved {
                pending: received.then_some(HOLD),
                ..PRIOR
            }
        );
    }
}

#[test]
fn partial_commit_retires_the_entire_shared_binding() {
    for (verified, persisted) in [(false, true), (true, false)] {
        let mut saved = [PRIOR; 2];
        let issued = [1, 2].map(|owner| Current {
            owner,
            binding: 2,
            issued_by: 3,
            position: if owner == 1 {
                Complete("Q", "K2", "C2")
            } else {
                Complete("R", "KB", "CB")
            },
        });
        // Both successors already issued. Commit A even though B fails.
        let a = page(&mut saved[0], issued[0].position, 11, true, true);
        let b = page(&mut saved[1], issued[1].position, 22, verified, persisted);
        assert_eq!((a, b), (true, false));
        let next = if a && b { issued } else { issued.map(rebind) };
        for (owner, prior) in next.into_iter().zip(issued) {
            assert!(owner.accepts(owner.owner, 3, 1, Fresh));
            assert!(!owner.accepts(owner.owner, 2, 4, prior.position));
            assert!(!owner.accepts(owner.owner, 3, 1, prior.position));
        }
        assert_eq!(saved[0].last, issued[0].position);
        assert_eq!(
            (saved[0].applied, saved[0].wakes, saved[0].releases),
            (Some(11), 1, 1)
        );
        assert_eq!(saved[1], PRIOR);
        assert!(page(
            &mut saved[0],
            Complete("Q", "K3", "C3"),
            11,
            true,
            true
        ));
        assert_eq!((saved[0].wakes, saved[0].releases), (1, 1));
        assert_eq!(saved[1], PRIOR);
    }
}

// Compare one expected compact literal before any lossy JSON map conversion.
// This intentionally recognizes only our fixed nested test shape.
fn exact_hold(raw: &[u8], token: &str) -> bool {
    (1..=512).contains(&token.len())
        && token != "0"
        && token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        && raw
            == serde_json::to_vec(&json!({"a":{"cursor":"P","cutoff":"K2","continuation":token}}))
                .unwrap()
}

#[test]
fn token_literals_are_bounded_and_unescaped() {
    let oversized = "a".repeat(513);
    let longest = "aZ0_".repeat(128);
    assert_eq!(serde_json::to_vec(&longest).unwrap().len(), 514);
    for token in [
        "-",
        longest.as_str(),
        "",
        "0",
        oversized.as_str(),
        "a\n",
        "é",
        "a/",
    ] {
        let raw =
            serde_json::to_vec(&json!({"a":{"cursor":"P","cutoff":"K2","continuation":token}}))
                .unwrap();
        assert_eq!(exact_hold(&raw, token), token == "-" || token == longest);
    }
    for bad in [
        br#"{"a":{"cursor":"P","cutoff":"K2"}}"#.as_slice(),
        br#"{"a":{"cursor":"P","cutoff":"K2","continuation":"\u00482"}}"#,
        br#"{"a":{"cursor":"P","cutoff":"K2","continuation":"H2","continuation":"H2"}}"#,
    ] {
        assert!(!exact_hold(bad, "H2"));
    }
}

// A tiny counted frame, not a protocol schema. The ordinary item fits
// independently. An ineligible sibling must contribute no bytes or effects.
fn candidate(held: bool, padding: usize) -> Value {
    let ids: Vec<_> = [("ordinary", false), ("retained", true)]
        .into_iter()
        .filter(|(_, dependent)| !(held && *dependent))
        .map(|(id, _)| id)
        .collect();
    // Long stand-ins for the H2 and C2 labels in the state vectors.
    let scan = if held {
        json!({"cursor":"P","cutoff":"K2","events":[],"state":"held","more":false,"continuation":"H2".repeat(256)})
    } else {
        json!({"cursor":"P","cutoff":"K2","events":[],"state":"ready","more":false,"completion":"C2".repeat(256)})
    };
    let deferred: &[&str] = if held { &["cancels"] } else { &[] };
    json!({"scope":"a","scan":scan,"deferred":deferred,"messages":ids,"receipts":ids,"label":"é\n\"","pad":"x".repeat(padding)})
}

// A mismatch or overflow occurs before installing the supplied successor.
fn open_scan(current: &mut Position, frame: &Value, predicted: usize, ids: &[&str]) -> bool {
    if *current != T1
        || predicted > 4096
        || serde_json::to_vec(frame).unwrap().len() != predicted
        || frame["scope"] != "a"
        || frame["messages"] != json!(ids)
        || frame["receipts"] != json!(ids)
    {
        return false;
    }
    *current = match frame["scan"]["state"].as_str() {
        Some("held") if frame["scan"]["continuation"] == "H2".repeat(256) => HOLD,
        Some("ready") if frame["scan"]["completion"] == "C2".repeat(256) => {
            Complete("P", "K2", "C2")
        }
        _ => return false,
    };
    true
}

#[test]
fn complete_frame_and_effects_checked_before_successor() {
    for held in [true, false] {
        let ids: &[&str] = if held {
            &["ordinary"]
        } else {
            &["ordinary", "retained"]
        };
        let pad = 4096 - serde_json::to_vec(&candidate(held, 0)).unwrap().len();
        let exact = candidate(held, pad);
        let over = candidate(held, pad + 1);
        assert_eq!(serde_json::to_vec(&over).unwrap().len(), 4097);
        let mut current = T1;
        assert!(!open_scan(&mut current, &over, 4097, ids));
        assert!(!open_scan(&mut current, &over, 4096, ids));
        assert!(!open_scan(&mut current, &exact, 4096, &["retained"]));
        let mut swapped = exact.clone();
        swapped["scope"] = json!("b");
        assert!(!open_scan(&mut current, &swapped, 4096, ids));
        let mut stale = exact.clone();
        let field = if held { "continuation" } else { "completion" };
        stale["scan"][field] = json!("C1".repeat(256));
        assert!(!open_scan(&mut current, &stale, 4096, ids));
        assert_eq!(current, T1);
        assert!(open_scan(&mut current, &exact, 4096, ids));
        assert_eq!(
            current,
            if held {
                HOLD
            } else {
                Complete("P", "K2", "C2")
            }
        );
    }
}

#[test]
fn cutoff_and_earlier_action_have_only_serial_outcomes() {
    let frame = candidate(true, 0);
    let n = serde_json::to_vec(&frame).unwrap().len();
    for scan_first in [true, false] {
        let mut current = T1;
        let mut writes = 0;
        for scan in [scan_first, !scan_first] {
            if scan {
                assert!(open_scan(&mut current, &frame, n, &["ordinary"]));
            } else if current == T1 {
                writes += 1;
            }
        }
        assert_eq!(current, HOLD);
        assert_eq!(writes, if scan_first { 0 } else { 1 });
    }
}

#[test]
fn replay_budget_includes_renewed_proof_and_repeated_event_fields() {
    // Q3.1 claim_read fixture. Only W1 belongs in the action digest.
    let hub = "95ab826a-1406-46a2-b5be-dfb138ae3d98";
    let signature =
        "w1rbZkBWXc0NRMfqdC1L0ZxBxyzYx2kVA1Dafk7XnfDiR_-WWfiBWd9GJpe1kWEzGJIUx5HdtnzT2PT27hoiAA";
    let mut action = json!([
        "mailhub/receiver-action/v1",
        "POST /api/receiver/v1/receipts",
        hub,
        "1".repeat(32),
        "2".repeat(32),
        "device-a",
        "reader.abcdef",
        "a".repeat(64),
        "combined",
        "protected",
        "5".repeat(32),
        "m1",
        signature,
        "6".repeat(32),
        "claim_read",
        "2026-12-21T00:00:01.123Z",
        null,
        null
    ]);
    let digest = |v: &Value| hex::encode(Sha256::digest(serde_json::to_vec(v).unwrap()));
    let w1 = digest(&action);
    assert_eq!(
        w1,
        "82198eb84cc85df161c4348cbb7d3aa17caa2181e016cd4d4c913c7d64b1ca8d"
    );
    action[4] = json!("8".repeat(32));
    assert_ne!(digest(&action), w1);

    // Size stress only. Combine conservative field maxima even where
    // operation/status combinations cannot co-occur in a valid reply.
    let tag = "a".repeat(32);
    let slug = "s".repeat(128);
    let size = |id: &str| {
        serde_json::to_vec(&json!({
        "receiver_scope":{"hub_id":hub,"storage_epoch":tag,"window_id":tag,
            "active_window_id":tag,"binding_id":tag,"device_id":"d".repeat(64),
            "owners":{(slug.clone()):{"owner":"a".repeat(64),"mode":"combined"}},
            "cutoff":"X".repeat(512)},
        "request_id":tag,"action_id":tag,"digest":w1,"operation":"claim_read",
        "class":"protected","id":id,"delivery_ref":tag,"disposition":"committed",
        "status":"already_recorded","current":"cancelled","local_signature":signature,
        "event":{"event_ref":tag,"id":id,"delivery_ref":tag,"class":"protected","local_signature":signature}
    })).unwrap().len()
    };
    let max_id = size(&"m".repeat(128));
    assert_eq!(max_id, size("") + 256);
    assert!(max_id <= 4096);
    // Escaping stress only. Control characters are invalid route IDs.
    assert_eq!(size(&"\x01".repeat(128)), size("") + 2 * 128 * 6);
}
