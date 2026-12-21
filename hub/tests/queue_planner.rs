//! Offline selection vectors only. No server, transport, DB or proposed wire types.
//! Inputs are preclassified, owner-scoped index results and synthetic byte sizes.
//! This does not establish that a live query can supply such an index.
use std::collections::BTreeSet;

const OWNERS: usize = 32;
const WINDOW: usize = 500;
const CEILING: usize = 8 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Class {
    Ordinary,
    Protected,
    Held,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Row {
    owner: usize,
    n: usize,
    class: Class,
    bytes: usize,
}

struct Lane {
    rows: Vec<Row>,
    reserved: usize,
    inspected: usize,
}

// One indexed ordinary head probe per owner, independent of the ordered fill
// window. The caller must supply the same classification for each occurrence.
fn select(heads: &[Option<Row>], fill: &[Row], combined: bool) -> Lane {
    assert!((1..=OWNERS).contains(&heads.len()));
    let mut seen = BTreeSet::new();
    let mut rows = Vec::new();
    for (owner, candidate) in heads.iter().enumerate() {
        if let Some(r) = candidate {
            assert_eq!(r.owner, owner);
            assert_eq!(r.class, Class::Ordinary);
            assert!(seen.insert(r.n));
            rows.push(*r);
        }
    }
    let reserved = rows.len();
    let mut inspected = heads.len();
    for r in fill.iter().take(WINDOW) {
        if rows.len() == WINDOW {
            break;
        }
        inspected += 1;
        assert!(r.owner < heads.len());
        if r.class == Class::Held || (!combined && r.class == Class::Protected) {
            continue;
        }
        if seen.insert(r.n) {
            rows.push(*r);
        }
    }
    Lane {
        rows,
        reserved,
        inspected,
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Decision {
    Fit {
        mail: usize,
        receipts: usize,
        bytes: usize,
    },
    Split,
    Capacity,
}

// The supplied base counts the entire empty-list answer (including both
// delimiters, framing and all controls) for precisely this pair of prefixes.
// Add only encoded items and list separators. A shorter final control can
// make a longer prefix fit, so an oversized interim answer isn't terminal.
fn plan(
    owners: usize,
    mail: &Lane,
    receipts: &Lane,
    budget: usize,
    base: impl Fn(usize, usize) -> usize,
) -> Decision {
    assert!((1..=OWNERS).contains(&owners));
    let budget = budget.min(CEILING);
    let mut best = if owners == 1 {
        Decision::Capacity
    } else {
        Decision::Split
    };
    assert!(mail.reserved <= owners && receipts.reserved <= owners);
    let mut counts = [0usize; 2];
    let mut body = 0usize;
    loop {
        let [m, r] = counts;
        let required =
            m >= mail.reserved && (r >= receipts.reserved || (owners == 1 && mail.reserved == 1));
        if required {
            if let Some(bytes) = body.checked_add(base(m, r)).filter(|&b| b <= budget) {
                best = Decision::Fit {
                    mail: m,
                    receipts: r,
                    bytes,
                };
            }
        }
        if m == mail.rows.len() && r == receipts.rows.len() {
            break;
        }
        // Mandatory mail first, then mandatory receipts, then alternate
        // surplus items in lane order. Never jump over a blocked prefix.
        let side = if m < mail.reserved {
            0
        } else if r < receipts.reserved {
            1
        } else if r == receipts.rows.len()
            || (m < mail.rows.len() && m - mail.reserved <= r - receipts.reserved)
        {
            0
        } else {
            1
        };
        let row = [mail, receipts][side].rows[counts[side]];
        let Some(next) = body
            .checked_add(row.bytes)
            .and_then(|v| v.checked_add((counts[side] > 0) as usize))
            .filter(|&v| v <= budget)
        else {
            break;
        };
        body = next;
        counts[side] += 1;
    }
    best
}

fn row(owner: usize, n: usize, class: Class, bytes: usize) -> Row {
    Row {
        owner,
        n,
        class,
        bytes,
    }
}

#[test]
fn reserves_survive_hidden_heads_and_visible_redelivery() {
    for size in [499, 500, 501, 1001] {
        let a = row(0, size + 1, Class::Ordinary, 1);
        let b = row(1, size + 2, Class::Ordinary, 1);
        let mut fill: Vec<_> = (0..size).map(|n| row(0, n, Class::Held, 1)).collect();
        fill.extend([a, b]);
        let heads = [Some(a), Some(b)];
        let held = select(&heads, &fill, true);
        assert_eq!(held.rows, [a, b]);
        assert_eq!(held.inspected, WINDOW + 2);
        fill[0].class = Class::Protected;
        let mixed = select(&heads, &fill, true);
        assert_eq!(mixed.rows, [a, b, fill[0]]);
        assert_eq!(select(&heads, &fill, false).rows, [a, b]);
    }
}

#[test]
fn full_lanes_reserve_all_owners_and_deduplicate_per_role() {
    let heads: Vec<_> = (0..OWNERS)
        .map(|i| Some(row(i, i, Class::Ordinary, 1)))
        .collect();
    let mut fill: Vec<_> = heads.iter().flatten().copied().collect();
    fill.extend((OWNERS..1100).map(|n| row(0, n, Class::Protected, 1)));
    let mail = select(&heads, &fill, true);
    let receipts = select(&heads, &fill, true);
    for lane in [&mail, &receipts] {
        assert_eq!(lane.rows.len(), WINDOW);
        assert_eq!(lane.reserved, OWNERS);
        assert!(lane.inspected <= WINDOW + OWNERS);
        assert_eq!(lane.rows, fill[..WINDOW]);
    }
    // 64 one-byte rows and 62 list separators above an arbitrary fixed base.
    assert_eq!(
        plan(OWNERS, &mail, &receipts, 4222, |_, _| 4096),
        Decision::Fit {
            mail: 32,
            receipts: 32,
            bytes: 4222
        }
    );
    assert_eq!(
        plan(OWNERS, &mail, &receipts, 4221, |_, _| 4096),
        Decision::Split
    );
    assert_eq!(
        plan(OWNERS, &mail, &receipts, 6094, |_, _| 4096),
        Decision::Fit {
            mail: 500,
            receipts: 500,
            bytes: 6094
        }
    );
}

#[test]
fn final_control_bytes_and_carrier_overhead_decide_exact_fit() {
    // The independent oracle uses arbitrary JSON values. It
    // serializes a whole synthetic tuple with escaped and multibyte text.
    let item = serde_json::json!(["\u{1f600}", "quote\"\n", "\u{0001}"]);
    let extra = serde_json::json!("another");
    let a = row(
        0,
        1,
        Class::Ordinary,
        serde_json::to_vec(&item).unwrap().len(),
    );
    let b = row(
        0,
        2,
        Class::Protected,
        serde_json::to_vec(&extra).unwrap().len(),
    );
    let mail = select(&[Some(a)], &[a, b], true);
    let empty = select(&[None], &[], true);
    let full = |items: Vec<serde_json::Value>, deferred: bool, framed: bool| {
        let controls = if deferred {
            "deferred".repeat(16)
        } else {
            String::new()
        };
        let tuple = serde_json::json!([
            "a".repeat(4096),
            ["roster", "scope", "privacy"],
            ["cancel", "proof"],
            items,
            [],
            controls
        ]);
        let value = if framed {
            serde_json::json!([9007199254740991u64, tuple])
        } else {
            tuple
        };
        serde_json::to_vec(&value).unwrap().len()
    };
    for framed in [false, true] {
        let bytes = full(vec![item.clone(), extra.clone()], false, framed);
        let base = |m: usize, _: usize| full(vec![], m < 2, framed);
        assert!(full(vec![item.clone()], true, framed) > bytes);
        assert_eq!(plan(1, &mail, &empty, bytes - 1, base), Decision::Capacity);
        for limit in [bytes, bytes + 1] {
            assert_eq!(
                plan(1, &mail, &empty, limit, base),
                Decision::Fit {
                    mail: 2,
                    receipts: 0,
                    bytes
                }
            );
        }
    }
}

#[test]
fn singleton_preserves_mail_and_allows_an_independent_receipt_turn() {
    let a = select(&[Some(row(0, 1, Class::Ordinary, 4096))], &[], true);
    let b = select(&[Some(row(0, 2, Class::Ordinary, 32))], &[], true);
    let empty = select(&[None], &[], true);
    let base = |_, _| 100;
    assert_eq!(
        plan(1, &a, &b, 4196, base),
        Decision::Fit {
            mail: 1,
            receipts: 0,
            bytes: 4196
        }
    );
    assert_eq!(plan(1, &a, &b, 4096, base), Decision::Capacity);
    assert_eq!(
        plan(1, &empty, &b, 4096, base),
        Decision::Fit {
            mail: 0,
            receipts: 1,
            bytes: 132
        }
    );
    assert_eq!(
        plan(1, &empty, &empty, 4096, |_, _| 4097),
        Decision::Capacity
    );
}

#[test]
fn oversized_surplus_mail_leaves_a_fitting_receipt_for_its_own_turn() {
    let mail = select(
        &[Some(row(0, 1, Class::Ordinary, 1))],
        &[row(0, 2, Class::Protected, 5000)],
        true,
    );
    let extra = row(0, 4, Class::Protected, 32);
    let receipts = select(&[Some(row(0, 3, Class::Ordinary, 1))], &[extra], true);
    // Surplus is a single alternating prefix. Even with enough room for
    // the second receipt, its turn cannot precede the oversized mail item.
    let base = |_: usize, r: usize| if r < 2 { 104 } else { 100 };
    assert_eq!(
        plan(1, &mail, &receipts, 4096, base),
        Decision::Fit {
            mail: 1,
            receipts: 1,
            bytes: 106
        }
    );
    // Model a separate receipt selection after the first claim. Scheduling
    // this turn and preserving the unclaimed debt are external requirements.
    let empty = select(&[None], &[], true);
    let recovery = select(&[None], &[extra], true);
    assert_eq!(
        plan(1, &empty, &recovery, 4096, |_, _| 100),
        Decision::Fit {
            mail: 0,
            receipts: 1,
            bytes: 132
        }
    );
}

#[test]
fn checked_sizes_cannot_wrap_or_exceed_the_ceiling() {
    let empty = select(&[None], &[], true);
    let overflow = select(
        &[Some(row(0, 1, Class::Ordinary, 1))],
        &[row(0, 2, Class::Protected, usize::MAX)],
        true,
    );
    assert_eq!(
        plan(1, &overflow, &empty, 4096, |_, _| 100),
        Decision::Fit {
            mail: 1,
            receipts: 0,
            bytes: 101
        }
    );
    for bytes in [1, CEILING, usize::MAX] {
        let m = select(&[Some(row(0, 1, Class::Ordinary, bytes))], &[], true);
        assert_eq!(
            plan(1, &m, &empty, usize::MAX, |_, _| usize::MAX),
            Decision::Capacity
        );
        if bytes >= CEILING {
            assert_eq!(
                plan(1, &m, &empty, usize::MAX, |_, _| 1),
                Decision::Capacity
            );
        }
    }
}

#[test]
fn split_tree_stops_at_singletons() {
    let mut work = vec![(OWNERS, 0)];
    let (mut nodes, mut leaves, mut depth) = (0, 0, 0);
    while let Some((size, level)) = work.pop() {
        nodes += 1;
        depth = depth.max(level);
        let empty = select(&vec![None; size], &[], true);
        match plan(size, &empty, &empty, 4096, |_, _| 4097) {
            Decision::Split => {
                assert!(size > 1);
                work.extend([(size / 2, level + 1), (size - size / 2, level + 1)]);
            }
            Decision::Capacity => {
                assert_eq!(size, 1);
                leaves += 1;
            }
            Decision::Fit { .. } => panic!("oversized base"),
        }
    }
    assert_eq!((nodes, leaves, depth), (63, 32, 5));
}
