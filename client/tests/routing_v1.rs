//! Portable vectors and an independent powerset oracle. No hub or credentials.
use mailhub_client::routing::{Mode, Plan, Planner, Progress, Rank, Route, Safety, Snapshot};
use serde_json::Value;

fn route(v: &Value) -> Route {
    let id = v["hub"].as_str().unwrap();
    Route {
        hub: id.into(),
        endpoint: v["endpoint"].as_str().unwrap_or(id).into(),
        rank: Rank {
            quoted: v["quoted"].as_bool().unwrap_or(false),
            recent: v["recent"].as_bool().unwrap_or(false),
            automatic: v["rank"].as_u64().unwrap_or(0) as u32,
        },
        eligible: v["eligible"].as_bool().unwrap_or(true),
        safety: Safety {
            single_only: v["single_only"].as_bool().unwrap_or(false),
            unsafe_to: v["unsafe_to"].as_bool().unwrap_or(false),
            unsafe_from: v["unsafe_from"].as_bool().unwrap_or(false),
        },
        snapshot: v["devices"].as_array().map(|list| Snapshot {
            devices: list.iter().map(|a| a.as_str().unwrap().into()).collect(),
            epoch: v["epoch"].as_u64().unwrap_or(42),
            expires_ms: v["expires"].as_u64().unwrap_or(101),
        }),
    }
}

fn finish(mut p: Planner) -> Plan {
    loop {
        match p.step(1) {
            Progress::Ready(answer) => return answer,
            Progress::Pending { .. } => {}
        }
    }
}

fn permutations<T>(a: &mut [T], at: usize, check: &impl Fn(&[T])) {
    if at == a.len() {
        check(a);
        return;
    }
    for i in at..a.len() {
        a.swap(i, at);
        permutations(a, at + 1, check);
        a.swap(i, at);
    }
}

#[test]
fn portable_v1() {
    let suite: Value = serde_json::from_str(include_str!("../../docs/routing-v1.json")).unwrap();
    assert_eq!(suite["version"], 1);
    let cases = suite["cases"].as_array().unwrap();
    assert!(cases.len() >= 29);
    for case in cases {
        let mut input: Vec<Route> = case["routes"]
            .as_array()
            .unwrap()
            .iter()
            .map(route)
            .collect();
        let run = |routes: &[Route]| {
            let answer = finish(Planner::new(
                routes,
                case["priority"].as_str(),
                suite["epoch"].as_u64().unwrap(),
                suite["now_ms"].as_u64().unwrap(),
            ));
            let actual = serde_json::json!({
                "selected": answer.selected.iter().map(|r| &r.hub).collect::<Vec<_>>(),
                "mode": match answer.mode { Mode::Cover=>"cover",Mode::Limited=>"limited",Mode::Store=>"store",Mode::Queued=>"queued" },
                "uncovered": answer.uncovered, "unknown": answer.unknown
            });
            assert_eq!(actual, case["expected"], "{}", case["name"]);
            if case["name"] == "same hub, two endpoints" {
                assert_eq!(answer.selected[0].endpoint, "a");
            }
        };
        if input.len() <= 5 {
            permutations(&mut input, 0, &run);
        } else {
            run(&input);
            input.reverse();
            run(&input);
        }
    }
}

// All labelled topologies with three hubs and three possible device aliases.
// No assumptions about candidate reductions or traversal order.
#[test]
fn exhaustive_small() {
    for bits in 0..512u32 {
        let masks = [bits & 7, (bits >> 3) & 7, bits >> 6];
        let all = masks.iter().fold(0, |sum, m| sum | m);
        let ids = ["a", "b", "c"];
        let mut routes: Vec<_> = ids
            .iter()
            .enumerate()
            .map(|(i, id)| {
                let devices: Vec<_> = (0..3)
                    .filter(|j| masks[i] & (1 << j) != 0)
                    .map(|n| n.to_string())
                    .collect();
                route(&serde_json::json!({"hub":id,"devices":devices}))
            })
            .collect();
        // Cross both party masks and single-only eligibility independently.
        for flags in 0..512u32 {
            let unsafe_mask = flags & 7;
            let echo_mask = (flags >> 3) & 7;
            let single_mask = flags >> 6;
            for (i, path) in routes.iter_mut().enumerate() {
                path.safety.unsafe_to = unsafe_mask & (1 << i) != 0;
                path.safety.unsafe_from = echo_mask & (1 << i) != 0;
                path.safety.single_only = single_mask & (1 << i) != 0;
            }
            for priority in [None, Some(0usize), Some(1), Some(2)] {
                let lock = priority.filter(|&p| masks[p] != 0);
                let best = (1..8u32)
                    .filter(|&subset| {
                        let union = (0..3)
                            .filter(|i| subset & (1 << i) != 0)
                            .fold(0, |s, i| s | masks[i]);
                        union == all
                            && (subset & unsafe_mask).count_ones() <= 1
                            && (subset & echo_mask).count_ones() <= 1
                            && (subset.count_ones() == 1 || (subset & single_mask) == 0)
                            && lock.map_or(true, |p| subset & (1 << p) != 0)
                    })
                    .map(|s| (0..3).filter(|i| s & (1 << i) != 0).collect::<Vec<usize>>())
                    .min_by_key(|v| (v.len(), v.clone()));
                let expected = if all == 0 {
                    vec![priority.unwrap_or(0)]
                } else {
                    best.unwrap_or_else(|| {
                        vec![masks
                            .iter()
                            .position(|&m| m == all)
                            .or(lock)
                            .or_else(|| masks.iter().position(|&m| m != 0))
                            .unwrap()]
                    })
                };
                let plan = finish(Planner::new(&routes, priority.map(|p| ids[p]), 42, 100));
                assert_eq!(
                    plan.selected
                        .iter()
                        .map(|r| r.hub.as_str())
                        .collect::<Vec<_>>(),
                    expected.iter().map(|&i| ids[i]).collect::<Vec<_>>(),
                    "{bits} {flags} {priority:?}"
                );
            }
        }
    }
}

#[test]
fn covers_across_word_boundaries_and_resumes() {
    let mut routes: Vec<_> = (0..3)
        .map(|i| {
            let devices: Vec<_> = (0..150)
                .filter(|n| n % 3 != i)
                .map(|n| n.to_string())
                .collect();
            route(&serde_json::json!({"hub":i.to_string(),"devices":devices}))
        })
        .collect();
    // A changed connection must invalidate the plan at the caller, never
    // change the inputs of the search already in progress.
    let mut p = Planner::new(&routes, None, 42, 100);
    routes.clear();
    assert!(matches!(
        p.step(0),
        Progress::Pending {
            visited: 0,
            solver_capped: false
        }
    ));
    assert!(matches!(
        p.step(1),
        Progress::Pending {
            visited: 1,
            solver_capped: false
        }
    ));
    let answer = finish(p);
    assert_eq!(answer.mode, Mode::Cover);
    assert_eq!(
        answer
            .selected
            .iter()
            .map(|r| r.hub.as_str())
            .collect::<Vec<_>>(),
        ["0", "1"]
    );
    assert!(answer.uncovered.is_empty());
}
