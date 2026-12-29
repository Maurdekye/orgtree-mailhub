//! Offline F4 verifier/ordering controls and isolated PG18 SQL fixtures.
//! Reuses only the public docs/routing-wire-v1.json rotation vector (no signing).
//! No handler, startup, watcher, migration runner or ordinary cache refill.
use super::{
    support::{self, TestPg},
    *,
};
use crate::{route_history::public::Entry, Config};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use deadpool_postgres::Object;
use ed25519_dalek::VerifyingKey;
use orgtree_mailhub_routing::wire::sha256;
use serde_json::json;
use std::{
    cell::{Cell, RefCell},
    env, fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::Notify,
    task::JoinHandle,
    time::{timeout, Instant},
};
use tokio_postgres::{Client, IsolationLevel, NoTls};
use tokio_util::sync::CancellationToken;

const SHORT: Duration = Duration::from_secs(5);
const INSTANCE: &str = "95ab826a-1406-46a2-b5be-dfb138ae3d98";
const OTHER: &str = "95ab826a-1406-46a2-b5be-dfb138ae3d99";

// Shared SQL shape-and-mask projection applied to synthetic VALUES rows for
// states excluded by migration 0033's normal table constraints.
const SYNTHETIC_MASK: &str = row_mask_sql!(
    "(VALUES ($1::text, $2::text, $3::bytea, $4::text, $5::bytea, $6::boolean)) \
     AS t(hub_id, version, public_key, previous, endorsement, is_current)"
);

struct Vector {
    v1_key: [u8; 32],
    v2_key: [u8; 32],
    endorsement: [u8; 64],
    v1_wire: Value,
    v2_wire: Value,
    root_hash: String,
}

impl Vector {
    fn load() -> Self {
        let doc: Value =
            serde_json::from_str(include_str!("../../../../../docs/routing-wire-v1.json")).unwrap();
        let r = &doc["rotation"];
        assert_eq!(r["input"][1], INSTANCE);
        let v1_key: [u8; 32] = B64
            .decode(r["public_key"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let v2_key: [u8; 32] = B64
            .decode(r["input"][4].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let endorsement: [u8; 64] = B64
            .decode(r["signature"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let v1_wire = json!({"version": "1", "public_key": r["public_key"]});
        let v2_wire = json!({
            "version": "2",
            "public_key": r["input"][4],
            "previous": "1",
            "endorsement": r["signature"],
        });
        let root_hash = sha256(&v1_key);
        Self {
            v1_key,
            v2_key,
            endorsement,
            v1_wire,
            v2_wire,
            root_hash,
        }
    }

    fn entries(&self, rotated: bool) -> Vec<Entry> {
        let mut keys = vec![Entry {
            version: "1".into(),
            key: VerifyingKey::from_bytes(&self.v1_key).unwrap(),
            wire: self.v1_wire.clone(),
        }];
        if rotated {
            keys.push(Entry {
                version: "2".into(),
                key: VerifyingKey::from_bytes(&self.v2_key).unwrap(),
                wire: self.v2_wire.clone(),
            });
        }
        keys
    }

    fn answer(&self, rotated: bool) -> Value {
        let keys = self.entries(rotated);
        let tip = &keys.last().unwrap().wire;
        json!({
            "ok": true,
            "secure": true,
            "hub_id": INSTANCE,
            "features": ["secure_hubs"],
            "token": {"valid": true, "kind": "member", "id": "tok_0123456789abcdef"},
            "route_keys": keys.iter().map(|k| &k.wire).collect::<Vec<_>>(),
            "route_key": {"version": tip["version"], "public_key": tip["public_key"]},
        })
    }

    fn raw_rows(&self, rotated: bool) -> Vec<RawRow<'_>> {
        let mut rows = vec![RawRow {
            shape: true,
            instance: Some(INSTANCE),
            version: Some("1"),
            key: Some(&self.v1_key),
            previous: None,
            endorsement: None,
            current: Some(!rotated),
        }];
        if rotated {
            rows.push(RawRow {
                shape: true,
                instance: Some(INSTANCE),
                version: Some("2"),
                key: Some(&self.v2_key),
                previous: Some("1"),
                endorsement: Some(&self.endorsement),
                current: Some(true),
            });
        }
        rows
    }
}

#[test]
fn canonical_versions_numeric_order_and_ties() {
    assert_eq!(canonical_version("1"), Some(1));
    assert_eq!(canonical_version("2"), Some(2));
    assert_eq!(canonical_version("10"), Some(10));
    assert_eq!(canonical_version("18446744073709551615"), Some(u64::MAX));
    for bad in [
        "",
        "0",
        "01",
        "02",
        "+1",
        "-1",
        " 1",
        "1 ",
        "1a",
        "18446744073709551616",
        "100000000000000000000",
    ] {
        assert_eq!(canonical_version(bad), None, "version {bad:?}");
    }

    let v = Vector::load();
    let row_for = |version: &'static str, previous: Option<&'static str>, current: bool| RawRow {
        shape: true,
        instance: Some(INSTANCE),
        version: Some(version),
        key: Some(&v.v1_key),
        previous,
        endorsement: previous.map(|_| v.endorsement.as_slice()),
        current: Some(current),
    };
    // Numeric sorting places "2" before "10" and supports u64::MAX.
    let unordered = [
        row_for("18446744073709551615", Some("10"), true),
        row_for("10", Some("2"), false),
        row_for("2", Some("1"), false),
        row_for("1", None, false),
    ];
    let ordered = order_rows(&unordered, || true).unwrap();
    let versions: Vec<&str> = ordered.iter().map(|r| r.version).collect();
    assert_eq!(versions, vec!["1", "2", "10", "18446744073709551615"]);

    // Reversed public v1->v2 vector sorts to [1, 2] and verifies strictly.
    let mut rotated = v.raw_rows(true);
    rotated.reverse();
    let ordered_rot = order_rows(&rotated, || true).unwrap();
    assert_eq!(ordered_rot[0].version, "1");
    assert_eq!(ordered_rot[1].version, "2");
    assert!(verify_history(
        INSTANCE,
        &ordered_rot,
        &v.entries(true),
        &v.answer(true),
        || true
    )
    .is_some());

    // Duplicate numeric version ties always deny.
    let tie = [row_for("1", None, false), row_for("1", None, true)];
    assert!(order_rows(&tie, || true).is_none());
    let tie_mid = [
        row_for("1", None, false),
        row_for("2", Some("1"), false),
        row_for("2", Some("1"), true),
    ];
    assert!(order_rows(&tie_mid, || true).is_none());
}

#[test]
fn shape_pairs_malformed_foreign_and_current_flags() {
    let v = Vector::load();
    let base_single = v.raw_rows(false)[0];
    let base_rot = v.raw_rows(true);

    // shape = false denies both when masked to NULL and when populated.
    let masked_false = RawRow {
        shape: false,
        instance: None,
        version: None,
        key: None,
        previous: None,
        endorsement: None,
        current: None,
    };
    assert!(order_rows(&[masked_false], || true).is_none());
    let mut unmasked_false = base_single;
    unmasked_false.shape = false;
    assert!(order_rows(&[unmasked_false], || true).is_none());

    // Bad optional pairs and malformed fields deny in order_rows.
    let long_prev = "1".repeat(21);
    let short_id = "95ab826a-1406-46a2-b5be-dfb138ae3d9";
    let long_id = "95ab826a-1406-46a2-b5be-dfb138ae3d980";
    let non_ascii_id = "95ab826a-1406-46a2-b5be-dfb138ae3dé";
    assert_eq!(non_ascii_id.len(), 36);
    let bad_rows = [
        RawRow {
            previous: Some("1"),
            endorsement: None,
            ..base_single
        },
        RawRow {
            previous: None,
            endorsement: Some(&v.endorsement),
            ..base_single
        },
        RawRow {
            previous: Some(""),
            endorsement: Some(&v.endorsement),
            ..base_single
        },
        RawRow {
            previous: Some(&long_prev),
            endorsement: Some(&v.endorsement),
            ..base_single
        },
        RawRow {
            previous: Some("1"),
            endorsement: Some(&v.endorsement[..63]),
            ..base_single
        },
        RawRow {
            previous: Some("1"),
            endorsement: Some(&[0u8; 65]),
            ..base_single
        },
        RawRow {
            instance: None,
            ..base_single
        },
        RawRow {
            instance: Some(short_id),
            ..base_single
        },
        RawRow {
            instance: Some(long_id),
            ..base_single
        },
        RawRow {
            instance: Some(non_ascii_id),
            ..base_single
        },
        RawRow {
            version: None,
            ..base_single
        },
        RawRow {
            version: Some("01"),
            ..base_single
        },
        RawRow {
            key: None,
            ..base_single
        },
        RawRow {
            key: Some(&v.v1_key[..31]),
            ..base_single
        },
        RawRow {
            key: Some(&[0u8; 33]),
            ..base_single
        },
        RawRow {
            current: None,
            ..base_single
        },
    ];
    for (i, bad) in bad_rows.iter().enumerate() {
        assert!(order_rows(&[*bad], || true).is_none(), "bad row {i}");
    }

    // Foreign well-formed UUID, uppercase UUID, weak key and wrong current flags.
    let single_entries = v.entries(false);
    let single_answer = v.answer(false);
    let foreign_row = order_rows(
        &[RawRow {
            instance: Some(OTHER),
            ..base_single
        }],
        || true,
    )
    .unwrap();
    assert!(verify_history(
        INSTANCE,
        &foreign_row,
        &single_entries,
        &single_answer,
        || true
    )
    .is_none());

    let upper_id = INSTANCE.to_ascii_uppercase();
    assert!(!canonical_uuid(&upper_id));
    assert!(expected_marker(&upper_id, &single_entries).is_none());

    // Ed25519 small-order identity point [1, 0, ...] must be rejected as weak.
    let mut weak_bytes = [0u8; 32];
    weak_bytes[0] = 1;
    let weak_key = VerifyingKey::from_bytes(&weak_bytes).unwrap();
    assert!(weak_key.is_weak());
    let weak_b64 = B64.encode(weak_bytes);
    let weak_wire = json!({"version": "1", "public_key": weak_b64});
    let weak_entry = vec![Entry {
        version: "1".into(),
        key: weak_key,
        wire: weak_wire.clone(),
    }];
    let mut weak_answer = single_answer.clone();
    weak_answer["route_keys"] = json!([weak_wire]);
    weak_answer["route_key"] = json!({"version": "1", "public_key": weak_b64});
    let weak_rows = order_rows(
        &[RawRow {
            key: Some(&weak_bytes),
            ..base_single
        }],
        || true,
    )
    .unwrap();
    assert!(verify_history(INSTANCE, &weak_rows, &weak_entry, &weak_answer, || true).is_none());

    // Wrong current flags on singleton and rotation.
    let not_current = order_rows(
        &[RawRow {
            current: Some(false),
            ..base_single
        }],
        || true,
    )
    .unwrap();
    assert!(verify_history(
        INSTANCE,
        &not_current,
        &single_entries,
        &single_answer,
        || true
    )
    .is_none());

    let rot_entries = v.entries(true);
    let rot_answer = v.answer(true);
    for (c0, c1) in [(true, true), (false, false), (true, false)] {
        let bad_curr = order_rows(
            &[
                RawRow {
                    current: Some(c0),
                    ..base_rot[0]
                },
                RawRow {
                    current: Some(c1),
                    ..base_rot[1]
                },
            ],
            || true,
        )
        .unwrap();
        assert!(
            verify_history(INSTANCE, &bad_curr, &rot_entries, &rot_answer, || true).is_none(),
            "current ({c0}, {c1})"
        );
    }
}

#[test]
fn stale_loaded_displayed_and_bad_endorsement_deny() {
    let v = Vector::load();
    let single_entries = v.entries(false);
    let single_answer = v.answer(false);
    let single_rows = order_rows(&v.raw_rows(false), || true).unwrap();
    assert!(verify_history(
        INSTANCE,
        &single_rows,
        &single_entries,
        &single_answer,
        || true
    )
    .is_some());

    let rot_entries = v.entries(true);
    let rot_answer = v.answer(true);
    let rot_rows = order_rows(&v.raw_rows(true), || true).unwrap();
    assert!(verify_history(INSTANCE, &rot_rows, &rot_entries, &rot_answer, || true).is_some());

    // Stale loaded keys (only v1 loaded while rows and answer have v1+v2).
    assert!(verify_history(INSTANCE, &rot_rows, &single_entries, &rot_answer, || true).is_none());
    // Stale displayed answer (only v1 shown while rows and loaded have v1+v2).
    assert!(verify_history(INSTANCE, &rot_rows, &rot_entries, &single_answer, || true).is_none());

    // Stale or mutated fields in answer.
    let mut bad_hub = rot_answer.clone();
    bad_hub["hub_id"] = json!(OTHER);
    assert!(verify_history(INSTANCE, &rot_rows, &rot_entries, &bad_hub, || true).is_none());

    let mut stale_tip = rot_answer.clone();
    stale_tip["route_key"] = json!({"version": "1", "public_key": v.v1_wire["public_key"]});
    assert!(verify_history(INSTANCE, &rot_rows, &rot_entries, &stale_tip, || true).is_none());

    let mut fat_tip = rot_answer.clone();
    fat_tip["route_key"] = v.v2_wire.clone();
    assert!(verify_history(INSTANCE, &rot_rows, &rot_entries, &fat_tip, || true).is_none());

    let mut bad_shown = rot_answer.clone();
    bad_shown["route_keys"][1]["version"] = json!("3");
    assert!(verify_history(INSTANCE, &rot_rows, &rot_entries, &bad_shown, || true).is_none());

    // Corrupt endorsement in all three views: equality cannot bypass strict Ed25519 verify.
    let mut bad_sig = v.endorsement;
    bad_sig[0] ^= 1;
    let bad_sig_b64 = B64.encode(bad_sig);
    let mut forged_entries = v.entries(true);
    forged_entries[1].wire["endorsement"] = json!(bad_sig_b64);
    let mut forged_answer = v.answer(true);
    forged_answer["route_keys"][1]["endorsement"] = json!(bad_sig_b64);
    let mut forged_raw = v.raw_rows(true);
    forged_raw[1].endorsement = Some(&bad_sig);
    let forged_rows = order_rows(&forged_raw, || true).unwrap();
    assert!(verify_history(
        INSTANCE,
        &forged_rows,
        &forged_entries,
        &forged_answer,
        || true
    )
    .is_none());
}

#[test]
fn cardinality_64_and_65_shape_independent_of_signatures() {
    let v = Vector::load();
    assert!(order_rows(&[], || true).is_none());
    assert!(expected_marker(INSTANCE, &[]).is_none());

    // Build 65 syntactically valid rows in reversed order without signing.
    let versions: Vec<String> = (1..=65).map(|n| n.to_string()).collect();
    let prevs: Vec<String> = (1..=64).map(|n| n.to_string()).collect();
    let make = |count: usize| -> Vec<RawRow<'_>> {
        let mut out: Vec<RawRow<'_>> = (0..count)
            .map(|i| RawRow {
                shape: true,
                instance: Some(INSTANCE),
                version: Some(versions[i].as_str()),
                key: Some(&v.v1_key),
                previous: (i > 0).then(|| prevs[i - 1].as_str()),
                endorsement: (i > 0).then_some(v.endorsement.as_slice()),
                current: Some(i + 1 == count),
            })
            .collect();
        out.reverse();
        out
    };

    let sixty_four = make(64);
    let ordered = order_rows(&sixty_four, || true).unwrap();
    assert_eq!(ordered.len(), 64);
    assert_eq!(ordered[0].version, "1");
    assert_eq!(ordered[63].version, "64");

    // 65th witness denies before sorting/verification.
    let sixty_five = make(65);
    assert!(order_rows(&sixty_five, || true).is_none());

    // Neither a bad-shape nor a foreign 65th row can rescue overflow.
    let mut sixty_five_bad = sixty_four.clone();
    sixty_five_bad.push(RawRow {
        shape: false,
        instance: None,
        version: None,
        key: None,
        previous: None,
        endorsement: None,
        current: None,
    });
    assert!(order_rows(&sixty_five_bad, || true).is_none());

    let mut sixty_five_foreign = sixty_four;
    sixty_five_foreign.push(RawRow {
        shape: true,
        instance: Some(OTHER),
        version: Some("1"),
        key: Some(&v.v1_key),
        previous: None,
        endorsement: None,
        current: Some(true),
    });
    assert!(order_rows(&sixty_five_foreign, || true).is_none());
}

fn padded_answer(mut answer: Value, target_bytes: usize) -> (Value, Vec<u8>) {
    let mut name = String::from("名😀\n\"\\\u{0001}");
    answer["name"] = json!(name);
    let base_len = serde_json::to_vec(&answer).unwrap().len();
    assert!(base_len <= target_bytes);
    name.push_str(&"a".repeat(target_bytes - base_len));
    answer["name"] = json!(name);
    let serialized = serde_json::to_vec(&answer).unwrap();
    assert_eq!(serialized.len(), target_bytes);
    (answer, serialized)
}

#[test]
fn compact_utf8_json_65536_and_65537_with_late_result_denial() {
    let v = Vector::load();
    let entries = v.entries(true);
    let rows = order_rows(&v.raw_rows(true), || true).unwrap();
    for expected in [65_536, 65_537] {
        let (answer, serialized) = padded_answer(v.answer(true), expected);
        assert!(verify_history(INSTANCE, &rows, &entries, &answer, || true).is_some());
        assert_eq!(fits(&answer), expected == 65_536);
        // Never mutate or truncate the answer.
        assert_eq!(serde_json::to_vec(&answer).unwrap(), serialized);
    }

    // Predicate expiry/cancellation at every call index inside order_rows and
    // verify_history (entry, between rows/endorsements, final return) must deny.
    let total_calls = Cell::new(0usize);
    assert!(
        verify_history(INSTANCE, &rows, &entries, &v.answer(true), || {
            total_calls.set(total_calls.get() + 1);
            true
        })
        .is_some()
    );
    let needed = total_calls.get();
    assert!(needed >= 6, "expected checks around endorsements and exit");
    for fail_at in 1..=needed {
        let step = Cell::new(0usize);
        let ok = verify_history(INSTANCE, &rows, &entries, &v.answer(true), || {
            let next = step.get() + 1;
            step.set(next);
            next < fail_at
        });
        assert!(
            ok.is_none(),
            "late predicate denial failed at step {fail_at}"
        );
    }

    let raw = v.raw_rows(true);
    let raw_calls = Cell::new(0usize);
    assert!(order_rows(&raw, || {
        raw_calls.set(raw_calls.get() + 1);
        true
    })
    .is_some());
    for fail_at in 1..=raw_calls.get() {
        let step = Cell::new(0usize);
        let ok = order_rows(&raw, || {
            let next = step.get() + 1;
            step.set(next);
            next < fail_at
        });
        assert!(
            ok.is_none(),
            "order_rows late denial failed at step {fail_at}"
        );
    }
}

// --- Isolated PostgreSQL 18 fixture harness (mirroring F3 containment) ---

struct Cluster {
    pg: Option<TestPg>,
    root: PathBuf,
    port: u16,
}

impl Cluster {
    fn start() -> Self {
        assert_eq!(env::var("HUB_TEST_PG_ISOLATED").as_deref(), Ok("1"));
        for (key, _) in env::vars_os() {
            let k = key.to_string_lossy().to_ascii_uppercase();
            assert!(
                !k.starts_with("PG")
                    && !k.starts_with("HUB_DATABASE_")
                    && k != "HUB_TEST_DATABASE_URL"
                    && k != "DATABASE_URL",
                "database override"
            );
        }
        let path = PathBuf::from(env::var_os("HUB_TEST_PG").unwrap());
        assert!(path.is_absolute());
        let root = path.canonicalize().unwrap();
        let pg = TestPg::start();
        let mut c = Self {
            pg: Some(pg),
            root,
            port: 0,
        };
        let url = &c.pg.as_ref().unwrap().admin_url;
        c.port = url
            .rsplit_once("@127.0.0.1:")
            .unwrap()
            .1
            .strip_suffix("/postgres")
            .unwrap()
            .parse()
            .unwrap();
        c
    }

    fn owned(&mut self) -> Option<(PathBuf, u32)> {
        let (dir, child) = self.pg.as_mut()?.owned_run()?;
        let name = dir.file_name()?.to_str()?;
        let suffix = name.strip_prefix("isolated-")?;
        let run = self.root.join(name);
        let data = run.join("data");
        if suffix.len() != 32
            || !suffix.bytes().all(|b| b.is_ascii_hexdigit())
            || dir.canonicalize().ok()? != run
            || data.canonicalize().ok()? != data
            || child.try_wait().ok()?.is_some()
        {
            return None;
        }
        let pid = fs::read_to_string(data.join("postmaster.pid")).ok()?;
        let mut lines = pid.lines();
        if lines.next()?.parse::<u32>().ok()? != child.id()
            || lines.nth(2)?.parse::<u16>().ok()? != self.port
        {
            return None;
        }
        Some((data, child.id()))
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        if let Some((data, pid)) = self.owned() {
            let run = data.parent().unwrap();
            eprintln!(
                "F4 teardown pid={pid} port={} run={}",
                self.port,
                run.file_name().unwrap().to_string_lossy()
            );
            drop(self.pg.take());
            if run.try_exists().unwrap_or(true) {
                eprintln!("F4 isolated PG residue or inaccessible run");
                if !std::thread::panicking() {
                    panic!("unverified cleanup");
                }
            }
        } else {
            std::mem::forget(self.pg.take());
            eprintln!("F4 ownership lost, require Job teardown and residue audit");
            if !std::thread::panicking() {
                panic!("unverified cluster");
            }
        }
    }
}

struct Driver(JoinHandle<Result<(), tokio_postgres::Error>>);
impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Checkout<'a> {
    conn: Option<Object>,
    discards: Option<&'a Cell<usize>>,
}

impl<'a> Checkout<'a> {
    fn new(conn: Object) -> Self {
        Self {
            conn: Some(conn),
            discards: None,
        }
    }

    fn tracked(conn: Object, discards: &'a Cell<usize>) -> Self {
        Self {
            conn: Some(conn),
            discards: Some(discards),
        }
    }
}

impl Drop for Checkout<'_> {
    fn drop(&mut self) {
        if let Some(c) = self.conn.take() {
            if let Some(count) = self.discards {
                count.set(count.get() + 1);
            }
            drop(Object::take(c));
        }
    }
}

fn drop_clean(mut c: Checkout<'_>) {
    drop(c.conn.take());
}

struct Target {
    data: PathBuf,
    port: u16,
    name: String,
}

#[derive(Debug, PartialEq, Eq)]
struct Session {
    pid: i32,
    oid: u32,
    settings: Vec<String>,
}

#[derive(Debug, PartialEq, Eq)]
struct Borrower {
    object: String,
    session: Session,
}

impl Target {
    async fn inspect(&self, c: &Client) -> Session {
        let r = c
            .query_one(
                "SELECT current_setting('data_directory'), current_database()::text,
                host(inet_server_addr()), inet_server_port(), session_user::text,
                current_user::text, pg_backend_pid(), oid, current_setting('search_path'),
                ARRAY[
                    current_setting('statement_timeout'),
                    current_setting('lock_timeout'),
                    current_setting('idle_in_transaction_session_timeout'),
                    current_setting('transaction_isolation'),
                    current_setting('transaction_read_only')
                ]
                FROM pg_catalog.pg_database
                WHERE datname = current_database()",
                &[],
            )
            .await
            .unwrap();
        let data = Path::new(r.get::<_, &str>(0));
        assert!(data.is_absolute());
        assert_eq!(data.canonicalize().unwrap(), self.data);
        assert_eq!(r.get::<_, &str>(1), self.name);
        assert_eq!(r.get::<_, &str>(2), "127.0.0.1");
        assert_eq!(r.get::<_, i32>(3), i32::from(self.port));
        for i in [4usize, 5] {
            assert_eq!(r.get::<_, &str>(i), "hubtest");
        }
        assert_eq!(r.get::<_, &str>(8), "mailhub");
        let s = Session {
            pid: r.get(6),
            oid: r.get(7),
            settings: r.get(9),
        };
        assert!(s.pid > 0 && s.oid != 0);
        s
    }

    async fn inspect_a(&self, c: &Object) -> Borrower {
        Borrower {
            object: Object::id(c).to_string(),
            session: self.inspect(c).await,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ObservedRow {
    shape: bool,
    instance: Option<String>,
    version: Option<String>,
    key_len: Option<usize>,
    previous: Option<String>,
    endorsement_len: Option<usize>,
    current: Option<bool>,
    payload_bytes: usize,
}

impl ObservedRow {
    fn from_pg(row: &tokio_postgres::Row) -> Self {
        let shape: bool = row.try_get(0).unwrap();
        let instance: Option<String> = row.try_get(1).unwrap();
        let version: Option<String> = row.try_get(2).unwrap();
        let key: Option<&[u8]> = row.try_get(3).unwrap();
        let previous: Option<String> = row.try_get(4).unwrap();
        let endorsement: Option<&[u8]> = row.try_get(5).unwrap();
        let current: Option<bool> = row.try_get(6).unwrap();
        let payload_bytes = instance.as_ref().map_or(0, String::len)
            + version.as_ref().map_or(0, String::len)
            + key.map_or(0, <[u8]>::len)
            + previous.as_ref().map_or(0, String::len)
            + endorsement.map_or(0, <[u8]>::len)
            + usize::from(current.is_some());
        Self {
            shape,
            instance,
            version,
            key_len: key.map(<[u8]>::len),
            previous,
            endorsement_len: endorsement.map(<[u8]>::len),
            current,
            payload_bytes,
        }
    }

    fn all_masked(&self) -> bool {
        !self.shape
            && self.instance.is_none()
            && self.version.is_none()
            && self.key_len.is_none()
            && self.previous.is_none()
            && self.endorsement_len.is_none()
            && self.current.is_none()
            && self.payload_bytes == 0
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Plain,
    StatementTimeout,
    PauseAfterMeta,
    PauseAfterPreSelect,
    DropPredicateAfterMeta,
    DropPredicateBeforeReturn,
}

pub(super) struct Audit<'a> {
    target: &'a Target,
    a: &'a Borrower,
    mode: Mode,
    alive: Cell<bool>,
    checked: Cell<bool>,
    settings_verified: Cell<bool>,
    before_return_hit: Cell<bool>,
    inner_result: Cell<Option<bool>>,
    ended: Cell<Option<bool>>,
    discarded: Cell<usize>,
    meta: RefCell<Option<(bool, bool, bool)>>,
    rows: RefCell<Option<Vec<ObservedRow>>>,
    sqlstate: Cell<Option<&'static str>>,
    ready: Notify,
    proceed: Notify,
}

impl Audit<'_> {
    async fn checked(&self, c: &Object) {
        assert_eq!(self.target.inspect_a(c).await, *self.a);
        assert!(!self.checked.replace(true));
    }

    async fn verify_tx_settings(&self, tx: &Transaction<'_>) {
        let r = tx
            .query_one(
                "SELECT current_setting('transaction_isolation'),
                current_setting('transaction_read_only'),
                current_setting('lock_timeout'),
                current_setting('statement_timeout'),
                current_setting('idle_in_transaction_session_timeout'),
                pg_backend_pid()",
                &[],
            )
            .await
            .unwrap();
        for (i, expected) in ["repeatable read", "off", "100ms", "500ms", "2s"]
            .iter()
            .enumerate()
        {
            assert_eq!(r.get::<_, &str>(i), *expected);
        }
        assert_eq!(r.get::<_, i32>(5), self.a.session.pid);
        assert!(!self.settings_verified.replace(true));
    }

    pub(super) async fn before_meta(&self, tx: &Transaction<'_>) {
        assert!(self.checked.get());
        // In PauseAfterMeta, METADATA must execute as the first query in the
        // REPEATABLE READ transaction so it establishes A's snapshot itself;
        // verify transaction settings immediately after METADATA instead.
        if self.mode != Mode::PauseAfterMeta {
            self.verify_tx_settings(tx).await;
        }
    }

    pub(super) async fn after_meta(
        &self,
        tx: &Transaction<'_>,
        visible: bool,
        hub_id_ok: bool,
        marker_ok: bool,
    ) {
        {
            *self.meta.borrow_mut() = Some((visible, hub_id_ok, marker_ok));
        }
        match self.mode {
            Mode::StatementTimeout => {
                // Force statement_timeout to beat the real 100 ms lock_timeout
                // on Query 2 only, after verifying real settings and Query 1.
                tx.batch_execute("SET LOCAL statement_timeout = '20ms'")
                    .await
                    .unwrap();
            }
            Mode::PauseAfterMeta => {
                self.verify_tx_settings(tx).await;
                self.ready.notify_one();
                self.proceed.notified().await;
            }
            Mode::DropPredicateAfterMeta => {
                self.alive.set(false);
            }
            _ => {}
        }
    }

    pub(super) async fn after_keys(&self, _tx: &Transaction<'_>, raw_rows: &[tokio_postgres::Row]) {
        let observed: Vec<ObservedRow> = raw_rows.iter().map(ObservedRow::from_pg).collect();
        *self.rows.borrow_mut() = Some(observed);
    }

    pub(super) async fn before_return(&self) {
        self.before_return_hit.set(true);
        if self.mode == Mode::DropPredicateBeforeReturn {
            self.alive.set(false);
        }
    }
}

fn fixture_hub(url: &str, route_keys: Vec<Entry>) -> Hub {
    let cfg = Config::from_vars(
        &[
            ("HUB_DATABASE_URL".into(), url.into()),
            ("HUB_SECURE".into(), "1".into()),
        ]
        .into_iter()
        .collect(),
    )
    .unwrap();
    let db = db::Db::from_pg(db::Db::config_for(&cfg).unwrap(), 1).unwrap();
    Hub {
        cfg,
        db,
        hub_id: INSTANCE.into(),
        slug: Default::default(),
        route_key: None,
        route_keys,
        presence: Default::default(),
        typing: Default::default(),
        shutdown: CancellationToken::new(),
        writing: papaya::HashSet::new(),
        door: Default::default(),
        push_dns: Arc::new(tokio::sync::Semaphore::new(1)),
        push_delivery_dns: Arc::new(tokio::sync::Semaphore::new(1)),
        push_dns_addresses: Arc::new(papaya::HashSet::new()),
        translate: Default::default(),
        streams: Default::default(),
        blocks: Default::default(),
        lockdown: Default::default(),
        reactions_rate: Default::default(),
        tokens: Default::default(),
        _watch_stop: crate::api::CancelOnDrop(CancellationToken::new()),
        feed_fanout: Arc::new(Notify::new()),
        feed_viewers: Default::default(),
        routes: Default::default(), checked: Default::default(),
    }
}

struct Fixture {
    target: Target,
    hub: Hub,
    vector: Vector,
    a: Borrower,
    b: i32,
}

impl Fixture {
    async fn setup(pg: &mut Cluster, url: &str, name: &str, b: &Client) -> Self {
        let vector = Vector::load();
        let hub = fixture_hub(url, vector.entries(false));
        let (data, postmaster) = pg.owned().expect("owned before setup");
        let target = Target {
            data,
            port: pg.port,
            name: name.into(),
        };
        let peer = target.inspect(b).await;
        let c = Checkout::new(hub.db.get().await.unwrap());
        let a = target.inspect_a(c.conn.as_ref().unwrap()).await;
        assert_eq!(a.session.oid, peer.oid);
        assert_ne!(a.session.pid, peer.pid);
        assert_eq!(a.session.settings, peer.settings);
        eprintln!(
            "F4 checked pid={postmaster} port={} db={name} oid={} A={} B={} object={}",
            pg.port, peer.oid, a.session.pid, peer.pid, a.object
        );
        drop_clean(c);

        // Pinned test-only table/index setup from migrations 0001 and 0033.
        // No production migration runner or unrelated tables.
        let (meta_ddl, _) = include_str!("../../../../migrations/0001_v1_records.sql")
            .split_once("-- v1 `orgs`:")
            .unwrap();
        let (keys_ddl, _) = include_str!("../../../../migrations/0033_route_public_keys.sql")
            .split_once("CREATE OR REPLACE VIEW route_key_listing")
            .unwrap();
        b.batch_execute("SET statement_timeout='4s'; SET lock_timeout='2s'; CREATE SCHEMA mailhub")
            .await
            .unwrap();
        b.batch_execute(meta_ddl).await.unwrap();
        b.batch_execute(keys_ddl).await.unwrap();

        // Verify schema ownership, base table ownership, and absence of RLS
        // on both mailhub.hub_meta and mailhub.route_public_keys.
        let owned = b
            .query_one(
                "SELECT
                    pg_catalog.pg_get_userbyid(n.nspowner)::text = current_user::text,
                    (
                        SELECT count(*) = 2
                        FROM pg_catalog.pg_class c
                        WHERE c.relnamespace = n.oid
                          AND c.relname IN ('hub_meta', 'route_public_keys')
                          AND c.relkind = 'r'
                          AND NOT c.relhassubclass
                          AND pg_catalog.pg_get_userbyid(c.relowner)::text = current_user::text
                          AND NOT c.relrowsecurity
                          AND NOT c.relforcerowsecurity
                          AND NOT pg_catalog.row_security_active(c.oid)
                    )
                FROM pg_catalog.pg_namespace n
                WHERE n.nspname = 'mailhub'",
                &[],
            )
            .await
            .unwrap();
        assert!(owned.get::<_, bool>(0), "mailhub schema owner mismatch");
        assert!(
            owned.get::<_, bool>(1),
            "base table ownership or RLS absence check failed"
        );

        let f = Self {
            target,
            hub,
            vector,
            a,
            b: peer.pid,
        };
        f.seed_singleton(b).await;
        f
    }

    async fn seed_valid_meta(&self, b: &Client) {
        let marker = json!({"hub_id": INSTANCE, "root": self.vector.root_hash});
        b.batch_execute("DELETE FROM mailhub.hub_meta")
            .await
            .unwrap();
        assert_eq!(
            b.execute(
                "INSERT INTO mailhub.hub_meta (k, v) VALUES ('hub_id', pg_catalog.to_jsonb($1::text)),
                 ('route_signer_initialized', $2::jsonb)",
                &[&INSTANCE, &marker],
            )
            .await
            .unwrap(),
            2
        );
    }

    async fn seed_singleton(&self, b: &Client) {
        self.seed_valid_meta(b).await;
        b.batch_execute("DELETE FROM mailhub.route_public_keys")
            .await
            .unwrap();
        assert_eq!(
            b.execute(
                "INSERT INTO mailhub.route_public_keys
                 (hub_id, version, public_key, previous, endorsement, is_current)
                 VALUES ($1, '1', $2, NULL, NULL, true)",
                &[&INSTANCE, &self.vector.v1_key.as_slice()],
            )
            .await
            .unwrap(),
            1
        );
    }

    fn audit(&self, mode: Mode) -> Audit<'_> {
        Audit {
            target: &self.target,
            a: &self.a,
            mode,
            alive: Cell::new(true),
            checked: Cell::new(false),
            settings_verified: Cell::new(false),
            before_return_hit: Cell::new(false),
            inner_result: Cell::new(None),
            ended: Cell::new(None),
            discarded: Cell::new(0),
            meta: RefCell::new(None),
            rows: RefCell::new(None),
            sqlstate: Cell::new(None),
            ready: Notify::new(),
            proceed: Notify::new(),
        }
    }

    async fn run_guarded(
        &self,
        answer: &Value,
        cancel: &CancellationToken,
        audit: &Audit<'_>,
        filtered_role: bool,
    ) -> bool {
        assert!(!filtered_role || audit.mode != Mode::PauseAfterMeta);
        let until = Instant::now() + Duration::from_secs(2);
        let current = || {
            audit.alive.get()
                && !self.hub.shutdown.is_cancelled()
                && !cancel.is_cancelled()
                && Instant::now() < until
        };
        if !current() {
            return false;
        }
        let work = async {
            let mut guard = Checkout::tracked(self.hub.db.get().await.ok()?, &audit.discarded);
            if !current() {
                return None;
            }
            let c = guard.conn.as_mut()?;
            audit.checked(c).await;
            let tx = c
                .build_transaction()
                .isolation_level(IsolationLevel::RepeatableRead)
                .read_only(false)
                .start()
                .await
                .ok()?;
            for setting in [
                "SET LOCAL lock_timeout = '100ms'",
                "SET LOCAL statement_timeout = '500ms'",
                "SET LOCAL idle_in_transaction_session_timeout = '2s'",
            ] {
                db::execute(&tx, setting, &[]).await.ok()?;
            }
            if filtered_role {
                tx.batch_execute("SET LOCAL ROLE f4_filtered")
                    .await
                    .unwrap();
                let who: String = tx
                    .query_one("SELECT current_user::text", &[])
                    .await
                    .unwrap()
                    .get(0);
                assert_eq!(who, "f4_filtered");
            }
            if audit.mode == Mode::PauseAfterPreSelect {
                // First table-reading SELECT establishes A's REPEATABLE READ snapshot
                // before history::check runs its metadata read.
                let _: i64 = db::query_one(
                    &tx,
                    "SELECT count(*) FROM mailhub.hub_meta WHERE k = ''",
                    &[],
                )
                .await
                .ok()?
                .try_get(0)
                .ok()?;
                audit.ready.notify_one();
                audit.proceed.notified().await;
            }
            if !current() {
                return None;
            }
            let result = check(&tx, &self.hub, answer, &current, audit).await;
            let matched = match result {
                Ok(yes) => {
                    audit.inner_result.set(Some(yes));
                    yes
                }
                Err(e) if e.as_db_error().is_some() => {
                    let code = match e.code().map(|s| s.code()) {
                        Some("55P03") => "55P03",
                        Some("57014") => "57014",
                        Some("40001") => "40001",
                        _ => panic!("unexpected F4 query error"),
                    };
                    audit.sqlstate.set(Some(code));
                    eprintln!("F4 SQLSTATE={code}");
                    false
                }
                Err(_) => return None,
            };
            let yes = matched && current();
            if yes {
                tx.commit().await.ok()?;
            } else {
                tx.rollback().await.ok()?;
            }
            drop_clean(guard);
            audit.ended.set(Some(yes));
            Some(yes)
        };
        let outcome = tokio::select! {
            biased;
            _ = self.hub.shutdown.cancelled() => None,
            _ = cancel.cancelled() => None,
            _ = tokio::time::sleep_until(until) => None,
            result = work => result,
        };
        outcome == Some(true) && current()
    }

    async fn idle(&self, b: &Client, discarded: bool) {
        let pid = self.a.session.pid;
        timeout(SHORT, async {
            loop {
                let row = b
                    .query_opt(
                        "SELECT state = 'idle' AND xact_start IS NULL
                         FROM pg_stat_activity WHERE pid = $1",
                        &[&pid],
                    )
                    .await
                    .unwrap();
                match row {
                    None if discarded => break,
                    None => panic!("lost reusable backend"),
                    Some(r) if !discarded && r.get::<_, bool>(0) => break,
                    _ => tokio::task::yield_now().await,
                }
            }
        })
        .await
        .expect("backend state deadline");
        eprintln!("F4 A={pid} departed={discarded}");
    }

    async fn reuse(&self, b: &Client) {
        self.idle(b, false).await;
        let c = Checkout::new(self.hub.db.get().await.unwrap());
        assert_eq!(
            self.target.inspect_a(c.conn.as_ref().unwrap()).await,
            self.a
        );
        drop_clean(c);
    }

    async fn replacement(&mut self, b: &Client) {
        self.idle(b, true).await;
        let c = Checkout::new(self.hub.db.get().await.unwrap());
        let next = self.target.inspect_a(c.conn.as_ref().unwrap()).await;
        assert_ne!(next.object, self.a.object);
        assert_ne!(next.session.pid, self.a.session.pid);
        assert_ne!(next.session.pid, self.b);
        assert_eq!(next.session.oid, self.a.session.oid);
        assert_eq!(next.session.settings, self.a.session.settings);
        eprintln!(
            "F4 replacement old={} new={} A={} B={} oid={}",
            self.a.object, next.object, next.session.pid, self.b, next.session.oid
        );
        drop_clean(c);
        self.a = next;
        self.reuse(b).await;
    }
}

async fn assert_meta_denied(
    f: &Fixture,
    answer: &Value,
    cancel: &CancellationToken,
    expected: (bool, bool, bool),
    filtered_role: bool,
) {
    let audit = f.audit(Mode::Plain);
    assert!(!f.run_guarded(answer, cancel, &audit, filtered_role).await);
    assert!(audit.settings_verified.get());
    assert_eq!(*audit.meta.borrow(), Some(expected));
    assert!(audit.rows.borrow().is_none());
    assert!(!audit.before_return_hit.get());
    assert_eq!(audit.inner_result.get(), Some(false));
    assert_eq!(audit.ended.get(), Some(false));
    assert_eq!(audit.discarded.get(), 0);
}

async fn assert_rls_active_for_filtered(f: &Fixture, relation: &str, expected_rows: Option<i64>) {
    let mut guard = Checkout::new(f.hub.db.get().await.unwrap());
    let tx = guard
        .conn
        .as_mut()
        .unwrap()
        .build_transaction()
        .read_only(true)
        .start()
        .await
        .unwrap();
    tx.batch_execute("SET LOCAL ROLE f4_filtered")
        .await
        .unwrap();
    let active: bool = tx
        .query_one(
            "SELECT pg_catalog.row_security_active($1::text::regclass)",
            &[&relation],
        )
        .await
        .unwrap()
        .get(0);
    assert!(active, "expected row_security_active on {relation}");
    if let Some(count) = expected_rows {
        let visible_rows: i64 = tx
            .query_one("SELECT count(*) FROM mailhub.route_public_keys", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(visible_rows, count);
    }
    tx.rollback().await.unwrap();
    drop_clean(guard);
}

async fn assert_meta_storage(b: &Client, key: &str, expect_compressed: bool) {
    let row = b
        .query_one(
            "SELECT pg_catalog.pg_column_compression(v), pg_catalog.pg_column_size(v)
             FROM mailhub.hub_meta WHERE k = $1",
            &[&key],
        )
        .await
        .unwrap();
    let alg: Option<String> = row.try_get(0).unwrap();
    let size: i32 = row.try_get(1).unwrap();
    if expect_compressed {
        assert!(
            alg.is_some() && size <= 512,
            "expected compressed <=512B {key}, got alg={alg:?} size={size}"
        );
        eprintln!("F4 observed compressed {key} alg={alg:?} size={size}");
    } else {
        assert!(
            alg.is_none() && size > 512,
            "expected uncompressed >512B {key}, got alg={alg:?} size={size}"
        );
        eprintln!("F4 observed large uncompressed {key} size={size}");
    }
}

async fn case_singleton_rotation_and_role_visibility(f: &mut Fixture, b: &Client) {
    let cancel = CancellationToken::new();
    let v1_answer = f.vector.answer(false);

    // 1. Singleton v1 positive, plus end-to-end 65,536 B pass and 65,537 B
    //    refusal through check() using independent escaped UTF-8 counts.
    let audit = f.audit(Mode::Plain);
    assert!(f.run_guarded(&v1_answer, &cancel, &audit, false).await);
    assert!(audit.settings_verified.get());
    assert_eq!(*audit.meta.borrow(), Some((true, true, true)));
    let rows = audit.rows.borrow().clone().unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].shape && rows[0].payload_bytes <= 173);
    assert_eq!(rows[0].instance.as_deref(), Some(INSTANCE));
    assert_eq!(rows[0].version.as_deref(), Some("1"));
    assert_eq!(rows[0].current, Some(true));
    assert!(audit.before_return_hit.get());
    assert_eq!(audit.inner_result.get(), Some(true));
    assert_eq!(audit.ended.get(), Some(true));
    assert_eq!(audit.discarded.get(), 0);

    let (fit_ok, fit_ok_bytes) = padded_answer(v1_answer.clone(), 65_536);
    let a_fit = f.audit(Mode::Plain);
    assert!(f.run_guarded(&fit_ok, &cancel, &a_fit, false).await);
    assert_eq!(*a_fit.meta.borrow(), Some((true, true, true)));
    assert_eq!(a_fit.rows.borrow().as_ref().unwrap().len(), 1);
    assert!(a_fit.before_return_hit.get());
    assert_eq!(a_fit.inner_result.get(), Some(true));
    assert_eq!(a_fit.ended.get(), Some(true));
    assert_eq!(a_fit.discarded.get(), 0);
    assert_eq!(serde_json::to_vec(&fit_ok).unwrap(), fit_ok_bytes);

    let (fit_over, fit_over_bytes) = padded_answer(v1_answer.clone(), 65_537);
    let a_over = f.audit(Mode::Plain);
    assert!(!f.run_guarded(&fit_over, &cancel, &a_over, false).await);
    assert_eq!(*a_over.meta.borrow(), Some((true, true, true)));
    assert_eq!(a_over.rows.borrow().as_ref().unwrap().len(), 1);
    assert!(!a_over.before_return_hit.get());
    assert_eq!(a_over.inner_result.get(), Some(false));
    assert_eq!(a_over.ended.get(), Some(false));
    assert_eq!(a_over.discarded.get(), 0);
    assert_eq!(serde_json::to_vec(&fit_over).unwrap(), fit_over_bytes);
    f.reuse(b).await;

    // 2. Reversed insertion order v2 then v1 sorts numerically and passes for v1+v2,
    //    while stale v1-only hub/answer refuses.
    b.batch_execute("DELETE FROM mailhub.route_public_keys")
        .await
        .unwrap();
    assert_eq!(
        b.execute(
            "INSERT INTO mailhub.route_public_keys
             (hub_id, version, public_key, previous, endorsement, is_current)
             VALUES ($1, '2', $2, '1', $3, true)",
            &[
                &INSTANCE,
                &f.vector.v2_key.as_slice(),
                &f.vector.endorsement.as_slice(),
            ],
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        b.execute(
            "INSERT INTO mailhub.route_public_keys
             (hub_id, version, public_key, previous, endorsement, is_current)
             VALUES ($1, '1', $2, NULL, NULL, false)",
            &[&INSTANCE, &f.vector.v1_key.as_slice()],
        )
        .await
        .unwrap(),
        1
    );
    let stale_audit = f.audit(Mode::Plain);
    assert!(
        !f.run_guarded(&v1_answer, &cancel, &stale_audit, false)
            .await
    );
    assert_eq!(*stale_audit.meta.borrow(), Some((true, true, true)));
    assert_eq!(stale_audit.rows.borrow().as_ref().unwrap().len(), 2);

    f.hub.route_keys = f.vector.entries(true);
    let v2_answer = f.vector.answer(true);
    let rot_audit = f.audit(Mode::Plain);
    assert!(f.run_guarded(&v2_answer, &cancel, &rot_audit, false).await);
    assert_eq!(*rot_audit.meta.borrow(), Some((true, true, true)));
    let rot_rows = rot_audit.rows.borrow().clone().unwrap();
    assert_eq!(rot_rows.len(), 2);
    assert!(rot_rows.iter().all(|r| r.shape && r.payload_bytes <= 173));
    f.reuse(b).await;

    // 3. Empty route_public_keys denies before decoding.
    f.hub.route_keys = f.vector.entries(false);
    b.batch_execute("DELETE FROM mailhub.route_public_keys")
        .await
        .unwrap();
    let empty_audit = f.audit(Mode::Plain);
    assert!(
        !f.run_guarded(&v1_answer, &cancel, &empty_audit, false)
            .await
    );
    assert_eq!(*empty_audit.meta.borrow(), Some((true, true, true)));
    assert_eq!(empty_audit.rows.borrow().as_ref().unwrap().len(), 0);
    f.reuse(b).await;

    // 4. Complete role visibility: active RLS on either relation must deny,
    //    even when a filtered role policy hides a foreign key row.
    f.seed_singleton(b).await;
    assert_eq!(
        b.execute(
            "INSERT INTO mailhub.route_public_keys
             (hub_id, version, public_key, previous, endorsement, is_current)
             VALUES ($1, '1', $2, NULL, NULL, true)",
            &[&OTHER, &f.vector.v2_key.as_slice()],
        )
        .await
        .unwrap(),
        1
    );
    b.batch_execute(
        "CREATE ROLE f4_filtered NOLOGIN NOSUPERUSER NOBYPASSRLS;
         GRANT USAGE ON SCHEMA mailhub TO f4_filtered;
         GRANT SELECT ON mailhub.hub_meta, mailhub.route_public_keys TO f4_filtered;
         ALTER TABLE mailhub.route_public_keys ENABLE ROW LEVEL SECURITY;
         CREATE POLICY f4_only_local ON mailhub.route_public_keys
             FOR SELECT TO f4_filtered
             USING (hub_id = '95ab826a-1406-46a2-b5be-dfb138ae3d98');",
    )
    .await
    .unwrap();

    // Confirm on a direct check that PG18 RLS actually hides the foreign row
    // from f4_filtered and activates row_security_active.
    assert_rls_active_for_filtered(f, "mailhub.route_public_keys", Some(1)).await;

    // Both filtered role and superuser deny with visible=false and never query route_public_keys.
    assert_meta_denied(f, &v1_answer, &cancel, (false, true, true), true).await;
    assert_meta_denied(f, &v1_answer, &cancel, (false, true, true), false).await;

    // Now disable RLS on route_public_keys and enable RLS on mailhub.hub_meta.
    b.batch_execute(
        "DROP POLICY f4_only_local ON mailhub.route_public_keys;
         ALTER TABLE mailhub.route_public_keys DISABLE ROW LEVEL SECURITY;
         ALTER TABLE mailhub.hub_meta ENABLE ROW LEVEL SECURITY;
         CREATE POLICY f4_meta_all ON mailhub.hub_meta
             FOR SELECT TO f4_filtered USING (true);",
    )
    .await
    .unwrap();
    assert_rls_active_for_filtered(f, "mailhub.hub_meta", None).await;
    assert_meta_denied(f, &v1_answer, &cancel, (false, true, true), true).await;
    assert_meta_denied(f, &v1_answer, &cancel, (false, true, true), false).await;

    // Disable RLS on hub_meta: f4_filtered now sees both rows and rejects the foreign row.
    b.batch_execute(
        "DROP POLICY f4_meta_all ON mailhub.hub_meta;
         ALTER TABLE mailhub.hub_meta DISABLE ROW LEVEL SECURITY;",
    )
    .await
    .unwrap();
    let unfiltered_foreign = f.audit(Mode::Plain);
    assert!(
        !f.run_guarded(&v1_answer, &cancel, &unfiltered_foreign, true)
            .await
    );
    assert_eq!(*unfiltered_foreign.meta.borrow(), Some((true, true, true)));
    assert_eq!(unfiltered_foreign.rows.borrow().as_ref().unwrap().len(), 2);

    // Removing the foreign row allows complete unfiltered visibility to pass.
    b.execute(
        "DELETE FROM mailhub.route_public_keys WHERE hub_id = $1",
        &[&OTHER],
    )
    .await
    .unwrap();
    let unfiltered_ok = f.audit(Mode::Plain);
    assert!(
        f.run_guarded(&v1_answer, &cancel, &unfiltered_ok, true)
            .await
    );
    assert_eq!(*unfiltered_ok.meta.borrow(), Some((true, true, true)));
    f.reuse(b).await;
}

async fn case_guarded_metadata_compressed_and_large(f: &Fixture, b: &Client) {
    let cancel = CancellationToken::new();
    let answer = f.vector.answer(false);

    // 1. Missing hub_id, then missing route_signer_initialized.
    b.batch_execute("DELETE FROM mailhub.hub_meta WHERE k = 'hub_id'")
        .await
        .unwrap();
    assert_meta_denied(f, &answer, &cancel, (true, false, true), false).await;

    f.seed_valid_meta(b).await;
    b.batch_execute("DELETE FROM mailhub.hub_meta WHERE k = 'route_signer_initialized'")
        .await
        .unwrap();
    assert_meta_denied(f, &answer, &cancel, (true, true, false), false).await;

    // 2. Wrong hub_id values (foreign UUID, non-string integer, JSONB null).
    for bad_id in [json!(OTHER), json!(123), Value::Null] {
        f.seed_valid_meta(b).await;
        b.execute(
            "UPDATE mailhub.hub_meta SET v = $1::jsonb WHERE k = 'hub_id'",
            &[&bad_id],
        )
        .await
        .unwrap();
        assert_meta_denied(f, &answer, &cancel, (true, false, true), false).await;
    }

    // 3. Wrong marker values (wrong hub_id, wrong root, extra key, JSONB null).
    let wrong_root = sha256(&f.vector.v2_key);
    for bad_marker in [
        json!({"hub_id": OTHER, "root": f.vector.root_hash}),
        json!({"hub_id": INSTANCE, "root": wrong_root}),
        json!({"hub_id": INSTANCE, "root": f.vector.root_hash, "extra": true}),
        Value::Null,
    ] {
        f.seed_valid_meta(b).await;
        b.execute(
            "UPDATE mailhub.hub_meta SET v = $1::jsonb WHERE k = 'route_signer_initialized'",
            &[&bad_marker],
        )
        .await
        .unwrap();
        assert_meta_denied(f, &answer, &cancel, (true, true, false), false).await;
    }

    // 4. Observed compressed JSONB fixture (pg_column_compression IS NOT NULL
    //    while compressed pg_column_size <= 512) on both hub_meta keys.
    f.seed_valid_meta(b).await;
    b.execute(
        "UPDATE mailhub.hub_meta
         SET v = pg_catalog.jsonb_build_object(
             'hub_id', $1::text,
             'root', $2::text,
             'pad', pg_catalog.repeat('a', 4096)
         )
         WHERE k = 'route_signer_initialized'",
        &[&INSTANCE, &f.vector.root_hash],
    )
    .await
    .unwrap();
    assert_meta_storage(b, "route_signer_initialized", true).await;
    assert_meta_denied(f, &answer, &cancel, (true, true, false), false).await;

    f.seed_valid_meta(b).await;
    b.batch_execute(
        "UPDATE mailhub.hub_meta
         SET v = pg_catalog.to_jsonb(pg_catalog.repeat('a', 4096))
         WHERE k = 'hub_id'",
    )
    .await
    .unwrap();
    assert_meta_storage(b, "hub_id", true).await;
    assert_meta_denied(f, &answer, &cancel, (true, false, true), false).await;

    // 5. Observed large uncompressed JSONB fixture (pg_column_compression IS NULL
    //    and pg_column_size > 512) on both hub_meta keys.
    f.seed_valid_meta(b).await;
    b.execute(
        "UPDATE mailhub.hub_meta
         SET v = pg_catalog.jsonb_build_object(
             'hub_id', $1::text,
             'root', $2::text,
             'pad', pg_catalog.repeat('x', 700)
         )
         WHERE k = 'route_signer_initialized'",
        &[&INSTANCE, &f.vector.root_hash],
    )
    .await
    .unwrap();
    assert_meta_storage(b, "route_signer_initialized", false).await;
    assert_meta_denied(f, &answer, &cancel, (true, true, false), false).await;

    f.seed_valid_meta(b).await;
    b.batch_execute(
        "UPDATE mailhub.hub_meta
         SET v = pg_catalog.to_jsonb(pg_catalog.repeat('x', 700))
         WHERE k = 'hub_id'",
    )
    .await
    .unwrap();
    assert_meta_storage(b, "hub_id", false).await;
    assert_meta_denied(f, &answer, &cancel, (true, false, true), false).await;

    // Restore valid metadata and confirm reuse.
    f.seed_valid_meta(b).await;
    let ok_audit = f.audit(Mode::Plain);
    assert!(f.run_guarded(&answer, &cancel, &ok_audit, false).await);
    assert_eq!(ok_audit.inner_result.get(), Some(true));
    assert_eq!(ok_audit.discarded.get(), 0);
    f.reuse(b).await;
}

async fn case_masked_shapes_foreign_and_overflow(f: &Fixture, b: &Client) {
    let cancel = CancellationToken::new();
    let answer = f.vector.answer(false);

    // 1. Invalid-shape witness in real mailhub.route_public_keys: oversized previous
    //    (allowed by migration 0033 constraints) must be masked to NULL before transfer.
    let big_prev = "1".repeat(4096);
    assert_eq!(
        b.execute(
            "INSERT INTO mailhub.route_public_keys
             (hub_id, version, public_key, previous, endorsement, is_current)
             VALUES ($1, '2', $2, $3, $4, false)",
            &[
                &INSTANCE,
                &f.vector.v2_key.as_slice(),
                &big_prev,
                &f.vector.endorsement.as_slice(),
            ],
        )
        .await
        .unwrap(),
        1
    );
    let a_prev = f.audit(Mode::Plain);
    assert!(!f.run_guarded(&answer, &cancel, &a_prev, false).await);
    let prev_rows = a_prev.rows.borrow().clone().unwrap();
    assert_eq!(prev_rows.len(), 2);
    assert_eq!(prev_rows.iter().filter(|r| r.shape).count(), 1);
    assert_eq!(prev_rows.iter().filter(|r| r.all_masked()).count(), 1);

    // Oversized hub_id (37 bytes) in real table must also be masked to NULL.
    f.seed_singleton(b).await;
    let bad_hub = format!("{INSTANCE}0");
    assert_eq!(
        b.execute(
            "INSERT INTO mailhub.route_public_keys
             (hub_id, version, public_key, previous, endorsement, is_current)
             VALUES ($1, '1', $2, NULL, NULL, true)",
            &[&bad_hub, &f.vector.v2_key.as_slice()],
        )
        .await
        .unwrap(),
        1
    );
    let a_bad_hub = f.audit(Mode::Plain);
    assert!(!f.run_guarded(&answer, &cancel, &a_bad_hub, false).await);
    let bad_hub_rows = a_bad_hub.rows.borrow().clone().unwrap();
    assert_eq!(bad_hub_rows.len(), 2);
    assert_eq!(bad_hub_rows.iter().filter(|r| r.shape).count(), 1);
    assert_eq!(bad_hub_rows.iter().filter(|r| r.all_masked()).count(), 1);

    // 2. Separate well-formed foreign UUID witness: hidden by route_key_listing's
    //    UUID join, returned with shape=true by KEYS, and denied in Rust.
    f.seed_singleton(b).await;
    assert_eq!(
        b.execute(
            "INSERT INTO mailhub.route_public_keys
             (hub_id, version, public_key, previous, endorsement, is_current)
             VALUES ($1, '1', $2, NULL, NULL, true)",
            &[&OTHER, &f.vector.v2_key.as_slice()],
        )
        .await
        .unwrap(),
        1
    );
    let joined_count: i64 = b
        .query_one(
            "SELECT count(*) FROM mailhub.route_public_keys p
             JOIN mailhub.hub_meta m ON m.k = 'hub_id' AND m.v = pg_catalog.to_jsonb(p.hub_id)",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(joined_count, 1, "UUID-filtered view hides foreign row");
    let a_foreign = f.audit(Mode::Plain);
    assert!(!f.run_guarded(&answer, &cancel, &a_foreign, false).await);
    let foreign_rows = a_foreign.rows.borrow().clone().unwrap();
    assert_eq!(foreign_rows.len(), 2);
    assert!(foreign_rows
        .iter()
        .all(|r| r.shape && r.payload_bytes <= 173));
    assert!(foreign_rows
        .iter()
        .any(|r| r.instance.as_deref() == Some(OTHER)));

    // 3. Synthetic PG18 projections for states excluded by migration 0033's
    //    normal table constraints (keeping real constraints untouched).
    #[derive(Clone, Copy)]
    struct SynRow<'a> {
        id: Option<&'a str>,
        ver: Option<&'a str>,
        key: Option<&'a [u8]>,
        prev: Option<&'a str>,
        end: Option<&'a [u8]>,
        curr: Option<bool>,
    }
    let sig64 = f.vector.endorsement.as_slice();
    let key32 = f.vector.v1_key.as_slice();
    let long_ver = "1".repeat(21);
    let huge_key = vec![0x22u8; 4096];
    let base = SynRow {
        id: Some(INSTANCE),
        ver: Some("1"),
        key: Some(key32),
        prev: None,
        end: None,
        curr: Some(true),
    };
    let rot = SynRow {
        ver: Some("2"),
        prev: Some("1"),
        end: Some(sig64),
        ..base
    };
    let bad_synthetic = [
        SynRow { id: None, ..base },
        SynRow {
            ver: Some(""),
            ..base
        },
        SynRow {
            ver: Some(long_ver.as_str()),
            ..base
        },
        SynRow {
            key: Some(&key32[..31]),
            ..base
        },
        SynRow {
            key: Some(huge_key.as_slice()),
            ..base
        },
        SynRow { end: None, ..rot },
        SynRow { prev: None, ..rot },
        SynRow {
            prev: Some(""),
            ..rot
        },
        SynRow {
            end: Some(&sig64[..63]),
            ..rot
        },
        SynRow {
            end: Some(&[0u8; 65]),
            ..rot
        },
        SynRow { curr: None, ..base },
    ];
    for (i, row) in bad_synthetic.iter().enumerate() {
        let rows = b
            .query(
                SYNTHETIC_MASK,
                &[&row.id, &row.ver, &row.key, &row.prev, &row.end, &row.curr],
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        let obs = ObservedRow::from_pg(&rows[0]);
        assert!(
            obs.all_masked(),
            "synthetic bad case {i} was not masked: {obs:?}"
        );
        assert!(decode_raw_rows(&rows, || true).is_none());
    }
    let valid_syn = b
        .query(
            SYNTHETIC_MASK,
            &[
                &base.id, &base.ver, &base.key, &base.prev, &base.end, &base.curr,
            ],
        )
        .await
        .unwrap();
    let valid_obs = ObservedRow::from_pg(&valid_syn[0]);
    assert!(valid_obs.shape && valid_obs.payload_bytes <= 173);
    assert!(decode_raw_rows(&valid_syn, || true).is_some());

    // 4. 64 bounded rows, 65th overflow witness, and 66th row bounded to 65.
    f.seed_singleton(b).await;
    let dummy_sig = [0x5au8; 64];
    for n in 2u8..=64u8 {
        let k = [n; 32];
        let ver = n.to_string();
        let prev = (n - 1).to_string();
        b.execute(
            "INSERT INTO mailhub.route_public_keys
             (hub_id, version, public_key, previous, endorsement, is_current)
             VALUES ($1, $2, $3, $4, $5, false)",
            &[&INSTANCE, &ver, &k.as_slice(), &prev, &dummy_sig.as_slice()],
        )
        .await
        .unwrap();
    }
    let a64 = f.audit(Mode::Plain);
    assert!(!f.run_guarded(&answer, &cancel, &a64, false).await);
    let rows64 = a64.rows.borrow().clone().unwrap();
    assert_eq!(rows64.len(), 64);
    assert!(rows64.iter().all(|r| r.shape && r.payload_bytes <= 173));

    // Add 65th row -> returned count is 65 and denied before decoding.
    let k65 = [65u8; 32];
    b.execute(
        "INSERT INTO mailhub.route_public_keys
         (hub_id, version, public_key, previous, endorsement, is_current)
         VALUES ($1, '65', $2, '64', $3, false)",
        &[&INSTANCE, &k65.as_slice(), &dummy_sig.as_slice()],
    )
    .await
    .unwrap();
    let a65 = f.audit(Mode::Plain);
    assert!(!f.run_guarded(&answer, &cancel, &a65, false).await);
    assert_eq!(a65.rows.borrow().as_ref().unwrap().len(), 65);

    // Add 66th row (foreign) -> LIMIT 65 still caps transfer at 65 and denies.
    let k66 = [66u8; 32];
    b.execute(
        "INSERT INTO mailhub.route_public_keys
         (hub_id, version, public_key, previous, endorsement, is_current)
         VALUES ($1, '1', $2, NULL, NULL, true)",
        &[&OTHER, &k66.as_slice()],
    )
    .await
    .unwrap();
    let total: i64 = b
        .query_one("SELECT count(*) FROM mailhub.route_public_keys", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(total, 66);
    let a66 = f.audit(Mode::Plain);
    assert!(!f.run_guarded(&answer, &cancel, &a66, false).await);
    assert_eq!(a66.rows.borrow().as_ref().unwrap().len(), 65);
    f.reuse(b).await;
}

async fn case_snapshot_foreign_and_bad_marker(f: &Fixture, b: &Client) {
    let cancel = CancellationToken::new();
    let answer = f.vector.answer(false);

    // 1. A establishes its REPEATABLE READ snapshot via Query 1 (metadata read),
    //    then B commits a foreign key row before A reads route_public_keys.
    let a_snap = f.audit(Mode::PauseAfterMeta);
    let writer = async {
        a_snap.ready.notified().await;
        assert_eq!(
            b.execute(
                "INSERT INTO mailhub.route_public_keys
                 (hub_id, version, public_key, previous, endorsement, is_current)
                 VALUES ($1, '1', $2, NULL, NULL, true)",
                &[&OTHER, &f.vector.v2_key.as_slice()],
            )
            .await
            .unwrap(),
            1
        );
        a_snap.proceed.notify_one();
    };
    let (ok_prior, ()) = timeout(SHORT, async {
        tokio::join!(f.run_guarded(&answer, &cancel, &a_snap, false), writer)
    })
    .await
    .expect("snapshot foreign deadline");
    assert!(ok_prior);
    assert!(a_snap.settings_verified.get());
    assert_eq!(a_snap.rows.borrow().as_ref().unwrap().len(), 1);
    assert!(a_snap.before_return_hit.get());
    assert_eq!(a_snap.inner_result.get(), Some(true));
    assert_eq!(a_snap.ended.get(), Some(true));
    assert_eq!(a_snap.discarded.get(), 0);
    f.reuse(b).await;

    // A fresh transaction now observes the committed foreign row and denies.
    let a_fresh = f.audit(Mode::Plain);
    assert!(!f.run_guarded(&answer, &cancel, &a_fresh, false).await);
    assert_eq!(a_fresh.rows.borrow().as_ref().unwrap().len(), 2);
    assert_eq!(a_fresh.inner_result.get(), Some(false));
    assert_eq!(a_fresh.discarded.get(), 0);
    f.reuse(b).await;

    // 2. A establishes its snapshot via a prior table SELECT, then B commits
    //    a bad marker before A's metadata read.
    f.seed_singleton(b).await;
    let bad_marker = json!({"hub_id": INSTANCE, "root": sha256(&f.vector.v2_key)});
    let a_pre = f.audit(Mode::PauseAfterPreSelect);
    let bad_writer = async {
        a_pre.ready.notified().await;
        assert_eq!(
            b.execute(
                "UPDATE mailhub.hub_meta SET v = $1::jsonb WHERE k = 'route_signer_initialized'",
                &[&bad_marker],
            )
            .await
            .unwrap(),
            1
        );
        a_pre.proceed.notify_one();
    };
    let (ok_pre, ()) = timeout(SHORT, async {
        tokio::join!(f.run_guarded(&answer, &cancel, &a_pre, false), bad_writer)
    })
    .await
    .expect("snapshot marker deadline");
    assert!(ok_pre);
    assert!(a_pre.settings_verified.get());
    assert_eq!(*a_pre.meta.borrow(), Some((true, true, true)));
    assert_eq!(a_pre.inner_result.get(), Some(true));
    assert_eq!(a_pre.ended.get(), Some(true));
    assert_eq!(a_pre.discarded.get(), 0);
    f.reuse(b).await;

    // A fresh transaction now observes the bad marker and denies before key read.
    assert_meta_denied(f, &answer, &cancel, (true, true, false), false).await;
    f.reuse(b).await;
}

async fn case_atomic_v1_to_v2_snapshot_and_stale_projections(f: &mut Fixture, b: &mut Client) {
    let cancel = CancellationToken::new();
    let v1_answer = f.vector.answer(false);

    // A pins its REPEATABLE READ snapshot on v1 metadata, then B atomically
    // commits the endorsed v1 -> v2 rotation before A reads route_public_keys.
    let a_snap = f.audit(Mode::PauseAfterMeta);
    let rotate = async {
        a_snap.ready.notified().await;
        let btx = b.transaction().await.unwrap();
        assert_eq!(
            btx.execute(
                "UPDATE mailhub.route_public_keys
                 SET is_current = false
                 WHERE hub_id = $1 AND version = '1'",
                &[&INSTANCE],
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(
            btx.execute(
                "INSERT INTO mailhub.route_public_keys
                 (hub_id, version, public_key, previous, endorsement, is_current)
                 VALUES ($1, '2', $2, '1', $3, true)",
                &[
                    &INSTANCE,
                    &f.vector.v2_key.as_slice(),
                    &f.vector.endorsement.as_slice(),
                ],
            )
            .await
            .unwrap(),
            1
        );
        btx.commit().await.unwrap();
        a_snap.proceed.notify_one();
    };
    let (ok_prior, ()) = timeout(SHORT, async {
        tokio::join!(f.run_guarded(&v1_answer, &cancel, &a_snap, false), rotate)
    })
    .await
    .expect("atomic rotation deadline");
    assert!(ok_prior);
    assert!(a_snap.settings_verified.get());
    assert_eq!(a_snap.rows.borrow().as_ref().unwrap().len(), 1);
    assert!(a_snap.before_return_hit.get());
    assert_eq!(a_snap.inner_result.get(), Some(true));
    assert_eq!(a_snap.ended.get(), Some(true));
    assert_eq!(a_snap.discarded.get(), 0);
    f.reuse(b).await;

    // Fresh transaction 1: stale v1 loaded keys + stale v1 answer must refuse
    // even though the root marker in hub_meta stayed valid.
    let fresh_v1 = f.audit(Mode::Plain);
    assert!(!f.run_guarded(&v1_answer, &cancel, &fresh_v1, false).await);
    assert_eq!(*fresh_v1.meta.borrow(), Some((true, true, true)));
    assert_eq!(fresh_v1.rows.borrow().as_ref().unwrap().len(), 2);
    assert_eq!(fresh_v1.inner_result.get(), Some(false));

    // Fresh transaction 2: updated v1+v2 loaded keys + stale v1 answer refuses
    // at precheck before querying the database.
    f.hub.route_keys = f.vector.entries(true);
    let fresh_stale_list = f.audit(Mode::Plain);
    assert!(
        !f.run_guarded(&v1_answer, &cancel, &fresh_stale_list, false)
            .await
    );
    assert!(!fresh_stale_list.settings_verified.get());
    assert!(fresh_stale_list.meta.borrow().is_none());
    assert_eq!(fresh_stale_list.inner_result.get(), Some(false));

    // Fresh transaction 3: updated v1+v2 loaded keys + full route_keys array
    // with stale short route_key (still pointing to v1) refuses.
    let mut stale_tip = f.vector.answer(true);
    stale_tip["route_key"] = json!({"version": "1", "public_key": f.vector.v1_wire["public_key"]});
    let fresh_stale_tip = f.audit(Mode::Plain);
    assert!(
        !f.run_guarded(&stale_tip, &cancel, &fresh_stale_tip, false)
            .await
    );
    assert_eq!(*fresh_stale_tip.meta.borrow(), Some((true, true, true)));
    assert_eq!(fresh_stale_tip.rows.borrow().as_ref().unwrap().len(), 2);
    assert_eq!(fresh_stale_tip.inner_result.get(), Some(false));

    // Fresh transaction 4: complete v1+v2 loaded keys + matching v2 answer passes.
    let v2_answer = f.vector.answer(true);
    let fresh_v2 = f.audit(Mode::Plain);
    assert!(f.run_guarded(&v2_answer, &cancel, &fresh_v2, false).await);
    assert_eq!(fresh_v2.inner_result.get(), Some(true));
    assert_eq!(fresh_v2.ended.get(), Some(true));
    assert_eq!(fresh_v2.discarded.get(), 0);
    f.reuse(b).await;
}

#[derive(Clone, Copy)]
enum Stop {
    Drop,
    Cancel,
    Deadline,
    Shutdown,
}

async fn interrupt_paused(f: &mut Fixture, b: &Client, stop: Stop) {
    let answer = f.vector.answer(false);
    let cancel = CancellationToken::new();
    {
        let audit = f.audit(Mode::PauseAfterMeta);
        let start = Instant::now();
        let mut task = Box::pin(f.run_guarded(&answer, &cancel, &audit, false));
        tokio::select! {
            _ = audit.ready.notified() => (),
            _ = &mut task => panic!("did not pause inside borrowed transaction"),
        }
        assert!(audit.settings_verified.get());
        assert_eq!(audit.discarded.get(), 0);
        // Independently confirm A holds an active transaction before interrupting.
        timeout(SHORT, async {
            loop {
                let in_tx: bool = b
                    .query_one(
                        "SELECT state = 'idle in transaction' AND xact_start IS NOT NULL
                         FROM pg_stat_activity WHERE pid = $1",
                        &[&f.a.session.pid],
                    )
                    .await
                    .unwrap()
                    .get(0);
                if in_tx {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("expected A to hold an open transaction");
        match stop {
            Stop::Drop => drop(task),
            Stop::Cancel => {
                cancel.cancel();
                assert!(!timeout(Duration::from_secs(1), task).await.unwrap());
            }
            Stop::Deadline => {
                assert!(!timeout(SHORT, task).await.unwrap());
                assert!(start.elapsed() >= Duration::from_secs(2));
            }
            Stop::Shutdown => {
                f.hub.shutdown.cancel();
                assert!(!timeout(Duration::from_secs(1), task).await.unwrap());
            }
        }
        assert!(audit.checked.get());
        assert_eq!(audit.ended.get(), None);
        assert_eq!(audit.inner_result.get(), None);
        assert_eq!(audit.discarded.get(), 1);
    }
    f.replacement(b).await;
}

async fn case_failure_budget_cancel_late_and_discard(f: &mut Fixture, b: &mut Client) {
    let cancel = CancellationToken::new();
    let answer = f.vector.answer(false);

    // 1. Exhausted budget / predicate flip right after metadata skips Query 2
    //    and rolls back cleanly for pool reuse.
    let drop_mid = f.audit(Mode::DropPredicateAfterMeta);
    assert!(!f.run_guarded(&answer, &cancel, &drop_mid, false).await);
    assert_eq!(*drop_mid.meta.borrow(), Some((true, true, true)));
    assert!(drop_mid.rows.borrow().is_none());
    assert!(!drop_mid.before_return_hit.get());
    assert_eq!(drop_mid.inner_result.get(), Some(false));
    assert_eq!(drop_mid.ended.get(), Some(false));
    assert_eq!(drop_mid.discarded.get(), 0);
    f.reuse(b).await;

    // 2. Late-result denial: predicate flips after Query 1, Query 2, verify_history
    //    and fits all completed; inner check() itself returns Ok(false) before
    //    the owner's conjunction, and owner rolls back cleanly.
    let drop_late = f.audit(Mode::DropPredicateBeforeReturn);
    assert!(!f.run_guarded(&answer, &cancel, &drop_late, false).await);
    assert_eq!(*drop_late.meta.borrow(), Some((true, true, true)));
    assert_eq!(drop_late.rows.borrow().as_ref().unwrap().len(), 1);
    assert!(drop_late.before_return_hit.get());
    assert_eq!(drop_late.inner_result.get(), Some(false));
    assert_eq!(drop_late.ended.get(), Some(false));
    assert_eq!(drop_late.discarded.get(), 0);
    f.reuse(b).await;

    // 3. Query failures on both Query 2 (route_public_keys) and Query 1 (hub_meta)
    //    propagate exact SQLSTATE (55P03 lock_timeout and 57014 statement_timeout)
    //    to the transaction owner, which rolls back and reuses the session.
    {
        let btx = b.transaction().await.unwrap();
        btx.batch_execute("LOCK TABLE mailhub.route_public_keys IN ACCESS EXCLUSIVE MODE")
            .await
            .unwrap();
        for (mode, code) in [(Mode::Plain, "55P03"), (Mode::StatementTimeout, "57014")] {
            let audit = f.audit(mode);
            assert!(!f.run_guarded(&answer, &cancel, &audit, false).await);
            assert!(audit.settings_verified.get());
            assert_eq!(*audit.meta.borrow(), Some((true, true, true)));
            assert_eq!(audit.sqlstate.get(), Some(code));
            assert_eq!(audit.inner_result.get(), None);
            assert_eq!(audit.ended.get(), Some(false));
            assert_eq!(audit.discarded.get(), 0);
        }
        btx.rollback().await.unwrap();
        f.reuse(b).await;
    }
    {
        let btx = b.transaction().await.unwrap();
        btx.batch_execute("LOCK TABLE mailhub.hub_meta IN ACCESS EXCLUSIVE MODE")
            .await
            .unwrap();
        let audit = f.audit(Mode::Plain);
        assert!(!f.run_guarded(&answer, &cancel, &audit, false).await);
        assert!(audit.settings_verified.get());
        assert!(audit.meta.borrow().is_none());
        assert_eq!(audit.sqlstate.get(), Some("55P03"));
        assert_eq!(audit.inner_result.get(), None);
        assert_eq!(audit.ended.get(), Some(false));
        assert_eq!(audit.discarded.get(), 0);
        btx.rollback().await.unwrap();
        f.reuse(b).await;
    }

    // 4. Dropped future, cancelled work, exhausted 2s deadline and hub shutdown
    //    all detach and discard the uncertain session (Client Object::take = 1)
    //    instead of reusing it.
    for stop in [Stop::Drop, Stop::Cancel, Stop::Deadline] {
        let ok = f.audit(Mode::Plain);
        assert!(f.run_guarded(&answer, &cancel, &ok, false).await);
        assert_eq!(ok.inner_result.get(), Some(true));
        assert!(ok.before_return_hit.get());
        assert_eq!(ok.discarded.get(), 0);
        interrupt_paused(f, b, stop).await;
    }
    interrupt_paused(f, b, Stop::Shutdown).await;
}

enum Case {
    SingletonRotationAndVisibility,
    GuardedMetadata,
    MaskedShapesAndOverflow,
    SnapshotForeignAndMarker,
    AtomicRotationReplay,
    FailureBudgetCancelAndDiscard,
}

async fn run(case: Case) {
    let mut pg = Cluster::start();
    let url = timeout(
        Duration::from_secs(135),
        pg.pg.as_ref().unwrap().fresh_db("f4"),
    )
    .await
    .expect("setup deadline");
    let name = url.rsplit_once('/').unwrap().1;
    let suffix = name.strip_prefix("f4_").unwrap();
    assert!(suffix.len() == 12 && suffix.bytes().all(|x| x.is_ascii_hexdigit()));
    assert!(url == support::replace_db(&pg.pg.as_ref().unwrap().admin_url, name));
    timeout(Duration::from_secs(45), async {
        let (mut b, connection) = db::Db::pg_config(&url)
            .unwrap()
            .connect(NoTls)
            .await
            .unwrap();
        let mut driver = Driver(tokio::spawn(connection));
        let mut f = Fixture::setup(&mut pg, &url, name, &b).await;
        match case {
            Case::SingletonRotationAndVisibility => {
                case_singleton_rotation_and_role_visibility(&mut f, &b).await
            }
            Case::GuardedMetadata => case_guarded_metadata_compressed_and_large(&f, &b).await,
            Case::MaskedShapesAndOverflow => case_masked_shapes_foreign_and_overflow(&f, &b).await,
            Case::SnapshotForeignAndMarker => case_snapshot_foreign_and_bad_marker(&f, &b).await,
            Case::AtomicRotationReplay => {
                case_atomic_v1_to_v2_snapshot_and_stale_projections(&mut f, &mut b).await
            }
            Case::FailureBudgetCancelAndDiscard => {
                case_failure_budget_cancel_late_and_discard(&mut f, &mut b).await
            }
        }
        drop(f);
        drop(b);
        timeout(SHORT, &mut driver.0)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        pg.owned().expect("final cluster check");
    })
    .await
    .expect("F4 fixture deadline");
}

#[tokio::test]
#[ignore = "fresh isolated PostgreSQL under a guarded F4 runner"]
async fn singleton_rotation_and_role_visibility() {
    run(Case::SingletonRotationAndVisibility).await;
}

#[tokio::test]
#[ignore = "fresh isolated PostgreSQL under a guarded F4 runner"]
async fn guarded_metadata_compressed_and_large() {
    run(Case::GuardedMetadata).await;
}

#[tokio::test]
#[ignore = "fresh isolated PostgreSQL under a guarded F4 runner"]
async fn masked_shapes_foreign_witness_and_overflow_64_65_66() {
    run(Case::MaskedShapesAndOverflow).await;
}

#[tokio::test]
#[ignore = "fresh isolated PostgreSQL under a guarded F4 runner"]
async fn snapshot_foreign_key_and_bad_marker_isolation() {
    run(Case::SnapshotForeignAndMarker).await;
}

#[tokio::test]
#[ignore = "fresh isolated PostgreSQL under a guarded F4 runner"]
async fn atomic_v1_to_v2_snapshot_replay_and_stale_projection_refusal() {
    run(Case::AtomicRotationReplay).await;
}

#[tokio::test]
#[ignore = "fresh isolated PostgreSQL under a guarded F4 runner"]
async fn query_failure_budget_cancel_late_result_and_discard() {
    run(Case::FailureBudgetCancelAndDiscard).await;
}
