//! Offline controls. The fixture uses only a public rotation example,
//! deterministic header bytes, and caller-supplied snapshots.
use super::*;
use ed25519_dalek::VerifyingKey;
use http::HeaderValue;
use tokio_util::sync::CancellationToken;

const ID: &str = "95ab826a-1406-46a2-b5be-dfb138ae3d98";
const OTHER: &str = "95ab826a-1406-46a2-b5be-dfb138ae3d99";

fn at(seconds: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(seconds, 0).unwrap()
}

fn field() -> String {
    format!("mht1_{}", B64.encode([0u8; 32]))
}

fn headers(values: &[&str]) -> HeaderMap {
    let mut fields = HeaderMap::new();
    for value in values {
        fields.append(
            HEADER_NAME,
            HeaderValue::from_bytes(value.as_bytes()).unwrap(),
        );
    }
    fields
}

struct Example {
    headers: HeaderMap,
    admitted: AdmittedToken,
    member: TokenRecord,
    marker: Value,
    keys: Vec<Entry>,
    endorsement: Vec<u8>,
    answer: Value,
}

impl Example {
    fn new(rotated: bool) -> Self {
        let v: Value =
            serde_json::from_str(include_str!("../../../../docs/routing-wire-v1.json")).unwrap();
        let r = &v["rotation"];
        assert_eq!(r["input"][1], ID);
        let entry = |wire: Value| {
            let bytes: [u8; 32] = B64
                .decode(wire["public_key"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap();
            Entry {
                version: wire["version"].as_str().unwrap().to_owned(),
                key: VerifyingKey::from_bytes(&bytes).unwrap(),
                wire,
            }
        };
        let mut keys = vec![entry(json!({"version":"1","public_key":r["public_key"]}))];
        if rotated {
            keys.push(entry(json!({"version":"2","public_key":r["input"][4],
                "previous":"1","endorsement":r["signature"]})));
        }
        let tip = &keys.last().unwrap().wire;
        let answer = json!({
            "ok":true, "secure":true, "hub_id":ID, "features":["secure_hubs"],
            "token":{"valid":true,"kind":"member","id":"member-a"},
            "route_keys":keys.iter().map(|k| &k.wire).collect::<Vec<_>>(),
            "route_key":{"version":tip["version"],"public_key":tip["public_key"]},
        });
        Self {
            headers: headers(&[&field()]),
            admitted: AdmittedToken {
                id: "member-a".into(),
                kind: TokenKind::Member,
                label: "cached display".into(),
                cancel: CancellationToken::new(),
                expires_at: Some(at(101)),
            },
            member: TokenRecord {
                id: "member-a".into(),
                kind: TokenKind::Member,
                label: "different display".into(),
                expires_at: Some(at(101)),
                revoked_at: None,
            },
            marker: json!({"hub_id":ID,"root":sha256(keys[0].key.as_bytes())}),
            keys,
            endorsement: B64.decode(r["signature"].as_str().unwrap()).unwrap(),
            answer,
        }
    }

    fn probe(&self) -> Probe<'_> {
        Probe {
            private_mode: true,
            headers: &self.headers,
            loaded: &self.keys,
            shutdown: false,
            scope: Scope {
                request: Uuid::from_u128(7),
                policy_generation: 3,
                fixed_secure: true,
                instance: ID,
            },
            admitted: Some(&self.admitted),
        }
    }

    fn rows(&self) -> Vec<Row<'_>> {
        self.keys
            .iter()
            .enumerate()
            .map(|(i, entry)| Row {
                instance: ID,
                version: &entry.version,
                key: entry.key.as_bytes(),
                previous: (i > 0).then_some("1"),
                endorsement: (i > 0).then_some(self.endorsement.as_slice()),
                current: i + 1 == self.keys.len(),
            })
            .collect()
    }

    fn observation<'a>(&'a self, rows: &'a [Row<'a>]) -> Current<'a> {
        Current {
            scope: self.probe().scope,
            hash: SecretParam(sha256_bytes(&field())),
            member: &self.member,
            marker: &self.marker,
            rows,
        }
    }

    fn allows(&self, rows: &[Row<'_>]) -> bool {
        eligible(
            &self.probe(),
            Some(&self.observation(rows)),
            &self.answer,
            at(100),
        )
    }

    fn check(&self) -> bool {
        self.allows(&self.rows())
    }
}

#[test]
fn unique_canonical_field_only() {
    let good = field();
    let other = format!("mht1_{}", B64.encode([1u8; 32]));
    let mut f = Example::new(false);
    assert!(f.check());
    assert!(candidate(&headers(&[&other])).is_some());
    let (a, b) = (good.as_str(), other.as_str());
    for values in [
        &[][..],
        &[""],
        &[" "],
        &[a, a],
        &[a, b],
        &[b, a],
        &[a, ""],
        &["", a],
        &[b],
    ] {
        f.headers = headers(values);
        assert!(!f.check());
    }
    let mut bad_bits = good.clone();
    bad_bits.pop();
    bad_bits.push('B');
    for bad in [
        bad_bits,
        good.to_uppercase(),
        format!("{good}="),
        format!(" {good}"),
        format!("{good}\t"),
        format!("{good},{other}"),
        format!("{other}, {good}"),
        format!("mht1_{}+", "A".repeat(42)),
    ] {
        assert!(candidate(&headers(&[&bad])).is_none());
    }
    f.headers
        .insert(HEADER_NAME, HeaderValue::from_bytes(&[0xff]).unwrap());
    assert!(!f.check());
    f.headers = headers(&[&good]);
    f.headers.insert(
        header::SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_static("other"),
    );
    assert!(!f.check());
}

#[test]
fn supplied_authority_must_be_current_and_exact() {
    let mut f = Example::new(false);
    let rows = f.rows();
    let mut p = f.probe();
    let mut c = f.observation(&rows);
    assert!(eligible(&p, Some(&c), &f.answer, at(100)));
    assert!(!eligible(&p, None, &f.answer, at(100)));
    assert!(!eligible(&p, Some(&c), &f.answer, at(101)));
    assert!(!eligible(&p, Some(&c), &f.answer, at(102)));
    for case in 0..8 {
        p = f.probe();
        c = f.observation(&rows);
        match case {
            0 => p.private_mode = false,
            1 => p.admitted = None,
            2 => p.shutdown = true,
            3 => {
                p.scope.fixed_secure = false;
                c.scope = p.scope;
            }
            4 => c.scope.request = Uuid::from_u128(6),
            5 => c.scope.policy_generation += 1,
            6 => c.scope.instance = OTHER,
            7 => c.hash.0[0] ^= 1,
            _ => unreachable!(),
        }
        assert!(!eligible(&p, Some(&c), &f.answer, at(100)), "scope {case}");
    }
    f.member.expires_at = None;
    assert!(!f.check());
    f.admitted.expires_at = None;
    assert!(f.check());
    f.member.revoked_at = Some(at(99));
    assert!(!f.check());
    f.member.revoked_at = None;
    f.member.id = "member-b".into();
    assert!(!f.check());
    f.member.id = f.admitted.id.clone();
    f.member.kind = TokenKind::Operator;
    assert!(!f.check());
    f.admitted.kind = TokenKind::Operator;
    f.answer["token"]["kind"] = json!("operator");
    assert!(!f.check());
    let cancelled = Example::new(false);
    cancelled.admitted.cancel.cancel();
    assert!(!cancelled.check());
}

#[test]
fn singleton_and_rotation_match_marker_history_and_tip() {
    let mut f = Example::new(false);
    assert!(f.check());
    let mut rows = f.rows();
    rows[0].previous = Some("1");
    assert!(!f.allows(&rows));
    rows[0].previous = None;
    rows[0].endorsement = Some(&f.endorsement);
    assert!(!f.allows(&rows));
    f.marker = Value::Null;
    assert!(!f.check());
    let mut blank = Example::new(false);
    blank.keys.clear();
    blank.answer["route_keys"] = json!([]);
    blank.answer["route_key"] = Value::Null;
    assert!(!blank.check());

    let mut rotated = Example::new(true);
    assert!(rotated.check());
    rotated.marker["hub_id"] = json!(OTHER);
    assert!(!rotated.check());
    rotated.marker["hub_id"] = json!(ID);
    rotated.marker["root"] = json!(sha256(rotated.keys[1].key.as_bytes()));
    assert!(!rotated.check());
}

#[test]
fn foreign_malformed_or_inconsistent_rows_deny() {
    let f = Example::new(true);
    for case in 0..12 {
        let mut rows = f.rows();
        match case {
            0 => rows[0].instance = OTHER,
            1 => rows[1].instance = OTHER,
            2 => rows[0].current = true,
            3 => rows[1].current = false,
            4 => rows[1].key = &[0; 31],
            5 => rows[1].version = "02",
            6 => rows[1].previous = Some("2"),
            7 => rows[1].endorsement = None,
            8 => rows[1].endorsement = Some(&[0; 63]),
            9 => rows[1].previous = None,
            10 => rows.swap(0, 1),
            11 => {
                rows.pop();
            }
            _ => unreachable!(),
        }
        assert!(!f.allows(&rows), "row {case}");
    }
    // Corrupt the endorsement in all three views. Equality alone cannot
    // establish an endorsed rotation.
    let mut forged = Example::new(true);
    forged.endorsement[0] ^= 1;
    let wrong = json!(B64.encode(&forged.endorsement));
    forged.keys[1].wire["endorsement"] = wrong.clone();
    forged.answer["route_keys"][1]["endorsement"] = wrong;
    assert!(!forged.check());
}

#[test]
fn count_gate_refuses_the_overflow_witness() {
    // A cardinality boundary only. Never treat a repeated key as a valid
    // long chain, or truncate the witness to manufacture eligibility.
    let f = Example::new(false);
    let rows = [f.rows()[0]; 65];
    assert!(!bounded(&[], 0, 0));
    assert!(bounded(&rows[..1], 1, 1));
    assert!(bounded(&rows[..64], 64, 64));
    assert!(!bounded(&rows[..64], 63, 64));
    assert!(!bounded(&rows[..64], 64, 63));
    assert!(!bounded(&rows, 65, 65));
    assert!(!bounded(&rows, 64, 64));
    assert!(!f.allows(&rows));
}

#[test]
fn answer_requires_the_same_admitted_member_and_keys() {
    let mut f = Example::new(true);
    let baseline = f.answer.clone();
    for case in 0..10 {
        f.answer = baseline.clone();
        match case {
            0 => f.answer["ok"] = json!(false),
            1 => f.answer["secure"] = json!(false),
            2 => f.answer["door_redacted"] = json!(true),
            3 => f.answer["token"]["valid"] = json!(false),
            4 => f.answer["token"]["kind"] = json!("operator"),
            5 => f.answer["token"]["id"] = json!("member-b"),
            6 => f.answer["hub_id"] = json!(OTHER),
            7 => f.answer["route_keys"][0]["previous"] = Value::Null,
            8 => f.answer["route_key"]["version"] = json!("1"),
            9 => f.answer["route_key"] = f.answer["route_keys"][1].clone(),
            _ => unreachable!(),
        }
        assert!(!f.check(), "answer {case}");
    }
}

#[test]
fn compact_utf8_boundary_preserves_the_entire_answer() {
    let mut f = Example::new(true);
    let mut name = String::from("名😀\n\"\\\u{0001}");
    f.answer["name"] = json!(name);
    let width = serde_json::to_vec(&f.answer).unwrap().len();
    name.push_str(&"a".repeat(65_536 - width));
    for expected in [65_536, 65_537] {
        f.answer["name"] = json!(name);
        let bytes = serde_json::to_vec(&f.answer).unwrap();
        assert_eq!(bytes.len(), expected);
        assert_eq!(f.check(), expected == 65_536);
        assert_eq!(serde_json::to_vec(&f.answer).unwrap(), bytes);
        name.push('b');
    }
}
