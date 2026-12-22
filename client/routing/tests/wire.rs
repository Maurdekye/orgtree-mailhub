use orgtree_mailhub_routing::wire::{canonical, file_name, parse_unique, sha256, Content, FileDigest};
use serde_json::{json, Value};

#[test]
fn wire_fixtures() {
    let v = parse_unique(include_bytes!("../../../docs/routing-wire-v1.json")).unwrap();
    for case in [&v, &v["controls"], &v["fact"], &v["rotation"]] {
        let bytes = canonical(&case["input"]).unwrap();
        assert_eq!(bytes, case["canonical"].as_str().unwrap().as_bytes());
        assert_eq!(parse_unique(&bytes).unwrap(), case["input"]);
    }
    for case in [&v, &v["controls"]] {
        let input = &case["input"];
        let body = sha256(v["body"].as_str().unwrap().as_bytes());
        let file = sha256(b"abc");
        let files = [FileDigest {
            name: input[11][0][0].as_str().unwrap(),
            bytes: 3,
            sha256: &file,
        }];
        let mut content = Content {
            from_owner: v["viewer"].as_str().unwrap(),
            to_owner: v["owner"].as_str().unwrap(),
            conversation: input[3].as_str().unwrap(),
            id: "m1",
            kind: Some("message"),
            sent_at: "2026-12-20T00:00:00Z",
            thread_id: None,
            reply_to: Some("m0"),
            meta: &input[9],
            body_sha256: &body,
            files: &files,
        };
        assert_eq!(content.digest().unwrap(), case["content_digest"]);
        for invalid in [".", "..", "bad/id", "a%2Fb"] {
            content.id = invalid;
            assert!(content.digest().is_err());
        }
        content.id = "m1";
        content.meta = &Value::Null;
        assert_ne!(content.digest().unwrap(), case["content_digest"]);
        content.thread_id = Some("opaque");
        assert_eq!(content.digest().is_err(), content.conversation != "main");
        content.body_sha256 = "not a hash";
        assert!(content.digest().is_err());
    }
}

#[test]
fn route_id_and_settlement_vectors() {
    use orgtree_mailhub_routing::{
        settlement::{Manifest, Rejection},
        wire::valid_route_id,
    };
    use std::{collections::BTreeMap, num::NonZeroU64};
    let vectors = parse_unique(include_bytes!("../../../docs/routing-settlement-v1.json")).unwrap();
    for (key, expected) in [("allowed_ids", true), ("rejected_ids", false)] {
        for id in vectors[key].as_array().unwrap() {
            assert_eq!(valid_route_id(id.as_str().unwrap()), expected);
        }
    }
    assert!(valid_route_id(&"a".repeat(128)));
    assert!(!valid_route_id(&"a".repeat(129)));
    let facts = |ids: &Value| -> BTreeMap<String, u8> {
        ids.as_array()
            .unwrap()
            .iter()
            .map(|id| (id.as_str().unwrap().to_owned(), 1))
            .collect()
    };
    for row in vectors["cases"].as_array().unwrap() {
        let generation = |k: &str| NonZeroU64::new(row[k].as_u64().unwrap()).unwrap();
        let sealed = row.get("sealed").map(facts);
        let state = Manifest {
            generation: generation("generation"),
            sealed: sealed.as_ref(),
        };
        let next = generation("next");
        let result = match row["op"].as_str().unwrap() {
            "send" => state.dispatch(next),
            "publish" => state.publish(
                next,
                &facts(&row["facts"]),
                row["settled"].as_bool().unwrap(),
                row["unresolved"] == true,
            ),
            _ => panic!("unknown operation"),
        };
        let code = match result {
            Ok(()) => "ok",
            Err(Rejection::StaleGeneration) => "stale_generation",
            Err(Rejection::CopyConflict) => "copy_conflict",
            Err(Rejection::Unresolved) => "unresolved",
        };
        assert_eq!(code, row["expected"], "{}", row["name"]);
        if row.get("outcomes").is_some() {
            let mut changed = facts(&row["facts"]);
            changed.insert("A".to_owned(), 2);
            assert_eq!(
                state.publish(next, &changed, true, false),
                Err(Rejection::CopyConflict)
            );
            assert_eq!(state.dispatch(next), Err(Rejection::CopyConflict));
        }
    }
}

#[test]
fn rejects_duplicate_keys_at_any_depth_even_escaped() {
    for raw in [
        r#"{"copy":{},"\u0063opy":null}"#,
        r#"{"meta":{"q":[{"x":1,"x":2}]}}"#,
        r#"{"a":1}{}"#,
    ] {
        assert!(parse_unique(raw.as_bytes()).is_err());
    }
    assert!(parse_unique(br#"[{"k":1},{"k":1}]"#).is_ok());
}

#[test]
fn canonical_limits_and_sorting() {
    for bad in [
        json!({"v":[1.2]}),
        json!(9007199254740992_u64),
        json!(-9007199254740992_i64),
        json!("bad\0text"),
        json!({"\0":0}),
    ] {
        assert!(canonical(&bad).is_err());
    }
    assert_eq!(
        canonical(&json!({"z":-9007199254740991_i64,"a":9007199254740991_u64})).unwrap(),
        br#"{"a":9007199254740991,"z":-9007199254740991}"#
    );
}

#[test]
fn a_file_name_is_stored_unchanged_on_every_hub() {
    let long = "ö".repeat(300);
    for (given, want) in [
        ("report.pdf", "report.pdf"),
        (" two words.txt ", "two words.txt"),
        ("a/b\\c.txt", "c.txt"),
        ("C:\\tmp\\x.txt", "x.txt"),
        ("c:d: e.txt", "e.txt"),
        ("12:30.txt", "12:30.txt"),
        ("a\0b.txt", "ab.txt"),
        ("dir/", "file"),
        ("", "file"),
        (".", "."),
        (long.as_str(), &long[..510]),
    ] {
        let name = file_name(given);
        assert_eq!(name, want, "{given:?}");
        assert_eq!(file_name(&name), name, "settled at once");
    }
}
