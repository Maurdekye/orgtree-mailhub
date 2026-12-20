use orgtree_mailhub_routing::wire::{canonical, parse_unique, sha256, Content, FileDigest};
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
        content.meta = &Value::Null;
        assert_ne!(content.digest().unwrap(), case["content_digest"]);
        content.thread_id = Some("opaque");
        assert_eq!(content.digest().is_err(), content.conversation != "main");
        content.body_sha256 = "not a hash";
        assert!(content.digest().is_err());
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
