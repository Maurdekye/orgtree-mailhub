//! JSON-only compatibility controls. Never contact a hub.
use mailhub_client::{
    AttachmentMeta, Envelope, PollBatch, SyncChange, UploadStatus, UploadedAttachment,
};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};

const EMPTY: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const X: &str = "2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881";

fn round<T: DeserializeOwned + Serialize>(v: &Value) -> Value {
    serde_json::to_value(serde_json::from_value::<T>(v.clone()).unwrap()).unwrap()
}

fn envelope(files: Value) -> Value {
    json!({"id":"m","from":"a","to":"b","body":"","received_at":"2026-12-20T00:00:00Z","attachments":files})
}

#[test]
fn legacy_and_null_are_absent() {
    let file = json!({"id":"a","name":"file","bytes":1});
    assert_eq!(round::<AttachmentMeta>(&file), file);
    assert_eq!(
        round::<UploadedAttachment>(&json!({"id":"a","bytes":1})),
        json!({"id":"a","bytes":1,"name":null})
    );
    let old =
        json!({"id":"a","bytes":1,"offset":1,"complete":true,"name":"file","expires_at":null});
    assert_eq!(round::<UploadStatus>(&old), old);
    let mut null = old.clone();
    null["sha256"] = Value::Null;
    assert_eq!(round::<UploadStatus>(&null), old);
    let legacy = round::<Envelope>(&envelope(json!([file])));
    assert_eq!(legacy["attachments"][0], file);
    assert!(legacy.get("body_sha256").is_none());
}

#[test]
fn finalized_raw_forward_and_recovered_status() {
    let file = json!({"id":"handle","name":"r\u{e9}sum\u{e9}.ogg","bytes":1,"sha256":X});
    assert_eq!(round::<UploadedAttachment>(&file), file);
    let mut forwarded = file.clone();
    forwarded["id"] = json!("other");
    assert_eq!(round::<UploadedAttachment>(&forwarded), forwarded);
    for (size, hash) in [(1, X), (0, EMPTY)] {
        let v = json!({"id":"a","name":"file","bytes":size,"offset":size,"complete":true,"sha256":hash});
        let status = round::<UploadStatus>(&v);
        assert_eq!(status["sha256"], hash);
        assert_eq!(status["name"], "file");
        assert_eq!(status["offset"], size);
    }
}

#[test]
fn invalid_extension_does_not_poison_v2_mail() {
    for bad in [
        Value::Null,
        json!(""),
        json!(X.to_uppercase()),
        json!(&X[..63]),
        json!(format!("{X}0")),
        json!("g".repeat(64)),
        json!([X]),
        json!({"sha256":X}),
        json!(1),
    ] {
        let mut v = json!({"id":"a","name":"x","bytes":1,"sha256":bad});
        assert!(round::<AttachmentMeta>(&v).get("sha256").is_none());
        assert!(round::<UploadedAttachment>(&v).get("sha256").is_none());
        let m = round::<Envelope>(&envelope(json!([v])));
        assert_eq!(m["attachments"][0], json!({"id":"a","name":"x","bytes":1}));
        v["offset"] = json!(1);
        v["complete"] = json!(true);
        assert!(round::<UploadStatus>(&v).get("sha256").is_none());
    }
}

#[test]
fn partial_or_inconsistent_offsets_never_grant_a_digest() {
    for (complete, offset) in [(false, 0), (false, 1), (true, 0), (true, 2)] {
        let v =
            json!({"id":"a","name":"x","bytes":1,"sha256":X,"complete":complete,"offset":offset});
        let r = round::<UploadStatus>(&v);
        assert!(r.get("sha256").is_none());
        assert_eq!(r["offset"], offset);
        assert_eq!(r["complete"], complete);
    }
}

#[test]
fn sync_and_poll_preserve_repeated_descriptors_and_body_length() {
    let x = json!({"id":"a","name":"x","bytes":1,"sha256":X});
    let y = json!({"id":"b","name":"file","bytes":0,"sha256":EMPTY});
    let files = json!([x, y, x]);
    let mut v = envelope(files.clone());
    v["body"] = json!("x".repeat(20000));
    v["body_bytes"] = json!(65540);
    let SyncChange::Message(m) =
        serde_json::from_value(json!({"type":"message","message":v})).unwrap()
    else {
        panic!("expected message")
    };
    assert_eq!(m.body_bytes, Some(65540));
    assert_eq!(serde_json::to_value(&m.attachments).unwrap(), files);
    let p: PollBatch = serde_json::from_value(json!({"name":"hub","messages":[v]})).unwrap();
    assert_eq!(p.messages.as_slice(), std::slice::from_ref(m.as_ref()));
}

#[test]
fn stored_names_and_complete_uploads_only() {
    let mut v = json!({"id":"here","bytes":1,"sha256":X});
    let unnamed: UploadedAttachment = serde_json::from_value(v.clone()).unwrap();
    assert!(unnamed.file_digest().is_none());
    for name in ["", "a\0b"] {
        v["name"] = json!(name);
        let file: AttachmentMeta = serde_json::from_value(v.clone()).unwrap();
        assert!(file.file_digest().is_none());
    }
    v["name"] = json!("Stored Name");
    let file: UploadedAttachment = serde_json::from_value(v.clone()).unwrap();
    let f = file.file_digest().unwrap();
    assert_eq!((f.name, f.bytes, f.sha256), ("Stored Name", 1, X));
    v["offset"] = json!(1);
    v["complete"] = json!(true);
    let mut status: UploadStatus = serde_json::from_str(&v.to_string()).unwrap();
    let f = status.file_digest().unwrap();
    assert_eq!((f.name, f.bytes, f.sha256), ("Stored Name", 1, X));
    status.complete = false;
    assert!(status.file_digest().is_none());
    v["bytes"] = json!(1u64 << 53);
    let unsafe_size: AttachmentMeta = serde_json::from_value(v).unwrap();
    assert!(unsafe_size.file_digest().is_none());
}

#[test]
fn body_uses_full_utf8_bytes_or_defers() {
    let mut m: Envelope = serde_json::from_value(envelope(json!([]))).unwrap();
    assert_eq!(m.body_sha256(None).as_deref(), Some(EMPTY));
    assert!(m.body_sha256(Some(b"x")).is_none());
    m.body = "a\0b".into();
    assert!(m.body_sha256(None).is_none());
    m.body = "x".repeat(20000);
    let text = format!("{}\u{1f600}z", "x".repeat(65535));
    m.body_bytes = Some(65540);
    assert!(m.body_sha256(None).is_none());
    assert!(m.body_sha256(Some(m.body.as_bytes())).is_none());
    assert_eq!(
        m.body_sha256(Some(text.as_bytes())).unwrap(),
        mailhub_client::routing::wire::sha256(text.as_bytes())
    );
    m.body_bytes = Some(1);
    assert!(m.body_sha256(Some(&[0xff])).is_none());
    assert!(m.body_sha256(Some(&[0])).is_none());
}

#[test]
fn canonical_vector_is_independent_of_the_local_locator() {
    use mailhub_client::routing::wire::Content;
    let fixture: Value =
        serde_json::from_str(include_str!("../../docs/routing-wire-v1.json")).unwrap();
    let input = &fixture["input"];
    let file = &input[11][0];
    for local in ["left", "right"] {
        let mut raw =
            envelope(json!([{"id":local,"name":file[0],"bytes":file[1],"sha256":file[2]}]));
        raw["body"] = fixture["body"].clone();
        let m: Envelope = serde_json::from_value(raw).unwrap();
        let body = m.body_sha256(None).unwrap();
        assert_eq!(body, input[10]);
        let files = m
            .attachments
            .iter()
            .map(AttachmentMeta::file_digest)
            .collect::<Option<Vec<_>>>()
            .unwrap();
        let c = Content {
            from_owner: input[1].as_str().unwrap(),
            to_owner: input[2].as_str().unwrap(),
            conversation: "main",
            id: "m1",
            kind: Some("message"),
            sent_at: input[6].as_str().unwrap(),
            thread_id: None,
            reply_to: Some("m0"),
            meta: &input[9],
            body_sha256: &body,
            files: &files,
        };
        assert_eq!(c.digest().unwrap(), fixture["content_digest"]);
    }
}
