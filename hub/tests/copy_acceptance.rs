//! Direct acceptance only. No live network, feature advertisement or relay.
#![cfg(feature = "copy-test")]
mod support;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use ed25519_dalek::{Signature, VerifyingKey};
use mailhub::{db, Hub};
use orgtree_mailhub_routing::wire::{canonical, sha256, Content};
use serde_json::{json, Value};
use std::sync::Arc;
use support::{feeds::*, *};
async fn owner(h: &Hub, a: &Id) -> String {
    let c = h.db.get().await.unwrap();
    let row = db::query_one(
        &c,
        "SELECT fingerprint FROM identities WHERE slug=$1",
        &[&a.0],
    )
    .await
    .unwrap();
    mailhub::api::pictures::owner_token(&a.0, row.get(0))
}
async fn send_copy(h: &Arc<Hub>, a: &Id, v: Value) -> Resp {
    Call::new("POST", "/api/send")
        .auth(pair(&a.0, &a.1))
        .json(v)
        .send(h)
        .await
}
const SENT: &str = "2026-12-20T10:26:00.000Z";
#[tokio::test]
async fn signed_fact_is_stable_scoped_and_replayable() {
    let (_pg, _url, h) = feed_hub("copyfact", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let from = owner(&h, &a).await;
    let to = owner(&h, &b).await;
    let mut packet = json!({"id":"logical-1","to":b.0,"sent_at":SENT,"body":"test","copy":{
        "v":1,"conversation":"main","from_owner":from,"to_owner":to,"generation":"1","intended_legs":1
    }});
    let mut content = Content {
        from_owner: &from,
        to_owner: &to,
        conversation: "main",
        id: "logical-1",
        kind: None,
        sent_at: SENT,
        thread_id: None,
        reply_to: None,
        meta: &Value::Null,
        body_sha256: &sha256(b"test"),
        files: &[],
    };
    packet["copy"]["content_digest"] = json!(content.digest().unwrap());
    let r = send_copy(&h, &a, packet.clone()).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let result = r.json();
    let facts = &result["route_facts"];
    assert_eq!(facts["settled"], true);
    let f = &facts["facts"][0];
    assert_eq!(f["hub_id"], h.hub_id);
    assert_eq!(f["accepted_at"], result["received_at"]);
    let health = Call::new("GET", "/healthz").send(&h).await.json();
    let key = VerifyingKey::from_bytes(
        &B64.decode(health["route_key"]["public_key"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap(),
    )
    .unwrap();
    let signed = canonical(&json!([
        "mailhub/fact/v1",
        h.hub_id,
        f["name"],
        "logical-1",
        from,
        to,
        content.digest().unwrap(),
        result["received_at"],
        "1"
    ]))
    .unwrap();
    key.verify_strict(
        &signed,
        &Signature::from_slice(&B64.decode(f["signature"].as_str().unwrap()).unwrap()).unwrap(),
    )
    .unwrap();
    let retry = send_copy(&h, &a, packet.clone()).await.json();
    assert_eq!(retry["duplicate"], true);
    assert_eq!(retry["route_facts"], *facts);
    let history = Call::new("GET", &format!("/api/history?with={}", a.0))
        .auth(pair(&b.0, &b.1))
        .send(&h)
        .await
        .json();
    assert_eq!(history["messages"][0]["route_facts"], *facts);
    let mut changed = packet.clone();
    changed["body"] = json!("other");
    assert_eq!(send_copy(&h, &a, changed.clone()).await.code(), 422);
    let hash = sha256(b"other");
    content.body_sha256 = &hash;
    changed["copy"]["content_digest"] = json!(content.digest().unwrap());
    assert_eq!(send_copy(&h, &a, changed).await.code(), 409);
    let unsigned = packet.as_object_mut().unwrap();
    unsigned.remove("copy");
    assert_eq!(send_copy(&h, &a, packet).await.code(), 409);
}
