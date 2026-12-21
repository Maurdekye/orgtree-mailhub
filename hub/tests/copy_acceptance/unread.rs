//! Private v1 membership fixture. The message box stays authoritative.
use super::*;
const PATH: &str = "/api/unread-membership";
async fn request(h: &Arc<Hub>, a: &Id, b: &Id) -> Value {
    let sync = post(h, b, "/api/sync", json!({"device_id":"reader","wait":0})).await;
    json!({"hub_id":h.hub_id,"slug":b.0,"to_owner":owner(h,b).await,"with":a.0,"from_owner":owner(h,a).await,
        "thread":null,"thread_ref":null,"sync_cursor":sync["cursor"],"limit":2,"after":null})
}
async fn assert_status(h: &Arc<Hub>, b: &Id, q: &Value, code: u16) {
    let r = Call::new("POST", PATH)
        .auth(credentials(b))
        .json(q.clone())
        .send(h)
        .await;
    assert_eq!(r.code(), code, "{}", r.text());
    if code == 409 {
        assert_eq!(r.json(), json!({"reset":true}));
    }
}
async fn seed(h: &Arc<Hub>, a: &Id, b: &Id) {
    post(
        h,
        a,
        "/api/send",
        json!({"id":"legacy-1","to":b.0,"body":"legacy"}),
    )
    .await;
    for id in ["msg_a", "msg_b"] {
        post(
            h,
            a,
            "/api/send",
            inline(id, &owner(h, a).await, &owner(h, b).await, b, None),
        )
        .await;
    }
}
async fn snapshot(h: &Hub, b: &Id) -> Value {
    let c = h.db.get().await.unwrap();
    db::query_one(
        &c,
        "SELECT jsonb_build_array(
       (SELECT jsonb_agg(to_jsonb(m) ORDER BY n) FROM messages m WHERE to_slug=$1),
       (SELECT to_jsonb(h) FROM mailbox_heads h WHERE slug=$1),
       (SELECT jsonb_agg(to_jsonb(d) ORDER BY device_id) FROM devices d WHERE slug=$1))",
        &[&b.0],
    )
    .await
    .unwrap()
    .get(0)
}
#[tokio::test]
async fn partitions_including_newest_are_bounded_and_read_only() {
    let (_pg, _, h) = feed_hub("unreadpages", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    seed(&h, &a, &b).await;
    let mut q = request(&h, &a, &b).await;
    let before = snapshot(&h, &b).await;
    let first = post(&h, &b, PATH, q.clone()).await;
    assert_eq!(first["legacy_ids"], json!(["legacy-1"]));
    assert_eq!(first["routed"][0]["id"], "msg_a");
    assert_eq!(first["routed"].as_array().unwrap().len(), 1);
    assert_eq!(
        first["routed"][0]["content_digest"],
        inline(
            "msg_a",
            q["from_owner"].as_str().unwrap(),
            q["to_owner"].as_str().unwrap(),
            &b,
            None
        )["copy"]["content_digest"]
    );
    assert_eq!(first.as_object().unwrap().len(), 13);
    let after = first["after"].as_str().unwrap();
    assert!(after.len() <= 2048);
    q["after"] = json!(after);
    let last = post(&h, &b, PATH, q.clone()).await;
    assert_eq!(last["routed"][0]["id"], "msg_b");
    assert_eq!(last["legacy_ids"], json!([]));
    assert!(last["after"].is_null());
    for field in ["retention_epoch", "mail_seq", "sync_cursor"] {
        assert_eq!(last[field], first[field]);
    }
    assert_eq!(post(&h, &b, PATH, q.clone()).await, last);
    assert_eq!(before, snapshot(&h, &b).await);
    for (key, v, status) in [
        ("limit", json!(201), 422),
        ("limit", json!(1), 409),
        ("to_owner", json!("a".repeat(64)), 409),
        ("hub_id", json!(uuid::Uuid::new_v4().to_string()), 409),
        ("after", json!("a".repeat(2049)), 422),
        ("sync_cursor", json!("bad"), 422),
    ] {
        let mut changed = q.clone();
        changed[key] = v;
        assert_status(&h, &b, &changed, status).await;
    }
    assert_eq!(
        Call::new("POST", PATH)
            .json(q.clone())
            .send(&h)
            .await
            .code(),
        401
    );
    assert_status(&h, &a, &q, 409).await;
    let receipt = post(
        &h,
        &b,
        "/api/receipts",
        json!({"receipts":[{"id":"msg_a","state":"seen","at":SENT}]}),
    )
    .await;
    assert_eq!(receipt["recorded"], 1);
    assert_status(&h, &b, &q, 409).await;
    let mut q = request(&h, &a, &b).await;
    q["limit"] = json!(1);
    q["after"] = post(&h, &b, PATH, q.clone()).await["after"].clone();
    assert!(q["after"].is_string());
    post(&h, &a, "/api/messages/msg_b/cancel", json!({})).await;
    assert_status(&h, &b, &q, 409).await;
}
#[tokio::test]
async fn sweep_invalidates_without_moving_mail_head() {
    let (_pg, _, h) = feed_hub("unreadsweep", &[("HUB_RETENTION_DAYS", "1")]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    seed(&h, &a, &b).await;
    let mut q = request(&h, &a, &b).await;
    let page = post(&h, &b, PATH, q.clone()).await;
    q["after"] = page["after"].clone();
    let c = h.db.get().await.unwrap();
    db::execute(
        &c,
        "UPDATE messages SET received_at=now()-interval '2 days' WHERE id='msg_b'",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(mailhub::sweep::run_once(&h).await.unwrap().messages, 1);
    assert_status(&h, &b, &q, 409).await;
    q["after"] = Value::Null;
    let fresh = post(&h, &b, PATH, q).await;
    assert_eq!(fresh["mail_seq"], page["mail_seq"]);
    assert_ne!(fresh["retention_epoch"], page["retention_epoch"]);
    assert!(fresh["after"].is_null());
}
#[tokio::test]
async fn same_name_replacement_cannot_reclassify_signed_unread() {
    let (_pg, _, h) = feed_hub("unreadnamed", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let t = post(
        &h,
        &a,
        "/api/threads",
        json!({"with":b.0,"thread":"review"}),
    )
    .await;
    let old = t["thread"]["id"].clone();
    for id in ["msg_b", "msg_c"] {
        let mut v = inline(
            id,
            &owner(&h, &a).await,
            &owner(&h, &b).await,
            &b,
            Some("review"),
        );
        v["thread_ref"] = old.clone();
        post(&h, &a, "/api/threads/send", v).await;
    }
    let mut q = request(&h, &a, &b).await;
    let main = post(&h, &b, PATH, q.clone()).await;
    assert_eq!(main["routed"], json!([]));
    q["thread"] = json!("review");
    q["thread_ref"] = old.clone();
    let page = post(&h, &b, PATH, q.clone()).await;
    assert_eq!(page["routed"].as_array().unwrap().len(), 2);
    q["limit"] = json!(1);
    q["after"] = post(&h, &b, PATH, q.clone()).await["after"].clone();
    assert!(q["after"].is_string());
    let replacement = replace(&h, &a).await;
    let fresh = post(
        &h,
        &replacement,
        "/api/threads",
        json!({"with":b.0,"thread":"review"}),
    )
    .await;
    assert_ne!(fresh["thread"]["id"], old);
    assert_status(&h, &b, &q, 409).await;
    // The recipient still reads that mail, as main mail. One contact's new
    // registration must never stop the recipient's whole sync or history.
    let sync = post(&h, &b, "/api/sync", json!({"device_id":"late","wait":0})).await;
    let hist = Call::new("GET", &format!("/api/history?with={}", a.0))
        .auth(pair(&b.0, &b.1)).send(&h).await;
    assert_eq!(hist.code(), 200, "{}", hist.text());
    for v in [&sync, &hist.json()] {
        let v = v.to_string();
        assert!(v.contains("msg_b") && v.contains("msg_c"), "{v}");
        assert!(!v.contains("route_facts") && !v.contains("thread_ref"), "{v}");
    }
    let mut newq = request(&h, &replacement, &b).await;
    assert_status(&h, &b, &newq, 409).await;
    newq["thread"] = json!("review");
    newq["thread_ref"] = old;
    assert_status(&h, &b, &newq, 409).await;
    newq["thread_ref"] = fresh["thread"]["id"].clone();
    let empty = post(&h, &b, PATH, newq).await;
    assert_ne!(empty["retention_epoch"], main["retention_epoch"]);
    assert_eq!(empty["routed"], json!([]));
    assert_eq!(empty["legacy_ids"], json!([]));
}
