//! Retire `kind="request"` (Mail hub 2.10.0, docket
//! `retire-the-request-message-kind-mail-hub-rejects`):
//! - `POST /api/send` and `POST /api/threads/send` reject `kind="request"` with HTTP 400
//!   and `"kind \"request\" is no longer supported; send it as a message"`, storing nothing.
//! - `kind="message"`, `kind="question"`, and omitted `kind` continue to succeed on both endpoints.
//! - Pre-existing stored rows with `kind="request"` remain untouched and are served unchanged
//!   via poll, sync, and history.
//!
//!     HUB_TEST_PG=<folder> cargo test --test retire_request -- --nocapture

mod support;

use std::sync::Arc;

use mailhub::Hub;
use serde_json::{json, Value};
use support::*;

const EXPECTED_ERROR: &str = "kind \"request\" is no longer supported; send it as a message";

type Id = (String, String);

async fn register(hub: &Arc<Hub>, name: &str) -> Id {
    let id = (format!("{name}.retire.{}", token_hex3()), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&id.0, &id.1))
        .json(json!({ "slug": id.0, "org_name": name, "username": "retire", "kind": "person" }))
        .send(hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    id
}

#[tokio::test]
async fn send_and_thread_send_reject_request_kind_and_preserve_historical_rows() {
    let pg = TestPg::start();
    let url = pg.fresh_db("hubretirereq").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-retire-req-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, &[]).await;

    let (ann, bob) = (register(&hub, "ann").await, register(&hub, "bob").await);

    // Create a thread between ann and bob so we can exercise POST /api/threads/send.
    let cr = Call::new("POST", "/api/threads")
        .auth(pair(&ann.0, &ann.1))
        .json(json!({ "with": bob.0, "thread": "release-check" }))
        .send(&hub)
        .await;
    assert_eq!(cr.code(), 200, "{}", cr.text());

    // 1. POST /api/send with kind="request" -> 400 with exact refusal detail.
    let r_main = Call::new("POST", "/api/send")
        .auth(pair(&ann.0, &ann.1))
        .json(json!({ "id": "req-main-1", "to": bob.0, "kind": "request", "body": "old kind" }))
        .send(&hub)
        .await;
    assert_eq!(r_main.code(), 400, "POST /api/send must reject kind=request with 400, got {}: {}", r_main.code(), r_main.text());
    assert_eq!(r_main.json()["detail"], json!(EXPECTED_ERROR));

    // 2. POST /api/threads/send with kind="request" -> 400 with exact refusal detail.
    let r_thread = Call::new("POST", "/api/threads/send")
        .auth(pair(&ann.0, &ann.1))
        .json(json!({ "id": "req-thread-1", "to": bob.0, "thread_id": "release-check", "kind": "request", "body": "old kind in thread" }))
        .send(&hub)
        .await;
    assert_eq!(r_thread.code(), 400, "POST /api/threads/send must reject kind=request with 400, got {}: {}", r_thread.code(), r_thread.text());
    assert_eq!(r_thread.json()["detail"], json!(EXPECTED_ERROR));

    // 3. Allowed kinds ("message", "question", omitted) succeed on both endpoints.
    for (id, kind) in [("ok-msg", Some("message")), ("ok-q", Some("question")), ("ok-none", None)] {
        let mut payload = json!({ "id": id, "to": bob.0, "body": format!("main {id}") });
        if let Some(k) = kind {
            payload["kind"] = json!(k);
        }
        let r = Call::new("POST", "/api/send").auth(pair(&ann.0, &ann.1)).json(payload).send(&hub).await;
        assert_eq!(r.code(), 200, "{id}: {}", r.text());
    }
    for (id, kind) in [("ok-t-msg", Some("message")), ("ok-t-q", Some("question")), ("ok-t-none", None)] {
        let mut payload = json!({ "id": id, "to": bob.0, "thread_id": "release-check", "body": format!("thread {id}") });
        if let Some(k) = kind {
            payload["kind"] = json!(k);
        }
        let r = Call::new("POST", "/api/threads/send").auth(pair(&ann.0, &ann.1)).json(payload).send(&hub).await;
        assert_eq!(r.code(), 200, "{id}: {}", r.text());
    }

    // 4. Historical stored kind="request" row (simulating pre-2.10.0 DB state) is served unchanged.
    let hist_seed = Call::new("POST", "/api/send")
        .auth(pair(&ann.0, &ann.1))
        .json(json!({ "id": "hist-req-1", "to": bob.0, "kind": "message", "body": "historical request" }))
        .send(&hub)
        .await;
    assert_eq!(hist_seed.code(), 200, "{}", hist_seed.text());
    let db_conn = hub.db.get().await.unwrap();
    db_conn.execute("UPDATE messages SET kind = 'request' WHERE id = 'hist-req-1'", &[]).await.unwrap();
    drop(db_conn);

    // Verify rejected sends were NOT stored and historical row IS served unchanged in history, sync, and poll.
    let hist = Call::new("GET", &format!("/api/history?with={}", ann.0))
        .auth(pair(&bob.0, &bob.1))
        .send(&hub)
        .await;
    assert_eq!(hist.code(), 200, "{}", hist.text());
    let hist_msgs = hist.json()["messages"].as_array().unwrap().clone();
    let hist_ids: Vec<&str> = hist_msgs.iter().map(|m| m["id"].as_str().unwrap()).collect();
    assert!(!hist_ids.contains(&"req-main-1"), "rejected /api/send must not be stored");
    assert!(!hist_ids.contains(&"req-thread-1"), "rejected /api/threads/send must not be stored");
    let hist_row = hist_msgs.iter().find(|m| m["id"] == "hist-req-1").expect("historical row present in history");
    assert_eq!(hist_row["kind"], json!("request"), "historical stored kind=request must be served unchanged");

    let sync = Call::new("POST", "/api/sync")
        .auth(pair(&bob.0, &bob.1))
        .json(json!({ "device_id": "bob-dev", "cursor": Value::Null, "wait": 0, "threads": "" }))
        .send(&hub)
        .await;
    assert_eq!(sync.code(), 200, "{}", sync.text());
    let sync_changes = sync.json()["changes"].as_array().unwrap().clone();
    let sync_hist = sync_changes
        .iter()
        .filter_map(|c| c.get("message"))
        .find(|m| m["id"] == "hist-req-1")
        .expect("historical row present in sync");
    assert_eq!(sync_hist["kind"], json!("request"));
    assert!(
        !sync_changes.iter().filter_map(|c| c.get("message")).any(|m| m["id"] == "req-main-1" || m["id"] == "req-thread-1"),
        "rejected sends must not appear in sync"
    );

    let poll = Call::new("POST", "/api/poll?wait=0")
        .auth(pair(&bob.0, &bob.1))
        .send(&hub)
        .await;
    assert_eq!(poll.code(), 200, "{}", poll.text());
    let poll_msgs = poll.json()["messages"].as_array().unwrap().clone();
    let poll_hist = poll_msgs.iter().find(|m| m["id"] == "hist-req-1").expect("historical row present in poll");
    assert_eq!(poll_hist["kind"], json!("request"));

    let _ = std::fs::remove_dir_all(&data);
}
