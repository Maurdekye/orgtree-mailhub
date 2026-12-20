//! Cancel sending an unread message (Mail hub 2.9.0, feature `cancel_send`;
//! schema 22; docket cancel-sending-a-message-until-it-is-read-mail-h).
//!
//! User rulings 2026-12-06 (m1bfb0bfa0d89, m31895bdefcf9):
//! - Only up until unread may a message be cancelled, otherwise it is
//!   permanently delivered; if cancel races delivery/read, the race resolves
//!   atomically and a lost cancel is refused with the reason.
//! - "nothing left behind, as though it was never sent": no placeholder on
//!   either side; the row, files and pending translation go, sync emits
//!   `{"type":"deleted"}`, chat preview falls back and unread drops.
//! - With Read receipts OFF on the recipient (`read_receipts: false` on the
//!   `delivered` receipt), the cancel window ends at delivery (`delivered_at`,
//!   "Already delivered, so it can't be unsent"), eliminating any read
//!   oracle. Legacy `/api/poll` clients end the window at pull (`polled_at`).
//!
//!     HUB_TEST_PG=<folder> cargo test --test cancel_send -- --nocapture

mod support;

use std::sync::Arc;

use mailhub::api::sync::presence_loop;
use mailhub::Hub;
use serde_json::{json, Value};
use support::*;

type Id = (String, String);

async fn register(hub: &Arc<Hub>, name: &str, kind: &str) -> Id {
    let id = (format!("{name}.cs.{}", token_hex3()), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&id.0, &id.1))
        .json(json!({ "slug": id.0, "org_name": name, "username": "cs", "kind": kind }))
        .send(hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    id
}

async fn post(hub: &Arc<Hub>, who: &Id, path: &str, body: Value) -> Resp {
    Call::new("POST", path).auth(pair(&who.0, &who.1)).json(body).send(hub).await
}

async fn post_empty(hub: &Arc<Hub>, who: &Id, path: &str) -> Resp {
    Call::new("POST", path).auth(pair(&who.0, &who.1)).send(hub).await
}

async fn get(hub: &Arc<Hub>, who: &Id, path: &str) -> Resp {
    Call::new("GET", path).auth(pair(&who.0, &who.1)).send(hub).await
}

async fn del(hub: &Arc<Hub>, who: &Id, path: &str) -> Resp {
    Call::new("DELETE", path).auth(pair(&who.0, &who.1)).send(hub).await
}

async fn send_msg(hub: &Arc<Hub>, from: &Id, to: &str, id: &str, body: &str) -> Resp {
    post(hub, from, "/api/send", json!({ "id": id, "to": to, "body": body })).await
}

async fn cancel(hub: &Arc<Hub>, who: &Id, id: &str) -> Resp {
    post_empty(hub, who, &format!("/api/messages/{id}/cancel")).await
}

async fn drain_raw(hub: &Arc<Hub>, who: &Id, device: &str, cursor: &Value) -> (Vec<Value>, Value) {
    let mut cursor = cursor.clone();
    let mut out = Vec::new();
    loop {
        let r = post(hub, who, "/api/sync", json!({ "device_id": device, "cursor": cursor, "wait": 0, "threads": "" })).await;
        assert_eq!(r.code(), 200, "{}", r.text());
        let a = r.json();
        out.extend(a["changes"].as_array().unwrap().iter().cloned());
        cursor = a["cursor"].clone();
        if a["more"] != json!(true) {
            return (out, cursor);
        }
    }
}

async fn receipt(hub: &Arc<Hub>, who: &Id, entry: Value) -> i64 {
    let r = post(hub, who, "/api/receipts", json!({ "receipts": [entry] })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    r.json()["recorded"].as_i64().unwrap()
}

fn has_deleted(changes: &[Value], id: &str) -> bool {
    changes.iter().any(|c| c["type"] == "deleted" && c["id"] == id)
}

#[tokio::test]
async fn control_send_read_and_delete_still_work() {
    let pg = TestPg::start();
    let url = pg.fresh_db("hubcsctrl").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-cs-ctrl-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, &[]).await;
    tokio::spawn(presence_loop(hub.clone()));

    let ann = register(&hub, "ann", "person").await;
    let bob = register(&hub, "bob", "person").await;
    assert_eq!(send_msg(&hub, &bob, &ann.0, "ctrl1", "hello").await.code(), 200);
    assert_eq!(receipt(&hub, &ann, json!({ "id": "ctrl1", "state": "read", "at": "2026-12-06T12:00:00.000Z" })).await, 1);
    let hist = get(&hub, &ann, &format!("/api/history?with={}", bob.0)).await.json();
    assert_eq!(hist["messages"][0]["id"], "ctrl1");
    assert_eq!(del(&hub, &bob, "/api/messages/ctrl1").await.json()["deleted"], 1);
    // per-copy delete leaves recipient's copy intact
    let hist = get(&hub, &ann, &format!("/api/history?with={}", bob.0)).await.json();
    assert_eq!(hist["messages"].as_array().unwrap().len(), 1);
    let _ = std::fs::remove_dir_all(&data);
}

#[tokio::test]
async fn cancel_before_and_after_delivery_with_read_receipts_on() {
    let pg = TestPg::start();
    let url = pg.fresh_db("hubcson").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-cs-on-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, &[]).await;
    tokio::spawn(presence_loop(hub.clone()));

    // Feature advertised in /healthz
    let h = Call::new("GET", "/healthz").send(&hub).await.json();
    assert!(
        h["features"].as_array().unwrap().contains(&json!("cancel_send")),
        "/healthz missing cancel_send feature: {h}"
    );

    let ann = register(&hub, "ann", "person").await;
    let bob = register(&hub, "bob", "person").await;
    let carol = register(&hub, "carol", "person").await;
    let org = register(&hub, "orgbot", "agent/org").await;

    let (_, mut ann_cur) = drain_raw(&hub, &ann, "ann-pc", &Value::Null).await;
    let (_, mut bob_pc) = drain_raw(&hub, &bob, "bob-pc", &Value::Null).await;
    let (_, mut bob_phone) = drain_raw(&hub, &bob, "bob-phone", &Value::Null).await;

    // Earlier message stays as fallback preview
    assert_eq!(send_msg(&hub, &bob, &ann.0, "m-keep", "earlier hello").await.code(), 200);
    assert_eq!(receipt(&hub, &ann, json!({ "id": "m-keep", "state": "read", "at": "2026-12-06T12:00:00.000Z" })).await, 1);
    let (_, c) = drain_raw(&hub, &ann, "ann-pc", &ann_cur).await; ann_cur = c;
    let (_, c) = drain_raw(&hub, &bob, "bob-pc", &bob_pc).await; bob_pc = c;
    let (_, c) = drain_raw(&hub, &bob, "bob-phone", &bob_phone).await; bob_phone = c;

    // 1. Cancel before delivery (queued, recipient has not synced yet)
    assert_eq!(send_msg(&hub, &bob, &ann.0, "m-queued", "secret draft").await.code(), 200);
    let h1 = Call::new("GET", "/healthz").send(&hub).await.json();
    assert!(h1["queued"].as_i64().unwrap() >= 1);

    // Non-senders (recipient and third party) get 404
    assert_eq!(cancel(&hub, &ann, "m-queued").await.code(), 404);
    assert_eq!(cancel(&hub, &carol, "m-queued").await.code(), 404);

    // Sender cancels
    let r = cancel(&hub, &bob, "m-queued").await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["cancelled"], json!(true));

    // Idempotent retry by same sender -> 200 already_cancelled
    let r2 = cancel(&hub, &bob, "m-queued").await;
    assert_eq!(r2.code(), 200, "{}", r2.text());
    assert_eq!(r2.json()["cancelled"], json!(true));
    assert_eq!(r2.json()["already_cancelled"], json!(true));
    // Non-sender still gets 404 on cancelled id
    assert_eq!(cancel(&hub, &ann, "m-queued").await.code(), 404);

    // Late retry of POST /api/send with the cancelled id must not resurrect it
    let res = send_msg(&hub, &bob, &ann.0, "m-queued", "secret draft").await;
    assert_eq!(res.code(), 409, "resurrected cancelled id: {}", res.text());

    // Nothing left behind: history, conversations, /ui/messages, body, queued count
    let (ann_ch, c) = drain_raw(&hub, &ann, "ann-pc", &ann_cur).await; ann_cur = c;
    assert!(has_deleted(&ann_ch, "m-queued"), "recipient sync missing deleted: {ann_ch:?}");
    let (bob_ch, c) = drain_raw(&hub, &bob, "bob-phone", &bob_phone).await; bob_phone = c;
    assert!(has_deleted(&bob_ch, "m-queued"), "sender other device missing deleted: {bob_ch:?}");
    let (_, c) = drain_raw(&hub, &bob, "bob-pc", &bob_pc).await; bob_pc = c;

    for who in [&ann, &bob] {
        let other = if who.0 == ann.0 { &bob.0 } else { &ann.0 };
        let hist = get(&hub, who, &format!("/api/history?with={other}")).await.json();
        let ids: Vec<&str> = hist["messages"].as_array().unwrap().iter().map(|m| m["id"].as_str().unwrap()).collect();
        assert_eq!(ids, vec!["m-keep"], "history should only have m-keep for {}: {hist}", who.0);
    }
    let ui = Call::new("GET", "/ui/messages").send(&hub).await.json();
    assert!(ui["messages"].as_array().unwrap().iter().all(|m| m["id"] != "m-queued"), "operator view kept cancelled msg: {ui}");
    assert_eq!(get(&hub, &bob, "/api/messages/m-queued/body").await.code(), 404);
    assert_eq!(get(&hub, &ann, "/api/messages/m-queued/body").await.code(), 404);
    let conv_ann = get(&hub, &ann, "/api/conversations").await.json();
    let row_ann = conv_ann["conversations"].as_array().unwrap().iter().find(|c| c["with"] == bob.0).unwrap();
    assert_eq!(row_ann["unread"], json!(0));
    assert_eq!(row_ann["last"]["id"], json!("m-keep"), "preview must fall back to m-keep");

    // 2. Cancel AFTER delivery with Read receipts ON (read_receipts: true)
    assert_eq!(send_msg(&hub, &bob, &ann.0, "m-deliv-on", "delivered unread").await.code(), 200);
    let (_, c) = drain_raw(&hub, &ann, "ann-pc", &ann_cur).await; ann_cur = c;
    assert_eq!(
        receipt(&hub, &ann, json!({ "id": "m-deliv-on", "state": "delivered", "at": "2026-12-06T12:01:00.000Z", "read_receipts": true })).await,
        1
    );
    let (_, _) = drain_raw(&hub, &bob, "bob-pc", &bob_pc).await;
    let (_, _) = drain_raw(&hub, &bob, "bob-phone", &bob_phone).await;

    let r = cancel(&hub, &bob, "m-deliv-on").await;
    assert_eq!(r.code(), 200, "cancel after delivered (read_receipts ON) must succeed: {}", r.text());
    assert_eq!(r.json()["cancelled"], json!(true));
    // Subsequent read receipt from recipient is a clean no-op
    assert_eq!(receipt(&hub, &ann, json!({ "id": "m-deliv-on", "state": "read", "at": "2026-12-06T12:01:05.000Z" })).await, 0);
    let (ann_ch, _) = drain_raw(&hub, &ann, "ann-pc", &ann_cur).await;
    assert!(has_deleted(&ann_ch, "m-deliv-on"), "recipient sync missing deleted: {ann_ch:?}");
    let conv_ann = get(&hub, &ann, "/api/conversations").await.json();
    let row_ann = conv_ann["conversations"].as_array().unwrap().iter().find(|c| c["with"] == bob.0).unwrap();
    assert_eq!(row_ann["unread"], json!(0));
    assert_eq!(row_ann["last"]["id"], json!("m-keep"));

    // 3. Sender deleted their own copy first -> cannot cancel (404), recipient copy stays
    assert_eq!(send_msg(&hub, &bob, &ann.0, "m-selfdel", "self deleted").await.code(), 200);
    assert_eq!(del(&hub, &bob, "/api/messages/m-selfdel").await.json()["deleted"], 1);
    assert_eq!(cancel(&hub, &bob, "m-selfdel").await.code(), 404);
    let hist = get(&hub, &ann, &format!("/api/history?with={}", bob.0)).await.json();
    assert!(hist["messages"].as_array().unwrap().iter().any(|m| m["id"] == "m-selfdel"));

    // 4. Hub Client Symmetry: agent/org sender can also cancel its own unread message (and with ?slug=/body slug)
    assert_eq!(send_msg(&hub, &org, &ann.0, "m-org-send", "from org").await.code(), 200);
    let r = post(&hub, &org, "/api/messages/m-org-send/cancel", json!({ "slug": org.0 })).await;
    assert_eq!(r.code(), 200, "agent/org cancel must work symmetrically: {}", r.text());
    assert_eq!(r.json()["cancelled"], json!(true));

    let _ = std::fs::remove_dir_all(&data);
}

#[tokio::test]
async fn cancel_refused_after_read_and_after_no_read_receipts_delivery() {
    let pg = TestPg::start();
    let url = pg.fresh_db("hubcsrefuse").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-cs-ref-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, &[]).await;
    tokio::spawn(presence_loop(hub.clone()));

    let ann = register(&hub, "ann", "person").await;
    let bob = register(&hub, "bob", "person").await;
    let (_, mut bob_cur) = drain_raw(&hub, &bob, "bob-pc", &Value::Null).await;

    // 1. Read receipts ON -> read -> refused 409 "Already read, so it can't be unsent"
    assert_eq!(send_msg(&hub, &bob, &ann.0, "m-read", "read me").await.code(), 200);
    assert_eq!(receipt(&hub, &ann, json!({ "id": "m-read", "state": "delivered", "at": "2026-12-06T12:00:00.000Z", "read_receipts": true })).await, 1);
    assert_eq!(receipt(&hub, &ann, json!({ "id": "m-read", "state": "read", "at": "2026-12-06T12:00:05.000Z" })).await, 1);
    let r = cancel(&hub, &bob, "m-read").await;
    assert_eq!(r.code(), 409, "{}", r.text());
    assert_eq!(r.json()["reason"], json!("already_read"));
    assert_eq!(r.json()["detail"], json!("Already read, so it can't be unsent"));

    // 2. Read receipts OFF -> cancellable BEFORE delivery, refused AT delivery (before reading!)
    assert_eq!(send_msg(&hub, &bob, &ann.0, "m-off-pre", "before delivery").await.code(), 200);
    assert_eq!(cancel(&hub, &bob, "m-off-pre").await.code(), 200);

    assert_eq!(send_msg(&hub, &bob, &ann.0, "m-off-deliv", "delivered to no-rr client").await.code(), 200);
    assert_eq!(
        receipt(&hub, &ann, json!({ "id": "m-off-deliv", "state": "delivered", "at": "2026-12-06T12:01:00.000Z", "read_receipts": false })).await,
        1
    );
    // Sender's sync & history must NOT passively expose delivered_no_read_receipts
    let (bob_ch, c) = drain_raw(&hub, &bob, "bob-pc", &bob_cur).await; bob_cur = c;
    let m_sync = bob_ch.iter().find(|x| x["message"]["id"] == "m-off-deliv").unwrap();
    assert!(m_sync["message"].get("delivered_no_read_receipts").is_none());
    assert!(m_sync["message"].get("read_receipts").is_none());
    assert_eq!(m_sync["message"]["read_at"], Value::Null);
    assert_eq!(m_sync["message"]["delivered_at"], json!("2026-12-06T12:01:00.000Z"));

    // Unsend BEFORE recipient reads -> refused 409 "Already delivered, so it can't be unsent"
    let r_before_read = cancel(&hub, &bob, "m-off-deliv").await;
    assert_eq!(r_before_read.code(), 409, "must refuse after delivery to no-read-receipts client: {}", r_before_read.text());
    assert_eq!(r_before_read.json()["reason"], json!("already_delivered"));
    assert_eq!(r_before_read.json()["detail"], json!("Already delivered, so it can't be unsent"));

    // Now recipient reads privately (`seen`) -> cancel gives the EXACT SAME 409 (zero oracle!)
    assert_eq!(receipt(&hub, &ann, json!({ "id": "m-off-deliv", "state": "seen", "at": "2026-12-06T12:01:10.000Z" })).await, 1);
    let r_after_seen = cancel(&hub, &bob, "m-off-deliv").await;
    assert_eq!(r_after_seen.code(), 409);
    assert_eq!(r_after_seen.json(), r_before_read.json(), "response must be identical before and after private read");
    // Message remains intact on both sides
    let hist_ann = get(&hub, &ann, &format!("/api/history?with={}", bob.0)).await.json();
    assert!(hist_ann["messages"].as_array().unwrap().iter().any(|m| m["id"] == "m-off-deliv"));

    // 3. Multi-device: Device 1 delivers with read_receipts: true, Device 2 delivers with read_receipts: false -> locked!
    assert_eq!(send_msg(&hub, &bob, &ann.0, "m-multi", "two devices").await.code(), 200);
    assert_eq!(
        receipt(&hub, &ann, json!({ "id": "m-multi", "state": "delivered", "at": "2026-12-06T12:02:00.000Z", "read_receipts": true })).await,
        1
    );
    let (_, c) = drain_raw(&hub, &bob, "bob-pc", &bob_cur).await; bob_cur = c;
    // Device 2 (read_receipts: false) reports delivered: recorded stays 0 (no duplicate receipt to sender), no sender sync noise, but locks cancel!
    assert_eq!(
        receipt(&hub, &ann, json!({ "id": "m-multi", "state": "delivered", "at": "2026-12-06T12:02:01.000Z", "read_receipts": false })).await,
        0
    );
    let (bob_ch, c) = drain_raw(&hub, &bob, "bob-pc", &bob_cur).await; bob_cur = c;
    assert!(bob_ch.is_empty(), "latching no-rr must not emit extra sync change to sender: {bob_ch:?}");
    let r_multi = cancel(&hub, &bob, "m-multi").await;
    assert_eq!(r_multi.code(), 409, "{}", r_multi.text());
    assert_eq!(r_multi.json()["reason"], json!("already_delivered"));

    // 4. Fallback: delivered with read_receipts: true, then recipient toggled off and sent `seen` -> still refused as already_delivered
    assert_eq!(send_msg(&hub, &bob, &ann.0, "m-toggle", "toggled off later").await.code(), 200);
    assert_eq!(
        receipt(&hub, &ann, json!({ "id": "m-toggle", "state": "delivered", "at": "2026-12-06T12:03:00.000Z", "read_receipts": true })).await,
        1
    );
    assert_eq!(receipt(&hub, &ann, json!({ "id": "m-toggle", "state": "seen", "at": "2026-12-06T12:03:05.000Z" })).await, 1);
    let r_toggle = cancel(&hub, &bob, "m-toggle").await;
    assert_eq!(r_toggle.code(), 409, "{}", r_toggle.text());
    assert_eq!(r_toggle.json()["reason"], json!("already_delivered"));
    let _ = bob_cur;
    let _ = std::fs::remove_dir_all(&data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn atomic_races_cancel_vs_read_delivered_and_poll() {
    let pg = TestPg::start();
    let url = pg.fresh_db("hubcsrace").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-cs-race-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, &[]).await;
    let sql = sql_client(&url).await;
    tokio::spawn(presence_loop(hub.clone()));

    let ann = register(&hub, "ann", "person").await;
    let bob = register(&hub, "bob", "person").await;
    let org = register(&hub, "orgpeer", "agent/org").await;

    // Race 1: cancel vs read receipt (read_receipts ON)
    let (mut cancel_wins, mut read_wins) = (0usize, 0usize);
    for i in 0..20 {
        let mid = format!("race-read-{i}");
        assert_eq!(send_msg(&hub, &bob, &ann.0, &mid, "race read").await.code(), 200);
        assert_eq!(
            receipt(&hub, &ann, json!({ "id": mid, "state": "delivered", "at": "2026-12-06T12:00:00.000Z", "read_receipts": true })).await,
            1
        );
        let h1 = hub.clone();
        let h2 = hub.clone();
        let b = bob.clone();
        let a = ann.clone();
        let m1 = mid.clone();
        let m2 = mid.clone();
        let (cr, rr) = tokio::join!(
            tokio::spawn(async move { cancel(&h1, &b, &m1).await }),
            tokio::spawn(async move {
                post(&h2, &a, "/api/receipts", json!({ "receipts": [{ "id": m2, "state": "read", "at": "2026-12-06T12:00:01.000Z" }] })).await
            })
        );
        let (cr, rr) = (cr.unwrap(), rr.unwrap());
        assert_eq!(rr.code(), 200, "{}", rr.text());
        let recorded = rr.json()["recorded"].as_i64().unwrap();
        let exists = sql.query_opt("SELECT read_at FROM messages WHERE id = $1", &[&mid]).await.unwrap();
        match (cr.code(), recorded) {
            (200, 0) => {
                assert!(exists.is_none(), "cancel won so row must be gone ({mid})");
                cancel_wins += 1;
            }
            (409, 1) => {
                assert_eq!(cr.json()["reason"], json!("already_read"));
                assert!(exists.and_then(|r| r.get::<_, Option<String>>(0)).is_some(), "read won so read_at must be set ({mid})");
                read_wins += 1;
            }
            other => panic!("non-atomic cancel-vs-read outcome for {mid}: {other:?} cancel={} read={}", cr.text(), rr.text()),
        }
    }
    println!("  ok  cancel-vs-read race: 20/20 atomic (cancel_wins={cancel_wins}, read_wins={read_wins})");

    // Race 2: cancel vs delivered receipt (read_receipts: false)
    let (mut cancel_wins, mut deliv_wins) = (0usize, 0usize);
    for i in 0..20 {
        let mid = format!("race-deliv-{i}");
        assert_eq!(send_msg(&hub, &bob, &ann.0, &mid, "race deliv").await.code(), 200);
        let h1 = hub.clone();
        let h2 = hub.clone();
        let b = bob.clone();
        let a = ann.clone();
        let m1 = mid.clone();
        let m2 = mid.clone();
        let (cr, dr) = tokio::join!(
            tokio::spawn(async move { cancel(&h1, &b, &m1).await }),
            tokio::spawn(async move {
                post(&h2, &a, "/api/receipts", json!({ "receipts": [{ "id": m2, "state": "delivered", "at": "2026-12-06T12:00:01.000Z", "read_receipts": false }] })).await
            })
        );
        let (cr, dr) = (cr.unwrap(), dr.unwrap());
        assert_eq!(dr.code(), 200, "{}", dr.text());
        let recorded = dr.json()["recorded"].as_i64().unwrap();
        let exists = sql.query_opt("SELECT delivered_at FROM messages WHERE id = $1", &[&mid]).await.unwrap();
        match (cr.code(), recorded) {
            (200, 0) => {
                assert!(exists.is_none(), "cancel won so row must be gone ({mid})");
                cancel_wins += 1;
            }
            (409, 1) => {
                assert_eq!(cr.json()["reason"], json!("already_delivered"));
                assert_eq!(cr.json()["detail"], json!("Already delivered, so it can't be unsent"));
                assert!(exists.and_then(|r| r.get::<_, Option<String>>(0)).is_some(), "delivered won so delivered_at must be set ({mid})");
                deliv_wins += 1;
            }
            other => panic!("non-atomic cancel-vs-delivered(no-rr) outcome for {mid}: {other:?} cancel={} deliv={}", cr.text(), dr.text()),
        }
    }
    println!("  ok  cancel-vs-delivered(no-rr) race: 20/20 atomic (cancel_wins={cancel_wins}, deliv_wins={deliv_wins})");

    // Race 3: cancel vs legacy /api/poll
    let (mut cancel_wins, mut poll_wins) = (0usize, 0usize);
    for i in 0..20 {
        let mid = format!("race-poll-{i}");
        assert_eq!(send_msg(&hub, &bob, &org.0, &mid, "race poll").await.code(), 200);
        let h1 = hub.clone();
        let h2 = hub.clone();
        let b = bob.clone();
        let o = org.clone();
        let m1 = mid.clone();
        let (cr, pr) = tokio::join!(
            tokio::spawn(async move { cancel(&h1, &b, &m1).await }),
            tokio::spawn(async move { post(&h2, &o, "/api/poll?wait=0", json!({})).await })
        );
        let (cr, pr) = (cr.unwrap(), pr.unwrap());
        assert_eq!(pr.code(), 200, "{}", pr.text());
        let pulled = pr.json()["messages"].as_array().unwrap().iter().any(|m| m["id"] == mid);
        let exists = sql.query_opt("SELECT 1 FROM messages WHERE id = $1", &[&mid]).await.unwrap();
        match (cr.code(), pulled) {
            (200, false) => {
                assert!(exists.is_none(), "cancel won so row must be gone ({mid})");
                cancel_wins += 1;
            }
            (409, true) => {
                assert_eq!(cr.json()["reason"], json!("already_delivered"));
                assert!(exists.is_some(), "poll won so row must stay ({mid})");
                // ack so it doesn't show up in the next round's poll
                let _ = post(&hub, &org, "/api/ack", json!({ "ids": [mid] })).await;
                poll_wins += 1;
            }
            other => panic!("non-atomic cancel-vs-poll outcome for {mid}: {other:?} cancel={} poll={}", cr.text(), pr.text()),
        }
    }
    println!("  ok  cancel-vs-poll race: 20/20 atomic (cancel_wins={cancel_wins}, poll_wins={poll_wins})");
    let _ = std::fs::remove_dir_all(&data);
}

#[tokio::test]
async fn cancel_attachments_long_body_threads_poll_and_push() {
    let pg = TestPg::start();
    let url = pg.fresh_db("hubcsall").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-cs-all-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, &[]).await;
    let sql = sql_client(&url).await;
    tokio::spawn(presence_loop(hub.clone()));

    let ann = register(&hub, "ann", "person").await;
    let bob = register(&hub, "bob", "person").await;
    let org = register(&hub, "orgrecv", "agent/org").await;

    // 1. Attachments + long body (> 64 KiB body_part) + attachment copy survival
    let up = Call::new("POST", "/api/attachments?name=secret.bin")
        .auth(pair(&bob.0, &bob.1))
        .content(b"top secret bytes".to_vec())
        .send(&hub)
        .await;
    assert_eq!(up.code(), 200, "{}", up.text());
    let aid = up.json()["id"].as_str().unwrap().to_string();
    let copy = post(&hub, &bob, "/api/attachments/copy", json!({ "from": aid })).await;
    assert_eq!(copy.code(), 200, "{}", copy.text());
    let copy_id = copy.json()["id"].as_str().unwrap().to_string();

    let long_body = "x".repeat(70 * 1024);
    let r = post(&hub, &bob, "/api/send", json!({ "id": "m-files", "to": ann.0, "body": long_body, "attachments": [aid] })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let body_part: String = sql.query_one("SELECT body_part FROM messages WHERE id = 'm-files'", &[]).await.unwrap().get(0);
    let att_path = data.join("blobs").join(&aid);
    let part_path = data.join("blobs").join(&body_part);
    assert!(att_path.exists() && part_path.exists());

    assert_eq!(cancel(&hub, &bob, "m-files").await.code(), 200);
    assert!(!att_path.exists(), "attachment blob must be removed on cancel");
    assert!(!part_path.exists(), "long body blob must be removed on cancel");
    assert_eq!(get(&hub, &bob, &format!("/api/attachments/{aid}")).await.code(), 404);
    assert_eq!(get(&hub, &ann, &format!("/api/attachments/{aid}")).await.code(), 404);
    assert_eq!(get(&hub, &bob, "/api/messages/m-files/body").await.code(), 404);
    // Copied attachment is unaffected
    let dl = get(&hub, &bob, &format!("/api/attachments/{copy_id}")).await;
    assert_eq!(dl.code(), 200);
    assert_eq!(dl.body.as_ref(), b"top secret bytes");

    // 2. Threads: cancel drops thread message, updates unread & last, keeps thread open
    assert_eq!(post(&hub, &bob, "/api/threads", json!({ "with": ann.0, "thread": "plans" })).await.code(), 200);
    assert_eq!(post(&hub, &bob, "/api/threads/send", json!({ "id": "t1", "to": ann.0, "body": "first", "thread_id": "plans" })).await.code(), 200);
    assert_eq!(post(&hub, &bob, "/api/threads/send", json!({ "id": "t2", "to": ann.0, "body": "oops", "thread_id": "plans" })).await.code(), 200);
    assert_eq!(cancel(&hub, &bob, "t2").await.code(), 200);
    let tl = get(&hub, &ann, &format!("/api/threads?with={}", bob.0)).await.json();
    assert_eq!(tl["threads"].as_array().unwrap().len(), 1);
    assert_eq!(tl["threads"][0]["state"], json!("open"));
    assert_eq!(tl["threads"][0]["unread"], json!(1));
    assert_eq!(tl["threads"][0]["last"]["id"], json!("t1"));
    assert_eq!(cancel(&hub, &bob, "t1").await.code(), 200);
    let tl = get(&hub, &ann, &format!("/api/threads?with={}", bob.0)).await.json();
    assert_eq!(tl["threads"][0]["state"], json!("open"));
    assert_eq!(tl["threads"][0]["unread"], json!(0));
    assert_eq!(tl["threads"][0]["last"], Value::Null);

    // 3. Legacy /api/poll custody (Orgtree 4.9.0 / hubtool.py): before poll cancels, after poll refuses 409
    assert_eq!(send_msg(&hub, &bob, &org.0, "org-pre", "before org polls").await.code(), 200);
    assert_eq!(cancel(&hub, &bob, "org-pre").await.code(), 200);
    let p0 = post(&hub, &org, "/api/poll?wait=0", json!({})).await.json();
    assert!(p0["messages"].as_array().unwrap().is_empty(), "cancelled msg reached poll: {p0}");

    assert_eq!(send_msg(&hub, &bob, &org.0, "org-pulled", "org pulled me").await.code(), 200);
    let p1 = post(&hub, &org, "/api/poll?wait=0", json!({})).await.json();
    assert_eq!(p1["messages"].as_array().unwrap().len(), 1);
    let r = cancel(&hub, &bob, "org-pulled").await;
    assert_eq!(r.code(), 409, "cancel after /api/poll must refuse: {}", r.text());
    assert_eq!(r.json()["reason"], json!("already_delivered"));
    assert_eq!(r.json()["detail"], json!("Already delivered, so it can't be unsent"));

    // 4. UnifiedPush wake queued on cancel
    assert_eq!(post(&hub, &ann, "/api/sync", json!({ "device_id": "phone", "wait": 0 })).await.code(), 200);
    // Insert a UnifiedPush row directly in DB (avoiding external DNS) so we can observe pending increment on cancel
    let sub_key = vec![7u8; 65];
    let sub_auth = vec![9u8; 16];
    sql.execute(
        "INSERT INTO device_push (slug, device_id, registration, endpoint, p256dh, auth, destination, pending, next_attempt, kind)
         VALUES ($1, 'phone', 'reg1', 'https://push.example/sub', $2, $3, 'dest1', 0, NULL, 'unifiedpush')",
        &[&ann.0, &sub_key, &sub_auth],
    )
    .await
    .unwrap();
    assert_eq!(send_msg(&hub, &bob, &ann.0, "m-up", "wake me").await.code(), 200);
    sql.execute("UPDATE device_push SET pending = 0, next_attempt = NULL WHERE slug = $1", &[&ann.0]).await.unwrap();
    assert_eq!(cancel(&hub, &bob, "m-up").await.code(), 200);
    let row = sql.query_one("SELECT pending, next_attempt IS NOT NULL FROM device_push WHERE slug = $1", &[&ann.0]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 1, "UnifiedPush pending should bump on cancel");
    assert!(row.get::<_, bool>(1), "UnifiedPush next_attempt should be armed on cancel");

    let _ = std::fs::remove_dir_all(&data);
}

#[tokio::test]
async fn cancel_aware_poll_client_allows_unsend_until_read_and_delivers_cancel_news() {
    let pg = TestPg::start();
    let url = pg.fresh_db("hubcspollopt").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-cs-pollopt-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, &[]).await;
    tokio::spawn(presence_loop(hub.clone()));

    let bob = register(&hub, "bob", "person").await;
    let org = register(&hub, "orgcancel", "agent/org").await;

    // 1. Bootstrap cancel cursor via /api/poll with cancels: { org: "" }.
    let p0 = post(&hub, &org, "/api/poll?wait=0", json!({ "cancels": { &org.0: "" } })).await;
    assert_eq!(p0.code(), 200, "{}", p0.text());
    let cursor0 = p0.json()["cancels"][&org.0]["cursor"]
        .as_str()
        .expect("cancel-aware poll must return cancels.<slug>.cursor")
        .to_string();

    // 2. Bob sends an unread message; org pulls with cancels cursor, acks with cancel_send: true,
    //    and sends a `delivered` receipt (read receipts ON, no read_receipts: false).
    assert_eq!(send_msg(&hub, &bob, &org.0, "org-unread", "unsend me before read").await.code(), 200);
    let p1 = post(&hub, &org, "/api/poll?wait=0", json!({ "cancels": { &org.0: cursor0 } })).await;
    assert_eq!(p1.code(), 200, "{}", p1.text());
    assert_eq!(p1.json()["messages"].as_array().unwrap().len(), 1);
    let cursor1 = p1.json()["cancels"][&org.0]["cursor"].as_str().unwrap().to_string();
    assert_eq!(post(&hub, &org, "/api/ack", json!({ "ids": ["org-unread"], "cancel_send": true })).await.code(), 200);
    assert_eq!(
        post(&hub, &org, "/api/receipts", json!({ "receipts": [{ "id": "org-unread", "state": "delivered" }] })).await.code(),
        200,
    );

    // Park org's next poll waiting for cancel news, then Bob unsends BEFORE org sends read receipt.
    let hub_p = hub.clone();
    let org_p = org.clone();
    let c1 = cursor1.clone();
    let parked = tokio::spawn(async move {
        post(&hub_p, &org_p, "/api/poll?wait=10", json!({ "cancels": { &org_p.0: c1 } })).await
    });
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;

    let cr = cancel(&hub, &bob, "org-unread").await;
    assert_eq!(cr.code(), 200, "unsend before read with read receipts ON must succeed: {}", cr.text());
    assert_eq!(cr.json()["cancelled"], json!(true));

    // Parked poll must wake promptly and deliver the cancelled message id.
    let p2 = tokio::time::timeout(std::time::Duration::from_secs(5), parked)
        .await
        .expect("parked cancel-aware poll must wake on cancel")
        .unwrap();
    assert_eq!(p2.code(), 200, "{}", p2.text());
    let c_news = &p2.json()["cancels"][&org.0];
    assert_eq!(c_news["ids"], json!(["org-unread"]));
    assert_eq!(c_news["more"], json!(false));
    let cursor2 = c_news["cursor"].as_str().unwrap().to_string();
    assert_ne!(cursor2, cursor1, "cancel cursor must advance after cancel event");

    // 3. Once org sends a `read` receipt, unsend MUST refuse with 409 already_read (NOT already_delivered).
    assert_eq!(send_msg(&hub, &bob, &org.0, "org-read", "agent read this").await.code(), 200);
    let p3 = post(&hub, &org, "/api/poll?wait=0", json!({ "cancels": { &org.0: cursor2 } })).await;
    assert_eq!(p3.code(), 200, "{}", p3.text());
    assert_eq!(post(&hub, &org, "/api/ack", json!({ "ids": ["org-read"], "cancel_send": true })).await.code(), 200);
    assert_eq!(
        post(&hub, &org, "/api/receipts", json!({
            "receipts": [
                { "id": "org-read", "state": "delivered" },
                { "id": "org-read", "state": "read" }
            ]
        })).await.code(),
        200,
    );
    let cr_read = cancel(&hub, &bob, "org-read").await;
    assert_eq!(cr_read.code(), 409, "{}", cr_read.text());
    assert_eq!(cr_read.json()["reason"], json!("already_read"));
    assert_eq!(cr_read.json()["detail"], json!("Already read, so it can't be unsent"));

    // 4. Explicit read_receipts: false on delivered still refuses as already_delivered.
    assert_eq!(send_msg(&hub, &bob, &org.0, "org-norr", "no read receipts").await.code(), 200);
    assert_eq!(post(&hub, &org, "/api/poll?wait=0", json!({ "cancels": { &org.0: cursor2 } })).await.code(), 200);
    assert_eq!(post(&hub, &org, "/api/ack", json!({ "ids": ["org-norr"], "cancel_send": true })).await.code(), 200);
    assert_eq!(
        post(&hub, &org, "/api/receipts", json!({
            "receipts": [{ "id": "org-norr", "state": "delivered", "read_receipts": false }]
        })).await.code(),
        200,
    );
    let cr_norr = cancel(&hub, &bob, "org-norr").await;
    assert_eq!(cr_norr.code(), 409, "{}", cr_norr.text());
    assert_eq!(cr_norr.json()["reason"], json!("already_delivered"));
    assert_eq!(cr_norr.json()["detail"], json!("Already delivered, so it can't be unsent"));

    let _ = std::fs::remove_dir_all(&data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn atomic_read_claim_cancel_before_racing_after_and_late_read() {
    let pg = TestPg::start();
    let url = pg.fresh_db("hubcsclaim").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-cs-claim-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, &[]).await;
    let sql = sql_client(&url).await;
    tokio::spawn(presence_loop(hub.clone()));

    let bob = register(&hub, "bob", "person").await;
    let carol = register(&hub, "carol", "person").await;
    let org = register(&hub, "orgclaim", "agent/org").await;

    // Bootstrap cancel cursor so all polls below are cancel-aware (leaving polled_at NULL).
    let p0 = post(&hub, &org, "/api/poll?wait=0", json!({ "cancels": { &org.0: "" } })).await;
    assert_eq!(p0.code(), 200, "{}", p0.text());
    let mut cursor = p0.json()["cancels"][&org.0]["cursor"].as_str().unwrap().to_string();

    let pull_and_ack = |hub: Arc<Hub>, org: Id, cur: String, mid: String| async move {
        let p = post(&hub, &org, "/api/poll?wait=0", json!({ "cancels": { &org.0: cur } })).await;
        assert_eq!(p.code(), 200, "{}", p.text());
        let next = p.json()["cancels"][&org.0]["cursor"].as_str().unwrap().to_string();
        let a = post(&hub, &org, "/api/ack", json!({ "ids": [mid], "cancel_send": true })).await;
        assert_eq!(a.code(), 200, "{}", a.text());
        next
    };

    // 1. Cancel BEFORE the claim: claim answers status="cancelled", recorded=0, late_read_at stays NULL.
    assert_eq!(send_msg(&hub, &bob, &org.0, "claim-pre", "before claim").await.code(), 200);
    cursor = pull_and_ack(hub.clone(), org.clone(), cursor, "claim-pre".into()).await;
    assert_eq!(cancel(&hub, &bob, "claim-pre").await.code(), 200);

    let r_pre = post(
        &hub,
        &org,
        "/api/receipts",
        json!({ "claim": true, "receipts": [{ "id": "claim-pre", "state": "read", "at": "2026-12-07T13:20:00.000Z" }] }),
    )
    .await;
    assert_eq!(r_pre.code(), 200, "{}", r_pre.text());
    assert_eq!(r_pre.json()["recorded"], json!(0));
    assert_eq!(
        r_pre.json()["results"],
        json!([{ "id": "claim-pre", "status": "cancelled" }]),
        "claim on cancelled message must report cancelled: {}",
        r_pre.text()
    );
    // Pre-delivery rejected claim must NOT stamp late_read_at on cancelled_messages.
    let pre_row = sql
        .query_one("SELECT to_slug, late_read_at FROM cancelled_messages WHERE id = 'claim-pre'", &[])
        .await
        .expect("cancelled_messages must store to_slug and late_read_at");
    assert_eq!(pre_row.get::<_, Option<String>>(0).as_deref(), Some(org.0.as_str()));
    assert_eq!(pre_row.get::<_, Option<String>>(1), None);
    // Third party cannot probe cancelled ids.
    let r_third = post(
        &hub,
        &carol,
        "/api/receipts",
        json!({ "claim": true, "receipts": [{ "id": "claim-pre", "state": "read", "at": "2026-12-07T13:20:00.000Z" }] }),
    )
    .await;
    assert_eq!(r_third.code(), 200, "{}", r_third.text());
    assert_eq!(r_third.json()["results"], json!([{ "id": "claim-pre", "status": "not_found" }]));

    // 2a. Cancel RACING the claim — deterministic PG lock race, Way A: cancel acquires lock first.
    assert_eq!(send_msg(&hub, &bob, &org.0, "claim-race-cancel", "race cancel wins").await.code(), 200);
    cursor = pull_and_ack(hub.clone(), org.clone(), cursor, "claim-race-cancel".into()).await;
    let mut locker = sql_client(&url).await;
    {
        let tx = locker.transaction().await.unwrap();
        tx.query_one("SELECT n FROM messages WHERE id = 'claim-race-cancel' FOR UPDATE", &[]).await.unwrap();
        let h1 = hub.clone();
        let b1 = bob.clone();
        let c_fut = tokio::spawn(async move { cancel(&h1, &b1, "claim-race-cancel").await });
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        let h2 = hub.clone();
        let o2 = org.clone();
        let r_fut = tokio::spawn(async move {
            post(
                &h2,
                &o2,
                "/api/receipts",
                json!({ "claim": true, "receipts": [{ "id": "claim-race-cancel", "state": "read", "at": "2026-12-07T13:20:10.000Z" }] }),
            )
            .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        tx.rollback().await.unwrap();
        let (cr, rr) = (c_fut.await.unwrap(), r_fut.await.unwrap());
        assert_eq!(cr.code(), 200, "cancel should win Way A: {}", cr.text());
        assert_eq!(cr.json()["cancelled"], json!(true));
        assert_eq!(rr.code(), 200, "{}", rr.text());
        assert_eq!(rr.json()["recorded"], json!(0));
        assert_eq!(rr.json()["results"], json!([{ "id": "claim-race-cancel", "status": "cancelled" }]));
        assert!(sql.query_opt("SELECT 1 FROM messages WHERE id = 'claim-race-cancel'", &[]).await.unwrap().is_none());
        let late: Option<String> = sql
            .query_one("SELECT late_read_at FROM cancelled_messages WHERE id = 'claim-race-cancel'", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(late, None);
    }

    // 2b. Cancel RACING the claim — deterministic PG lock race, Way B: claim acquires lock first.
    assert_eq!(send_msg(&hub, &bob, &org.0, "claim-race-read", "race claim wins").await.code(), 200);
    cursor = pull_and_ack(hub.clone(), org.clone(), cursor, "claim-race-read".into()).await;
    {
        let tx = locker.transaction().await.unwrap();
        tx.query_one("SELECT n FROM messages WHERE id = 'claim-race-read' FOR UPDATE", &[]).await.unwrap();
        let h2 = hub.clone();
        let o2 = org.clone();
        let r_fut = tokio::spawn(async move {
            post(
                &h2,
                &o2,
                "/api/receipts",
                json!({ "claim": true, "receipts": [{ "id": "claim-race-read", "state": "read", "at": "2026-12-07T13:20:20.000Z" }] }),
            )
            .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        let h1 = hub.clone();
        let b1 = bob.clone();
        let c_fut = tokio::spawn(async move { cancel(&h1, &b1, "claim-race-read").await });
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        tx.rollback().await.unwrap();
        let (cr, rr) = (c_fut.await.unwrap(), r_fut.await.unwrap());
        assert_eq!(rr.code(), 200, "{}", rr.text());
        assert_eq!(rr.json()["recorded"], json!(1));
        assert_eq!(rr.json()["results"], json!([{ "id": "claim-race-read", "status": "read" }]));
        assert_eq!(cr.code(), 409, "cancel must refuse already_read in Way B: {}", cr.text());
        assert_eq!(cr.json()["reason"], json!("already_read"));
        assert_eq!(cr.json()["detail"], json!("Already read, so it can't be unsent"));
        let read_at: Option<String> = sql
            .query_one("SELECT read_at FROM messages WHERE id = 'claim-race-read'", &[])
            .await
            .unwrap()
            .get(0);
        assert!(read_at.is_some());
        assert!(sql.query_opt("SELECT 1 FROM cancelled_messages WHERE id = 'claim-race-read'", &[]).await.unwrap().is_none());
    }

    // 2c. 16 unassisted concurrent cancel-vs-claim races: strictly atomic on every round.
    for i in 0..16 {
        let mid = format!("claim-race-free-{i}");
        assert_eq!(send_msg(&hub, &bob, &org.0, &mid, "free race").await.code(), 200);
        cursor = pull_and_ack(hub.clone(), org.clone(), cursor, mid.clone()).await;
        let (h1, h2, b1, o2, m1, m2) = (hub.clone(), hub.clone(), bob.clone(), org.clone(), mid.clone(), mid.clone());
        let (cr, rr) = tokio::join!(
            tokio::spawn(async move { cancel(&h1, &b1, &m1).await }),
            tokio::spawn(async move {
                post(
                    &h2,
                    &o2,
                    "/api/receipts",
                    json!({ "claim": true, "receipts": [{ "id": m2, "state": "read", "at": "2026-12-07T13:20:30.000Z" }] }),
                )
                .await
            })
        );
        let (cr, rr) = (cr.unwrap(), rr.unwrap());
        assert_eq!(rr.code(), 200, "{}", rr.text());
        let st = rr.json()["results"][0]["status"].as_str().unwrap_or("").to_string();
        match (cr.code(), rr.json()["recorded"].as_i64().unwrap(), st.as_str()) {
            (200, 0, "cancelled") => {
                assert!(sql.query_opt("SELECT 1 FROM messages WHERE id = $1", &[&mid]).await.unwrap().is_none());
            }
            (409, 1, "read") => {
                assert_eq!(cr.json()["reason"], json!("already_read"));
                let ra: Option<String> = sql.query_one("SELECT read_at FROM messages WHERE id = $1", &[&mid]).await.unwrap().get(0);
                assert!(ra.is_some());
            }
            other => panic!("non-atomic cancel-vs-claim for {mid}: {other:?} cancel={} claim={}", cr.text(), rr.text()),
        }
    }

    // 3. Cancel AFTER the claim: Already read, repeat claim returns already_read, mixed batch works.
    assert_eq!(send_msg(&hub, &bob, &org.0, "claim-after", "after claim").await.code(), 200);
    cursor = pull_and_ack(hub.clone(), org.clone(), cursor, "claim-after".into()).await;
    let r_first = post(
        &hub,
        &org,
        "/api/receipts",
        json!({ "claim": true, "receipts": [{ "id": "claim-after", "state": "read", "at": "2026-12-07T13:21:00.000Z" }] }),
    )
    .await;
    assert_eq!(r_first.code(), 200);
    assert_eq!(r_first.json()["recorded"], json!(1));
    assert_eq!(r_first.json()["results"], json!([{ "id": "claim-after", "status": "read" }]));
    let r_again = post(
        &hub,
        &org,
        "/api/receipts",
        json!({ "claim": true, "receipts": [{ "id": "claim-after", "state": "read", "at": "2026-12-07T13:21:01.000Z" }] }),
    )
    .await;
    assert_eq!(r_again.code(), 200);
    assert_eq!(r_again.json()["recorded"], json!(0));
    assert_eq!(r_again.json()["results"], json!([{ "id": "claim-after", "status": "already_read" }]));
    let cr_after = cancel(&hub, &bob, "claim-after").await;
    assert_eq!(cr_after.code(), 409, "{}", cr_after.text());
    assert_eq!(cr_after.json()["reason"], json!("already_read"));
    assert_eq!(cr_after.json()["detail"], json!("Already read, so it can't be unsent"));

    assert_eq!(send_msg(&hub, &bob, &org.0, "claim-mix-live", "live").await.code(), 200);
    assert_eq!(send_msg(&hub, &bob, &org.0, "claim-mix-gone", "gone").await.code(), 200);
    cursor = pull_and_ack(hub.clone(), org.clone(), cursor, "claim-mix-live".into()).await;
    cursor = pull_and_ack(hub.clone(), org.clone(), cursor, "claim-mix-gone".into()).await;
    assert_eq!(cancel(&hub, &bob, "claim-mix-gone").await.code(), 200);
    let r_mix = post(
        &hub,
        &org,
        "/api/receipts",
        json!({
            "claim": true,
            "receipts": [
                { "id": "claim-mix-live", "state": "read", "at": "2026-12-07T13:21:10.000Z" },
                { "id": "claim-mix-gone", "state": "read", "at": "2026-12-07T13:21:10.000Z" }
            ]
        }),
    )
    .await;
    assert_eq!(r_mix.code(), 200, "{}", r_mix.text());
    assert_eq!(r_mix.json()["recorded"], json!(1));
    assert_eq!(
        r_mix.json()["results"],
        json!([
            { "id": "claim-mix-live", "status": "read" },
            { "id": "claim-mix-gone", "status": "cancelled" }
        ])
    );

    // 4. Late read on a cancelled message (hub outage fallback retry): recorded and NOT hidden.
    assert_eq!(send_msg(&hub, &bob, &org.0, "claim-outage", "delivered offline").await.code(), 200);
    let _ = pull_and_ack(hub.clone(), org.clone(), cursor, "claim-outage".into()).await;
    assert_eq!(cancel(&hub, &bob, "claim-outage").await.code(), 200);
    let r_late = post(
        &hub,
        &org,
        "/api/receipts",
        json!({ "receipts": [{ "id": "claim-outage", "state": "read", "at": "2026-12-07T13:22:00.000Z" }] }),
    )
    .await;
    assert_eq!(r_late.code(), 200, "{}", r_late.text());
    assert_eq!(r_late.json()["recorded"], json!(0));
    assert_eq!(
        r_late.json()["late_reads"],
        json!([{ "id": "claim-outage", "late_read_at": "2026-12-07T13:22:00.000Z" }]),
        "hub must surface late read on cancelled message: {}",
        r_late.text()
    );
    let late_db: Option<String> = sql
        .query_one("SELECT late_read_at FROM cancelled_messages WHERE id = 'claim-outage'", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(late_db.as_deref(), Some("2026-12-07T13:22:00.000Z"));
    // Idempotent cancel surfaces late_read_at rather than hiding it.
    let cr_late = cancel(&hub, &bob, "claim-outage").await;
    assert_eq!(cr_late.code(), 200, "{}", cr_late.text());
    assert_eq!(cr_late.json()["already_cancelled"], json!(true));
    assert_eq!(cr_late.json()["late_read_at"], json!("2026-12-07T13:22:00.000Z"));
    // Second late read keeps the first recorded timestamp (COALESCE).
    let _ = post(
        &hub,
        &org,
        "/api/receipts",
        json!({ "receipts": [{ "id": "claim-outage", "state": "read", "at": "2026-12-07T13:25:00.000Z" }] }),
    )
    .await;
    let late_db2: Option<String> = sql
        .query_one("SELECT late_read_at FROM cancelled_messages WHERE id = 'claim-outage'", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(late_db2.as_deref(), Some("2026-12-07T13:22:00.000Z"));

    let _ = std::fs::remove_dir_all(&data);
}

#[tokio::test]
async fn schema_25_migration_backfills_pre_25_tombstones_for_read_claims() {
    let pg = TestPg::start();
    let url = pg.fresh_db("hubcs25mig").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-cs-25mig-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let sql = sql_client(&url).await;

    let (bob, org, carol) = {
        let h = hub(&url, &data, &[]).await;
        let bob = register(&h, "bob", "person").await;
        let org = register(&h, "org", "org").await;
        let carol = register(&h, "carol", "person").await;

        assert_eq!(send_msg(&h, &bob, &org.0, "pre25-tomb", "cancelled before upgrade").await.code(), 200);
        assert_eq!(send_msg(&h, &bob, &org.0, "pre25-orphan", "no recipient log").await.code(), 200);
        assert_eq!(cancel(&h, &bob, "pre25-tomb").await.code(), 200);
        assert_eq!(cancel(&h, &bob, "pre25-orphan").await.code(), 200);
        (bob, org, carol)
    };

    // Roll the database back to exact schema-24 state: drop schema-25 columns on
    // `cancelled_messages` and set `schema_version = 24`, keeping schema-22's
    // recipient `mailbox_log` cancel entry (`slug`, `deleted_id`, `deleted_from`)
    // for `pre25-tomb` while removing it for `pre25-orphan` (control).
    sql.batch_execute(support::DROP_SCHEMA_35).await.unwrap();
    sql.batch_execute(support::feeds::DROP_SCHEMA_27).await.unwrap();
    sql.batch_execute(
        "ALTER TABLE cancelled_messages DROP COLUMN to_slug, DROP COLUMN late_read_at;
         UPDATE hub_meta SET v = to_jsonb(24::bigint) WHERE k = 'schema_version';
         DELETE FROM mailbox_log WHERE deleted_id = 'pre25-orphan' AND deleted_from IS NOT NULL;",
    )
    .await
    .unwrap();

    // Re-open the hub, running real migration 25 (`0025_cancel_read_claim.sql`).
    let hub = hub(&url, &data, &[]).await;

    // Backfill populated `to_slug` for `pre25-tomb` from `mailbox_log` and left
    // `pre25-orphan` NULL (no recipient log).
    let tomb_to: Option<String> = sql
        .query_one("SELECT to_slug FROM cancelled_messages WHERE id = 'pre25-tomb'", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        tomb_to.as_deref(),
        Some(org.0.as_str()),
        "schema 25 migration must backfill to_slug from schema-22 recipient mailbox_log entries"
    );
    let orphan_to: Option<String> = sql
        .query_one("SELECT to_slug FROM cancelled_messages WHERE id = 'pre25-orphan'", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(orphan_to, None, "tombstone without recipient mailbox_log entry stays NULL");

    // Pre-delivery read claim by intended recipient on pre-25 tombstone -> "cancelled"!
    let r_tomb = post(
        &hub,
        &org,
        "/api/receipts",
        json!({ "claim": true, "receipts": [{ "id": "pre25-tomb", "state": "read", "at": "2026-12-07T15:10:00.000Z" }] }),
    )
    .await;
    assert_eq!(r_tomb.code(), 200, "{}", r_tomb.text());
    assert_eq!(r_tomb.json()["recorded"], json!(0));
    assert_eq!(
        r_tomb.json()["results"],
        json!([{ "id": "pre25-tomb", "status": "cancelled" }]),
        "pre-25 cancelled tombstone must answer cancelled to its intended recipient: {}",
        r_tomb.text()
    );

    // Unrelated third party still sees "not_found" (no cross-recipient leak).
    let r_carol = post(
        &hub,
        &carol,
        "/api/receipts",
        json!({ "claim": true, "receipts": [{ "id": "pre25-tomb", "state": "read", "at": "2026-12-07T15:10:00.000Z" }] }),
    )
    .await;
    assert_eq!(r_carol.code(), 200, "{}", r_carol.text());
    assert_eq!(r_carol.json()["results"], json!([{ "id": "pre25-tomb", "status": "not_found" }]));

    // Orphan tombstone without recipient log still answers "not_found".
    let r_orphan = post(
        &hub,
        &org,
        "/api/receipts",
        json!({ "claim": true, "receipts": [{ "id": "pre25-orphan", "state": "read", "at": "2026-12-07T15:10:00.000Z" }] }),
    )
    .await;
    assert_eq!(r_orphan.code(), 200, "{}", r_orphan.text());
    assert_eq!(r_orphan.json()["results"], json!([{ "id": "pre25-orphan", "status": "not_found" }]));

    // Non-claim late read on the backfilled pre-25 tombstone records `late_read_at`.
    let r_late = post(
        &hub,
        &org,
        "/api/receipts",
        json!({ "receipts": [{ "id": "pre25-tomb", "state": "read", "at": "2026-12-07T15:11:00.000Z" }] }),
    )
    .await;
    assert_eq!(r_late.code(), 200, "{}", r_late.text());
    assert_eq!(
        r_late.json()["late_reads"],
        json!([{ "id": "pre25-tomb", "late_read_at": "2026-12-07T15:11:00.000Z" }])
    );
    let _ = bob;
    let _ = std::fs::remove_dir_all(&data);
}

#[tokio::test]
async fn cancel_already_read_returns_read_at_and_now_while_already_delivered_omits_read_at() {
    let pg = TestPg::start();
    let url = pg.fresh_db("hubcsreadat").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-cs-readat-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, &[]).await;
    tokio::spawn(presence_loop(hub.clone()));

    let ann = register(&hub, "ann", "person").await;
    let bob = register(&hub, "bob", "person").await;

    // 1. Explicit read receipt timestamp -> 409 already_read returns `read_at` and hub `now` (unix ms).
    assert_eq!(send_msg(&hub, &bob, &ann.0, "m-read-old", "read 90s ago").await.code(), 200);
    let read_at_iso = "2026-12-06T12:00:05.123Z";
    assert_eq!(
        receipt(&hub, &ann, json!({ "id": "m-read-old", "state": "read", "at": read_at_iso })).await,
        1
    );
    let r = cancel(&hub, &bob, "m-read-old").await;
    assert_eq!(r.code(), 409, "{}", r.text());
    let body = r.json();
    assert_eq!(body["reason"], json!("already_read"));
    assert_eq!(body["detail"], json!("Already read, so it can't be unsent"));
    assert_eq!(body["read_at"], json!(read_at_iso), "409 already_read must return read_at: {body}");
    let hub_now_ms = body["now"]
        .as_i64()
        .unwrap_or_else(|| panic!("409 already_read must return numeric hub `now` (unix ms): {body}"));
    let read_ms = chrono::DateTime::parse_from_rfc3339(read_at_iso).unwrap().timestamp_millis();
    assert!(hub_now_ms > read_ms + 60_000, "hub `now` ({hub_now_ms}) must reflect current hub clock past {read_ms}");

    // 2. Atomic claim read without client `at` (hub stamps `read_at`) -> 409 already_read returns `read_at` + `now`.
    assert_eq!(send_msg(&hub, &bob, &ann.0, "m-read-claim", "claimed now").await.code(), 200);
    let claim_r = post(
        &hub,
        &ann,
        "/api/receipts",
        json!({ "claim": true, "receipts": [{ "id": "m-read-claim", "state": "read" }] }),
    )
    .await;
    assert_eq!(claim_r.code(), 200, "{}", claim_r.text());
    let r_claim = cancel(&hub, &bob, "m-read-claim").await;
    assert_eq!(r_claim.code(), 409, "{}", r_claim.text());
    let body_claim = r_claim.json();
    assert_eq!(body_claim["reason"], json!("already_read"));
    let claim_read_at = body_claim["read_at"]
        .as_str()
        .unwrap_or_else(|| panic!("claim-read 409 must include RFC3339 read_at: {body_claim}"));
    let claim_read_ms = chrono::DateTime::parse_from_rfc3339(claim_read_at)
        .expect("read_at must parse as RFC3339")
        .timestamp_millis();
    let claim_now_ms = body_claim["now"]
        .as_i64()
        .unwrap_or_else(|| panic!("claim-read 409 must include numeric `now`: {body_claim}"));
    assert!(
        claim_now_ms >= claim_read_ms && claim_now_ms - claim_read_ms <= 60_000,
        "fresh claim read_at ({claim_read_ms}) vs now ({claim_now_ms}) must be within 60 s"
    );

    // 3. `already_delivered` (read receipts OFF, unread) must NOT return `read_at`.
    assert_eq!(send_msg(&hub, &bob, &ann.0, "m-deliv-norr", "delivered no rr").await.code(), 200);
    assert_eq!(
        receipt(
            &hub,
            &ann,
            json!({ "id": "m-deliv-norr", "state": "delivered", "at": "2026-12-06T12:00:00.000Z", "read_receipts": false }),
        )
        .await,
        1
    );
    let r_deliv = cancel(&hub, &bob, "m-deliv-norr").await;
    assert_eq!(r_deliv.code(), 409, "{}", r_deliv.text());
    let body_deliv = r_deliv.json();
    assert_eq!(body_deliv["reason"], json!("already_delivered"));
    assert!(body_deliv.get("read_at").is_none(), "already_delivered must omit read_at: {body_deliv}");

    let _ = std::fs::remove_dir_all(&data);
}
