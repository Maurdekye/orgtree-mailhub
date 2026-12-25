//! `listening_ms`: a hub says how long it has been taking receives from devices, so
//! that a sender believes its first answer sooner (docs/multi-hub-v1.md section 2,
//! "How long the hub has listened", and section 3 rule 0). What keeps every device's
//! copy is the stored list of closed devices; the time only shortens a wait. So the
//! hub leaves it out while it knows of a device that list can't name.
//!
//!     HUB_TEST_PG=<folder> cargo test --features test-clock --test listening -- --nocapture
#![cfg(all(feature = "multihub", feature = "test-clock"))]
mod support;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use mailhub::Hub;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};
use support::feeds::*;
use support::*;

const MINUTE: u64 = 60_000;

fn day() -> i64 {
    mailhub::clock::now().timestamp_millis() / 86_400_000
}
/// One receive by a device that advertises.
async fn app(h: &Arc<Hub>, id: &Id, device: &str, n: u8) {
    let r = json!({"advertise":B64.encode([n; 16]),"generation":"1"});
    let r = Call::new("POST", "/api/sync")
        .auth(pair(&id.0, &id.1))
        .json(json!({"device_id":device,"wait":0,"receiver_dedup_v1":true,"routes":r}))
        .send(h)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
}
/// One receive by an old app.
async fn old_app(h: &Arc<Hub>, id: &Id, device: &str) {
    let r = Call::new("POST", "/api/sync").auth(pair(&id.0, &id.1)).json(json!({"device_id":device,"wait":0})).send(h).await;
    assert_eq!(r.code(), 200, "{}", r.text());
}
/// The whole `routes` answer `viewer` gets.
async fn answer(h: &Arc<Hub>, viewer: &Id) -> Value {
    let r = Call::new("POST", "/api/sync")
        .auth(pair(&viewer.0, &viewer.1))
        .json(json!({"device_id":"viewer","wait":0,"receiver_dedup_v1":true,"routes":{"want":true,"epoch":day()}}))
        .send(h)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let v = r.json()["routes"].clone();
    assert!(v["peers"].is_array(), "{}", r.text());
    v
}
fn row(answer: &Value, who: &Id) -> Value {
    answer["peers"].as_array().unwrap().iter().find(|p| p["address"] == who.0).cloned().unwrap_or(Value::Null)
}
/// (open, closed, without a name)
fn counts(row: &Value) -> (usize, usize, bool) {
    let n = |k: &str| row.get(k).and_then(Value::as_array).map_or(0, Vec::len);
    (n("devices"), n("closed"), row.get("closed_legacy") == Some(&json!(true)))
}
fn listening(answer: &Value) -> Option<u64> {
    answer.get("listening_ms").map(|v| v.as_u64().unwrap_or_else(|| panic!("not a whole number: {v}")))
}
async fn run(url: &str, sql: &str) {
    sql_client(url).await.batch_execute(sql).await.unwrap();
}

#[tokio::test]
async fn the_leases_run_out_in_a_hub_that_runs_on() {
    let (_pg, _url, h) = feed_hub("listenlapse", &[]).await;
    let (a, b) = (register(&h, "alice").await, register(&h, "bob").await);
    app(&h, &b, "desk", 1).await;
    old_app(&h, &b, "tablet").await;
    // before the doors serve, the hub says no time
    assert_eq!(listening(&answer(&h, &a).await), None);
    h.listening();
    let v = answer(&h, &a).await;
    assert!(listening(&v).unwrap() < MINUTE, "{v}");
    assert_eq!(counts(&row(&v, &b)).0, 1, "{v}");
    assert_eq!(row(&v, &b)["legacy_present"], true, "{v}");
    // nothing reaches the hub for ten minutes: its tunnel is down, the process runs on
    h.advance_routes(Duration::from_millis(10 * MINUTE));
    let v = answer(&h, &a).await;
    assert_eq!(counts(&row(&v, &b)), (0, 1, true), "a named device is closed, one without a name is said to be there: {v}");
    assert!(listening(&v).unwrap() >= 10 * MINUTE, "{v}");
    // the time isn't in a push answer, nor in an answer that is an error
    let r = Call::new("POST", "/api/sync")
        .auth(pair(&a.0, &a.1))
        .json(json!({"device_id":"viewer","wait":0,"receiver_dedup_v1":true,"routes":{"want":true,"epoch":day(),"next":"A".repeat(48)},"push_dedup":{"want":true,"epoch":day()}}))
        .send(&h)
        .await;
    let v = r.json();
    assert_eq!(v["routes"], json!({"error":"reset"}), "{v}");
    assert!(v["push_dedup"].get("listening_ms").is_none(), "{v}");
}

#[tokio::test]
async fn a_client_next_to_the_hub_keeps_nobody_else_open() {
    let (_pg, _url, h) = feed_hub("listenlocal", &[]).await;
    let (a, b, local) = (register(&h, "alice").await, register(&h, "bob").await, register(&h, "local").await);
    h.listening();
    app(&h, &b, "phone", 2).await;
    // the tunnel is down for ten minutes; an app on the hub's own PC asks all the time
    for _ in 0..20 {
        app(&h, &local, "pc", 3).await;
        h.advance_routes(Duration::from_millis(MINUTE / 2));
    }
    app(&h, &local, "pc", 3).await;
    let v = answer(&h, &a).await;
    assert_eq!(counts(&row(&v, &local)), (1, 0, false), "{v}");
    assert_eq!(counts(&row(&v, &b)), (0, 1, false), "{v}");
    assert!(listening(&v).unwrap() >= 10 * MINUTE, "the hub was never silent, and says its whole time: {v}");
}

#[tokio::test]
async fn a_device_that_could_not_be_stored_takes_the_time_away() {
    let (_pg, url, h) = feed_hub("listenwrite", &[]).await;
    let (a, b) = (register(&h, "alice").await, register(&h, "bob").await);
    h.listening();
    app(&h, &b, "desk", 1).await;
    assert!(listening(&answer(&h, &a).await).is_some());
    // the phone's row can't be written; its receive is answered all the same
    run(
        &url,
        "CREATE FUNCTION no_phone() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN IF NEW.device_id = 'phone' THEN RAISE EXCEPTION 'no row for the phone'; END IF; RETURN NEW; END $$;
         CREATE TRIGGER no_phone BEFORE INSERT OR UPDATE ON route_devices FOR EACH ROW EXECUTE FUNCTION no_phone();",
    )
    .await;
    app(&h, &b, "phone", 2).await;
    let v = answer(&h, &a).await;
    assert_eq!((counts(&row(&v, &b)).0, listening(&v)), (2, None), "open and named, and no time: {v}");
    // its lease runs out: no list names it, which is why the hub still says no time
    h.advance_routes(Duration::from_millis(10 * MINUTE));
    let v = answer(&h, &a).await;
    assert_eq!((counts(&row(&v, &b)), listening(&v)), ((0, 1, false), None), "only the desk is closed: {v}");
    // another device's good write doesn't bring the time back
    app(&h, &b, "desk", 1).await;
    assert_eq!(listening(&answer(&h, &a).await), None);
    // it keeps asking: the 30 days count from its last receive, not from the first failure
    h.advance_routes(Duration::from_millis(29 * 24 * 60 * MINUTE));
    app(&h, &b, "phone", 2).await;
    h.advance_routes(Duration::from_millis(2 * 24 * 60 * MINUTE));
    assert_eq!(listening(&answer(&h, &a).await), None, "31 days after the first failure, 2 after the last");
    // the write works again
    run(&url, "DROP TRIGGER no_phone ON route_devices").await;
    app(&h, &b, "phone", 2).await;
    app(&h, &b, "desk", 1).await;
    let v = answer(&h, &a).await;
    assert_eq!(counts(&row(&v, &b)).0, 2, "{v}");
    assert!(listening(&v).unwrap() >= 10 * MINUTE, "{v}");
    h.advance_routes(Duration::from_millis(10 * MINUTE));
    assert_eq!(counts(&row(&answer(&h, &a).await, &b)), (0, 2, false));

    // more live sessions than the table holds: the ones over the limit get no row
    let c = register(&h, "carol").await;
    for n in 0..=128u8 {
        let r = json!({"advertise":B64.encode([n; 16]),"generation":"1"});
        let r = Call::new("POST", "/api/sync")
            .auth(pair(&c.0, &c.1))
            .json(json!({"device_id":format!("d{n}"),"wait":0,"receiver_dedup_v1":true,"routes":r}))
            .send(&h)
            .await;
        assert_eq!(r.code(), 200, "{}", r.text());
    }
    // While they are open the hub gives a viewer no list at all, which forgets nobody.
    let r = Call::new("POST", "/api/sync")
        .auth(pair(&a.0, &a.1))
        .json(json!({"device_id":"viewer","wait":0,"receiver_dedup_v1":true,"routes":{"want":true,"epoch":day()}}))
        .send(&h)
        .await;
    assert_eq!(r.json()["routes"], json!({"error":"overflow"}), "{}", r.text());
    // Their leases run out: the list is back, and the one without a row is in none.
    h.advance_routes(Duration::from_millis(10 * MINUTE));
    let v = answer(&h, &a).await;
    assert_eq!((counts(&row(&v, &c)).0, listening(&v)), (0, None), "one session too many: {v}");
}

#[tokio::test]
async fn a_growing_time_is_no_news() {
    let (_pg, _url, h) = feed_hub("listennews", &[]).await;
    let (a, b) = (register(&h, "alice").await, register(&h, "bob").await);
    h.listening();
    app(&h, &b, "desk", 1).await;
    let ask = |wait: u64, cursor: Value, routes: Value| {
        let mut body = json!({"device_id":"viewer","wait":wait,"receiver_dedup_v1":true,"routes":routes});
        if !cursor.is_null() {
            body["cursor"] = cursor;
        }
        Call::new("POST", "/api/sync").auth(pair(&a.0, &a.1)).json(body)
    };
    let r = ask(0, Value::Null, json!({"want":true,"epoch":day()})).send(&h).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let (cursor, first) = (r.json()["cursor"].clone(), r.json()["routes"].clone());
    let rev = first["rev"].as_str().unwrap().to_owned();
    // a request that knows this list waits; the time alone doesn't answer it
    let started = Instant::now();
    let r = ask(2, cursor.clone(), json!({"want":true,"epoch":day(),"rev":rev})).send(&h).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert!(started.elapsed() >= Duration::from_millis(1_800), "answered after {:?}: {}", started.elapsed(), r.text());
    // POSITIVE CONTROL: a change in the list does answer it
    let started = Instant::now();
    let (waiting, _) = tokio::join!(ask(20, cursor, json!({"want":true,"epoch":day(),"rev":first["rev"]})).send(&h), async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        app(&h, &b, "phone", 2).await;
    });
    assert!(started.elapsed() < Duration::from_secs(10), "{:?}", started.elapsed());
    assert_eq!(counts(&row(&waiting.json()["routes"], &b)).0, 2, "{}", waiting.text());
    let b = register(&h, "bert").await;
    app(&h, &b, "desk", 1).await;
    let first = answer(&h, &a).await;
    tokio::time::sleep(Duration::from_millis(1_900)).await;
    let second = answer(&h, &a).await;
    let base = |v: &Value| v["rev"].as_str().unwrap().split('.').next().unwrap().to_owned();
    assert_eq!(base(&first), base(&second), "the same list has the same revision");
    assert!(listening(&second).unwrap() >= listening(&first).unwrap() + 1_800, "{first} {second}");
}

#[tokio::test]
async fn a_hub_that_restarted_names_its_devices_whenever_it_is_reached() {
    let (_pg, url, h) = feed_hub("listenback", &[]).await;
    let (a, b) = (register(&h, "alice").await, register(&h, "bob").await);
    app(&h, &b, "desk", 1).await;
    app(&h, &b, "phone", 2).await;
    // another hub process on the same database; its tunnel comes up ten minutes later
    let data = std::env::temp_dir().join(format!("orgtree-hub-listening-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let h = hub(&url, &data, &[]).await;
    h.listening();
    h.advance_routes(Duration::from_millis(10 * MINUTE));
    let v = answer(&h, &a).await;
    assert_eq!(counts(&row(&v, &b)), (0, 2, false), "{v}");
    assert!(listening(&v).unwrap() >= 10 * MINUTE, "{v}");
}
