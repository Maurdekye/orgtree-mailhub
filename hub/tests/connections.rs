//! The database pool under load (v2.12.2). A request that asks for a second
//! connection while it holds one stops the whole hub as soon as as many of
//! them come together as the pool has connections: here with 4 connections and
//! 32 requests at once. In a debug build `Db::get` panics on such a request
//! even when it comes alone, in every test of this suite.
//!
//!     HUB_TEST_PG=<folder> cargo test --test connections -- --nocapture

mod support;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mailhub::Hub;
use serde_json::{json, Value};
use support::feeds::*;
use support::*;

const POOL: usize = 4;
const AT_ONCE: usize = 32;
/// Far more than the work takes, and less than the 30 s a request waits for a connection.
const SOON: Duration = Duration::from_secs(20);

type Request = Pin<Box<dyn Future<Output = Resp> + Send>>;

async fn all_answered(what: &str, requests: Vec<Request>) -> Vec<Resp> {
    let n = requests.len();
    let tasks: Vec<_> = requests.into_iter().map(tokio::spawn).collect();
    let answers = tokio::time::timeout(SOON, futures::future::join_all(tasks)).await;
    let answers = answers.unwrap_or_else(|_| panic!("{what}: the hub stands still with {n} requests at once and {POOL} connections"));
    let answers: Vec<Resp> = answers.into_iter().map(|a| a.unwrap_or_else(|e| panic!("{what}: {e}"))).collect();
    for a in &answers {
        assert_eq!(a.code(), 200, "{what}: {}", a.text());
    }
    answers
}

fn send(hub: &Arc<Hub>, from: &Id, to: &str, id: &str) -> Request {
    let (hub, from, body) = (hub.clone(), from.clone(), json!({ "id": id, "to": to, "body": format!("mail {id}") }));
    Box::pin(async move { Call::new("POST", "/api/send").auth(pair(&from.0, &from.1)).json(body).send(&hub).await })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn more_messages_at_once_than_connections() {
    let (_pg, url, hub) = feed_hub("connsend", &[("HUB_DB_POOL", "4")]).await;
    let (a, b) = (register(&hub, "alice").await, register(&hub, "bob").await);
    let round = || (0..AT_ONCE).map(|i| send(&hub, &a, &b.0, &format!("m{i}"))).collect::<Vec<_>>();
    let first = all_answered("send", round()).await;
    assert!(first.iter().all(|r| r.json()["duplicate"] == json!(false)));
    // sent again, as a client does that saw an error: each is there once
    let again = all_answered("send again", round()).await;
    assert!(again.iter().all(|r| r.json()["duplicate"] == json!(true)));
    let db = sql_client(&url).await;
    let (n, ids): (i64, i64) = {
        let r = db.query_one("SELECT count(*), count(DISTINCT id) FROM messages WHERE from_slug = $1", &[&a.0]).await.unwrap();
        (r.get(0), r.get(1))
    };
    assert_eq!((n, ids), (AT_ONCE as i64, AT_ONCE as i64));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn more_feed_requests_at_once_than_connections() {
    let (_pg, _url, hub) = feed_hub("connfeed", &[("HUB_DB_POOL", "4")]).await;
    let a = register(&hub, "alice").await;
    let mut posts = Vec::new();
    for i in 0..AT_ONCE {
        posts.push(post_text(&hub, &a, "busy", &format!("p{i}")).await["post_id"].as_str().unwrap().to_string());
    }
    let post = |path: &'static str, body: Value| -> Request {
        let (hub, a) = (hub.clone(), a.clone());
        Box::pin(async move { feed_post(&hub, &a, path, body).await })
    };
    let get = |path: &'static str, q: Vec<(&'static str, &'static str)>| -> Request {
        let (hub, a) = (hub.clone(), a.clone());
        let path = format!("{path}?hub_id={}{}", hub.hub_id, q.iter().map(|(k, v)| format!("&{k}={v}")).collect::<String>());
        Box::pin(async move { Call::new("GET", &path).auth(pair(&a.0, &a.1)).send(&hub).await })
    };
    let read = || -> Request {
        let (hub, a) = (hub.clone(), a.clone());
        Box::pin(async move { feed_read(&hub, &a, &op(), json!({ "feed_id": "busy" })).await })
    };
    all_answered("list", (0..AT_ONCE).map(|_| get("/api/feeds", vec![])).collect()).await;
    all_answered("resolve", (0..AT_ONCE).map(|_| get("/api/feeds/resolve", vec![("feed_id", "busy")])).collect()).await;
    all_answered("read", (0..AT_ONCE).map(|_| read()).collect()).await;
    all_answered("post", (0..AT_ONCE).map(|i| post("/api/feeds/send", json!({ "feed_id": "busy", "op": op(), "body": format!("again {i}") }))).collect()).await;
    all_answered("react", posts.iter().map(|p| post("/api/feeds/reactions", json!({ "feed_id": "busy", "post_id": p, "action": "add", "emoji": "👍", "op": op() }))).collect()).await;
    all_answered("name", (0..AT_ONCE).map(|i| post("/api/feeds/name", json!({ "feed_id": "busy", "name": format!("n{i}"), "op": op() }))).collect()).await;
    all_answered("remove", posts.iter().map(|p| post("/api/feeds/remove", json!({ "feed_id": "busy", "post_id": p, "op": op() }))).collect()).await;
}

/// Every connection in use for longer than a request waits: health still answers, and a message refused meanwhile
/// arrives once when it is sent again.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn no_connection_free() {
    let (_pg, url, hub) = feed_hub("connnone", &[("HUB_DB_POOL", "4")]).await;
    let (a, b) = (register(&hub, "alice").await, register(&hub, "bob").await);
    let mut held = Vec::new();
    for _ in 0..POOL {
        held.push(hub.db.get().await.unwrap());
    }
    let refused = tokio::spawn(send(&hub, &a, &b.0, "late"));
    let t = Instant::now();
    let h = tokio::time::timeout(Duration::from_millis(2500), Call::new("GET", "/healthz").send(&hub)).await;
    let h = h.expect("health must answer within the 3 s its container check waits");
    assert_eq!(h.code(), 200, "{}", h.text());
    assert_eq!((h.json()["ok"].clone(), h.json()["database_busy"].clone()), (json!(true), json!(true)));
    println!("  ok  health with no connection free: {:?}", t.elapsed());
    let refused = refused.await.unwrap();
    assert_eq!(refused.code(), 500, "{}", refused.text());
    drop(held);
    let h = Call::new("GET", "/healthz").send(&hub).await.json();
    assert_eq!((h["orgs"].clone(), h.get("database_busy")), (json!(2), None));
    for duplicate in [false, true] {
        let r = send(&hub, &a, &b.0, "late").await;
        assert_eq!((r.code(), r.json()["duplicate"].clone()), (200, json!(duplicate)), "{}", r.text());
    }
    let n: i64 = sql_client(&url).await.query_one("SELECT count(*) FROM messages", &[]).await.unwrap().get(0);
    assert_eq!(n, 1);
}
