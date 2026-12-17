//! Shared helpers for the feed suites (tests/feeds_*.rs; feature `feeds`,
//! v2.11.0). Every piece's tests use these, so a change to how a feed call
//! is made is one change here.

#![allow(dead_code)]

use std::sync::Arc;

use mailhub::Hub;
use serde_json::{json, Map, Value};

use super::*;

/// What schema 27 (feeds) adds, dropped: a test that fakes an older schema
/// runs this first (AGENTS.md: such a test drops what newer schemas add).
pub const DROP_SCHEMA_27: &str = "DROP TABLE IF EXISTS feed_push_marks, feed_admin_log, feed_news, feed_changes, feed_ops,
       feed_read_ranges, feed_accounts, feed_pictures, feed_reactions, feed_files, feed_removal_tree, feed_posts, feeds;
     ALTER TABLE mailbox_heads DROP COLUMN IF EXISTS feed_seq;
     ALTER TABLE device_push DROP COLUMN IF EXISTS feeds;";

/// A registered address: (slug, secret).
pub type Id = (String, String);

/// A fresh database and hub for one test. `extra` are more HUB_* variables.
pub async fn feed_hub(tag: &str, extra: &[(&str, &str)]) -> (TestPg, String, Arc<Hub>) {
    let pg = TestPg::start();
    let url = pg.fresh_db(tag).await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-feeds-{tag}-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let h = hub(&url, &data, extra).await;
    (pg, url, h)
}

pub async fn register_kind(hub: &Arc<Hub>, name: &str, kind: &str) -> Id {
    let slug = format!("{name}.fd.{}", token_hex3());
    let secret = token_hex16();
    let r = Call::new("POST", "/api/register")
        .auth(pair(&slug, &secret))
        .json(json!({ "slug": slug, "org_name": name, "username": name, "kind": kind }))
        .send(hub)
        .await;
    assert_eq!(r.code(), 200, "register {slug}: {}", r.text());
    (slug, secret)
}

pub async fn register(hub: &Arc<Hub>, name: &str) -> Id {
    register_kind(hub, name, "person").await
}

/// `body` with the hub's id and the caller's slug added (the common
/// selector of every feed POST).
pub fn with_selector(hub: &Arc<Hub>, who: &Id, body: Value) -> Value {
    let mut m: Map<String, Value> = match body {
        Value::Object(m) => m,
        _ => Map::new(),
    };
    m.entry("hub_id").or_insert_with(|| json!(hub.hub_id));
    m.entry("slug").or_insert_with(|| json!(who.0));
    Value::Object(m)
}

/// A feed POST with the common selector filled in.
pub async fn feed_post(hub: &Arc<Hub>, who: &Id, path: &str, body: Value) -> Resp {
    Call::new("POST", path).auth(pair(&who.0, &who.1)).json(with_selector(hub, who, body)).send(hub).await
}

/// A feed POST exactly as given (no selector added).
pub async fn feed_post_raw(hub: &Arc<Hub>, who: &Id, path: &str, body: Value) -> Resp {
    Call::new("POST", path).auth(pair(&who.0, &who.1)).json(body).send(hub).await
}

/// A feed GET: `query` pairs plus hub_id and slug.
pub async fn feed_get(hub: &Arc<Hub>, who: &Id, path: &str, query: &[(&str, &str)]) -> Resp {
    let mut q = form_urlencoded::Serializer::new(String::new());
    q.append_pair("hub_id", &hub.hub_id);
    q.append_pair("slug", &who.0);
    for (k, v) in query {
        q.append_pair(k, v);
    }
    let path = format!("{path}?{}", q.finish());
    Call::new("GET", &path).auth(pair(&who.0, &who.1)).send(hub).await
}

/// A read with its Idempotency-Key.
pub async fn feed_read(hub: &Arc<Hub>, who: &Id, key: &str, body: Value) -> Resp {
    Call::new("POST", "/api/feeds/read")
        .auth(pair(&who.0, &who.1))
        .header("idempotency-key", key.to_string())
        .json(with_selector(hub, who, body))
        .send(hub)
        .await
}

/// A fresh retry key.
pub fn op() -> String {
    format!("op-{}", token_hex16())
}

/// Send `body` to `feed`, creating it if missing; asserts 200.
pub async fn post_text(hub: &Arc<Hub>, who: &Id, feed: &str, body: &str) -> Value {
    let r = feed_post(hub, who, "/api/feeds/send", json!({ "feed_id": feed, "op": op(), "body": body, "create_if_missing": true })).await;
    assert_eq!(r.code(), 200, "send to {feed}: {}", r.text());
    r.json()
}

/// The seqs of a page's posts, as numbers, in the order returned.
pub fn seqs(page: &Value) -> Vec<u64> {
    page["posts"].as_array().map(|a| a.iter().map(|p| p["seq"].as_str().unwrap().parse().unwrap()).collect()).unwrap_or_default()
}

/// The feed error envelope's code.
pub fn code_of(r: &Resp) -> String {
    r.json()["code"].as_str().unwrap_or("").to_string()
}

/// Block `other` as `who` (POST /api/blocks).
pub async fn block(hub: &Arc<Hub>, who: &Id, other: &str) {
    let r = Call::new("POST", "/api/blocks").auth(pair(&who.0, &who.1)).json(json!({ "address": other, "blocked": true })).send(hub).await;
    assert_eq!(r.code(), 200, "block {other}: {}", r.text());
}
