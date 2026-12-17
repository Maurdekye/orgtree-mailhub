//! Feeds A3 (Mail hub 2.11.0, feature `feeds`): the extras on top of the
//! foundation. Black-box requests through the in-process harness, written
//! from the client contract (feeds-client-contract.md A5, and the Name part
//! of A3) before the implementation exists.
//!
//! Proves: withdrawal by the author only (tombstone, downloads, reactions and
//! replies disabled, retry receipts, address turnover); reactions (canonical
//! emoji, 10 per actor, 20 per post, the shared 60 per minute limiter, counts
//! and names through the reader's blocks); the display name (rules, hub
//! stamps strictly increasing, the most recent wins, a replay never
//! overwrites newer data); the picture (PNG rules, hub revision, clear keeps
//! its stamp, a filtered setter masked); files (staged privately, length and
//! digest checked, bound at send, readable by every admitted reader, single
//! Range, the response headers, never a direct-mail attachment and the
//! reverse, gone with the post).

mod support;

use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use mailhub::Hub;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use support::*;

type Id = (String, String);

struct Fx {
    _pg: TestPg,
    hub: Arc<Hub>,
    hub_id: String,
    url: String,
    data: std::path::PathBuf,
}

async fn fresh(tag: &str, extra: &[(&str, &str)]) -> Fx {
    let pg = TestPg::start();
    let url = pg.fresh_db(tag).await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-fx-{tag}-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, extra).await;
    let health = Call::new("GET", "/healthz").send(&hub).await.json();
    let hub_id = health["hub_id"].as_str().expect("healthz hub_id").to_string();
    Fx { _pg: pg, hub, hub_id, url, data }
}

async fn register_with(hub: &Arc<Hub>, slug: &str, secret: &str) -> Id {
    let r = Call::new("POST", "/api/register")
        .auth(pair(slug, secret))
        .json(json!({ "slug": slug, "org_name": slug, "username": "fx", "kind": "person" }))
        .send(hub)
        .await;
    assert_eq!(r.code(), 200, "register {slug}: {}", r.text());
    (slug.to_string(), secret.to_string())
}

async fn register(hub: &Arc<Hub>, name: &str) -> Id {
    register_with(hub, &format!("{name}.fx.{}", token_hex3()), &token_hex16()).await
}

fn op() -> String {
    format!("op-{}", token_hex16())
}

impl Fx {
    async fn post(&self, who: &Id, path: &str, mut body: Value) -> Resp {
        body["hub_id"] = json!(self.hub_id);
        Call::new("POST", path).auth(pair(&who.0, &who.1)).json(body).send(&self.hub).await
    }

    /// Read and subscribe take their retry key in the header only.
    async fn post_keyed(&self, who: &Id, path: &str, mut body: Value) -> Resp {
        body["hub_id"] = json!(self.hub_id);
        Call::new("POST", path)
            .auth(pair(&who.0, &who.1))
            .header("idempotency-key", op())
            .json(body)
            .send(&self.hub)
            .await
    }

    async fn get(&self, who: &Id, path: &str, query: &[(&str, &str)]) -> Resp {
        let mut q = format!("hub_id={}", self.hub_id);
        for (k, v) in query {
            q.push_str(&format!("&{k}={}", enc(v)));
        }
        let full = format!("{path}?{q}");
        Call::new("GET", &full).auth(pair(&who.0, &who.1)).send(&self.hub).await
    }

    /// A post (and, with `create`, the feed's first one). Returns the post id.
    async fn send(&self, who: &Id, feed: &str, body: &str, create: bool) -> String {
        let mut req = json!({ "feed_id": feed, "op": op(), "body": body });
        if create {
            req["create_if_missing"] = json!(true);
        }
        let r = self.post(who, "/api/feeds/send", req).await;
        assert_eq!(r.code(), 200, "send to {feed}: {}", r.text());
        r.json()["post_id"].as_str().expect("post_id").to_string()
    }

    async fn send_with(&self, who: &Id, mut req: Value) -> Resp {
        if req.get("op").is_none() {
            req["op"] = json!(op());
        }
        self.post(who, "/api/feeds/send", req).await
    }

    /// Every visible post of the feed for `who` (marks them read; fine here).
    async fn posts(&self, who: &Id, feed: &str) -> Vec<Value> {
        let r = self.post_keyed(who, "/api/feeds/read", json!({ "feed_id": feed, "limit": 256 })).await;
        assert_eq!(r.code(), 200, "read {feed}: {}", r.text());
        r.json()["posts"].as_array().cloned().unwrap_or_default()
    }

    async fn post_of(&self, who: &Id, feed: &str, post_id: &str) -> Option<Value> {
        self.posts(who, feed).await.into_iter().find(|p| p["id"] == json!(post_id))
    }

    async fn resolve(&self, who: &Id, feed: &str) -> Resp {
        self.get(who, "/api/feeds/resolve", &[("feed_id", feed)]).await
    }

    async fn remove(&self, who: &Id, feed: &str, post_id: &str, op: &str) -> Resp {
        self.post(who, "/api/feeds/remove", json!({ "feed_id": feed, "post_id": post_id, "op": op })).await
    }

    async fn react(&self, who: &Id, feed: &str, post_id: &str, action: &str, emoji: &str, op: &str) -> Resp {
        self.post(
            who,
            "/api/feeds/reactions",
            json!({ "feed_id": feed, "post_id": post_id, "action": action, "emoji": emoji, "op": op }),
        )
        .await
    }

    async fn set_name(&self, who: &Id, feed: &str, name: Value, op: &str) -> Resp {
        self.post(who, "/api/feeds/name", json!({ "feed_id": feed, "name": name, "op": op })).await
    }

    async fn set_picture(&self, who: &Id, feed: &str, data: Value, op: &str) -> Resp {
        self.post(who, "/api/feeds/picture", json!({ "feed_id": feed, "data": data, "op": op })).await
    }

    async fn picture(&self, who: &Id, feed: &str) -> Resp {
        self.get(who, "/api/feeds/picture", &[("feed_id", feed)]).await
    }

    /// `POST /api/feeds/files` with the raw bytes and the declared length and digest.
    async fn upload_raw(&self, who: &Id, query: &[(&str, &str)], bytes: Vec<u8>) -> Resp {
        let mut q = format!("hub_id={}", self.hub_id);
        for (k, v) in query {
            q.push_str(&format!("&{k}={}", enc(v)));
        }
        let path = format!("/api/feeds/files?{q}");
        Call::new("POST", &path)
            .auth(pair(&who.0, &who.1))
            .header("content-type", "application/octet-stream")
            .content(bytes)
            .send(&self.hub)
            .await
    }

    async fn upload(&self, who: &Id, feed: &str, name: &str, bytes: &[u8]) -> Resp {
        let len = bytes.len().to_string();
        let digest = sha_hex(bytes);
        let o = op();
        self.upload_raw(
            who,
            &[("feed_id", feed), ("op", o.as_str()), ("name", name), ("bytes", len.as_str()), ("sha256", digest.as_str())],
            bytes.to_vec(),
        )
        .await
    }

    async fn upload_ok(&self, who: &Id, feed: &str, name: &str, bytes: &[u8]) -> String {
        let r = self.upload(who, feed, name, bytes).await;
        assert_eq!(r.code(), 200, "upload: {}", r.text());
        r.json()["file"]["id"].as_str().expect("file.id").to_string()
    }

    async fn download(&self, who: &Id, feed: &str, post_id: &str, file_id: &str, range: Option<&str>) -> Resp {
        let path = format!("/api/feeds/files/{file_id}?hub_id={}&feed_id={feed}&post_id={post_id}", self.hub_id);
        let mut c = Call::new("GET", &path).auth(pair(&who.0, &who.1));
        if let Some(r) = range {
            c = c.header("range", r);
        }
        c.send(&self.hub).await
    }

    async fn block(&self, who: &Id, address: &str, on: bool) {
        let r = Call::new("POST", "/api/blocks")
            .auth(pair(&who.0, &who.1))
            .json(json!({ "address": address, "blocked": on }))
            .send(&self.hub)
            .await;
        assert_eq!(r.code(), 200, "block: {}", r.text());
    }
}

fn enc(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn sha_hex(b: &[u8]) -> String {
    hex::encode(Sha256::digest(b))
}

fn feed_slug(tag: &str) -> String {
    format!("{tag}-{}", token_hex3())
}

/// A new-style error: `{"code", "detail"}` with the status's default code.
fn assert_err(r: &Resp, status: u16, code: &str) {
    assert_eq!(r.code(), status, "expected {status} {code}: {}", r.text());
    assert_eq!(r.json()["code"], json!(code), "error code: {}", r.text());
    assert!(r.json()["detail"].is_string(), "error detail: {}", r.text());
}

fn png_bytes(w: u32, h: u32, color: u8) -> Vec<u8> {
    let mut bytes = Vec::new();
    {
        let mut e = png::Encoder::new(&mut bytes, w, h);
        e.set_color(png::ColorType::Rgba);
        e.set_depth(png::BitDepth::Eight);
        e.write_header().unwrap().write_image_data(&vec![color; (w * h * 4) as usize]).unwrap();
    }
    bytes
}

fn at(v: &Value) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339(v.as_str().unwrap_or_else(|| panic!("an RFC 3339 time, got {v}")))
        .unwrap_or_else(|e| panic!("an RFC 3339 time, got {v}: {e}"))
        .with_timezone(&chrono::Utc)
}

// ------------------------------------------------------------------ withdraw

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn withdraw_by_the_author_only_with_retry_receipts() {
    let fx = fresh("fxremove", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let bob = register(&fx.hub, "bob").await;
    let feed = feed_slug("build");
    let p1 = fx.send(&ann, &feed, "first", true).await;
    let p2 = fx.send(&bob, &feed, "second", false).await;

    // someone else's post: 404, as if it did not exist
    let r = fx.remove(&bob, &feed, &p1, &op()).await;
    assert_err(&r, 404, "feed_not_found");
    // a post that does not exist, and a feed that does not exist
    assert_err(&fx.remove(&ann, &feed, "p-none", &op()).await, 404, "feed_not_found");
    assert_err(&fx.remove(&ann, &feed_slug("none"), &p1, &op()).await, 404, "feed_not_found");

    // the author, after the post was read by others
    assert!(fx.post_of(&bob, &feed, &p1).await.is_some());
    let d1 = op();
    let r = fx.remove(&ann, &feed, &p1, &d1).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json(), json!({ "feed_id": feed, "post_id": p1, "removed": true, "duplicate": false }));

    // replay: the original receipt, marked duplicate
    let r = fx.remove(&ann, &feed, &p1, &d1).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json(), json!({ "feed_id": feed, "post_id": p1, "removed": true, "duplicate": true }));
    // the same operation id with other arguments: 409
    let r = fx.remove(&ann, &feed, &p2, &d1).await;
    assert_err(&r, 409, "feed_conflict");
    // a new operation on the removed post: it is gone (inferred: missing -> 404)
    assert_err(&fx.remove(&ann, &feed, &p1, &op()).await, 404, "feed_not_found");

    // pages omit it, for everyone; the other post stays
    for who in [&ann, &bob] {
        let ids: Vec<Value> = fx.posts(who, &feed).await.iter().map(|p| p["id"].clone()).collect();
        assert_eq!(ids, vec![json!(p2)], "pages after withdrawal");
    }
    // bob's post is untouched by ann's attempt and bob may withdraw it
    let r = fx.remove(&bob, &feed, &p2, &op()).await;
    assert_eq!(r.code(), 200, "{}", r.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn withdraw_disables_files_reactions_and_replies_and_reclaims_the_file() {
    let fx = fresh("fxremove2", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let bob = register(&fx.hub, "bob").await;
    let feed = feed_slug("build");
    fx.send(&ann, &feed, "start", true).await;
    let fid = fx.upload_ok(&ann, &feed, "plan.txt", b"the plan").await;
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body": "with a file", "files": [fid] })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let p = r.json()["post_id"].as_str().unwrap().to_string();
    assert_eq!(fx.download(&bob, &feed, &p, &fid, None).await.code(), 200);
    assert_eq!(fx.react(&bob, &feed, &p, "add", "👍", &op()).await.code(), 200);

    assert_eq!(fx.remove(&ann, &feed, &p, &op()).await.code(), 200);

    // downloads, reactions and replies to it are gone at once
    assert_err(&fx.download(&bob, &feed, &p, &fid, None).await, 404, "feed_not_found");
    assert_err(&fx.download(&ann, &feed, &p, &fid, None).await, 404, "feed_not_found");
    assert_err(&fx.react(&bob, &feed, &p, "add", "🎉", &op()).await, 404, "feed_not_found");
    let r = fx.send_with(&bob, json!({ "feed_id": feed, "body": "re", "reply_to": p })).await;
    assert_err(&r, 404, "feed_not_found");
    // the file can't be bound again by its uploader either
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body": "again", "files": [fid] })).await;
    assert_eq!(r.code(), 409, "a consumed upload: {}", r.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_owner_of_a_reused_address_cannot_withdraw_the_old_owners_posts() {
    let fx = fresh("fxturnover", &[]).await;
    let slug = format!("old.fx.{}", token_hex3());
    let first = register_with(&fx.hub, &slug, &token_hex16()).await;
    let feed = feed_slug("build");
    let p = fx.send(&first, &feed, "mine", true).await;
    let r = Call::new("POST", "/api/unregister").auth(pair(&first.0, &first.1)).json(json!({})).send(&fx.hub).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let second = register_with(&fx.hub, &slug, &token_hex16()).await;
    assert_err(&fx.remove(&second, &feed, &p, &op()).await, 404, "feed_not_found");
    assert!(fx.post_of(&second, &feed, &p).await.is_some(), "the old owner's post stays");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn withdrawal_reaches_a_subscriber_as_a_removed_change() {
    let fx = fresh("fxremovedlv", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let bob = register(&fx.hub, "bob").await;
    let feed = feed_slug("build");
    let p = fx.send(&ann, &feed, "hello", true).await;
    let r = fx.post_keyed(&bob, "/api/feeds/subscribe", json!({ "feed_id": feed, "limit": 0 })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let head = fx.resolve(&bob, &feed).await.json();
    let rev = head["feed"]["state"]["rev"].clone();
    let cursor = head["changes"].clone();
    assert_eq!(fx.remove(&ann, &feed, &p, &op()).await.code(), 200);
    let r = fx.post(&bob, "/api/feeds/delivery", json!({ "feed_id": feed, "rev": rev, "cursor": cursor, "limit": 50 })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let changes = r.json()["changes"].as_array().cloned().unwrap_or_default();
    let removed: Vec<&Value> = changes.iter().filter(|c| c["type"] == json!("removed")).collect();
    assert_eq!(removed.len(), 1, "one removed change: {changes:?}");
    assert_eq!(removed[0]["post"]["id"], json!(p));
    assert_eq!(removed[0]["post"]["feed_id"], json!(feed));
    assert_eq!(removed[0]["post"]["removed"], json!(true));
    assert!(removed[0]["post"]["seq"].is_string(), "seq is a decimal string");
    assert!(removed[0]["post"].get("body").is_none(), "no content in a tombstone");
}

// ------------------------------------------------------------------ reactions

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reactions_add_remove_noop_replay_and_caps() {
    let fx = fresh("fxreact", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let bob = register(&fx.hub, "bob").await;
    let feed = feed_slug("build");
    let p = fx.send(&ann, &feed, "ready", true).await;

    // every admitted reader may react, the author too
    let e1 = op();
    let r = fx.react(&bob, &feed, &p, "add", "👍", &e1).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["post_id"], json!(p));
    assert_eq!(r.json()["changed"], json!(true));
    assert_eq!(r.json()["duplicate"], json!(false));
    assert_eq!(r.json()["reactions"][0]["emoji"], json!("👍"));
    assert_eq!(r.json()["reactions"][0]["count"], json!(1));
    let r = fx.react(&ann, &feed, &p, "add", "👍", &op()).await;
    assert_eq!(r.json()["reactions"][0]["count"], json!(2), "{}", r.text());

    // a repeat add and an absent remove are no-ops
    let r = fx.react(&bob, &feed, &p, "add", "👍", &op()).await;
    assert_eq!((r.code(), r.json()["changed"].clone()), (200, json!(false)), "{}", r.text());
    let r = fx.react(&bob, &feed, &p, "remove", "🎉", &op()).await;
    assert_eq!((r.code(), r.json()["changed"].clone()), (200, json!(false)), "{}", r.text());

    // replay: duplicate, current reactions; other arguments under the same op: 409
    let r = fx.react(&bob, &feed, &p, "add", "👍", &e1).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["duplicate"], json!(true));
    assert_eq!(r.json()["reactions"][0]["count"], json!(2));
    assert_err(&fx.react(&bob, &feed, &p, "remove", "👍", &e1).await, 409, "feed_conflict");

    // the canonical emoji validator
    for bad in ["", "a", "👍👍", ":+1:", "\u{0}"] {
        assert_err(&fx.react(&bob, &feed, &p, "add", bad, &op()).await, 422, "feed_invalid");
    }
    let r = fx.post(&bob, "/api/feeds/reactions", json!({ "feed_id": feed, "post_id": p, "action": "toggle", "emoji": "👍", "op": op() })).await;
    assert_err(&r, 422, "feed_invalid");

    // read shows the counts and the visible actors
    let post = fx.post_of(&ann, &feed, &p).await.unwrap();
    let thumbs = post["reactions"].as_array().unwrap().iter().find(|e| e["emoji"] == json!("👍")).cloned().unwrap();
    assert_eq!(thumbs["count"], json!(2));
    let actors: Vec<String> = thumbs["actors"].as_array().unwrap().iter().map(|a| a.as_str().unwrap().to_string()).collect();
    assert!(actors.contains(&ann.0) && actors.contains(&bob.0), "actors: {actors:?}");

    // 10 per actor on a post
    let many = ["😀", "😃", "😄", "😁", "😆", "😅", "😂", "🤣", "😊"];
    for e in many {
        let r = fx.react(&bob, &feed, &p, "add", e, &op()).await;
        assert_eq!(r.code(), 200, "{e}: {}", r.text());
    }
    assert_err(&fx.react(&bob, &feed, &p, "add", "😇", &op()).await, 422, "feed_invalid");

    // 20 distinct on a post: bob's 10 are 10 distinct; a third actor adds 10 more
    let cat = register(&fx.hub, "cat").await;
    let more = ["🐶", "🐱", "🐭", "🐹", "🐰", "🦊", "🐻", "🐼", "🐨", "🐯"];
    for e in more {
        let r = fx.react(&cat, &feed, &p, "add", e, &op()).await;
        assert_eq!(r.code(), 200, "{e}: {}", r.text());
    }
    // 20 distinct now: a 21st distinct is refused, an existing one is fine
    assert_err(&fx.react(&ann, &feed, &p, "add", "🦁", &op()).await, 422, "feed_invalid");
    let r = fx.react(&ann, &feed, &p, "add", "🐶", &op()).await;
    assert_eq!(r.code(), 200, "{}", r.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reactions_share_the_hubs_60_per_minute_limiter() {
    let fx = fresh("fxreactrate", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let feed = feed_slug("build");
    let p = fx.send(&ann, &feed, "ready", true).await;
    for i in 0..60 {
        let action = if i % 2 == 0 { "add" } else { "remove" };
        let r = fx.react(&ann, &feed, &p, action, "👍", &op()).await;
        assert_eq!(r.code(), 200, "write {i}: {}", r.text());
    }
    let r = fx.react(&ann, &feed, &p, "add", "👍", &op()).await;
    assert_eq!(r.code(), 429, "{}", r.text());
    assert!(r.json()["retry_after"].as_i64().is_some_and(|s| s > 0), "{}", r.text());
    assert!(r.headers.get("retry-after").is_some(), "Retry-After header");
    // the same limiter as direct-mail reactions (the existing shared one)
    let bob = register(&fx.hub, "bob").await;
    let mid = format!("m-{}", token_hex16());
    let s = Call::new("POST", "/api/send")
        .auth(pair(&bob.0, &bob.1))
        .json(json!({ "id": mid, "to": ann.0, "body": "hi" }))
        .send(&fx.hub)
        .await;
    assert_eq!(s.code(), 200, "{}", s.text());
    let r = Call::new("POST", "/api/reactions")
        .auth(pair(&ann.0, &ann.1))
        .json(json!({ "message_id": mid, "emoji": "👍", "op": "add" }))
        .send(&fx.hub)
        .await;
    assert_eq!(r.code(), 429, "direct-mail reactions share the limiter: {}", r.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reaction_counts_and_names_follow_the_readers_blocks() {
    let fx = fresh("fxreactblock", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let bob = register(&fx.hub, "bob").await;
    let cat = register(&fx.hub, "cat").await;
    let feed = feed_slug("build");
    let p = fx.send(&ann, &feed, "ready", true).await;
    assert_eq!(fx.react(&bob, &feed, &p, "add", "👍", &op()).await.code(), 200);
    assert_eq!(fx.react(&cat, &feed, &p, "add", "👍", &op()).await.code(), 200);
    fx.block(&ann, &cat.0, true).await;

    // ann no longer sees cat's reaction, in read and in the reaction answer
    let post = fx.post_of(&ann, &feed, &p).await.unwrap();
    assert_eq!(post["reactions"], json!([{ "emoji": "👍", "count": 1, "actors": [bob.0] }]), "ann's view");
    let r = fx.react(&ann, &feed, &p, "add", "🎉", &op()).await;
    let thumbs = r.json()["reactions"].as_array().unwrap().iter().find(|e| e["emoji"] == json!("👍")).cloned().unwrap();
    assert_eq!(thumbs["count"], json!(1), "{}", r.text());
    // bob still sees both
    let post = fx.post_of(&bob, &feed, &p).await.unwrap();
    let thumbs = post["reactions"].as_array().unwrap().iter().find(|e| e["emoji"] == json!("👍")).cloned().unwrap();
    assert_eq!(thumbs["count"], json!(2));
    // cat, blocked by ann both ways, can't react to ann's post: it is not visible to cat
    assert_err(&fx.react(&cat, &feed, &p, "add", "🎉", &op()).await, 404, "feed_not_found");
    // a reaction notifies nobody: ann's unread count on a send is unchanged by it
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body": "count" })).await;
    assert_eq!(r.json()["unread"], json!(0), "reactions are not posts: {}", r.text());
}

// ------------------------------------------------------------------ name

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn display_name_rules_stamps_and_replay() {
    let fx = fresh("fxname", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let bob = register(&fx.hub, "bob").await;
    let feed = feed_slug("build");
    fx.send(&ann, &feed, "start", true).await;

    assert_err(&fx.set_name(&ann, &feed_slug("none"), json!("Nope"), &op()).await, 404, "feed_not_found");
    for bad in [json!(""), json!("   "), json!("a".repeat(49)), json!("two\nlines"), json!("tab\there"), json!("bidi\u{202E}x"), json!("nul\u{0}"), json!(5)] {
        assert_err(&fx.set_name(&ann, &feed, bad.clone(), &op()).await, 422, "feed_invalid");
    }
    // 48 scalar values in any script are fine
    let r = fx.set_name(&ann, &feed, json!("ש".repeat(48)), &op()).await;
    assert_eq!(r.code(), 200, "{}", r.text());

    // any poster may set it, trimmed
    let n1 = op();
    let r = fx.set_name(&bob, &feed, json!("  Build updates "), &n1).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let first = r.json();
    assert_eq!(first["feed_id"], json!(feed));
    assert_eq!(first["name"], json!("Build updates"));
    assert_eq!(first["by"], json!(bob.0));
    assert_eq!(first["duplicate"], json!(false));
    let t1 = at(&first["at"]);

    let n2 = op();
    let r = fx.set_name(&ann, &feed, json!("Builds"), &n2).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let t2 = at(&r.json()["at"]);
    assert!(t2 > t1, "hub stamps strictly increase: {t1} then {t2}");

    // a replay keeps its original stamp and does not replace the newer name
    let r = fx.set_name(&bob, &feed, json!("  Build updates "), &n1).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["duplicate"], json!(true));
    assert_eq!(r.json()["at"], first["at"]);
    assert_eq!(r.json()["name"], json!("Build updates"));
    assert_err(&fx.set_name(&bob, &feed, json!("Other"), &n1).await, 409, "feed_conflict");
    let f = fx.resolve(&bob, &feed).await.json()["feed"].clone();
    assert_eq!(f["name"], json!("Builds"));
    assert_eq!(f["name_by"], json!(ann.0));
    assert_eq!(at(&f["name_at"]), t2);

    // clearing with null is a change like any other, with its own later stamp
    let r = fx.set_name(&bob, &feed, Value::Null, &op()).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["name"], Value::Null);
    let t3 = at(&r.json()["at"]);
    assert!(t3 > t2);
    let f = fx.resolve(&ann, &feed).await.json()["feed"].clone();
    assert_eq!(f["name"], Value::Null);
    assert_eq!(at(&f["name_at"]), t3);

    // many changes within one millisecond still get strictly increasing stamps
    let mut last = t3;
    for i in 0..20 {
        let r = fx.set_name(&ann, &feed, json!(format!("N{i}")), &op()).await;
        let t = at(&r.json()["at"]);
        assert!(t > last, "change {i}: {last} then {t}");
        last = t;
    }
}

// ------------------------------------------------------------------ picture

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn picture_set_read_clear_rules_and_replay() {
    let fx = fresh("fxpicture", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let bob = register(&fx.hub, "bob").await;
    let feed = feed_slug("build");
    fx.send(&ann, &feed, "start", true).await;

    // never set: null metadata, null data and hash, zero dimensions and bytes
    let r = fx.picture(&bob, &feed).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let p = r.json();
    for k in ["revision", "by", "at", "sha256", "data"] {
        assert_eq!(p[k], Value::Null, "{k}: {p}");
    }
    assert_eq!((p["width"].clone(), p["height"].clone(), p["bytes"].clone()), (json!(0), json!(0), json!("0")));
    assert_err(&fx.picture(&bob, &feed_slug("none")).await, 404, "feed_not_found");

    // invalid images: 422; more than 262,144 bytes: 413
    assert_err(&fx.set_picture(&ann, &feed, json!("not base64!"), &op()).await, 422, "feed_invalid");
    assert_err(&fx.set_picture(&ann, &feed, json!(B64.encode(b"GIF89a....")), &op()).await, 422, "feed_invalid");
    assert_err(&fx.set_picture(&ann, &feed, json!(B64.encode(png_bytes(513, 513, 9))), &op()).await, 422, "feed_invalid");
    let mut big = png_bytes(2, 2, 1);
    big.resize(262_145, 0);
    assert_err(&fx.set_picture(&ann, &feed, json!(B64.encode(&big)), &op()).await, 413, "feed_too_large");
    assert_err(&fx.set_picture(&ann, &feed_slug("none"), json!(B64.encode(png_bytes(2, 2, 1))), &op()).await, 404, "feed_not_found");

    // any poster sets it; the hub supplies the revision and the stamp
    let img = png_bytes(4, 4, 7);
    let i1 = op();
    let r = fx.set_picture(&bob, &feed, json!(B64.encode(&img)), &i1).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let set1 = r.json();
    assert_eq!(set1["feed_id"], json!(feed));
    assert_eq!(set1["by"], json!(bob.0));
    assert_eq!(set1["duplicate"], json!(false));
    let rev1 = set1["revision"].as_str().unwrap().to_string();
    assert!(mailhub::api::pictures::valid_revision(&rev1), "revision {rev1}");
    let t1 = at(&set1["at"]);

    let p = fx.picture(&ann, &feed).await.json();
    assert_eq!(p["revision"], json!(rev1));
    assert_eq!(p["by"], json!(bob.0));
    assert_eq!(p["sha256"], json!(sha_hex(&img)));
    assert_eq!((p["width"].clone(), p["height"].clone()), (json!(4), json!(4)));
    assert_eq!(p["bytes"], json!(img.len().to_string()));
    assert_eq!(p["data"], json!(B64.encode(&img)));
    let f = fx.resolve(&ann, &feed).await.json()["feed"].clone();
    assert_eq!(at(&f["picture_at"]), t1);

    // a replay keeps its stamp and revision; other content under the op: 409
    let r = fx.set_picture(&bob, &feed, json!(B64.encode(&img)), &i1).await;
    assert_eq!((r.json()["duplicate"].clone(), r.json()["revision"].clone()), (json!(true), json!(rev1)), "{}", r.text());
    assert_err(&fx.set_picture(&bob, &feed, json!(B64.encode(png_bytes(4, 4, 8))), &i1).await, 409, "feed_conflict");

    // clear: null data; the clear keeps its own later stamp and revision
    let r = fx.set_picture(&ann, &feed, Value::Null, &op()).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let rev2 = r.json()["revision"].as_str().unwrap().to_string();
    assert!(rev2 > rev1, "revisions increase: {rev1} then {rev2}");
    let t2 = at(&r.json()["at"]);
    assert!(t2 > t1);
    let p = fx.picture(&bob, &feed).await.json();
    assert_eq!((p["data"].clone(), p["sha256"].clone()), (Value::Null, Value::Null));
    assert_eq!((p["width"].clone(), p["bytes"].clone()), (json!(0), json!("0")));
    assert_eq!(p["revision"], json!(rev2));
    assert_eq!(p["by"], json!(ann.0));
    assert_eq!(at(&p["at"]), t2);
    // the replay of the first set can't bring the picture back
    fx.set_picture(&bob, &feed, json!(B64.encode(&img)), &i1).await;
    assert_eq!(fx.picture(&bob, &feed).await.json()["data"], Value::Null);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_filtered_setters_picture_and_byline_are_masked() {
    let fx = fresh("fxpicmask", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let bob = register(&fx.hub, "bob").await;
    let feed = feed_slug("build");
    fx.send(&ann, &feed, "start", true).await;
    let img = png_bytes(2, 2, 3);
    let r = fx.set_picture(&bob, &feed, json!(B64.encode(&img)), &op()).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let rev = r.json()["revision"].clone();
    fx.block(&ann, &bob.0, true).await;
    let p = fx.picture(&ann, &feed).await.json();
    assert_eq!(p["data"], Value::Null, "masked data: {p}");
    assert_eq!(p["sha256"], Value::Null);
    assert_eq!(p["by"], Value::Null, "masked byline");
    // still enough to invalidate a stale cache
    assert_eq!(p["revision"], rev);
    assert!(p["at"].is_string());
    // bob's own view is unmasked
    assert_eq!(fx.picture(&bob, &feed).await.json()["data"], json!(B64.encode(&img)));
}

// ------------------------------------------------------------------ files

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upload_checks_length_digest_feed_and_retry() {
    let fx = fresh("fxupload", &[("HUB_MAX_FILE_BYTES", "4096")]).await;
    let ann = register(&fx.hub, "ann").await;
    let feed = feed_slug("build");
    fx.send(&ann, &feed, "start", true).await;
    let bytes = b"%PDF-1.7 not really".to_vec();
    let len = bytes.len().to_string();
    let digest = sha_hex(&bytes);

    let u1 = op();
    let q = [("feed_id", feed.as_str()), ("op", u1.as_str()), ("name", "plan.pdf"), ("bytes", len.as_str()), ("sha256", digest.as_str()), ("mime", "application/pdf")];
    let r = fx.upload_raw(&ann, &q, bytes.clone()).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let up = r.json();
    let file = up["file"].clone();
    assert!(file["id"].is_string());
    assert_eq!(file["name"], json!("plan.pdf"));
    assert_eq!(file["bytes"], json!(len));
    assert_eq!(file["mime"], json!("application/pdf"));
    assert_eq!(file["sha256"], json!(digest));
    assert_eq!(up["duplicate"], json!(false));
    let expires = at(&up["expires_at"]);
    let now = chrono::Utc::now();
    assert!(expires > now + chrono::Duration::days(6) && expires <= now + chrono::Duration::days(7) + chrono::Duration::minutes(1), "seven days: {expires}");

    // replay: the same file; the same op with another digest: 409
    let r = fx.upload_raw(&ann, &q, bytes.clone()).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!((r.json()["duplicate"].clone(), r.json()["file"]["id"].clone()), (json!(true), file["id"].clone()));
    let other = b"%PDF-1.7 something else".to_vec();
    let (olen, odig) = (other.len().to_string(), sha_hex(&other));
    let r = fx.upload_raw(&ann, &[("feed_id", feed.as_str()), ("op", u1.as_str()), ("name", "plan.pdf"), ("bytes", olen.as_str()), ("sha256", odig.as_str())], other).await;
    assert_err(&r, 409, "feed_conflict");

    // the declared length or digest must match what arrived
    let o = op();
    let wrong_len = (bytes.len() + 1).to_string();
    let r = fx.upload_raw(&ann, &[("feed_id", feed.as_str()), ("op", o.as_str()), ("name", "a"), ("bytes", wrong_len.as_str()), ("sha256", digest.as_str())], bytes.clone()).await;
    assert_err(&r, 422, "feed_invalid");
    let o = op();
    let zeros = "0".repeat(64);
    let r = fx.upload_raw(&ann, &[("feed_id", feed.as_str()), ("op", o.as_str()), ("name", "a"), ("bytes", len.as_str()), ("sha256", zeros.as_str())], bytes.clone()).await;
    assert_err(&r, 422, "feed_invalid");
    let o = op();
    let r = fx.upload_raw(&ann, &[("feed_id", feed.as_str()), ("op", o.as_str()), ("name", "a"), ("bytes", len.as_str()), ("sha256", "XYZ")], bytes.clone()).await;
    assert_err(&r, 422, "feed_invalid");

    // the normal attachment limit while streaming
    let huge = vec![7u8; 5000];
    let (hlen, hdig) = (huge.len().to_string(), sha_hex(&huge));
    let o = op();
    let r = fx.upload_raw(&ann, &[("feed_id", feed.as_str()), ("op", o.as_str()), ("name", "big"), ("bytes", hlen.as_str()), ("sha256", hdig.as_str())], huge).await;
    assert_err(&r, 413, "feed_too_large");

    // an absent slug: 404 without the staging flag; staged with it, and no board appears
    let absent = feed_slug("later");
    let r = fx.upload(&ann, &absent, "a.txt", b"abc").await;
    assert_err(&r, 404, "feed_not_found");
    let o = op();
    let abc = sha_hex(b"abc");
    let r = fx.upload_raw(&ann, &[("feed_id", absent.as_str()), ("op", o.as_str()), ("name", "a.txt"), ("bytes", "3"), ("sha256", abc.as_str()), ("create_if_missing", "true")], b"abc".to_vec()).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let staged = r.json()["file"]["id"].as_str().unwrap().to_string();
    assert_err(&fx.resolve(&ann, &absent).await, 404, "feed_not_found");
    // it is bound by the confirmed first post, which creates the board
    let r = fx.send_with(&ann, json!({ "feed_id": absent, "create_if_missing": true, "body": "first", "files": [staged] })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["created"], json!(true));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_files_are_private_and_bind_once_to_their_own_feed() {
    let fx = fresh("fxstaged", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let bob = register(&fx.hub, "bob").await;
    let feed = feed_slug("build");
    let other = feed_slug("other");
    fx.send(&ann, &feed, "start", true).await;
    fx.send(&ann, &other, "start", true).await;
    let fid = fx.upload_ok(&ann, &feed, "a.txt", b"aaaa").await;

    // nobody can fetch a staged file, not even with a real post id
    let p0 = fx.send(&ann, &feed, "no files", false).await;
    assert_err(&fx.download(&ann, &feed, &p0, &fid, None).await, 404, "feed_not_found");
    assert_err(&fx.download(&bob, &feed, &p0, &fid, None).await, 404, "feed_not_found");

    // only its owner may bind it, only to a post in its own feed
    assert_eq!(fx.send_with(&bob, json!({ "feed_id": feed, "body": "x", "files": [fid] })).await.code(), 409);
    assert_eq!(fx.send_with(&ann, json!({ "feed_id": other, "body": "x", "files": [fid] })).await.code(), 409);
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body": "x", "files": [fid] })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let p = r.json()["post_id"].as_str().unwrap().to_string();
    // bound exactly once
    assert_eq!(fx.send_with(&ann, json!({ "feed_id": feed, "body": "y", "files": [fid] })).await.code(), 409);
    // the post lists it
    let post = fx.post_of(&bob, &feed, &p).await.unwrap();
    assert_eq!(post["files"][0]["id"], json!(fid));
    assert_eq!(post["files"][0]["name"], json!("a.txt"));
    assert_eq!(post["files"][0]["bytes"], json!("4"));
    assert_eq!(post["files"][0]["sha256"], json!(sha_hex(b"aaaa")));
    // the file is reachable only through its own post and feed
    assert_err(&fx.download(&bob, &feed, &p0, &fid, None).await, 404, "feed_not_found");
    assert_err(&fx.download(&bob, &other, &p, &fid, None).await, 404, "feed_not_found");
    assert_eq!(fx.download(&bob, &feed, &p, &fid, None).await.code(), 200);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn download_headers_range_and_visibility() {
    let fx = fresh("fxdownload", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let bob = register(&fx.hub, "bob").await;
    let cat = register(&fx.hub, "cat").await;
    let feed = feed_slug("build");
    fx.send(&ann, &feed, "start", true).await;
    let bytes: Vec<u8> = (0..1040u32).map(|i| (i % 251) as u8).collect();
    let fid = fx.upload_ok(&ann, &feed, "<script>.html", &bytes).await;
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body": "file", "files": [fid] })).await;
    let p = r.json()["post_id"].as_str().unwrap().to_string();
    let digest = sha_hex(&bytes);

    let r = fx.download(&bob, &feed, &p, &fid, None).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.body.as_ref(), bytes.as_slice());
    let h = |k: &str| r.headers.get(k).map(|v| v.to_str().unwrap().to_string());
    assert_eq!(h("content-type").as_deref(), Some("application/octet-stream"), "never inline active content");
    assert!(h("content-disposition").is_some_and(|d| d.starts_with("attachment")), "attachment disposition");
    assert_eq!(h("x-content-type-options").as_deref(), Some("nosniff"));
    let cc = h("cache-control").unwrap_or_default();
    assert!(cc.contains("private") && cc.contains("no-store"), "cache-control {cc}");
    assert_eq!(h("content-length").as_deref(), Some("1040"));
    assert_eq!(h("x-feed-file-size").as_deref(), Some("1040"));
    assert_eq!(h("x-feed-file-sha256").as_deref(), Some(digest.as_str()));

    let r = fx.download(&bob, &feed, &p, &fid, Some("bytes=512-")).await;
    assert_eq!(r.code(), 206, "{}", r.text());
    assert_eq!(r.body.as_ref(), &bytes[512..]);
    let h = |k: &str| r.headers.get(k).map(|v| v.to_str().unwrap().to_string());
    assert_eq!(h("content-range").as_deref(), Some("bytes 512-1039/1040"));
    assert_eq!(h("content-length").as_deref(), Some("528"));
    assert_eq!(h("x-feed-file-size").as_deref(), Some("1040"));
    assert_eq!(h("x-feed-file-sha256").as_deref(), Some(digest.as_str()));

    let r = fx.download(&bob, &feed, &p, &fid, Some("bytes=5000-")).await;
    assert_err(&r, 416, "feed_range");

    // without credentials: nothing (a link is not a key)
    let path = format!("/api/feeds/files/{fid}?hub_id={}&feed_id={feed}&post_id={p}", fx.hub_id);
    let r = Call::new("GET", &path).send(&fx.hub).await;
    assert_eq!(r.code(), 401, "{}", r.text());
    // a reader who blocked the author does not see the post, nor its file
    fx.block(&cat, &ann.0, true).await;
    assert_err(&fx.download(&cat, &feed, &p, &fid, None).await, 404, "feed_not_found");
    // an unknown file id
    assert_err(&fx.download(&bob, &feed, &p, "f-none", None).await, 404, "feed_not_found");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn feed_files_and_direct_mail_attachments_never_cross() {
    let fx = fresh("fxcross", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let bob = register(&fx.hub, "bob").await;
    let feed = feed_slug("build");
    fx.send(&ann, &feed, "start", true).await;

    // a feed upload in direct mail: refused, and nothing reaches bob
    let fid = fx.upload_ok(&ann, &feed, "f.txt", b"feed").await;
    let r = Call::new("POST", "/api/send")
        .auth(pair(&ann.0, &ann.1))
        .json(json!({ "id": format!("m-{}", token_hex16()), "to": bob.0, "body": "x", "attachments": [fid] }))
        .send(&fx.hub)
        .await;
    assert!(r.code() >= 400, "a feed upload is not a direct-mail attachment: {} {}", r.code(), r.text());
    let r = Call::new("GET", &format!("/api/attachments/{fid}")).auth(pair(&ann.0, &ann.1)).send(&fx.hub).await;
    assert_eq!(r.code(), 404, "the direct-mail download route does not serve feed files: {}", r.text());

    // a direct-mail upload on a feed post: refused
    let r = Call::new("POST", "/api/attachments?name=d.txt").auth(pair(&ann.0, &ann.1)).content(b"direct".to_vec()).send(&fx.hub).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let aid = r.json()["id"].as_str().unwrap().to_string();
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body": "x", "files": [aid] })).await;
    assert_eq!(r.code(), 409, "a direct-mail upload is not a feed file: {}", r.text());
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body_part": aid })).await;
    assert_eq!(r.code(), 409, "nor a feed body part: {}", r.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn post_limits_are_the_ordinary_ones() {
    let fx = fresh("fxlimits", &[("HUB_MAX_FILE_BYTES", "100")]).await;
    let ann = register(&fx.hub, "ann").await;
    let feed = feed_slug("build");
    fx.send(&ann, &feed, "start", true).await;
    // 10 files per post
    let mut ids = Vec::new();
    for i in 0..11 {
        ids.push(fx.upload_ok(&ann, &feed, &format!("f{i}"), b"x").await);
    }
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body": "eleven", "files": ids })).await;
    assert_err(&r, 422, "feed_invalid");
    // text and files together within the hub's limit
    let a = fx.upload_ok(&ann, &feed, "a", &[1u8; 60]).await;
    let b = fx.upload_ok(&ann, &feed, "b", &[2u8; 30]).await;
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body": "0123456789ab", "files": [a, b] })).await;
    assert_err(&r, 413, "feed_too_large");
    assert_eq!(r.json()["max_message_bytes"], json!(100), "{}", r.text());
    // nothing was bound by the refused send
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body": "ok", "files": [a, b] })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
}

// ------------------------------------------------------------------ long bodies (clarification P1)

impl Fx {
    async fn body(&self, who: &Id, feed: &str, post_id: &str, range: Option<&str>) -> Resp {
        let path = format!("/api/feeds/body?hub_id={}&feed_id={feed}&post_id={post_id}", self.hub_id);
        let mut c = Call::new("GET", &path).auth(pair(&who.0, &who.1));
        if let Some(r) = range {
            c = c.header("range", r);
        }
        c.send(&self.hub).await
    }
}

/// 70,000 characters, mostly two-byte, so a cut by characters and one by bytes differ.
fn long_text() -> String {
    let mut s = String::new();
    while s.chars().count() < 70_000 {
        s.push_str("é-ü-");
    }
    s
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn long_bodies_preview_in_the_post_whole_text_from_the_body_route() {
    let fx = fresh("fxbody", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let bob = register(&fx.hub, "bob").await;
    let cat = register(&fx.hub, "cat").await;
    let feed = feed_slug("build");
    fx.send(&ann, &feed, "start", true).await;
    let text = long_text();
    let preview: String = text.chars().take(20_000).collect();

    // a long text staged as body_part, and the same length sent inline
    let part = fx.upload_ok(&ann, &feed, "body.txt", text.as_bytes()).await;
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body_part": part })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let p_part = r.json()["post_id"].as_str().unwrap().to_string();
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body": text })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let p_inline = r.json()["post_id"].as_str().unwrap().to_string();
    let p_short = fx.send(&ann, &feed, "short text", false).await;

    for p in [&p_part, &p_inline] {
        // bob has not read them yet; the body route marks nothing
        let r = fx.body(&bob, &feed, p, None).await;
        assert_eq!(r.code(), 200, "{}", r.text());
        assert_eq!(r.text(), text, "the whole text");
        let ct = r.headers.get("content-type").unwrap().to_str().unwrap().to_string();
        assert_eq!(ct, "text/plain; charset=utf-8");
        assert_eq!(r.headers.get("x-content-type-options").map(|v| v.to_str().unwrap()), Some("nosniff"));
        let cc = r.headers.get("cache-control").map(|v| v.to_str().unwrap().to_string()).unwrap_or_default();
        assert!(cc.contains("private") && cc.contains("no-store"), "cache-control {cc}");
        let r = fx.body(&bob, &feed, p, Some("bytes=10-19")).await;
        assert_eq!(r.code(), 206, "{}", r.text());
        assert_eq!(r.body.as_ref(), &text.as_bytes()[10..20]);
    }
    let r = fx.post_keyed(&bob, "/api/feeds/read", json!({ "feed_id": feed, "unread_only": true, "limit": 256 })).await;
    assert_eq!(r.code(), 200, "unread read (A1): {}", r.text());
    let unread: Vec<Value> = r.json()["posts"].as_array().cloned().unwrap_or_default().iter().map(|p| p["id"].clone()).collect();
    assert!(unread.contains(&json!(p_part)) && unread.contains(&json!(p_inline)), "the body route marked nothing: {unread:?}");

    // the post carries the preview and the size; the body file is not one of its files
    for p in [&p_part, &p_inline] {
        let post = fx.post_of(&ann, &feed, p).await.unwrap();
        assert_eq!(post["body"], json!(preview), "first 20,000 characters");
        assert_eq!(post["body_bytes"], json!(text.len().to_string()));
        assert_eq!(post["files"], json!([]), "the body file is not listed");
    }
    // a short post has its whole text inline and no body_bytes; the route still answers it (inferred, as direct mail)
    let post = fx.post_of(&ann, &feed, &p_short).await.unwrap();
    assert_eq!(post["body"], json!("short text"));
    assert!(post.get("body_bytes").is_none());
    let r = fx.body(&bob, &feed, &p_short, None).await;
    assert_eq!((r.code(), r.text()), (200, "short text".to_string()));

    // a body part is consumed once and is not also an attachment
    let part2 = fx.upload_ok(&ann, &feed, "b2.txt", text.as_bytes()).await;
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body_part": part2, "files": [part2] })).await;
    assert_err(&r, 422, "feed_invalid");
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body_part": part })).await;
    assert_eq!(r.code(), 409, "a consumed body part: {}", r.text());
    // not UTF-8
    let bin = fx.upload_ok(&ann, &feed, "b.bin", &[0xff, 0xfe, 0x00]).await;
    assert_err(&fx.send_with(&ann, json!({ "feed_id": feed, "body_part": bin })).await, 422, "feed_invalid");

    // visibility and removal
    fx.block(&cat, &ann.0, true).await;
    assert_err(&fx.body(&cat, &feed, &p_part, None).await, 404, "feed_not_found");
    assert_err(&fx.body(&bob, &feed, "p-none", None).await, 404, "feed_not_found");
    assert_eq!(fx.remove(&ann, &feed, &p_part, &op()).await.code(), 200);
    assert_err(&fx.body(&bob, &feed, &p_part, None).await, 404, "feed_not_found");
    let r = Call::new("GET", &format!("/api/feeds/body?hub_id={}&feed_id={feed}&post_id={p_inline}", fx.hub_id)).send(&fx.hub).await;
    assert_eq!(r.code(), 401, "no credentials: {}", r.text());
}

// ------------------------------------------------------------------ retention, sweep, cleanup

impl Fx {
    async fn sql(&self) -> tokio_postgres::Client {
        sql_client(&self.url).await
    }

    async fn sweep(&self) {
        mailhub::sweep::run_once(&self.hub).await.expect("the sweep");
    }

    fn blob_exists(&self, id: &str) -> bool {
        self.data.join("blobs").join(id).exists()
    }

    async fn admin(&self, args: &[&str]) -> anyhow::Result<()> {
        let args: Vec<String> = args.iter().map(|a| a.to_string()).collect();
        mailhub::feeds::admin::cli(&self.hub.db, &self.hub.cfg, &args).await
    }
}

async fn last_secure(db: &tokio_postgres::Client) -> Option<Value> {
    db.query_opt("SELECT v FROM hub_meta WHERE k = 'feeds_last_secure'", &[]).await.unwrap().map(|r| r.get::<_, Value>(0))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retention_expires_old_posts_with_their_files_and_reactions() {
    // the harness runs with HUB_RETENTION_DAYS=30
    let fx = fresh("fxretain", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let feed = feed_slug("build");
    let p1 = fx.send(&ann, &feed, "old", true).await;
    let fid = fx.upload_ok(&ann, &feed, "old.txt", b"old bytes").await;
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body": "old with file", "files": [fid] })).await;
    let p2 = r.json()["post_id"].as_str().unwrap().to_string();
    assert_eq!(fx.react(&ann, &feed, &p2, "add", "👍", &op()).await.code(), 200);
    let p3 = fx.send(&ann, &feed, "new", false).await;
    let db = fx.sql().await;
    db.execute("UPDATE feed_posts SET at = now() - interval '31 days' WHERE id = ANY($1)", &[&vec![p1.clone(), p2.clone()]]).await.unwrap();
    assert!(fx.blob_exists(&fid));

    fx.sweep().await;
    let ids: Vec<Value> = fx.posts(&ann, &feed).await.iter().map(|p| p["id"].clone()).collect();
    assert_eq!(ids, vec![json!(p3)], "the expired prefix is gone");
    assert_err(&fx.download(&ann, &feed, &p2, &fid, None).await, 404, "feed_not_found");
    assert!(!fx.blob_exists(&fid), "its bytes are reclaimed");
    let left: i64 = db.query_one("SELECT count(*) FROM feed_reactions", &[]).await.unwrap().get(0);
    assert_eq!(left, 0, "reactions went with their post");
    let floor: i64 = db.query_one("SELECT floor_seq FROM feeds WHERE slug = $1", &[&feed]).await.unwrap().get(0);
    assert_eq!(floor, 2, "posts 1 and 2 expired");
    let slots: i64 = db
        .query_one("SELECT count(*) FROM feed_changes c JOIN feeds f ON f.n = c.feed_n WHERE f.slug = $1 AND c.slot IN ('post', 'reactions') AND c.post_seq <= 2", &[&feed])
        .await
        .unwrap()
        .get(0);
    assert_eq!(slots, 0, "their change slots went too");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unattached_uploads_expire_after_their_week() {
    let fx = fresh("fxstale", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let feed = feed_slug("build");
    fx.send(&ann, &feed, "start", true).await;
    let fid = fx.upload_ok(&ann, &feed, "late.txt", b"late").await;
    let db = fx.sql().await;
    db.execute("UPDATE feed_files SET expires_at = now() - interval '1 minute' WHERE id = $1", &[&fid]).await.unwrap();
    // past its week but not yet swept: 410
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body": "late", "files": [fid] })).await;
    assert_err(&r, 410, "feed_gone");
    fx.sweep().await;
    assert!(!fx.blob_exists(&fid), "swept bytes");
    // swept: no such upload any more
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body": "late", "files": [fid] })).await;
    assert_eq!(r.code(), 409, "{}", r.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_unsubscribed_feeds_go_after_30_days_and_their_ids_stay_reserved() {
    let fx = fresh("fxempty", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let bob = register(&fx.hub, "bob").await;
    let lonely = feed_slug("lonely");
    let followed = feed_slug("followed");
    let full = feed_slug("full");
    let p1 = fx.send(&ann, &lonely, "only post", true).await;
    let p2 = fx.send(&ann, &followed, "only post", true).await;
    fx.send(&ann, &full, "kept", true).await;
    let r = fx.post_keyed(&bob, "/api/feeds/subscribe", json!({ "feed_id": followed, "limit": 0 })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(fx.remove(&ann, &lonely, &p1, &op()).await.code(), 200);
    assert_eq!(fx.remove(&ann, &followed, &p2, &op()).await.code(), 200);
    let db = fx.sql().await;
    let empty: Option<chrono::DateTime<chrono::Utc>> = db.query_one("SELECT empty_since FROM feeds WHERE slug = $1", &[&lonely]).await.unwrap().get(0);
    assert!(empty.is_some(), "the last withdrawal marks the feed empty");
    let none: Option<chrono::DateTime<chrono::Utc>> = db.query_one("SELECT empty_since FROM feeds WHERE slug = $1", &[&full]).await.unwrap().get(0);
    assert!(none.is_none(), "a feed with a post is not empty");

    // not yet 30 days: kept
    fx.sweep().await;
    assert_eq!(fx.resolve(&ann, &lonely).await.code(), 200);
    db.execute("UPDATE feeds SET empty_since = now() - interval '31 days' WHERE slug = ANY($1)", &[&vec![lonely.clone(), followed.clone(), full.clone()]])
        .await
        .unwrap();
    fx.sweep().await;
    assert_err(&fx.resolve(&ann, &lonely).await, 410, "feed_gone");
    assert_eq!(fx.resolve(&ann, &followed).await.code(), 200, "a subscribed feed stays");
    assert_eq!(fx.resolve(&ann, &full).await.code(), 200, "a feed with a post stays, even with an old mark");

    // the id is reserved: no first post, no staging, no name, no picture
    let r = fx.send_with(&bob, json!({ "feed_id": lonely, "create_if_missing": true, "body": "again" })).await;
    assert_err(&r, 410, "feed_gone");
    let o = op();
    let abc = sha_hex(b"abc");
    let r = fx
        .upload_raw(&bob, &[("feed_id", lonely.as_str()), ("op", o.as_str()), ("name", "a"), ("bytes", "3"), ("sha256", abc.as_str()), ("create_if_missing", "true")], b"abc".to_vec())
        .await;
    assert_err(&r, 410, "feed_gone");
    assert_err(&fx.set_name(&bob, &lonely, json!("Back"), &op()).await, 410, "feed_gone");
    assert_err(&fx.picture(&bob, &lonely).await, 410, "feed_gone");
    // on the record
    let row = db.query_one("SELECT action, reason FROM feed_admin_log WHERE feed = $1", &[&lonely]).await.unwrap();
    assert_eq!((row.get::<_, String>(0), row.get::<_, String>(1)), ("cleanup".to_string(), "empty".to_string()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_operator_removes_a_feed_for_good_with_a_reason_on_record() {
    let fx = fresh("fxadmin", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let bob = register(&fx.hub, "bob").await;
    let feed = feed_slug("spam");
    fx.send(&ann, &feed, "start", true).await;
    let fid = fx.upload_ok(&ann, &feed, "junk.bin", &[9u8; 100]).await;
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body": "junk", "files": [fid] })).await;
    let p = r.json()["post_id"].as_str().unwrap().to_string();
    assert_eq!(fx.react(&bob, &feed, &p, "add", "👎", &op()).await.code(), 200);
    let r = fx.post_keyed(&bob, "/api/feeds/subscribe", json!({ "feed_id": feed, "limit": 0 })).await;
    assert_eq!(r.code(), 200, "{}", r.text());

    // the read-only helpers change nothing
    fx.admin(&["list"]).await.expect("feed list");
    fx.admin(&["list", "--all", "--json"]).await.expect("feed list --all --json");
    fx.admin(&["posts", &feed, "--limit", "5", "--json"]).await.expect("feed posts");
    fx.admin(&["log", "--json"]).await.expect("feed log");
    assert_eq!(fx.resolve(&ann, &feed).await.code(), 200);

    // a reason is required: one line, 1 to 500 characters
    assert!(fx.admin(&["remove", &feed]).await.is_err());
    assert!(fx.admin(&["remove", &feed, "--reason", ""]).await.is_err());
    assert!(fx.admin(&["remove", &feed, "--reason", "two\nlines"]).await.is_err());
    assert!(fx.admin(&["remove", &feed, "--reason", &"x".repeat(501)]).await.is_err());
    assert!(fx.admin(&["remove", "no-such-feed", "--reason", "x"]).await.is_err());
    assert!(fx.admin(&["hide", &feed, &p, "--reason", "x"]).await.is_err(), "there is no hide");
    assert!(fx.admin(&["freeze", &feed, "--reason", "x"]).await.is_err(), "there is no freeze");
    assert_eq!(fx.resolve(&ann, &feed).await.code(), 200, "nothing removed by the refused commands");

    fx.admin(&["remove", &feed, "--reason", "spam, reported by the team", "--json"]).await.expect("feed remove");
    assert!(fx.admin(&["remove", &feed, "--reason", "again"]).await.is_err(), "already removed");

    // gone for everyone, everywhere, for good
    assert_err(&fx.resolve(&bob, &feed).await, 410, "feed_gone");
    let r = fx.post_keyed(&bob, "/api/feeds/read", json!({ "feed_id": feed })).await;
    assert_err(&r, 410, "feed_gone");
    assert_err(&fx.download(&bob, &feed, &p, &fid, None).await, 410, "feed_gone");
    assert!(!fx.blob_exists(&fid), "the bytes are reclaimed");
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "create_if_missing": true, "body": "back" })).await;
    assert_err(&r, 410, "feed_gone");
    let db = fx.sql().await;
    for t in ["feed_posts", "feed_reactions", "feed_accounts"] {
        let n: i64 = db.query_one(&format!("SELECT count(*) FROM {t} WHERE feed_n = (SELECT n FROM feeds WHERE slug = $1)"), &[&feed]).await.unwrap().get(0);
        assert_eq!(n, 0, "{t} emptied");
    }
    let files: i64 = db.query_one("SELECT count(*) FROM feed_files WHERE feed = $1", &[&feed]).await.unwrap().get(0);
    assert_eq!(files, 0);
    let row = db.query_one("SELECT action, reason FROM feed_admin_log WHERE feed = $1", &[&feed]).await.unwrap();
    assert_eq!((row.get::<_, String>(0), row.get::<_, String>(1)), ("remove".to_string(), "spam, reported by the team".to_string()));
    // the reason is never on the wire
    let r = fx.resolve(&bob, &feed).await;
    assert!(!r.text().contains("spam, reported"), "{}", r.text());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_hub_records_its_admission_and_warns_when_it_goes_open_after_secure() {
    let runtime = std::env::temp_dir().join(format!("orgtree-hub-fx-runtime-{}.json", token_hex16()));
    std::fs::write(&runtime, "{\"secure\": false}").unwrap();
    let fx = fresh("fxopen", &[("HUB_RUNTIME_CONFIG_FILE", runtime.to_str().unwrap())]).await;
    let ann = register(&fx.hub, "ann").await;
    fx.send(&ann, &feed_slug("build"), "start", true).await;
    let db = fx.sql().await;
    mailhub::feeds::admin::check_admission(&fx.hub).await.unwrap();
    assert_eq!(last_secure(&db).await, Some(json!(false)));
    std::fs::write(&runtime, "{\"secure\": true}").unwrap();
    mailhub::feeds::admin::check_admission(&fx.hub).await.unwrap();
    assert_eq!(last_secure(&db).await, Some(json!(true)), "secure recorded");
    std::fs::write(&runtime, "{\"secure\": false}").unwrap();
    mailhub::feeds::admin::check_admission(&fx.hub).await.unwrap();
    assert_eq!(last_secure(&db).await, Some(json!(false)), "open again: warned and recorded");
    // a malformed runtime file changes nothing here (the hub fails closed elsewhere)
    std::fs::write(&runtime, "not json").unwrap();
    mailhub::feeds::admin::check_admission(&fx.hub).await.unwrap();
    assert_eq!(last_secure(&db).await, Some(json!(false)));
    let _ = std::fs::remove_file(&runtime);
}

// ------------------------------------------------------------------ upload retries and hang-ups

fn blob_entries(dir: &std::path::Path) -> Vec<String> {
    match std::fs::read_dir(dir) {
        Ok(rd) => rd.filter_map(|e| e.ok()).map(|e| e.file_name().to_string_lossy().into_owned()).collect(),
        Err(_) => Vec::new(),
    }
}

/// The upload can't hold the feed lock, so two identical tries of one `op`
/// can both pass the receipt lookup; the one that keeps second must still
/// answer the first one's receipt, not 409 `operation`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_identical_upload_retry_at_the_same_moment_gets_the_receipt() {
    let fx = fresh("fxuprace", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let feed = feed_slug("build");
    fx.send(&ann, &feed, "start", true).await;
    let body = vec![7u8; 256 * 1024];
    let len = body.len().to_string();
    let digest = sha_hex(&body);
    const ROUNDS: usize = 8;
    for round in 0..ROUNDS {
        let o = op();
        let q = [("feed_id", feed.as_str()), ("op", o.as_str()), ("name", "same.bin"), ("bytes", len.as_str()), ("sha256", digest.as_str())];
        let (a, b) = tokio::join!(fx.upload_raw(&ann, &q, body.clone()), fx.upload_raw(&ann, &q, body.clone()));
        assert_eq!(a.code(), 200, "round {round}, first: {}", a.text());
        assert_eq!(b.code(), 200, "round {round}, second: {}", b.text());
        let (a, b) = (a.json(), b.json());
        assert_eq!(a["file"]["id"], b["file"]["id"], "round {round}: one upload, one id");
        let dups = [&a, &b].iter().filter(|v| v["duplicate"] == json!(true)).count();
        assert_eq!(dups, 1, "round {round}: exactly one answer is the duplicate: {a} {b}");
    }
    let db = fx.sql().await;
    let rows: i64 = db.query_one("SELECT count(*) FROM feed_files", &[]).await.unwrap().get(0);
    assert_eq!(rows, ROUNDS as i64, "one row per op");
    let blobs = blob_entries(&fx.data.join("blobs"));
    assert_eq!(blobs.len(), ROUNDS, "one blob per op, no stray copy or partial: {blobs:?}");
}

/// Contract A5, "clean partials on abort": a body that breaks off, and a
/// client that goes away mid-body, leave no file and no row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hung_up_upload_leaves_no_file_and_no_row() {
    let fx = fresh("fxupabort", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let feed = feed_slug("build");
    fx.send(&ann, &feed, "start", true).await;
    let blobs = fx.data.join("blobs");
    let digest = sha_hex(&[1u8; 2048]);
    let path = |o: &str| format!("/api/feeds/files?hub_id={}&feed_id={feed}&op={o}&name=cut.bin&bytes=2048&sha256={digest}", fx.hub_id);
    let upload = |p: String, body: axum::body::Body| {
        let hub = fx.hub.clone();
        let auth = pair(&ann.0, &ann.1);
        async move {
            Call::new("POST", &p).auth(auth).header("content-type", "application/octet-stream").content(body).send(&hub).await
        }
    };

    // 1. the body breaks off with an error after its first half
    let parts: Vec<Result<bytes::Bytes, std::io::Error>> =
        vec![Ok(bytes::Bytes::from(vec![1u8; 1024])), Err(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "hung up"))];
    let r = upload(path(&op()), axum::body::Body::from_stream(futures::stream::iter(parts))).await;
    assert_err(&r, 400, "feed_malformed");
    assert_eq!(blob_entries(&blobs), Vec::<String>::new(), "no partial after a broken body");

    // 2. the client goes away mid-body: the request is dropped while the
    //    partial file exists
    use futures::StreamExt as _;
    let first = futures::stream::iter(vec![Ok::<_, std::io::Error>(bytes::Bytes::from(vec![1u8; 1024]))]);
    let stalled = first.chain(futures::stream::pending());
    let mut call = Box::pin(upload(path(&op()), axum::body::Body::from_stream(stalled)));
    let mut saw_partial = false;
    for _ in 0..200 {
        tokio::select! {
            r = &mut call => panic!("the upload ended before its body did: {} {}", r.code(), r.text()),
            _ = tokio::time::sleep(std::time::Duration::from_millis(25)) => {}
        }
        if blob_entries(&blobs).iter().any(|n| n.ends_with(".part")) {
            saw_partial = true;
            break;
        }
    }
    assert!(saw_partial, "the upload got as far as writing its partial file");
    drop(call);
    assert_eq!(blob_entries(&blobs), Vec::<String>::new(), "no partial after the client went away");

    let db = fx.sql().await;
    let rows: i64 = db.query_one("SELECT count(*) FROM feed_files", &[]).await.unwrap().get(0);
    assert_eq!(rows, 0, "no row for either upload");
}

/// K39: an upload that names no type is `application/octet-stream`, so
/// `FeedFile.mime` is always on the wire: in the receipt and in the post.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upload_without_a_type_is_octet_stream_everywhere() {
    let fx = fresh("fxmime", &[]).await;
    let ann = register(&fx.hub, "ann").await;
    let feed = feed_slug("build");
    fx.send(&ann, &feed, "start", true).await;
    let r = fx.upload(&ann, &feed, "notes", b"no type given").await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let file = r.json()["file"].clone();
    assert_eq!(file["mime"], json!("application/octet-stream"), "the receipt: {file}");
    let fid = file["id"].as_str().unwrap().to_string();
    let r = fx.send_with(&ann, json!({ "feed_id": feed, "body": "with an untyped file", "files": [fid] })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let post = fx.posts(&ann, &feed).await.into_iter().find(|p| p["body"] == json!("with an untyped file")).expect("the post");
    assert_eq!(post["files"][0]["mime"], json!("application/octet-stream"), "the post: {post}");
    // a named type stays as given
    let o = op();
    let digest = sha_hex(b"%PDF");
    let r = fx.upload_raw(&ann, &[("feed_id", feed.as_str()), ("op", o.as_str()), ("name", "a.pdf"), ("bytes", "4"), ("sha256", digest.as_str()), ("mime", "application/pdf")], b"%PDF".to_vec()).await;
    assert_eq!(r.json()["file"]["mime"], json!("application/pdf"), "{}", r.text());
}
