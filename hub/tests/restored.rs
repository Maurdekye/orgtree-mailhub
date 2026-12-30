//! A hub set back to a backup while its apps have gone on (v2.14.0, `HUB_RESTORED`,
//! `hub/src/restored.rs`): the real hub on a real copy of its database from before.
//!
//!     HUB_TEST_PG=<folder> cargo test --test restored -- --nocapture

mod support;

use std::path::PathBuf;
use std::sync::Arc;

use mailhub::Hub;
use serde_json::{json, Value};
use support::feeds::*;
use support::*;

async fn ok(hub: &Arc<Hub>, who: &Id, path: &str, body: Value) -> Value {
    let r = Call::new("POST", path).auth(pair(&who.0, &who.1)).json(body).send(hub).await;
    assert_eq!(r.code(), 200, "{path}: {}", r.text());
    r.json()
}

async fn mail(hub: &Arc<Hub>, from: &Id, to: &Id, id: &str) {
    ok(hub, from, "/api/send", json!({ "id": id, "to": to.0, "body": id })).await;
}

/// What a device keeps between two syncs.
#[derive(Clone, Default)]
struct Device {
    cursor: String,
    threads: String,
    reactions: String,
    feeds: String,
}

/// What one round of syncing (until nothing more is there) said.
#[derive(Debug, Default)]
struct Heard {
    mail: Vec<String>,
    /// "sync", "threads", "reactions" and "feeds", where the hub said to start over
    resets: Vec<&'static str>,
    threads: Vec<Value>,
    feeds: Vec<Value>,
}

impl Device {
    async fn sync(&mut self, hub: &Arc<Hub>, who: &Id) -> Heard {
        let mut h = Heard::default();
        for _ in 0..20 {
            let a = ok(hub, who, "/api/sync", json!({ "device_id": "d1", "wait": 0, "cursor": self.cursor, "threads": self.threads, "reactions": self.reactions, "feeds": self.feeds })).await;
            h.mail.extend(a["changes"].as_array().unwrap().iter().filter_map(|c| c["message"]["id"].as_str().map(str::to_string)));
            h.threads.extend(a["threads"]["changes"].as_array().into_iter().flatten().cloned());
            h.feeds.extend(a["feeds"]["changes"].as_array().into_iter().flatten().cloned());
            if a["reset"] == true {
                h.resets.push("sync");
            }
            for k in ["threads", "reactions", "feeds"] {
                if a[k]["reset"] == true {
                    h.resets.push(k);
                }
            }
            self.cursor = a["cursor"].as_str().unwrap().into();
            for (k, held) in [("threads", &mut self.threads), ("reactions", &mut self.reactions), ("feeds", &mut self.feeds)] {
                if let Some(c) = a[k]["cursor"].as_str() {
                    *held = c.into();
                }
            }
            if !["", "threads", "reactions", "feeds"].iter().any(|k| if k.is_empty() { a["more"] == true } else { a[*k]["more"] == true }) {
                return h;
            }
        }
        panic!("syncing never ends: {h:?}");
    }
}

/// A copy of the hub's database as it is now: the backup.
async fn copy(pg: &TestPg, url: &str, tag: &str) -> String {
    let to = pg.fresh_db(tag).await;
    let name = |u: &str| u.rsplit('/').next().unwrap().to_string();
    let admin = sql_client(&replace_db(url, "postgres")).await;
    admin.batch_execute(&format!("DROP DATABASE {}", name(&to))).await.unwrap();
    admin.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1", &[&name(url)]).await.unwrap();
    admin.batch_execute(&format!("CREATE DATABASE {} TEMPLATE {}", name(&to), name(url))).await.unwrap();
    to
}

struct World {
    pg: TestPg,
    data: PathBuf,
    ann: Id,
    bob: Id,
    /// joined after the backup
    eve: Id,
    backup: String,
    /// as they were when the backup was made, and at the end
    bob_then: Device,
    bob_now: Device,
    eve_now: Device,
    /// Bob's place in the feed's delivery, and the state it belongs to
    delivery: (String, String),
    /// the highest post number an app has seen
    top: u64,
}

/// Mail, a thread and a feed, a backup, and more of all three that the backup doesn't have.
async fn world(tag: &str) -> World {
    let pg = TestPg::start();
    let url = pg.fresh_db(tag).await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-restored-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let h = hub(&url, &data, &[]).await;
    let (ann, bob) = (register(&h, "ann").await, register(&h, "bob").await);
    for i in 1..=3 {
        mail(&h, &ann, &bob, &format!("before-{i}")).await;
    }
    ok(&h, &ann, "/api/threads", json!({ "with": bob.0, "thread": "plans" })).await;
    for i in 1..=5 {
        post_text(&h, &ann, "build", &format!("post {i}")).await;
    }
    post_text(&h, &ann, "empty", "to be removed").await;
    let r = feed_get(&h, &ann, "/api/feeds/resolve", &[("feed_id", "build")]).await.json();
    assert_eq!(r["head"], "5");
    let third = feed_read(&h, &ann, &op(), json!({ "feed_id": "build", "limit": 5 })).await.json()["posts"][2]["id"].clone();
    assert_eq!(feed_post(&h, &ann, "/api/feeds/remove", json!({ "feed_id": "build", "post_id": third, "op": op() })).await.code(), 200);
    subscribe(&h, &bob, "build").await;
    let mut bob_dev = Device::default();
    bob_dev.sync(&h, &bob).await;
    let bob_then = bob_dev.clone();
    drop(h);
    let backup = copy(&pg, &url, "copy").await;

    // life goes on: more than the restored hub will do before the devices are back
    let h = hub(&url, &data, &[]).await;
    for i in 1..=6 {
        mail(&h, &ann, &bob, &format!("lost-{i}")).await;
    }
    ok(&h, &ann, "/api/threads/state", json!({ "with": bob.0, "thread": "plans", "state": "closed" })).await;
    ok(&h, &ann, "/api/threads", json!({ "with": bob.0, "thread": "newer" })).await;
    for i in 6..=9 {
        post_text(&h, &ann, "build", &format!("lost post {i}")).await;
    }
    let eve = register(&h, "eve").await;
    mail(&h, &ann, &eve, "lost-to-eve").await;
    bob_dev.sync(&h, &bob).await;
    let mut eve_now = Device::default();
    eve_now.sync(&h, &eve).await;
    let rev = rev_of(&h, &bob, "build").await;
    let d = delivery(&h, &bob, "build", &rev, "").await;
    let top = d["changes"].as_array().unwrap().iter().filter_map(|c| c["post"]["seq"].as_str()?.parse().ok()).max().unwrap();
    assert_eq!(top, 9);
    let delivery = (rev, d["cursor"].as_str().unwrap().to_string());
    drop(h);
    World { pg, data, ann, bob, eve, backup, bob_then, bob_now: bob_dev, eve_now, delivery, top }
}

async fn subscribe(hub: &Arc<Hub>, who: &Id, feed: &str) {
    let r = Call::new("POST", "/api/feeds/subscribe")
        .auth(pair(&who.0, &who.1))
        .header("idempotency-key", op())
        .json(with_selector(hub, who, json!({ "feed_id": feed, "limit": 0 })))
        .send(hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
}

async fn rev_of(hub: &Arc<Hub>, who: &Id, feed: &str) -> String {
    feed_get(hub, who, "/api/feeds/resolve", &[("feed_id", feed)]).await.json()["feed"]["state"]["rev"].as_str().unwrap().into()
}

async fn delivery(hub: &Arc<Hub>, who: &Id, feed: &str, rev: &str, cursor: &str) -> Value {
    let r = feed_post(hub, who, "/api/feeds/delivery", json!({ "feed_id": feed, "rev": rev, "cursor": cursor })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    r.json()
}

fn texts(page: &Value) -> Vec<&str> {
    page["posts"].as_array().unwrap().iter().map(|p| p["body"].as_str().unwrap()).collect()
}

/// What goes wrong without `HUB_RESTORED`, so that the test below shows what it is for.
#[tokio::test]
async fn without_it_devices_start_over_or_miss_mail() {
    let w = world("without").await;
    let h = hub(&w.backup, &w.data, &[]).await;
    let mut early = w.bob_now.clone();
    assert!(early.sync(&h, &w.bob).await.resets.contains(&"sync"), "a device that comes back early is told to start over");
    for i in 1..=20 {
        mail(&h, &w.ann, &w.bob, &format!("new-{i}")).await;
    }
    let mut late = w.bob_now.clone();
    let heard = late.sync(&h, &w.bob).await;
    assert!(!heard.resets.contains(&"sync"), "{heard:?}");
    assert!(heard.mail.len() < 20, "a device that comes back late misses mail: {heard:?}");
}

#[tokio::test]
async fn after_a_restore_devices_go_on_and_miss_nothing() {
    let w = world("restored").await;
    let restored = |id: &'static str| {
        let (url, data) = (w.backup.clone(), w.data.clone());
        async move { hub(&url, &data, &[("HUB_RESTORED", id)]).await }
    };
    let h = restored("r1").await;

    // a device ahead of the backup
    let mut bob = w.bob_now.clone();
    let heard = bob.sync(&h, &w.bob).await;
    assert_eq!(heard.resets, ["threads"], "only the threads start over: {heard:?}");
    assert!(heard.mail.is_empty(), "nothing it has comes again: {heard:?}");
    let threads: Vec<(&str, &str)> = heard.threads.iter().map(|t| (t["thread"].as_str().unwrap(), t["state"].as_str().unwrap())).collect();
    assert_eq!(threads, [("plans", "open")], "the threads as the hub has them");
    assert!(heard.threads[0]["rev"].as_i64().unwrap() > 1000, "newer than any revision an app has: {}", heard.threads[0]);
    assert!(heard.feeds.iter().any(|f| f["feed_id"] == "build" && f["type"] == "state"), "{heard:?}");
    assert!(bob.sync(&h, &w.bob).await.resets.is_empty(), "once");

    // one that was away since before the backup gets what the backup has, as ever
    let mut old = w.bob_then.clone();
    let heard = old.sync(&h, &w.bob).await;
    assert_eq!((heard.resets, heard.mail.len()), (vec!["threads"], 0));

    // new mail reaches both, and an address the backup doesn't know
    mail(&h, &w.ann, &w.bob, "new-1").await;
    assert_eq!(bob.sync(&h, &w.bob).await.mail, ["new-1"]);
    assert_eq!(old.sync(&h, &w.bob).await.mail, ["new-1"]);
    ok(&h, &w.eve, "/api/register", json!({ "slug": w.eve.0, "org_name": "eve", "username": "eve", "kind": "person" })).await;
    let mut eve = w.eve_now.clone();
    assert!(!eve.sync(&h, &w.eve).await.resets.contains(&"sync"));
    mail(&h, &w.ann, &w.eve, "new-to-eve").await;
    assert_eq!(eve.sync(&h, &w.eve).await.mail, ["new-to-eve"]);

    // the feed: a new post has a number no app has seen, and the delivery goes on
    let quiet = delivery(&h, &w.bob, "build", &w.delivery.0, &w.delivery.1).await;
    assert_eq!((quiet["changes"].as_array().unwrap().len(), &quiet["reset"]), (0, &json!(false)), "{quiet}");
    for i in 1..=3 {
        post_text(&h, &w.ann, "build", &format!("new post {i}")).await;
    }
    let d = delivery(&h, &w.bob, "build", &w.delivery.0, quiet["cursor"].as_str().unwrap()).await;
    let new: Vec<u64> = d["changes"].as_array().unwrap().iter().filter_map(|c| c["post"]["seq"].as_str()?.parse().ok()).collect();
    assert_eq!(new.len(), 3, "{d}");
    assert!(new.iter().all(|s| *s > w.top), "{new:?}");

    // reading back over the numbers that were left out, two at a time, with exact counts
    let mut body = json!({ "feed_id": "build", "limit": 2 });
    let mut pages = Vec::new();
    for _ in 0..10 {
        let page = feed_read(&h, &w.bob, &op(), body.clone()).await.json();
        pages.push((texts(&page).iter().map(|t| t.to_string()).collect::<Vec<_>>(), page["more"].as_u64().unwrap(), page["newer"].as_u64()));
        match page["before_cursor"].as_str() {
            Some(c) if page["more"] != 0 => body["cursor"] = json!(c),
            _ => break,
        }
    }
    let page = |t: &[&str], more, newer| (t.iter().map(|s| s.to_string()).collect::<Vec<_>>(), more, newer);
    assert_eq!(
        pages,
        [page(&["new post 2", "new post 3"], 5, None), page(&["post 5", "new post 1"], 3, Some(2)), page(&["post 2", "post 4"], 1, Some(4)), page(&["post 1"], 0, Some(6))],
    );

    // a feed the backup doesn't have, and one the numbers of which nobody may use again
    let sent = post_text(&h, &w.ann, "brand-new", "first").await;
    let seq: u64 = sent["seq"].as_str().unwrap().parse().unwrap();
    assert!(seq > 1_000_000, "{sent}");
    let r = feed_read(&h, &w.bob, &op(), json!({ "feed_id": "brand-new" })).await.json();
    assert_eq!((texts(&r), &r["more"]), (vec!["first"], &json!(0)));
    drop(h);

    // the same id again does nothing
    let h = restored("r1").await;
    mail(&h, &w.ann, &w.bob, "new-2").await;
    let heard = bob.sync(&h, &w.bob).await;
    assert_eq!((heard.resets.len(), heard.mail), (0, vec!["new-2".to_string()]));

    // old posts still expire, also over the numbers that were left out
    let db = sql_client(&w.backup).await;
    db.execute("UPDATE feed_posts SET at = at - interval '60 days' WHERE body LIKE 'post %' OR body = '' OR body IS NULL OR body = 'new post 1'", &[]).await.unwrap();
    mailhub::sweep::run_once(&h).await.unwrap();
    let r = feed_read(&h, &w.bob, &op(), json!({ "feed_id": "build" })).await.json();
    assert_eq!((texts(&r), &r["more"]), (vec!["new post 2", "new post 3"], &json!(0)), "{r}");
    drop(h);
}

/// A page the new posts don't fill goes on with the old ones, across the numbers left out.
#[tokio::test]
async fn a_page_without_new_posts_shows_the_old_ones() {
    let w = world("page").await;
    let h = hub(&w.backup, &w.data, &[("HUB_RESTORED", "r1")]).await;
    let read = |body: Value| {
        let (h, bob) = (h.clone(), w.bob.clone());
        async move {
            let r = feed_read(&h, &bob, &op(), body).await;
            assert_eq!(r.code(), 200, "{}", r.text());
            r.json()
        }
    };
    // Bob has read the only new post, and none of the old ones
    let id = post_text(&h, &w.ann, "build", "new").await["post_id"].clone();
    let r = feed_post(&h, &w.bob, "/api/feeds/mark_read", json!({ "feed_id": "build", "op": op(), "ids": [id] })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let unread = read(json!({ "feed_id": "build", "limit": 2, "unread_only": true })).await;
    assert_eq!((texts(&unread), &unread["more"], &unread["more_unread"]), (vec!["post 4", "post 5"], &json!(2), &json!(2)), "{unread}");

    // the newest one is from someone Bob blocks
    let mal = register(&h, "mal").await;
    post_text(&h, &mal, "build", "hidden").await;
    block(&h, &w.bob, &mal.0).await;
    let all = read(json!({ "feed_id": "build", "limit": 3 })).await;
    assert_eq!((texts(&all), &all["more"]), (vec!["post 4", "post 5", "new"], &json!(2)), "{all}");
    let r = feed_post(&h, &w.ann, "/api/feeds/remove", json!({ "feed_id": "build", "post_id": all["posts"][2]["id"], "op": op() })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let old = read(json!({ "feed_id": "build", "limit": 2 })).await;
    assert_eq!((texts(&old), &old["more"]), (vec!["post 4", "post 5"], &json!(2)), "{old}");
}

/// The same backup used twice: what was given out after the first restore isn't used again.
#[tokio::test]
async fn a_second_restore_of_the_same_backup() {
    let w = world("twice").await;
    let again = copy(&w.pg, &w.backup, "again").await;
    let h = hub(&w.backup, &w.data, &[("HUB_RESTORED", "r1")]).await;
    let mut bob = w.bob_now.clone();
    for i in 1..=5 {
        mail(&h, &w.ann, &w.bob, &format!("first-{i}")).await;
        post_text(&h, &w.ann, "build", &format!("first {i}")).await;
    }
    assert_eq!(bob.sync(&h, &w.bob).await.mail.len(), 5);
    let top: u64 = feed_get(&h, &w.ann, "/api/feeds/resolve", &[("feed_id", "build")]).await.json()["head"].as_str().unwrap().parse().unwrap();
    drop(h);
    // numbers grow with the clock: a restore takes far longer than this
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;

    let h = hub(&again, &w.data, &[("HUB_RESTORED", "r2")]).await;
    let heard = bob.sync(&h, &w.bob).await;
    assert_eq!((heard.resets, heard.mail.len()), (vec!["threads"], 0));
    mail(&h, &w.ann, &w.bob, "second").await;
    assert_eq!(bob.sync(&h, &w.bob).await.mail, ["second"]);
    let sent = post_text(&h, &w.ann, "build", "second").await;
    assert!(sent["seq"].as_str().unwrap().parse::<u64>().unwrap() > top);
}

/// `orgtree-mailhub restored ...` on the database `url`: its exit code, stdout and stderr.
fn command(url: &str, args: &[&str]) -> (Option<i32>, String, String) {
    let mut c = std::process::Command::new(env!("CARGO_BIN_EXE_orgtree-mailhub"));
    for (k, _) in std::env::vars().filter(|(k, _)| k.starts_with("HUB_")) {
        c.env_remove(k);
    }
    let o = c.arg("restored").args(args).env("HUB_DATABASE_URL", url).output().unwrap();
    let text = |b: &[u8]| String::from_utf8_lossy(b).trim().to_string();
    (o.status.code(), text(&o.stdout), text(&o.stderr))
}

/// The step by itself (`orgtree-mailhub restored ID`), for a host that goes back to an older hub.
#[tokio::test(flavor = "multi_thread")]
async fn the_command_does_it_for_a_hub_that_never_sets_it() {
    let w = world("command").await;
    let db = sql_client(&w.backup).await;
    let meta = || async {
        let r = db.query_one("SELECT jsonb_object_agg(k, v), (SELECT max(seq) FROM mailbox_heads) FROM hub_meta", &[]).await.unwrap();
        (r.get::<_, Value>(0), r.get::<_, i64>(1))
    };
    let before = meta().await;

    // refused, with nothing changed: no id, a running hub, a hub before 2.14.0, a newer schema
    let refused = |args: &[&str], why: &str| {
        let (code, out, err) = command(&w.backup, args);
        assert_eq!((code, out.as_str()), (Some(1), ""), "{err}");
        assert!(err.contains(why), "{err}");
    };
    refused(&[], "name one restore id");
    refused(&["two words"], "without spaces");
    let cfg = mailhub::Config::from_vars(&[("HUB_DATABASE_URL".to_string(), w.backup.clone())].into_iter().collect()).unwrap();
    let running = mailhub::db::Db::claim_instance(&cfg).await.unwrap();
    refused(&["r1"], "already serving");
    drop(running);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    db.batch_execute("UPDATE hub_meta SET k = 'x' WHERE k = 'hub_slug'").await.unwrap();
    refused(&["r1"], "older than 2.14.0");
    db.batch_execute("UPDATE hub_meta SET k = 'hub_slug' WHERE k = 'x'; UPDATE hub_meta SET v = '9999' WHERE k = 'schema_version'").await.unwrap();
    refused(&["r1"], "newer than this hub understands");
    db.execute("UPDATE hub_meta SET v = $1 WHERE k = 'schema_version'", &[&before.0["schema_version"]]).await.unwrap();
    assert_eq!(meta().await, before);
    let (code, _, err) = command(&w.pg.fresh_db("nothing").await, &["r1"]);
    assert_eq!(code, Some(1), "{err}");
    assert!(err.contains("holds no mail hub"), "{err}");

    // done, once
    assert_eq!(command(&w.backup, &["r1"]), (Some(0), "done".into(), String::new()));
    let after = meta().await;
    assert_eq!((&after.0["restored"]["id"], &after.0["schema_version"]), (&json!("r1"), &before.0["schema_version"]));
    assert!(after.1 > before.1 + 1_000_000, "{before:?} {after:?}");
    assert_eq!(command(&w.backup, &["r1"]), (Some(0), "already done".into(), String::new()));
    assert_eq!(meta().await, after);

    // a hub that knows nothing of the restore: devices go on
    let h = hub(&w.backup, &w.data, &[]).await;
    let mut bob = w.bob_now.clone();
    let heard = bob.sync(&h, &w.bob).await;
    assert_eq!((heard.resets, heard.mail.len()), (vec!["threads"], 0));
    mail(&h, &w.ann, &w.bob, "new").await;
    assert_eq!(bob.sync(&h, &w.bob).await.mail, ["new"]);
    let sent = post_text(&h, &w.ann, "build", "new post").await;
    assert!(sent["seq"].as_str().unwrap().parse::<u64>().unwrap() > w.top, "{sent}");
}
