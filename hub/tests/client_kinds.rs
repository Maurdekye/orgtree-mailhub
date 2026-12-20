//! Symmetric client kinds (feature `client_kinds`, v2.8.0, schema 21; Orgtree
//! docket hub-client-kinds-fully-symmetric-features-free-f, user 2026-12-05):
//!
//! - Canonical kinds (`person`, `agent`, `agent/org`, subtypes, custom strings)
//! - Legacy API alias translation (`chat` -> `agent`, `org` -> `agent/org`,
//!   `chat/*` -> `agent/*`, `org/*` -> `agent/org/*`, empty -> `agent/org`)
//! - Validation rules (1..=64 printable Unicode, no control/bidi, 422 on empty
//!   built-in subtype suffix, original case preserved)
//! - Kind updates via `POST /api/register` and `POST /api/profile` with LWW `kind_at`
//! - Schema 21 migration from schema 20 DB
//! - Full hub capability symmetry across `person`, `agent`, `agent/org`,
//!   `agent/<X>`, `person/<X>`, and custom kinds (pictures, status/Invisible,
//!   device activity & behavior-based idle-busy, declared presence, monotonic
//!   `active_at` on send, reading language).
//!
//!     HUB_TEST_PG=<folder> cargo test --features test-clock --test client_kinds -- --nocapture

#![cfg(feature = "test-clock")]
mod support;

use std::sync::Arc;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use mailhub::api::sync::presence_loop;
use mailhub::presence::BUSY_AFTER;
use mailhub::Hub;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use support::*;

type Id = (String, String);

async fn test_hub(name: &str) -> (TestPg, Arc<Hub>, String, std::path::PathBuf) {
    let pg = TestPg::start();
    let url = pg.fresh_db(name).await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-{name}-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, &[]).await;
    tokio::spawn(presence_loop(hub.clone()));
    (pg, hub, url, data)
}

fn new_id(name: &str) -> Id {
    (format!("{name}.ck.{}", token_hex3()), token_hex16())
}

async fn post(hub: &Arc<Hub>, who: &Id, path: &str, body: Value) -> Resp {
    Call::new("POST", path).auth(pair(&who.0, &who.1)).json(body).send(hub).await
}

async fn register_raw(hub: &Arc<Hub>, who: &Id, extra: Value) -> Resp {
    let mut body = json!({ "slug": who.0, "org_name": who.0, "username": "ck" });
    if let Value::Object(m) = extra {
        for (k, v) in m {
            body[k] = v;
        }
    }
    post(hub, who, "/api/register", body).await
}

fn row<'a>(roster: &'a Value, slug: &str) -> &'a Value {
    roster.as_array().unwrap().iter().find(|r| r["slug"] == json!(slug)).expect("in roster")
}

async fn roster_row(hub: &Arc<Hub>, viewer: &Id, slug: &str) -> Value {
    let r = Call::new("GET", "/api/roster?client_kinds=1").auth(pair(&viewer.0, &viewer.1)).send(hub).await.json();
    row(&r["roster"], slug).clone()
}

fn sample_picture(n: u64, color: u8) -> Value {
    let mut bytes = Vec::new();
    {
        let mut e = png::Encoder::new(&mut bytes, 2, 2);
        e.set_color(png::ColorType::Rgba);
        e.set_depth(png::BitDepth::Eight);
        e.write_header().unwrap().write_image_data(&[color; 16]).unwrap();
    }
    json!({
        "revision": format!("{n:020}-00000000000000000000000000000001"),
        "sha256": hex::encode(Sha256::digest(&bytes)),
        "width": 2,
        "height": 2,
        "bytes": bytes.len(),
        "data": B64.encode(bytes)
    })
}

fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64
}

#[tokio::test]
async fn validation_aliases_and_lww_kind_updates() {
    let (_pg, hub, _url, data) = test_hub("hubckval").await;

    let health = Call::new("GET", "/healthz").send(&hub).await.json();
    assert!(health["features"].as_array().unwrap().contains(&json!("client_kinds")), "{health}");
    assert!(health["features"].as_array().unwrap().contains(&json!("client_kind_system")), "{health}");
    let page = Call::new("GET", "/").send(&hub).await.text();
    assert!(page.contains("k-system") && page.contains("system/"), "hub operator UI styles system kinds");

    // Default when omitted or empty on first register -> agent/org
    let def = new_id("def");
    let r = register_raw(&hub, &def, json!({ "client_kinds": true })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(row(&r.json()["roster"], &def.0)["kind"], json!("agent/org"));

    let empty_first = new_id("empty");
    let r = register_raw(&hub, &empty_first, json!({ "kind": "   ", "client_kinds": true })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(row(&r.json()["roster"], &empty_first.0)["kind"], json!("agent/org"));

    // Canonical + legacy aliases + subtypes + custom case preservation
    for (input, expected) in [
        ("person", "person"),
        ("PERSON", "person"),
        ("Person/VIP", "person/VIP"),
        ("agent", "agent"),
        ("AGENT", "agent"),
        ("Agent/CodeBot", "agent/CodeBot"),
        ("agent/org", "agent/org"),
        ("AGENT/ORG", "agent/org"),
        ("Agent/Org/Ops", "agent/org/Ops"),
        ("chat", "agent"),
        ("CHAT", "agent"),
        ("chat/helper", "agent/helper"),
        ("org", "agent/org"),
        ("ORG", "agent/org"),
        ("org/Team-A", "agent/org/Team-A"),
        ("system", "system"),
        ("SYSTEM", "system"),
        ("System/Weather", "system/Weather"),
        ("SYSTEM/ci/deploy", "system/ci/deploy"),
        ("Bridge/Slack", "Bridge/Slack"),
        ("Sensor", "Sensor"),
        (&"x".repeat(64), &"x".repeat(64)),
    ] {
        let id = new_id("ok");
        let r = register_raw(&hub, &id, json!({ "kind": input, "client_kinds": true })).await;
        assert_eq!(r.code(), 200, "kind {input:?}: {}", r.text());
        assert_eq!(row(&r.json()["roster"], &id.0)["kind"], json!(expected), "kind {input:?}");
    }

    // Malformed kinds refused with 422
    for bad in [
        json!(123),
        json!(true),
        json!("person/"),
        json!("person/   "),
        json!("agent/"),
        json!("agent/org/"),
        json!("chat/"),
        json!("org/"),
        json!("system/"),
        json!("SYSTEM/   "),
        json!("a".repeat(65)),
        json!("line1\nline2"),
        json!("tab\there"),
        json!("bidi\u{202E}evil"),
        json!("zero\u{0000}byte"),
    ] {
        let id = new_id("bad");
        let r = register_raw(&hub, &id, json!({ "kind": bad })).await;
        assert_eq!(r.code(), 422, "bad kind {bad}: {}", r.text());
    }

    // LWW updates on register and profile + omitted/empty on re-register preserves stored kind
    let u = new_id("lww");
    let t1 = now_ms() - 120_000;
    let t2 = now_ms() - 60_000;
    let t0 = now_ms() - 180_000;
    assert_eq!(register_raw(&hub, &u, json!({ "kind": "agent", "kind_at": t1 })).await.code(), 200);
    // Omitted or blank kind on re-register preserves stored kind
    assert_eq!(register_raw(&hub, &u, json!({})).await.code(), 200);
    assert_eq!(roster_row(&hub, &u, &u.0).await["kind"], json!("agent"));
    assert_eq!(register_raw(&hub, &u, json!({ "kind": "" })).await.code(), 200);
    assert_eq!(roster_row(&hub, &u, &u.0).await["kind"], json!("agent"));

    // Older kind_at loses on re-register and profile
    assert_eq!(register_raw(&hub, &u, json!({ "kind": "person", "kind_at": t0 })).await.code(), 200);
    assert_eq!(roster_row(&hub, &u, &u.0).await["kind"], json!("agent"));
    let r = post(&hub, &u, "/api/profile", json!({ "kind": "person", "kind_at": t0, "client_kinds": true })).await;
    assert_eq!((r.code(), r.json()["stale"].clone(), r.json()["profile"]["kind"].clone()), (200, json!(true), json!("agent")));

    // Newer kind_at wins on profile, and profile refuses empty kind
    let r = post(&hub, &u, "/api/profile", json!({ "kind": "" })).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    let r = post(&hub, &u, "/api/profile", json!({ "kind": "Bridge/Matrix", "kind_at": t2 })).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(
        (r.json()["profile"]["kind"].clone(), r.json()["profile"]["kind_at"].clone()),
        (json!("Bridge/Matrix"), json!(t2))
    );

    let _ = std::fs::remove_dir_all(&data);
}

#[tokio::test]
async fn full_feature_symmetry_across_all_kinds() {
    let (_pg, hub, _url, data) = test_hub("hubcksym").await;
    let viewer = new_id("viewer");
    assert_eq!(register_raw(&hub, &viewer, json!({ "kind": "person" })).await.code(), 200);

    let kinds = ["person", "person/vip", "agent", "agent/worker", "agent/org", "agent/org/ops", "system", "system/Weather", "Webhook/CI"];
    let mut actors = Vec::new();
    for (i, k) in kinds.iter().enumerate() {
        let id = new_id(&format!("k{i}"));
        let r = register_raw(&hub, &id, json!({ "kind": k })).await;
        assert_eq!(r.code(), 200, "{k}: {}", r.text());
        actors.push((id, *k));
    }

    for (idx, (who, k)) in actors.iter().enumerate() {
        // 1. Profile picture upload + fetch
        let pic = sample_picture((idx + 1) as u64, (idx * 20 + 10) as u8);
        let r = post(&hub, who, "/api/profile-picture", json!({ "slug": who.0, "picture": pic })).await;
        assert_eq!((r.code(), r.json()["changed"].clone()), (200, json!(true)), "picture upload for {k}: {}", r.text());
        let g = Call::new("GET", &format!("/api/profile-picture?slug={}", who.0)).auth(pair(&viewer.0, &viewer.1)).send(&hub).await;
        assert_eq!(g.code(), 200, "picture fetch for {k}: {}", g.text());

        // 2. Reading language
        let r = post(&hub, who, "/api/profile", json!({ "language": "he" })).await;
        assert_eq!((r.code(), r.json()["language"].clone()), (200, json!("he")), "language for {k}: {}", r.text());
        assert_eq!(roster_row(&hub, &viewer, &who.0).await["language"], json!("he"));

        // 3. Chosen status (dnd, invisible, auto)
        let r = post(&hub, who, "/api/status", json!({ "status": "dnd" })).await;
        assert_eq!(r.code(), 200, "status dnd for {k}: {}", r.text());
        assert_eq!(roster_row(&hub, &viewer, &who.0).await["dnd"], json!(true));
        let r = post(&hub, who, "/api/status", json!({ "status": "invisible" })).await;
        assert_eq!(r.code(), 200, "status invisible for {k}: {}", r.text());
        assert_eq!(roster_row(&hub, &viewer, &who.0).await["online"], json!(false));
        let r = post(&hub, who, "/api/status", json!({ "status": "auto" })).await;
        assert_eq!(r.code(), 200, "status auto for {k}: {}", r.text());

        // 4. Declared presence (busy, dnd, active, active_at)
        let r = post(
            &hub,
            who,
            "/api/presence",
            json!({ "busy": true, "dnd": false, "active": true, "active_at": "2026-12-01T12:00:00.000Z" }),
        )
        .await;
        assert_eq!(r.code(), 200, "presence for {k}: {}", r.text());
        assert_eq!((r.json()["active"].clone(), r.json()["active_at"].clone()), (json!(true), json!("2026-12-01T12:00:00.000Z")));
        let rr = roster_row(&hub, &viewer, &who.0).await;
        assert_eq!((rr["busy"].clone(), rr["active"].clone(), rr["active_at"].clone()), (json!(true), json!(true), json!("2026-12-01T12:00:00.000Z")));
        assert_eq!(post(&hub, who, "/api/presence", json!({ "busy": false, "active": false })).await.code(), 200);

        // 5. Monotonic active_at on send
        let r = post(&hub, who, "/api/send", json!({ "to": viewer.0, "body": format!("hi from {k}") })).await;
        assert_eq!(r.code(), 200, "send for {k}: {}", r.text());
        let sent = r.json()["received_at"].clone();
        assert_eq!(roster_row(&hub, &viewer, &who.0).await["active_at"], sent, "send updates active_at for {k}");

        // 6. Device activity
        let r = post(&hub, who, "/api/devices/active", json!({ "device_id": "d1", "active": true })).await;
        assert_eq!(r.code(), 200, "devices/active for {k}: {}", r.text());
        assert_eq!(roster_row(&hub, &viewer, &who.0).await["active"], json!(true));
        let r = post(&hub, who, "/api/devices/active", json!({ "device_id": "d1", "active": false })).await;
        assert_eq!(r.code(), 200, "{}", r.text());
    }

    // Behavior-based idle-busy: an address that used /api/devices/active goes busy after BUSY_AFTER,
    // regardless of whether it is a custom kind; one that never used /api/devices/active stays online.
    let quiet_custom = new_id("quiet");
    assert_eq!(register_raw(&hub, &quiet_custom, json!({ "kind": "Monitor/Quiet" })).await.code(), 200);
    let _p1 = {
        let (h, w) = (hub.clone(), quiet_custom.clone());
        tokio::spawn(async move { Call::new("POST", "/api/poll?wait=55").auth(pair(&w.0, &w.1)).send(&h).await })
    };
    let (custom_with_dev, _) = &actors[6];
    let _p2 = {
        let (h, w) = (hub.clone(), custom_with_dev.clone());
        tokio::spawn(async move { Call::new("POST", "/api/poll?wait=55").auth(pair(&w.0, &w.1)).send(&h).await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    hub.presence.advance(BUSY_AFTER + Duration::from_secs(60));
    assert_eq!(roster_row(&hub, &viewer, &custom_with_dev.0).await["busy"], json!(true), "device user auto-busies");
    assert_eq!(roster_row(&hub, &viewer, &quiet_custom.0).await["busy"], json!(false), "non-device user never auto-busies");

    let _ = std::fs::remove_dir_all(&data);
}

#[tokio::test]
async fn schema_21_migrates_legacy_kinds_and_preserves_custom_and_person() {
    let pg = TestPg::start();
    let url = pg.fresh_db("hubckmig21").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-ckmig21-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let first = hub(&url, &data, &[]).await;
    let p = new_id("p");
    let c = new_id("c");
    let cs = new_id("cs");
    let o = new_id("o");
    let os = new_id("os");
    let emp = new_id("emp");
    let cus = new_id("cus");
    for id in [&p, &c, &cs, &o, &os, &emp, &cus] {
        assert_eq!(register_raw(&first, id, json!({ "kind": "person" })).await.code(), 200);
    }
    first.shutdown.cancel();
    drop(first);

    // Roll back to schema 20 with legacy stored kinds
    let sql = sql_client(&url).await;
    sql.batch_execute(support::DROP_SCHEMA_35).await.unwrap();
    sql.batch_execute(support::feeds::DROP_SCHEMA_27).await.unwrap();
    sql.batch_execute(&format!(
        "DROP TABLE IF EXISTS reaction_log;
         DROP TABLE IF EXISTS message_reactions;
         ALTER TABLE mailbox_heads DROP COLUMN IF EXISTS reaction_seq;
         ALTER TABLE device_push DROP COLUMN IF EXISTS push_reactions, DROP COLUMN IF EXISTS reaction_notified_until;
         DROP TABLE IF EXISTS thread_pictures;
         DROP TABLE IF EXISTS cancelled_messages;
         ALTER TABLE messages DROP COLUMN IF EXISTS delivered_no_read_receipts, DROP COLUMN IF EXISTS polled_at;
         ALTER TABLE mailbox_log DROP COLUMN IF EXISTS deleted_from, DROP COLUMN IF EXISTS deleted_thread;
         ALTER TABLE device_push DROP COLUMN IF EXISTS cancel_send, DROP COLUMN IF EXISTS retract_pending, DROP COLUMN IF EXISTS retract_seq;
         ALTER TABLE identities DROP COLUMN kind_at;
         ALTER TABLE identities ALTER COLUMN kind SET DEFAULT 'org';
         ALTER TABLE threads DROP COLUMN lo_active_at, DROP COLUMN hi_active_at;
         UPDATE identities SET kind = 'person' WHERE slug = '{p}';
         UPDATE identities SET kind = 'chat' WHERE slug = '{c}';
         UPDATE identities SET kind = 'chat/bot' WHERE slug = '{cs}';
         UPDATE identities SET kind = 'org' WHERE slug = '{o}';
         UPDATE identities SET kind = 'org/team' WHERE slug = '{os}';
         UPDATE identities SET kind = '' WHERE slug = '{emp}';
         UPDATE identities SET kind = 'Custom/Tool' WHERE slug = '{cus}';
         UPDATE hub_meta SET v = to_jsonb(20) WHERE k = 'schema_version';",
        p = p.0, c = c.0, cs = cs.0, o = o.0, os = os.0, emp = emp.0, cus = cus.0
    ))
    .await
    .unwrap();
    let seq_before: i64 = sql.query_one("SELECT max(roster_seq) FROM identities", &[]).await.unwrap().get(0);

    let migrated = hub(&url, &data, &[]).await;
    assert_eq!(roster_row(&migrated, &p, &p.0).await["kind"], json!("person"));
    assert_eq!(roster_row(&migrated, &p, &c.0).await["kind"], json!("agent"));
    assert_eq!(roster_row(&migrated, &p, &cs.0).await["kind"], json!("agent/bot"));
    assert_eq!(roster_row(&migrated, &p, &o.0).await["kind"], json!("agent/org"));
    assert_eq!(roster_row(&migrated, &p, &os.0).await["kind"], json!("agent/org/team"));
    assert_eq!(roster_row(&migrated, &p, &emp.0).await["kind"], json!("agent/org"));
    assert_eq!(roster_row(&migrated, &p, &cus.0).await["kind"], json!("Custom/Tool"));

    let bumped: Vec<String> = sql
        .query("SELECT slug FROM identities WHERE roster_seq > $1 ORDER BY slug", &[&seq_before])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    let mut want = vec![c.0.clone(), cs.0.clone(), o.0.clone(), os.0.clone(), emp.0.clone()];
    want.sort();
    assert_eq!(bumped, want, "only migrated rows should bump roster_seq");

    let _ = std::fs::remove_dir_all(&data);
}

#[tokio::test]
async fn legacy_read_translation_without_client_kinds_opt_in() {
    let (_pg, hub, _url, data) = test_hub("hubcklegacy").await;
    let org = new_id("org");
    let org_sub = new_id("orgsub");
    let ag = new_id("ag");
    let ag_sub = new_id("agsub");
    let per = new_id("per");
    let per_sub = new_id("persub");
    let cust = new_id("cust");

    // Register canonical kinds (also check 422 on U+2028/U+2029/chat/org/)
    for bad in ["bad\u{2028}line", "bad\u{2029}para", "chat/org/"] {
        let b = new_id("bad");
        assert_eq!(register_raw(&hub, &b, json!({ "kind": bad })).await.code(), 422, "bad kind {bad:?} should 422");
    }

    for (id, kind) in [
        (&org, "agent/org"),
        (&org_sub, "agent/org/Ops"),
        (&ag, "agent"),
        (&ag_sub, "agent/claude-code"),
        (&per, "person"),
        (&per_sub, "person/vip"),
        (&cust, "Bridge/CI"),
    ] {
        let r = register_raw(&hub, id, json!({ "kind": kind, "client_kinds": true })).await;
        assert_eq!(r.code(), 200, "register {kind}: {}", r.text());
        assert_eq!(row(&r.json()["roster"], &id.0)["kind"], json!(kind), "register with client_kinds=true returns canonical");
    }

    let expect_legacy = |entries: &Value, label: &str| {
        assert_eq!(row(entries, &org.0)["kind"], json!("org"), "{label}: agent/org -> org");
        assert_eq!(row(entries, &org_sub.0)["kind"], json!("org"), "{label}: agent/org/Ops -> org");
        assert_eq!(row(entries, &ag.0)["kind"], json!("chat"), "{label}: agent -> chat");
        assert_eq!(row(entries, &ag_sub.0)["kind"], json!("chat"), "{label}: agent/claude-code -> chat");
        assert_eq!(row(entries, &per.0)["kind"], json!("person"), "{label}: person -> person");
        assert_eq!(row(entries, &per_sub.0)["kind"], json!("person"), "{label}: person/vip -> person");
        assert_eq!(row(entries, &cust.0)["kind"], json!("Bridge/CI"), "{label}: custom unchanged");
    };
    let expect_canonical = |entries: &Value, label: &str| {
        assert_eq!(row(entries, &org.0)["kind"], json!("agent/org"), "{label}");
        assert_eq!(row(entries, &org_sub.0)["kind"], json!("agent/org/Ops"), "{label}");
        assert_eq!(row(entries, &ag.0)["kind"], json!("agent"), "{label}");
        assert_eq!(row(entries, &ag_sub.0)["kind"], json!("agent/claude-code"), "{label}");
        assert_eq!(row(entries, &per.0)["kind"], json!("person"), "{label}");
        assert_eq!(row(entries, &per_sub.0)["kind"], json!("person/vip"), "{label}");
        assert_eq!(row(entries, &cust.0)["kind"], json!("Bridge/CI"), "{label}");
    };

    // 1. POST /api/register without client_kinds -> legacy words
    let reg_old = register_raw(&hub, &per, json!({})).await.json();
    expect_legacy(&reg_old["roster"], "POST /api/register legacy");

    // 2. GET /api/roster without vs with ?client_kinds=1
    let r_old = Call::new("GET", "/api/roster").auth(pair(&per.0, &per.1)).send(&hub).await.json();
    expect_legacy(&r_old["roster"], "GET /api/roster legacy");
    let r_new = Call::new("GET", "/api/roster?client_kinds=1").auth(pair(&per.0, &per.1)).send(&hub).await.json();
    expect_canonical(&r_new["roster"], "GET /api/roster?client_kinds=1");

    // 3. GET /api/directory without vs with ?client_kinds=1
    let d_old = Call::new("GET", "/api/directory").auth(pair(&per.0, &per.1)).send(&hub).await.json();
    expect_legacy(&d_old["entries"], "GET /api/directory legacy");
    let d_new = Call::new("GET", "/api/directory?client_kinds=1").auth(pair(&per.0, &per.1)).send(&hub).await.json();
    expect_canonical(&d_new["entries"], "GET /api/directory?client_kinds=1");

    // 4. POST /api/sync without vs with client_kinds: true
    let s_old = post(&hub, &per, "/api/sync", json!({ "device_id": "old1", "wait": 0 })).await.json();
    expect_legacy(&s_old["roster"], "POST /api/sync legacy");
    let s_new = post(&hub, &per, "/api/sync", json!({ "device_id": "new1", "wait": 0, "client_kinds": true })).await.json();
    expect_canonical(&s_new["roster"], "POST /api/sync client_kinds=true");

    // 5. POST /api/poll without vs with client_kinds: true (and check `now` ms timestamp)
    let p_old = Call::new("POST", "/api/poll?wait=0").auth(pair(&org.0, &org.1)).send(&hub).await.json();
    assert!(p_old["now"].as_i64().is_some_and(|ms| ms > 0), "poll answer should include hub `now` ms: {p_old}");
    expect_legacy(&p_old["roster"], "POST /api/poll legacy");
    let p_new = post(&hub, &org, "/api/poll?wait=0", json!({ "client_kinds": true })).await.json();
    expect_canonical(&p_new["roster"], "POST /api/poll client_kinds=true");
    let p_q = Call::new("POST", "/api/poll?wait=0&client_kinds=1").auth(pair(&org.0, &org.1)).send(&hub).await.json();
    expect_canonical(&p_q["roster"], "POST /api/poll?client_kinds=1");

    // 6. POST /api/profile without vs with client_kinds: true
    let pr_old = post(&hub, &org, "/api/profile", json!({ "about": "v1" })).await.json();
    assert_eq!(pr_old["profile"]["kind"], json!("org"), "POST /api/profile legacy");
    let pr_new = post(&hub, &org, "/api/profile", json!({ "about": "v2", "client_kinds": true })).await.json();
    assert_eq!(pr_new["profile"]["kind"], json!("agent/org"), "POST /api/profile client_kinds=true");

    // 7. Built-in /ui/data always returns canonical kinds
    let ui = Call::new("GET", "/ui/data").send(&hub).await.json();
    expect_canonical(&ui["orgs"], "GET /ui/data");

    let _ = std::fs::remove_dir_all(&data);
}
