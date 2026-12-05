//! Profile fields' set times (feature `profile_at`, v2.6.1, schema 18; Orgtree
//! docket hubchat-contacts-display-names-keep-resetting-to, user 2026-11-29
//! 16:08Z: "the most recently set name for a given identity propogates to all
//! other devices hosting it over the mailhub"; 16:10Z: "same for all profile
//! changes, incl. picture, bio, and language"). Each field (name, about,
//! language) keeps the newest value by the time it was set: a register or a
//! profile change carrying an older time, or none from a person's old client,
//! never replaces a newer one, and every device hears the winner with its
//! time (name and about in the roster, language in the person's own sync).
//!
//!     HUB_TEST_PG=<folder> cargo test --test profile_lww -- --nocapture

mod support;

use std::sync::Arc;

use mailhub::api::sync::presence_loop;
use mailhub::Hub;
use serde_json::{json, Value};
use support::*;

type Id = (String, String);

async fn test_hub(name: &str) -> (TestPg, Arc<Hub>) {
    let pg = TestPg::start();
    let url = pg.fresh_db(name).await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-{name}-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, &[]).await;
    tokio::spawn(presence_loop(hub.clone()));
    (pg, hub)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64
}

async fn register(hub: &Arc<Hub>, who: &Id, kind: &str, name: &str, at: Option<i64>) -> Resp {
    let mut body = json!({ "slug": who.0, "org_name": name, "username": who.0, "blurb": format!("about {name}"), "kind": kind });
    if let Some(at) = at {
        body["name_at"] = json!(at);
        body["about_at"] = json!(at);
    }
    Call::new("POST", "/api/register").auth(pair(&who.0, &who.1)).json(body).send(hub).await
}

async fn profile(hub: &Arc<Hub>, who: &Id, name: &str, at: Option<i64>) -> Resp {
    let mut body = json!({ "name": name, "about": format!("about {name}") });
    if let Some(at) = at {
        body["at"] = json!(at);
    }
    Call::new("POST", "/api/profile").auth(pair(&who.0, &who.1)).json(body).send(hub).await
}

/// The address's own roster entry as a sync answer carries it to every device.
async fn own_entry(hub: &Arc<Hub>, who: &Id, device: &str) -> Value {
    let mut body = json!({ "device_id": device, "wait": 0 });
    let mut found = Value::Null;
    loop {
        let r = Call::new("POST", "/api/sync").auth(pair(&who.0, &who.1)).json(body.clone()).send(hub).await;
        assert_eq!(r.code(), 200, "{}", r.text());
        let a = r.json();
        if let Some(e) = a["roster"].as_array().and_then(|r| r.iter().find(|e| e["slug"] == json!(who.0))) {
            found = e.clone();
        }
        if a["more"] != json!(true) {
            return found;
        }
        body["cursor"] = a["cursor"].clone();
    }
}

fn person() -> Id {
    (format!("ann.lww.{}", token_hex3()), token_hex16())
}

#[tokio::test]
async fn the_newest_name_wins_and_every_device_hears_it() {
    let (_pg, hub) = test_hub("hublwwnewest").await;
    let r = Call::new("GET", "/healthz").send(&hub).await;
    assert!(r.json()["features"].as_array().unwrap().contains(&json!("profile_at")), "{}", r.text());

    let ann = person();
    let t0 = now_ms() - 120_000;
    let t1 = now_ms() - 60_000;
    assert_eq!(register(&hub, &ann, "person", "Ann", Some(t0)).await.code(), 200);
    // device A renames
    let r = profile(&hub, &ann, "Ann Smith", Some(t1)).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["profile"]["org_name"], json!("Ann Smith"));
    assert_eq!(r.json()["profile"]["name_at"], json!(t1));
    // device B comes back with its old name and time: the newer name stays
    let r = register(&hub, &ann, "person", "Ann", Some(t0)).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let e = own_entry(&hub, &ann, "device-b").await;
    assert_eq!(e["org_name"], json!("Ann Smith"), "a stale re-registration replaced a newer name: {e}");
    assert_eq!(e["blurb"], json!("about Ann Smith"));
    assert_eq!((e["name_at"].clone(), e["about_at"].clone()), (json!(t1), json!(t1)), "every device hears the winners' times: {e}");
    println!("  ok  a stale re-registration keeps the newer name; the roster carries its time");

    // an older profile change does not win either, and is told the winner
    let r = profile(&hub, &ann, "Ann Older", Some(t0 + 1)).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["profile"]["org_name"], json!("Ann Smith"));
    assert_eq!(r.json()["stale"], json!(true), "{}", r.text());
    println!("  ok  an older profile change is refused quietly and told the winner");

    // an offline rename that is newer when it arrives wins
    let t2 = now_ms() - 30_000;
    assert_eq!(register(&hub, &ann, "person", "Ann Offline", Some(t2)).await.code(), 200);
    let e = own_entry(&hub, &ann, "device-a").await;
    assert_eq!((e["org_name"].clone(), e["name_at"].clone()), (json!("Ann Offline"), json!(t2)), "{e}");
    println!("  ok  a newer offline rename wins on arrival");

    // a time ahead of the hub's clock counts as the hub's clock
    let ahead = now_ms() + 3_600_000;
    assert_eq!(profile(&hub, &ann, "Ann Ahead", Some(ahead)).await.code(), 200);
    let e = own_entry(&hub, &ann, "device-a").await;
    assert_eq!(e["org_name"], json!("Ann Ahead"));
    let kept = e["name_at"].as_i64().unwrap();
    assert!(kept <= now_ms() + 1_000, "a clock running ahead locked its name in: {kept} vs {}", now_ms());
    println!("  ok  a time from a clock running ahead is taken as the hub's");

    for bad in [json!("soon"), json!(-5), json!(0), json!(1.5)] {
        let r = Call::new("POST", "/api/profile").auth(pair(&ann.0, &ann.1)).json(json!({ "name": "x", "at": bad })).send(&hub).await;
        assert_eq!(r.code(), 422, "at {bad}: {}", r.text());
        let r = Call::new("POST", "/api/register").auth(pair(&ann.0, &ann.1))
            .json(json!({ "slug": ann.0, "org_name": "x", "username": ann.0, "kind": "person", "name_at": bad })).send(&hub).await;
        assert_eq!(r.code(), 422, "name_at {bad}: {}", r.text());
    }
    println!("  ok  a time that is not a positive whole number of milliseconds is refused");
}

#[tokio::test]
async fn an_old_client_without_a_time_never_blanks_or_overwrites_a_persons_name() {
    let (_pg, hub) = test_hub("hublwwold").await;
    let ann = person();
    let t1 = now_ms() - 60_000;
    assert_eq!(register(&hub, &ann, "person", "Ann Smith", Some(t1)).await.code(), 200);
    // an old device registers again with an empty name, then with its own old one
    assert_eq!(register(&hub, &ann, "person", "", None).await.code(), 200);
    let e = own_entry(&hub, &ann, "device-old").await;
    assert_eq!(e["org_name"], json!("Ann Smith"), "an old client's empty name blanked the stored one: {e}");
    // a device with no name set registers with a NEWER time: still not a clearing
    // (integ-sol-c's bounce m846468a4dc88)
    assert_eq!(register(&hub, &ann, "person", "", Some(now_ms() - 1_000)).await.code(), 200);
    let e = own_entry(&hub, &ann, "device-new").await;
    assert_eq!((e["org_name"].clone(), e["name_at"].clone()), (json!("Ann Smith"), json!(t1)), "a stamped empty register blanked the name: {e}");
    assert_eq!(register(&hub, &ann, "person", "Ann", None).await.code(), 200);
    let e = own_entry(&hub, &ann, "device-old").await;
    assert_eq!((e["org_name"].clone(), e["name_at"].clone()), (json!("Ann Smith"), json!(t1)), "{e}");
    println!("  ok  an old client's register keeps the stored name");

    // an old client's profile change (POST /api/profile, no time) is an edit the
    // person made: it counts as made when it arrives
    let before = now_ms();
    let r = profile(&hub, &ann, "Ann Renamed", None).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert!(r.json()["stale"].is_null(), "{}", r.text());
    let e = own_entry(&hub, &ann, "device-old").await;
    assert_eq!(e["org_name"], json!("Ann Renamed"), "{e}");
    assert!(e["name_at"].as_i64().unwrap() >= before - 1_000, "{e}");
    println!("  ok  an old client's profile change counts as made when it arrives");

    // a person first registered by an old client without a name gets the first one given
    let bob = (format!("bob.lww.{}", token_hex3()), token_hex16());
    assert_eq!(register(&hub, &bob, "person", "", None).await.code(), 200);
    assert_eq!(register(&hub, &bob, "person", "Bob", None).await.code(), 200);
    let e = own_entry(&hub, &bob, "device-old").await;
    assert_eq!(e["org_name"], json!("Bob"), "an empty name is filled by the first one given: {e}");
    assert!(e["name_at"].is_null(), "a name given without a time has none: {e}");
    // and any timed name replaces one of unknown time
    let t = now_ms() - 1_000;
    assert_eq!(register(&hub, &bob, "person", "Bob Jones", Some(t)).await.code(), 200);
    assert_eq!(own_entry(&hub, &bob, "device-new").await["org_name"], json!("Bob Jones"));
    println!("  ok  an empty name is filled; a timed name replaces one of unknown time");
}

#[tokio::test]
async fn untimed_reregister_is_uniform_across_all_kinds() {
    let (_pg, hub) = test_hub("hublwworg").await;
    // v2.8.0 (client_kinds): untimed re-register keeps non-empty display fields
    // uniformly across all kinds (edits go through POST /api/profile or a timed
    // register with name_at/about_at).
    let org = (format!("lab.lww.{}", token_hex3()), token_hex16());
    assert_eq!(register(&hub, &org, "agent/org", "Far Lab", None).await.code(), 200);
    assert_eq!(register(&hub, &org, "agent/org", "Near Lab", None).await.code(), 200);
    let e = own_entry(&hub, &org, "engine").await;
    assert_eq!((e["org_name"].clone(), e["blurb"].clone()), (json!("Far Lab"), json!("about Far Lab")), "untimed re-register keeps stored fields: {e}");
    let t = now_ms() - 1_000;
    assert_eq!(register(&hub, &org, "agent/org", "Near Lab", Some(t)).await.code(), 200);
    let e = own_entry(&hub, &org, "engine").await;
    assert_eq!((e["org_name"].clone(), e["blurb"].clone()), (json!("Near Lab"), json!("about Near Lab")), "timed re-register updates: {e}");
    assert_eq!(profile(&hub, &org, "Closest Lab", None).await.code(), 200);
    let e = own_entry(&hub, &org, "engine").await;
    assert_eq!((e["org_name"].clone(), e["blurb"].clone()), (json!("Closest Lab"), json!("about Closest Lab")), "POST /api/profile updates: {e}");
    println!("  ok  untimed re-register is uniform across all kinds; timed register and POST /api/profile update");
}

#[tokio::test]
async fn each_field_keeps_its_own_newest_value() {
    let (_pg, hub) = test_hub("hublwwfields").await;
    let ann = person();
    let t0 = now_ms() - 120_000;
    assert_eq!(register(&hub, &ann, "person", "Ann", Some(t0)).await.code(), 200);
    // A changes the name at t2; B, which never heard it, changes the about line at t1 < t2 and
    // sends its whole profile with each field's own time: both changes survive
    let (t1, t2) = (now_ms() - 60_000, now_ms() - 30_000);
    let r = Call::new("POST", "/api/profile").auth(pair(&ann.0, &ann.1))
        .json(json!({ "name": "Ann Smith", "name_at": t2 })).send(&hub).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let r = Call::new("POST", "/api/profile").auth(pair(&ann.0, &ann.1))
        .json(json!({ "name": "Ann", "name_at": t0, "about": "climber", "about_at": t1 })).send(&hub).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let e = own_entry(&hub, &ann, "device-a").await;
    assert_eq!((e["org_name"].clone(), e["name_at"].clone()), (json!("Ann Smith"), json!(t2)), "{e}");
    assert_eq!((e["blurb"].clone(), e["about_at"].clone()), (json!("climber"), json!(t1)), "{e}");
    println!("  ok  a name change and an about change from two devices both survive");

    // the language: newest wins, told to the person's own devices with its time
    let lang = |l: &str, at: Option<i64>| {
        let mut b = json!({ "language": l });
        if let Some(at) = at { b["language_at"] = json!(at); }
        Call::new("POST", "/api/profile").auth(pair(&ann.0, &ann.1)).json(b)
    };
    assert_eq!(lang("he", Some(t2)).send(&hub).await.code(), 200);
    let r = lang("fr", Some(t1)).send(&hub).await;
    assert_eq!((r.code(), r.json()["language"].clone(), r.json()["stale"].clone()), (200, json!("he"), json!(true)), "{}", r.text());
    let r = Call::new("POST", "/api/sync").auth(pair(&ann.0, &ann.1)).json(json!({ "device_id": "device-b", "wait": 0 })).send(&hub).await;
    assert_eq!((r.json()["language"].clone(), r.json()["language_at"].clone()), (json!("he"), json!(t2)), "{}", r.text());
    // an old client's pick (no time) is made when it arrives
    let r = lang("de", None).send(&hub).await;
    assert_eq!(r.json()["language"], json!("de"), "{}", r.text());
    println!("  ok  the language keeps its newest value and its time reaches the person's devices");
}
