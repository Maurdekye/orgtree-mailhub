//! A sender learns which hubs an account's closed devices use, and nothing about
//! who is online (docs/multi-hub-v1.md section 2, "Closed devices").
#![cfg(feature = "multihub")]
mod support;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use mailhub::Hub;
use serde_json::{json, Value};
use std::sync::Arc;
use support::feeds::*;
use support::*;

fn day() -> i64 {
    mailhub::clock::now().timestamp_millis() / 86_400_000
}
/// One receive by a device that advertises; `suspend` is its app closing.
async fn app(h: &Arc<Hub>, id: &Id, device: &str, n: u8, generation: u64, suspend: bool) {
    let r = json!({"advertise":B64.encode([n; 16]),"generation":generation.to_string(),"suspend":suspend});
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
/// What `viewer` is told about `who`.
async fn row(h: &Arc<Hub>, viewer: &Id, who: &Id) -> Value {
    let r = Call::new("POST", "/api/sync")
        .auth(pair(&viewer.0, &viewer.1))
        .json(json!({"device_id":"viewer","wait":0,"receiver_dedup_v1":true,"routes":{"want":true,"epoch":day()}}))
        .send(h)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let peers = r.json()["routes"]["peers"].clone();
    peers.as_array().unwrap_or_else(|| panic!("{}", r.text())).iter().find(|p| p["address"] == who.0).cloned().unwrap_or(Value::Null)
}
/// The row without what counts down.
fn plain(mut v: Value) -> Value {
    v.as_object_mut().unwrap().remove("ttl_ms");
    for d in v["devices"].as_array_mut().unwrap() {
        d.as_object_mut().unwrap().remove("ttl_ms");
    }
    v
}
fn aliases(v: &Value) -> Vec<String> {
    v["devices"].as_array().unwrap().iter().map(|d| d["alias"].as_str().unwrap().into()).collect()
}
async fn status(h: &Arc<Hub>, id: &Id, s: &str) {
    let r = Call::new("POST", "/api/status").auth(pair(&id.0, &id.1)).json(json!({"status":s})).send(h).await;
    assert_eq!(r.code(), 200, "{}", r.text());
}
async fn run(url: &str, sql: &str) {
    sql_client(url).await.batch_execute(sql).await.unwrap();
}

#[tokio::test]
async fn a_closed_device_is_named_until_it_is_gone() {
    let (_pg, url, h) = feed_hub("closednamed", &[]).await;
    let (a, b) = (register(&h, "alice").await, register(&h, "bob").await);
    app(&h, &b, "desk", 1, 1, false).await;
    app(&h, &b, "phone", 2, 1, false).await;
    let open = row(&h, &a, &b).await;
    assert_eq!(aliases(&open).len(), 2);
    assert!(open.get("closed").is_none() && open.get("closed_legacy").is_none(), "{open}");
    app(&h, &b, "phone", 2, 2, true).await;
    let v = row(&h, &a, &b).await;
    assert_eq!(aliases(&v).len(), 1);
    let closed = v["closed"].as_array().unwrap();
    assert!(closed.len() == 1 && aliases(&open).contains(&closed[0].as_str().unwrap().into()), "the same name as when it was open: {v}");
    assert!(!v.to_string().contains("phone") && !v["closed"][0].is_object());

    // another hub process on the same database: nobody has asked yet
    let data = std::env::temp_dir().join(format!("orgtree-hub-closed-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let h = hub(&url, &data, &[]).await;
    let v = row(&h, &a, &b).await;
    assert_eq!((aliases(&v).len(), v["closed"].as_array().unwrap().len()), (0, 2), "{v}");

    // a row's own time doesn't depend on closed devices
    assert!(v["ttl_ms"].as_u64().unwrap() > 80_000, "{v}");
    // signed out: gone at once, and a late receive can't bring it back
    let r = Call::new("DELETE", "/api/devices/phone").auth(pair(&b.0, &b.1)).send(&h).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(row(&h, &a, &b).await["closed"].as_array().unwrap().len(), 1);
    // 30 days without use
    run(&url, "UPDATE route_devices SET seen_at=now()-interval '29 days'").await;
    assert_eq!(row(&h, &a, &b).await["closed"].as_array().unwrap().len(), 1);
    run(&url, "UPDATE route_devices SET seen_at=now()-interval '31 days' WHERE device_id='desk'").await;
    assert!(row(&h, &a, &b).await.get("closed").is_none());
    mailhub::sweep::run_once(&h).await.unwrap();
    let left = sql_client(&url).await.query_one("SELECT count(*) FROM route_devices WHERE device_id='desk'", &[]).await.unwrap();
    assert_eq!(left.get::<_, i64>(0), 0);
    // someone who may not see the account learns nothing
    app(&h, &b, "desk", 1, 3, true).await;
    assert!(row(&h, &a, &b).await.get("closed").is_some());
    block(&h, &b, &a.0).await;
    assert!(row(&h, &a, &b).await.is_null());
    // an address that leaves takes its devices along
    let r = Call::new("POST", "/api/unregister").auth(pair(&b.0, &b.1)).json(json!({"slug":b.0})).send(&h).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let left = sql_client(&url).await.query_one("SELECT count(*) FROM route_devices WHERE slug=$1", &[&b.0]).await.unwrap();
    assert_eq!(left.get::<_, i64>(0), 0);
}

#[tokio::test]
async fn devices_without_a_name_are_reported_as_such() {
    let (_pg, url, h) = feed_hub("closedold", &[]).await;
    let (a, b, org) = (register(&h, "alice").await, register(&h, "bob").await, register_kind(&h, "firm", "org").await);
    old_app(&h, &b, "tablet").await;
    let v = row(&h, &a, &b).await;
    assert_eq!((&v["legacy_present"], v.get("closed_legacy")), (&json!(true), None), "open, so not closed: {v}");
    // an organization polls without a device ID
    let poll = |body: Value| Call::new("POST", "/api/poll?wait=0").auth(pair(&org.0, &org.1)).json(body);
    assert_eq!(poll(json!({})).send(&h).await.code(), 200);

    // a hub that only knows them from before it kept the list
    run(&url, "DELETE FROM route_devices").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-closed-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let h = hub(&url, &data, &[]).await;
    for who in [&b, &org] {
        let v = row(&h, &a, who).await;
        assert_eq!((&v["closed_legacy"], v.get("closed"), &v["legacy_present"]), (&json!(true), None, &json!(false)), "{v}");
    }
    // updated: from now on they have names
    app(&h, &b, "tablet", 7, 1, true).await;
    let mut body = json!({"receiver_dedup_v1":{}, "routes":{}});
    body["receiver_dedup_v1"][&org.0] = json!(true);
    body["routes"][&org.0] = json!({"advertise":B64.encode([8; 16]),"generation":"1","suspend":true});
    let r = poll(body).send(&h).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    for who in [&b, &org] {
        let v = row(&h, &a, who).await;
        assert_eq!((v.get("closed_legacy"), v["closed"].as_array().unwrap().len()), (None, 1), "{v}");
    }
}

/// Two accounts with the same devices: one closes its apps, the other goes
/// Invisible and keeps them running. Their contacts must see the same, right
/// then, while it lasts and when a phone's push proof runs out.
#[tokio::test]
async fn invisible_looks_like_closing_the_apps() {
    let (_pg, url, h) = feed_hub("closedhide", &[]).await;
    let (a, shut, hidden) = (register(&h, "alice").await, register(&h, "shut").await, register(&h, "hidden").await);
    let push = |id: &Id| {
        format!(
            "INSERT INTO device_push (slug,device_id,registration,endpoint,destination,p256dh,auth,route_nonce,route_owner,route_generation,route_suspended,route_synced_at)
             SELECT slug,'phone','reg-'||slug,'https://push.invalid/x','d',decode(repeat('04',65),'hex'),decode(repeat('05',16),'hex'),'\\x02020202020202020202020202020202','{}','1',false,now() FROM identities WHERE slug='{}'",
            mailhub::api::pictures::owner_token(&id.0, &mailhub::auth::fingerprint(&id.1)),
            id.0
        )
    };
    for id in [&shut, &hidden] {
        app(&h, id, "desk", 1, 1, false).await;
        app(&h, id, "phone", 2, 1, false).await;
        run(&url, &push(id)).await;
    }
    // the shape: how many open, how many closed, the flags and the row's keys
    let shape = |v: &Value| {
        let keys: Vec<_> = v.as_object().unwrap().keys().cloned().collect();
        (aliases(v).len(), v["closed"].as_array().map_or(0, Vec::len), v["legacy_present"].clone(), v["all_duplicate_safe"].clone(), v.get("closed_legacy").cloned(), keys)
    };
    let before = (row(&h, &a, &shut).await, row(&h, &a, &hidden).await);
    assert_eq!(shape(&before.0), shape(&before.1));
    assert_eq!(aliases(&before.0).len(), 2);

    // the same moment for both; the hidden one's devices go on receiving
    app(&h, &shut, "desk", 1, 2, true).await;
    app(&h, &shut, "phone", 2, 2, true).await;
    status(&h, &hidden, "invisible").await;
    for step in 0..3 {
        let (s, i) = (row(&h, &a, &shut).await, row(&h, &a, &hidden).await);
        assert_eq!(shape(&s), shape(&i), "step {step}: {s} {i}");
        assert_eq!((aliases(&i).len(), i["closed"].as_array().unwrap().len()), (1, 1), "the phone counts through its push: {i}");
        app(&h, &hidden, "desk", 1, 2 + step, false).await;
        app(&h, &hidden, "phone", 2, 2 + step, false).await;
        if step > 0 {
            // what a contact holds stays word for word the same while it hides
            assert_eq!(plain(i.clone()), plain(row(&h, &a, &hidden).await));
        }
    }
    // a day later: the closed phone's proof ran out, the hidden one synced just now
    run(&url, &format!("UPDATE device_push SET route_synced_at=now()-interval '25 hours' WHERE slug='{}'", shut.0)).await;
    run(&url, &format!("UPDATE identities SET status_since=now()-interval '25 hours' WHERE slug='{}'", hidden.0)).await;
    run(&url, "UPDATE route_devices SET added_at=now()-interval '9 days'").await;
    let (s, i) = (row(&h, &a, &shut).await, row(&h, &a, &hidden).await);
    assert_eq!(shape(&s), shape(&i), "{s} {i}");
    assert_eq!((aliases(&i).len(), i["closed"].as_array().unwrap().len()), (0, 2), "{i}");
    // its own devices see it as it is
    assert_eq!(aliases(&row(&h, &hidden, &hidden).await).len(), 2);
}

#[tokio::test]
async fn off_keeps_no_list() {
    let (_pg, url, h) = feed_hub("closedoff", &[("HUB_MULTIHUB", "0")]).await;
    let b = register(&h, "bob").await;
    app(&h, &b, "phone", 2, 1, false).await;
    let n = sql_client(&url).await.query_one("SELECT count(*) FROM route_devices", &[]).await.unwrap();
    assert_eq!(n.get::<_, i64>(0), 0);
}
