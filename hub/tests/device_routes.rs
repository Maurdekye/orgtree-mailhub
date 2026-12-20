//! Isolated protocol tests. The test-only switch never enables production rollout.
#![cfg(feature = "route-test")]
mod support;
use mailhub::{db, Hub};
use serde_json::{json, Value};
use std::sync::Arc;
use support::feeds::*;
use support::*;

const N: &str = "AAECAwQFBgcICQoLDA0ODw";
fn want() -> Value {
    json!({"epoch":mailhub::clock::now().timestamp_millis()/86400000,"want":true})
}
async fn sync(h: &Arc<Hub>, id: &Id, d: &str, r: Value) -> Value {
    let x = Call::new("POST", "/api/sync")
        .auth(pair(&id.0, &id.1))
        .json(json!({"device_id":d,"wait":0,"receiver_dedup_v1":true,"routes":r}))
        .send(h)
        .await;
    assert_eq!(x.code(), 200, "{}", x.text());
    x.json()
}
fn ad(n: u64, suspend: bool) -> Value {
    json!({"advertise":N,"generation":n.to_string(),"suspend":suspend})
}
async fn peer(h: &Arc<Hub>, viewer: &Id, peer: &Id) -> Value {
    let v = sync(h, viewer, "reader", want()).await;
    assert!(!v.to_string().contains(N));
    assert!(v["routes"]["rev"].as_str().unwrap().len() <= 64);
    v["routes"]["peers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["address"] == peer.0)
        .cloned()
        .unwrap_or(Value::Null)
}
async fn count(h: &Arc<Hub>, a: &Id, b: &Id) -> usize {
    peer(h, a, b).await["devices"].as_array().unwrap().len()
}

#[tokio::test]
async fn authenticated_leases_and_push_binding() {
    let (_pg, _url, h) = feed_hub("routebind", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let c = register(&h, "carol").await;
    let plain = Call::new("POST", "/api/sync")
        .auth(pair(&a.0, &a.1))
        .json(json!({"device_id":"desk","wait":0}))
        .send(&h)
        .await;
    assert_eq!(plain.code(), 200);
    assert!(plain.json().get("routes").is_none());
    let refused = Call::new("POST", "/api/sync")
        .json(json!({"device_id":"phone","wait":0,"routes":ad(1,false),"receiver_dedup_v1":true}))
        .send(&h)
        .await;
    assert_eq!(refused.code(), 401);
    assert_eq!(count(&h, &a, &b).await, 0);
    sync(&h, &b, "phone", ad(1, false)).await;
    let first = peer(&h, &a, &b).await;
    assert_eq!(first["devices"].as_array().unwrap().len(), 1);
    assert_ne!(
        first["devices"][0]["alias"],
        peer(&h, &c, &b).await["devices"][0]["alias"]
    );
    assert!(!first.to_string().contains("phone"));
    sync(&h, &b, "phone", ad(1, true)).await;
    assert_eq!(count(&h, &a, &b).await, 0);
    sync(&h, &b, "phone", ad(1, false)).await;
    assert_eq!(count(&h, &a, &b).await, 0);
    let conn = h.db.get().await.unwrap();
    // No network endpoint, provider or wake worker. Only the local row.
    db::execute(&conn,"INSERT INTO device_push (slug,device_id,registration,endpoint,destination,p256dh,auth) VALUES ($1,'phone','fixture','https://fixture.invalid/','fixture',$2,$3)",&[&b.0,&vec![3u8;65],&vec![4u8;16]]).await.unwrap();
    assert_eq!(count(&h, &a, &b).await, 0);
    sync(&h, &b, "phone", ad(2, false)).await;
    assert_eq!(count(&h, &a, &b).await, 1);
    sync(&h, &b, "phone", ad(2, true)).await;
    assert_eq!(count(&h, &a, &b).await, 1);
    db::execute(
        &conn,
        "UPDATE device_push SET route_synced_at=now()-interval '25 hours' WHERE slug=$1",
        &[&b.0],
    )
    .await
    .unwrap();
    assert_eq!(count(&h, &a, &b).await, 0);
    sync(&h, &b, "phone", ad(3, false)).await;
    sync(&h, &b, "phone", ad(3, true)).await;
    assert_eq!(count(&h, &a, &b).await, 1);
    db::execute(
        &conn,
        "UPDATE device_push SET registration='other' WHERE slug=$1",
        &[&b.0],
    )
    .await
    .unwrap();
    assert_eq!(count(&h, &a, &b).await, 0);
    sync(&h, &b, "phone", ad(4, false)).await;
    assert_eq!(count(&h, &a, &b).await, 1);
    db::execute(
        &conn,
        "UPDATE devices SET revoked_at=now() WHERE slug=$1",
        &[&b.0],
    )
    .await
    .unwrap();
    assert_eq!(count(&h, &a, &b).await, 0);
    let row = db::query_one(
        &conn,
        "SELECT route_nonce IS NULL FROM device_push WHERE slug=$1",
        &[&b.0],
    )
    .await
    .unwrap();
    assert!(row.get::<_, bool>(0));
}

#[tokio::test]
async fn poll_only_projects_authenticated_callers_and_valid_epochs() {
    let (_pg, _url, h) = feed_hub("routepoll", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let mut r = want();
    r["advertise"] = json!(N);
    r["generation"] = json!("1");
    let ask = json!({"routes":{(&a.0):r,(&b.0):want()},"receiver_dedup_v1":{(&a.0):true}});
    let v = Call::new("POST", "/api/poll?wait=0")
        .auth(pair(&a.0, &a.1))
        .json(ask)
        .send(&h)
        .await;
    assert_eq!(v.code(), 200, "{}", v.text());
    assert!(v.json()["routes"][&a.0]["peers"].is_array());
    assert!(v.json()["routes"].get(&b.0).is_none());
    assert_eq!(count(&h, &b, &a).await, 1);
    let skew = sync(&h, &b, "reader", json!({"epoch":1,"want":true})).await;
    assert_eq!(skew["routes"]["error"], "epoch_skew");
    assert!(skew["cursor"].is_string());
    let bad = sync(
        &h,
        &b,
        "reader",
        json!({"epoch":want()["epoch"],"want":true,"next":"x".repeat(4096)}),
    )
    .await;
    assert!(bad["routes"].get("peers").is_none());
    assert!(bad["cursor"].is_string());
}
