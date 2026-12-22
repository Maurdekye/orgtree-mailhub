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

async fn observe(h: &Arc<Hub>, id: &Id) -> Value {
    let r = Call::new("POST", "/api/sync")
        .auth(pair(&id.0, &id.1))
        .json(json!({"device_id":"viewer","routes":want(),"push_dedup":want(),"wait":0}))
        .send(h)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    r.json()
}
fn find_peer(r: &Value, k: &str, id: &Id) -> Value {
    r[k]["peers"]
        .as_array()
        .expect("observation page")
        .iter()
        .find(|p| p["address"] == id.0)
        .cloned()
        .unwrap_or(Value::Null)
}
#[tokio::test]
async fn closed_browser_is_separate_and_blocked_profiles_are_hidden() {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    let (_pg, _url, h) = feed_hub("routepush", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let c = register(&h, "carol").await;
    let wire: Value =
        serde_json::from_str(include_str!("../../docs/routing-wire-v1.json")).unwrap();
    let key = URL_SAFE_NO_PAD
        .decode(wire["p256dh"].as_str().unwrap())
        .unwrap();
    sync(&h, &b, "browser", ad(1, false)).await;
    let conn = h.db.get().await.unwrap();
    db::execute(&conn,"INSERT INTO device_push (slug,device_id,registration,endpoint,destination,p256dh,auth,kind,vapid,navigate,notified_until)
    VALUES ($1,'browser','fixture-1','https://fixture.invalid/','fixture',$2,$3,'webpush',$4,'https://fixture.invalid/',0)",&[&b.0,&key,&vec![3u8;16],&vec![2u8;32]]).await.unwrap();
    sync(&h, &b, "browser", ad(1, true)).await;
    db::execute(
        &conn,
        "UPDATE device_push SET route_synced_at=now()-interval '25 hours' WHERE slug=$1",
        &[&b.0],
    )
    .await
    .unwrap();
    let first = observe(&h, &a).await;
    assert_eq!(find_peer(&first, "routes", &b)["devices"], json!([]));
    let entry = |v: &Value| find_peer(v, "push_dedup", &b)["entries"][0].clone();
    let old = entry(&first);
    for field in ["group", "selector"] {
        assert_eq!(
            URL_SAFE_NO_PAD
                .decode(old[field].as_str().unwrap())
                .unwrap()
                .len(),
            16
        );
        assert_ne!(old[field], entry(&observe(&h, &c).await)[field]);
    }
    assert!(!first["push_dedup"]
        .to_string()
        .contains(wire["p256dh"].as_str().unwrap()));
    assert!(!first["push_dedup"].to_string().contains("fixture"));
    db::execute(
        &conn,
        "UPDATE device_push SET registration='fixture-2' WHERE slug=$1",
        &[&b.0],
    )
    .await
    .unwrap();
    let next = entry(&observe(&h, &a).await);
    assert_eq!(next["group"], old["group"]);
    assert_ne!(next["selector"], old["selector"]);
    sync(&h, &b, "browser", ad(2, false)).await;
    let r = Call::new("POST", "/api/status")
        .auth(pair(&b.0, &b.1))
        .json(json!({"status":"invisible"}))
        .send(&h)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let invisible = observe(&h, &a).await;
    // like a phone closed at this moment: its push still counts for 24 hours
    let hidden = find_peer(&invisible, "routes", &b);
    assert_eq!((hidden["devices"].as_array().unwrap().len(), &hidden["legacy_present"]), (1, &json!(false)), "{hidden}");
    assert_eq!(entry(&invisible)["group"], old["group"]);
    block(&h, &b, &a.0).await;
    for (me, them) in [(&a, &b), (&b, &a)] {
        let page = observe(&h, me).await;
        for field in ["routes", "push_dedup"] {
            assert!(find_peer(&page, field, them).is_null());
            assert!(!find_peer(&page, field, me).is_null());
        }
    }
    assert_eq!(
        entry(&observe(&h, &c).await)["group"]
            .as_str()
            .unwrap()
            .len(),
        22
    );
}
#[tokio::test]
async fn parked_poll_observes_lease_then_block_without_mail() {
    use tokio::time::{timeout, Duration};
    let (_pg, _url, h) = feed_hub("routewait", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let request = |route: Value, wait: u8| {
        Call::new(
            "POST",
            if wait == 0 {
                "/api/poll?wait=0"
            } else {
                "/api/poll?wait=20"
            },
        )
        .auth(pair(&a.0, &a.1))
        .json(json!({"routes":{(&a.0):route}}))
    };
    let mut rev = request(want(), 0).send(&h).await.json()["routes"][&a.0]["rev"].clone();
    for first in [true, false] {
        let mut ask = want();
        ask["rev"] = rev.clone();
        let future = request(ask, 20).send(&h);
        tokio::pin!(future);
        assert!(timeout(Duration::from_millis(100), &mut future)
            .await
            .is_err());
        if first {
            sync(&h, &b, "phone", ad(5, false)).await;
        } else {
            block(&h, &a, &b.0).await;
        }
        let out = timeout(Duration::from_secs(3), future)
            .await
            .expect("wake without mail");
        assert_eq!(out.code(), 200, "{}", out.text());
        let page = &out.json()["routes"][&a.0];
        assert_ne!(page["rev"], rev);
        rev = page["rev"].clone();
        assert_eq!(
            page["peers"]
                .as_array()
                .unwrap()
                .iter()
                .any(|x| x["address"] == b.0),
            first
        );
    }
}

async fn invisible(h: &Arc<Hub>, b: &Id) {
    let r = Call::new("POST", "/api/status")
        .auth(pair(&b.0, &b.1))
        .json(json!({"status":"invisible"}))
        .send(h)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
}
#[tokio::test]
async fn authenticated_in_flight_legacy_overlap_survives_latest_disconnect() {
    use std::{
        future::{poll_fn, Future},
        task::Poll,
    };
    let (_pg, _url, h) = feed_hub("legacypark", &[]).await;
    let a = register(&h, "viewer").await;
    let b = register(&h, "bob").await;
    let (hub, id) = (&h, &b);
    let park = |count, body: Value| async move {
        let (h, b) = (hub, id);
        let mut f = Box::pin(
            Call::new("POST", "/api/poll?wait=55")
                .auth(pair(&b.0, &b.1))
                .json(body)
                .send(h),
        );
        // Drive only until the actual park guard exists. No sleeps or live listener.
        poll_fn(|cx| {
            assert!(f.as_mut().poll(cx).is_pending());
            if h.presence.fixture_parked(&b.0) == count {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        f
    };
    let announcing = park(
        1,
        json!({"receiver_dedup_v1":{(&b.0):true},"routes":{(&b.0):ad(1,false)}}),
    )
    .await;
    assert_eq!(count(&h, &a, &b).await, 0);
    drop(announcing);
    let first = park(1, json!({})).await;
    let visible = peer(&h, &a, &b).await;
    assert_eq!(visible["devices"], json!([]));
    assert_eq!(visible["legacy_present"], true);
    assert_eq!(visible["all_duplicate_safe"], false);
    let second = park(2, json!({})).await;
    drop(second);
    assert_eq!(h.presence.fixture_parked(&b.0), 1);
    let still = peer(&h, &a, &b).await;
    assert_eq!(still["legacy_present"], true);
    assert!(still["ttl_ms"].as_u64().unwrap() > 10_000);
    invisible(&h, &b).await;
    assert_eq!(peer(&h, &a, &b).await["legacy_present"], false);
    drop(first);
    assert_eq!(h.presence.fixture_parked(&b.0), 0);
}
#[tokio::test]
async fn invalid_extension_keeps_ordinary_unsafe_evidence_without_alias() {
    let (_pg, _url, h) = feed_hub("legacybad", &[]).await;
    let a = register(&h, "viewer").await;
    for (i, invalid) in [
        json!({"routes":ad(1,false)}),
        json!({"receiver_dedup_v1":true,"routes":{"advertise":N,"generation":"1","want":42}}),
        json!({"receiver_dedup_v1":true,"routes":{"advertise":"bad","generation":"1"}}),
        json!({"receiver_dedup_v1":true,"routes":ad(1,false),"push_dedup":false}),
    ]
    .into_iter()
    .enumerate()
    {
        let b = register(&h, &format!("peer{i}")).await;
        let mut req = invalid;
        req["device_id"] = json!("test");
        req["wait"] = json!(0);
        let r = Call::new("POST", "/api/sync")
            .auth(pair(&b.0, &b.1))
            .json(req)
            .send(&h)
            .await;
        assert_eq!(r.code(), 200, "{}", r.text());
        assert!(r.json()["cursor"].is_string());
        let row = peer(&h, &a, &b).await;
        assert_eq!(row["legacy_present"], true);
        assert_eq!(row["all_duplicate_safe"], false);
        assert_eq!(row["devices"], json!([]));
        invisible(&h, &b).await;
        assert_eq!(peer(&h, &a, &b).await["legacy_present"], false);
    }
}
#[tokio::test]
async fn churn_including_suspends_fails_closed_only_when_visible() {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    let (_pg, _url, h) = feed_hub("routechurn", &[]).await;
    let a = register(&h, "viewer").await;
    let b = register(&h, "bob").await;
    for i in 0..130u128 {
        let mut r = ad(1, true);
        r["advertise"] = json!(URL_SAFE_NO_PAD.encode(i.to_be_bytes()));
        sync(&h, &b, "phone", r).await;
    }
    let r = sync(&h, &a, "reader", want()).await;
    assert_eq!(r["routes"]["error"], "overflow");
    invisible(&h, &b).await;
    let hidden = peer(&h, &a, &b).await;
    assert_eq!(hidden["legacy_present"], false);
    assert_eq!(hidden["devices"], json!([]));
    block(&h, &a, &b.0).await;
    assert!(peer(&h, &a, &b).await.is_null());
}

/// An app's own view of one hub: rows count from when it sent the request.
#[derive(Default)]
struct Watcher {
    rows: orgtree_mailhub_routing::observations::Observations<orgtree_mailhub_routing::observations::Receiver>,
    hints: orgtree_mailhub_routing::observations::Observations<orgtree_mailhub_routing::observations::Browser>,
    owner: String,
}
impl Watcher {
    fn ask(&self, rev: bool) -> Value {
        let q = |r: Option<&str>| {
            let mut v = want();
            if let (true, Some(r)) = (rev, r) {
                v["rev"] = json!(r);
            }
            v
        };
        json!({"routes":q(self.rows.revision()),"push_dedup":q(self.hints.revision())})
    }
    fn hear(&mut self, v: &Value, sent: u64, now: u64) {
        let day = want()["epoch"].as_u64().unwrap();
        assert!(self.rows.apply(&v["routes"], day, sent, now).is_ok(), "{v}");
        assert!(self.hints.apply(&v["push_dedup"], day, sent, now).is_ok(), "{v}");
    }
    /// Whether its view of the peer has ended.
    fn lapsed(&self, now: u64) -> bool {
        let day = want()["epoch"].as_u64().unwrap();
        self.rows.get(&self.owner, day, now).is_none() || self.hints.get(&self.owner, day, now).is_none()
    }
}
async fn account(h: &Arc<Hub>, id: &Id) -> String {
    let c = h.db.get().await.unwrap();
    let r = db::query_one(&c, "SELECT fingerprint FROM identities WHERE slug=$1", &[&id.0]).await.unwrap();
    mailhub::api::pictures::owner_token(&id.0, r.get(0))
}

/// A sender that keeps one request waiting never loses sight of an idle peer.
/// Longer than the 90 s every row lives, by poll and by sync.
#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_sender_always_has_a_current_view() {
    use std::time::{Duration, Instant};
    let (_pg, _url, h) = feed_hub("routegap", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let owner = account(&h, &b).await;
    sync(&h, &b, "phone", ad(1, false)).await;
    let start = Instant::now();
    let ms = move || start.elapsed().as_millis() as u64;
    // the peer: one device, its own requests waiting too
    let peer = tokio::spawn({
        let (h, b) = (h.clone(), b.clone());
        async move {
            loop {
                let body = json!({"device_id":"phone","wait":20,"receiver_dedup_v1":true,"routes":ad(1, false)});
                Call::new("POST", "/api/sync").auth(pair(&b.0, &b.1)).json(body).send(&h).await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    });
    let mut watchers = vec![];
    for poll in [true, false] {
        let (h, a, owner) = (h.clone(), a.clone(), owner.clone());
        watchers.push(tokio::spawn(async move {
            let view = Arc::new(std::sync::Mutex::new(Watcher { owner, ..Watcher::default() }));
            let (mut answers, mut cursor) = (0, Value::Null);
            let mut gaps = vec![];
            while ms() < 100_000 {
                let sent = ms();
                let mut body = view.lock().unwrap().ask(true);
                let path = if poll {
                    for k in ["routes", "push_dedup"] {
                        body[k] = json!({(&a.0):body[k]});
                    }
                    "/api/poll?wait=25"
                } else {
                    body["device_id"] = json!("viewer");
                    body["wait"] = json!(25);
                    if cursor.is_string() {
                        body["cursor"] = cursor.clone();
                    }
                    "/api/sync"
                };
                let mut call = std::pin::pin!(Call::new("POST", path).auth(pair(&a.0, &a.1)).json(body).send(&h));
                let r = loop {
                    tokio::select! {
                        r = &mut call => break r,
                        _ = tokio::time::sleep(Duration::from_millis(100)) => {
                            if answers > 0 && view.lock().unwrap().lapsed(ms()) {
                                gaps.push(ms());
                            }
                        }
                    }
                };
                assert_eq!(r.code(), 200, "{}", r.text());
                let mut v = r.json();
                cursor = v["cursor"].clone();
                if poll {
                    for k in ["routes", "push_dedup"] {
                        v[k] = v[k][&a.0].clone();
                    }
                }
                view.lock().unwrap().hear(&v, sent, ms());
                answers += 1;
            }
            (poll, answers, gaps)
        }));
    }
    for w in watchers {
        let (poll, answers, gaps) = w.await.unwrap();
        assert!(gaps.is_empty(), "poll {poll}: no view at {gaps:?} ms");
        assert!((4..=10).contains(&answers), "poll {poll}: {answers} answers in 100 s");
    }
    peer.abort();
}

/// What the caller was told is about to end and the hub knows better: it says
/// so at once, and only once.
#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_request_is_answered_before_its_rows_end() {
    use std::time::{Duration, Instant};
    let (_pg, _url, h) = feed_hub("routedue", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let owner = account(&h, &b).await;
    let device = |wait: u8, cursor: Value| {
        let body = json!({"device_id":"phone","wait":wait,"cursor":cursor,"receiver_dedup_v1":true,"routes":ad(1, false)});
        Call::new("POST", "/api/sync").auth(pair(&b.0, &b.1)).json(body).send(&h)
    };
    let at = device(0, Value::Null).await.json()["cursor"].clone();
    // the device's connection breaks: ten more seconds count
    assert!(tokio::time::timeout(Duration::from_millis(300), device(20, at.clone())).await.is_err());
    let start = Instant::now();
    let ms = || start.elapsed().as_millis() as u64;
    let mut w = Watcher { owner, ..Watcher::default() };
    let look = |w: &Watcher, wait: u8| {
        let mut body = w.ask(true);
        body["device_id"] = json!("viewer");
        body["wait"] = json!(wait);
        Call::new("POST", "/api/sync").auth(pair(&a.0, &a.1)).json(body).send(&h)
    };
    let first = look(&w, 0).await.json();
    w.hear(&first, 0, ms());
    let ttl = find_peer(&first, "routes", &b)["ttl_ms"].as_u64().unwrap();
    assert!((8_000..=10_000).contains(&ttl), "{first}");
    // it comes back while the sender waits; its row keeps its revision
    let mut body = w.ask(true);
    body["device_id"] = json!("viewer");
    body["wait"] = json!(25);
    body["cursor"] = first["cursor"].clone();
    let sent = ms();
    let (waited, _) = tokio::join!(Call::new("POST", "/api/sync").auth(pair(&a.0, &a.1)).json(body).send(&h), async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        device(0, at).await;
    });
    assert!(!w.lapsed(ms()), "answered after {} ms, its rows had {ttl}", ms());
    w.hear(&waited.json(), sent, ms());
    assert!(!w.lapsed(ms() + 60_000));
}
