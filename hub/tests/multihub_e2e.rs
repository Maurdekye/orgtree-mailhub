//! Multi-hub delivery end to end (docs/multi-hub-v1.md): three separate hubs
//! (own database, data folder, identity and signing key), one sender and one
//! recipient with two installations that share only the middle hub. The hubs
//! never talk to each other; the sender plans with the shared client crate
//! from what each hub told it, as an app does.
//!
//! What a person must see: one message however many hubs carried it, one
//! alert per installation, and one answer to "read" and "unsend".
//!
//! Disposable databases only. No provider, no socket, no live hub.
#![cfg(any(feature = "copy-test", feature = "multihub"))]
mod support;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use ed25519_dalek::{Signature, VerifyingKey};
use mailhub::{db, Hub};
use orgtree_mailhub_routing::{
    observations::{assign_browser_push, Assignments, Browser, Observations, Receiver},
    wire::{canonical, sha256, Content, FileDigest},
    Mode, Plan, Planner, Progress, Rank, Route, Safety,
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use support::{feeds::*, *};

const SENT: &str = "2026-12-20T10:26:00.000Z";
const READ: &str = "2026-12-20T10:30:00.000Z";
/// A release build serves multi-hub only with the switch; a fixture build has
/// no switch and always serves it.
const SWITCH: &[(&str, &str)] = if cfg!(feature = "multihub") { &[("HUB_MULTIHUB", "1")] } else { &[] };

/// The recipient's installations and the hubs each one is connected to.
const DESK: (&str, u8, [usize; 2]) = ("desk", 1, [0, 1]);
const PHONE: (&str, u8, [usize; 2]) = ("phone", 2, [1, 2]);

struct World {
    _pg: TestPg,
    hubs: Vec<Arc<Hub>>,
    a: Id,
    b: Id,
    from: String,
    to: String,
    epoch: u64,
}

async fn call(h: &Arc<Hub>, who: &Id, path: &str, body: Value) -> Resp {
    Call::new("POST", path).auth(pair(&who.0, &who.1)).json(body).send(h).await
}

async fn post(h: &Arc<Hub>, who: &Id, path: &str, body: Value) -> Value {
    let r = call(h, who, path, body).await;
    assert_eq!(r.code(), 200, "{path}: {}", r.text());
    r.json()
}

async fn owner(h: &Hub, who: &Id) -> String {
    let c = h.db.get().await.unwrap();
    let row = db::query_one(&c, "SELECT fingerprint FROM identities WHERE slug=$1", &[&who.0]).await.unwrap();
    mailhub::api::pictures::owner_token(&who.0, row.get(0))
}

fn advertise(n: u8, epoch: u64) -> Value {
    json!({"advertise":B64.encode([n; 16]),"generation":"1","want":true,"epoch":epoch})
}

/// One authenticated receive by an installation that merges copies.
async fn receive(h: &Arc<Hub>, who: &Id, device: &str, n: u8, epoch: u64) -> Value {
    post(
        h,
        who,
        "/api/sync",
        json!({"device_id":device,"wait":0,"receiver_dedup_v1":true,
            "routes":advertise(n, epoch),"push_dedup":{"want":true,"epoch":epoch}}),
    )
    .await
}

/// The installation's one browser registration, the same key on each hub.
/// `pending` starts at 0 here (1 by default), so it counts the alerts.
async fn subscribe(h: &Arc<Hub>, who: &Id, device: &str, n: u8) {
    let key = p256::ecdsa::SigningKey::from_slice(&[n; 32]).unwrap();
    let key = key.verifying_key().to_encoded_point(false).as_bytes().to_vec();
    let c = h.db.get().await.unwrap();
    db::execute(
        &c,
        "INSERT INTO device_push (slug,device_id,registration,endpoint,destination,p256dh,auth,kind,vapid,navigate,notified_until,push_reactions,cancel_send,preview,pending)
         VALUES ($1,$2,$2,'https://fixture.invalid/'||$2,$2,$3,$4,'webpush',$5,'https://fixture.invalid/',0,true,true,true,0)",
        &[&who.0, &device, &key, &vec![3u8; 16], &vec![2u8; 32]],
    )
    .await
    .unwrap();
}

impl World {
    async fn new(tag: &str) -> World {
        let (pg, _, first) = feed_hub(tag, SWITCH).await;
        let mut hubs = vec![first];
        for n in 1..3 {
            let url = pg.fresh_db(&format!("{tag}{n}")).await;
            let data = hubs[0].cfg.data_dir.join(format!("hub{n}"));
            std::fs::create_dir_all(&data).unwrap();
            hubs.push(hub(&url, &data, SWITCH).await);
        }
        assert_eq!(hubs.iter().map(|h| &h.hub_id).collect::<BTreeSet<_>>().len(), 3);
        let a = register(&hubs[0], "alice").await;
        let b = register(&hubs[0], "bob").await;
        for h in &hubs[1..] {
            for who in [&a, &b] {
                let v = json!({"slug":who.0,"org_name":"fixture","username":"fixture","kind":"person"});
                post(h, who, "/api/register", v).await;
            }
        }
        let (from, to) = (owner(&hubs[0], &a).await, owner(&hubs[0], &b).await);
        let epoch = u64::try_from(mailhub::clock::now().timestamp_millis() / 86_400_000).unwrap();
        for h in &hubs {
            // the same account is the same party on every hub
            assert_eq!((owner(h, &a).await, owner(h, &b).await), (from.clone(), to.clone()));
        }
        for (device, n, on) in [DESK, PHONE] {
            for i in on {
                receive(&hubs[i], &b, device, n, epoch).await;
                subscribe(&hubs[i], &b, device, n).await;
                receive(&hubs[i], &b, device, n, epoch).await;
            }
        }
        World { _pg: pg, hubs, a, b, from, to, epoch }
    }

    fn id(&self, i: usize) -> &str {
        &self.hubs[i].hub_id
    }

    /// Ask each hub what it knows, choose the hubs, give each alert to one.
    async fn plan(&self, priority: Option<usize>, eligible: [bool; 3]) -> (Vec<usize>, Plan, Option<Assignments>) {
        let mut routes = vec![];
        let mut hints = BTreeMap::new();
        for (i, h) in self.hubs.iter().enumerate() {
            let v = receive(h, &self.a, "sender", 9, self.epoch).await;
            let mut seen = Observations::<Receiver>::default();
            let mut push = Observations::<Browser>::default();
            assert!(seen.apply(&v["routes"], self.epoch, 0, 0).is_ok(), "{}", v["routes"]);
            assert!(push.apply(&v["push_dedup"], self.epoch, 0, 0).is_ok(), "{}", v["push_dedup"]);
            let to = seen.get(&self.to, self.epoch, 0).expect("the recipient's row");
            let from = seen.get(&self.from, self.epoch, 0).expect("the sender's own row");
            assert_eq!(to.devices.len(), if i == 1 { 2 } else { 1 }, "hub {i}");
            routes.push(Route {
                hub: h.hub_id.clone(),
                endpoint: h.hub_id.clone(),
                rank: Rank { automatic: u32::try_from(i).unwrap(), ..Rank::default() },
                eligible: eligible[i],
                safety: Safety { single_only: false, unsafe_to: to.unsafe_live, unsafe_from: from.unsafe_live },
                snapshot: Some(to.snapshot()),
            });
            hints.insert(h.hub_id.clone(), push);
        }
        let mut planner = Planner::new(&routes, priority.map(|i| self.id(i)), self.epoch, 0);
        let Progress::Ready(plan) = planner.step(50_000) else { panic!("three hubs need one step") };
        let on = plan.selected.iter().map(|t| self.hubs.iter().position(|h| h.hub_id == t.hub).unwrap()).collect();
        let alerts = assign_browser_push(&plan, &hints, &self.from, &self.to, self.epoch, 0);
        (on, plan, alerts)
    }

    fn digest(&self, id: &str, body: &str) -> String {
        Content {
            from_owner: &self.from,
            to_owner: &self.to,
            conversation: "main",
            id,
            kind: None,
            sent_at: SENT,
            thread_id: None,
            reply_to: None,
            meta: &Value::Null,
            body_sha256: &sha256(body.as_bytes()),
            files: &[],
        }
        .digest()
        .unwrap()
    }

    /// Send one logical message on the planned hubs; each hub's own answer.
    async fn send(&self, id: &str, body: &str, on: &[usize], alerts: Option<&Assignments>) -> Vec<Value> {
        let mut out = vec![];
        for &i in on {
            let mut v = json!({"id":id,"to":self.b.0,"sent_at":SENT,"body":body,"copy":{
                "v":1,"conversation":"main","from_owner":self.from,"to_owner":self.to,"generation":"1",
                "intended_legs":on.len(),"content_digest":self.digest(id, body)}});
            if let Some(x) = alerts {
                v["copy"]["push_selectors"] = json!(x.legs[self.id(i)]);
            }
            let first = post(&self.hubs[i], &self.a, "/api/send", v.clone()).await;
            assert_eq!(first["duplicate"], false);
            // a lost answer: the retry finds the same acceptance
            let again = post(&self.hubs[i], &self.a, "/api/send", v).await;
            assert_eq!(again["duplicate"], true);
            assert_eq!(again["route_facts"], first["route_facts"]);
            self.verify(i, id, &first).await;
            out.push(first);
        }
        for (i, h) in self.hubs.iter().enumerate() {
            let c = h.db.get().await.unwrap();
            let n: i64 = db::query_one(&c, "SELECT count(*) FROM messages WHERE id=$1", &[&id]).await.unwrap().get(0);
            assert_eq!(n, i64::from(on.contains(&i)), "hub {i} stores {id}");
        }
        out
    }

    /// The acceptance names this hub and is signed with the key it publishes.
    async fn verify(&self, i: usize, id: &str, sent: &Value) {
        let facts = sent["route_facts"]["facts"].as_array().unwrap();
        assert_eq!(facts.len(), 1);
        let f = &facts[0];
        assert_eq!(f["hub_id"], self.id(i));
        let health = Call::new("GET", "/healthz").send(&self.hubs[i]).await.json();
        let key = B64.decode(health["route_key"]["public_key"].as_str().unwrap()).unwrap();
        let signature = B64.decode(f["signature"].as_str().unwrap()).unwrap();
        let signed = canonical(&json!([
            "mailhub/fact/v1", self.id(i), f["name"], id, self.from, self.to,
            sent["content_digest"], sent["received_at"], health["route_key"]["version"]
        ]))
        .unwrap();
        VerifyingKey::from_bytes(&key.try_into().unwrap())
            .unwrap()
            .verify_strict(&signed, &Signature::from_slice(&signature).unwrap())
            .unwrap();
    }

    /// Everything the hubs hand the party's installations, in arrival order.
    async fn copies(&self, who: &Id, device: &str, on: &[usize], id: &str) -> Vec<Value> {
        let mut out = vec![];
        for &i in on {
            let v = post(&self.hubs[i], who, "/api/sync", json!({"device_id":device,"wait":0,"receiver_dedup_v1":true})).await;
            for change in v["changes"].as_array().unwrap() {
                if change["message"]["id"] == id {
                    out.push(change["message"].clone());
                }
            }
        }
        out
    }

    /// Waiting alerts as (hub, installation).
    async fn alerts(&self) -> Vec<(usize, String)> {
        let mut out = vec![];
        for (i, h) in self.hubs.iter().enumerate() {
            let c = h.db.get().await.unwrap();
            let rows = db::query(&c, "SELECT device_id,pending::bigint FROM device_push WHERE slug=$1 ORDER BY device_id", &[&self.b.0]).await.unwrap();
            for r in rows {
                let n: i64 = r.get(1);
                assert!(n <= 1, "hub {i} holds {n} alerts");
                if n == 1 {
                    out.push((i, r.get(0)));
                }
            }
        }
        out
    }

    /// Tell every holder the full set and seal it, as the sender's app does.
    async fn settle(&self, id: &str, on: &[usize], sent: &[Value]) -> Value {
        let facts: Vec<_> = sent.iter().map(|v| v["route_facts"]["facts"][0].clone()).collect();
        let full = json!({"generation":"1","settled":true,"facts":facts});
        for &i in on {
            let v = post(&self.hubs[i], &self.a, &format!("/api/messages/{id}/routes"), full.clone()).await;
            assert_eq!(v["route_facts"]["settled"], true);
        }
        full
    }

    async fn cancel(&self, i: usize, id: &str) -> Resp {
        call(&self.hubs[i], &self.a, &format!("/api/messages/{id}/cancel"), json!({})).await
    }

    async fn receipt(&self, i: usize, id: &str, state: &str) {
        let r = json!({"receipts":[{"id":id,"state":state,"at":READ}]});
        assert_eq!(post(&self.hubs[i], &self.b, "/api/receipts", r).await["recorded"], 1);
    }
}

fn hub_set(facts: &Value) -> BTreeSet<String> {
    facts["facts"].as_array().unwrap().iter().map(|f| f["hub_id"].as_str().unwrap().to_owned()).collect()
}

/// The copies an app joins into one chat entry: same id, digest and content.
fn merged(copies: &[Value]) -> Value {
    let pick = |m: &Value| json!([m["id"], m["body"], m["sent_at"], m["conversation"], m["content_digest"]]);
    let one = pick(&copies[0]);
    assert!(one[4].is_string(), "{}", copies[0]);
    assert!(copies.iter().all(|m| pick(m) == one), "{copies:?}");
    one
}

/// The alerts a push service would be handed, over all three hubs. Every
/// registration is made due, so a suppressed one must render nothing.
#[cfg(feature = "copy-test")]
async fn rendered(w: &World) -> Vec<Value> {
    let mut out = vec![];
    for h in &w.hubs {
        let c = h.db.get().await.unwrap();
        db::execute(&c, "UPDATE devices SET active_until=now()-interval '1 hour'", &[]).await.unwrap();
        db::execute(&c, "UPDATE device_push SET next_attempt=now()-interval '1 minute'", &[]).await.unwrap();
        drop(c);
        out.extend(mailhub::push::fixture_payloads(h).await.unwrap());
    }
    out
}

#[tokio::test]
async fn one_shared_hub_carries_the_message_alone() {
    let w = World::new("mhone").await;
    let (on, plan, alerts) = w.plan(None, [true; 3]).await;
    assert_eq!((plan.mode, &on[..]), (Mode::Cover, &[1][..]));
    assert!(plan.uncovered.is_empty() && !plan.unknown);
    assert!(alerts.is_none(), "one hub alerts as it always did");
    let sent = w.send("solo", "hello", &on, None).await;
    assert_eq!(sent[0]["route_facts"]["settled"], true);
    for (device, _, reach) in [DESK, PHONE] {
        assert_eq!(w.copies(&w.b, device, &reach, "solo").await.len(), 1, "{device}");
    }
    assert_eq!(w.alerts().await, [(1, "desk".to_owned()), (1, "phone".to_owned())]);
}

#[tokio::test]
async fn copies_on_two_hubs_arrive_as_one_message_with_one_alert_per_installation() {
    let w = World::new("mhtwo").await;
    // the preferred hub reaches only the desk; the middle one adds the phone
    let (on, plan, alerts) = w.plan(Some(0), [true; 3]).await;
    assert_eq!((plan.mode, &on[..]), (Mode::Cover, &[0, 1][..]));
    assert!(plan.uncovered.is_empty());
    let alerts = alerts.expect("two copies need an assignment");
    assert!(alerts.complete);
    let count = |i: usize| (alerts.legs[w.id(i)].to.len(), alerts.legs[w.id(i)].from.len());
    // the middle hub knows both browsers and leaves the desk's to the first
    assert_eq!((count(0), count(1)), ((1, 0), (1, 0)));
    let sent = w.send("both", "clip", &on, Some(&alerts)).await;
    assert!(sent.iter().all(|v| v["route_facts"]["settled"] == false));
    assert_eq!(sent[0]["content_digest"], sent[1]["content_digest"]);
    assert_eq!(w.alerts().await, [(0, "desk".to_owned()), (1, "phone".to_owned())]);

    let full = w.settle("both", &on, &sent).await;
    let desk = w.copies(&w.b, "desk", &DESK.2, "both").await;
    let phone = w.copies(&w.b, "phone", &PHONE.2, "both").await;
    assert_eq!((desk.len(), phone.len()), (2, 1));
    assert_eq!(merged(&desk), merged(&phone));
    let echo = w.copies(&w.a, "sender", &[0, 1, 2], "both").await;
    assert_eq!(echo.len(), 2);
    assert_eq!(merged(&echo), merged(&desk));
    // each copy now names every hub that carried the message
    for m in desk.iter().chain(&phone).chain(&echo) {
        assert_eq!(m["route_facts"]["settled"], true);
        assert_eq!(hub_set(&m["route_facts"]), hub_set(&full));
    }
    let seen = json!([sent, desk, phone, echo]).to_string();
    for leg in alerts.legs.values() {
        assert!(leg.to.iter().all(|s| !seen.contains(s)), "a selector left its hub");
    }
    #[cfg(feature = "copy-test")]
    {
        let notes = rendered(&w).await;
        assert_eq!(notes.len(), 2, "one per installation: {notes:?}");
        for n in &notes {
            assert_eq!(n["notification"]["body"], "clip");
            assert!(n.get("app_badge").is_none());
            assert!(alerts.legs.values().flat_map(|l| &l.to).all(|s| !n.to_string().contains(s)));
        }
    }
}

#[tokio::test]
async fn read_and_unsend_agree_across_two_hubs_that_share_no_installation() {
    let w = World::new("mhread").await;
    // the shared hub cannot carry this message
    let (on, plan, alerts) = w.plan(None, [true, false, true]).await;
    assert_eq!((plan.mode, &on[..]), (Mode::Cover, &[0, 2][..]));
    assert!(plan.uncovered.is_empty());
    let alerts = alerts.unwrap();
    let sent = w.send("read", "first", &on, Some(&alerts)).await;
    w.settle("read", &on, &sent).await;
    assert_eq!(w.alerts().await, [(0, "desk".to_owned()), (2, "phone".to_owned())]);

    // read on the desk: known on its hub only, until the app tells the other
    w.receipt(0, "read", "read").await;
    let state = |v: &[Value]| v.iter().map(|m| m["read_at"].clone()).collect::<Vec<_>>();
    assert_eq!(state(&w.copies(&w.a, "sender", &on, "read").await), [json!(READ), Value::Null]);
    w.receipt(2, "read", "read").await;
    assert_eq!(state(&w.copies(&w.a, "sender", &on, "read").await), [json!(READ), json!(READ)]);
    for &i in &on {
        let r = w.cancel(i, "read").await;
        assert_eq!((r.code(), r.json()["reason"].clone()), (409, json!("already_read")), "hub {i}");
    }

    // a private "seen" stays private on both and still refuses the unsend
    let sent = w.send("seen", "second", &on, Some(&alerts)).await;
    w.settle("seen", &on, &sent).await;
    for &i in &on {
        w.receipt(i, "seen", "seen").await;
        let r = w.cancel(i, "seen").await;
        assert_eq!((r.code(), r.json()["reason"].clone()), (409, json!("already_delivered")), "hub {i}");
    }
    assert_eq!(state(&w.copies(&w.a, "sender", &on, "seen").await), [Value::Null, Value::Null]);

    // unread: gone from both hubs, for both installations, for good
    let sent = w.send("gone", "third", &on, Some(&alerts)).await;
    w.settle("gone", &on, &sent).await;
    for &i in &on {
        let r = w.cancel(i, "gone").await;
        assert_eq!((r.code(), r.json()["cancelled"].clone()), (200, json!(true)), "hub {i}: {}", r.text());
        let again = json!({"id":"gone","to":w.b.0,"sent_at":SENT,"body":"third"});
        assert_eq!(call(&w.hubs[i], &w.a, "/api/send", again).await.code(), 409, "hub {i}");
    }
    for (device, _, reach) in [DESK, PHONE] {
        assert!(w.copies(&w.b, device, &reach, "gone").await.iter().all(|m| m["body"] != "third"), "{device}");
    }
}

/// Upload to one hub, in pieces as an app does; that hub's own handle.
async fn stage(h: &Arc<Hub>, who: &Id, name: &str, data: &[u8]) -> Value {
    let open = post(h, who, "/api/uploads", json!({"name":name,"bytes":data.len(),"sha256":sha256(data)})).await;
    let id = open["id"].as_str().unwrap().to_owned();
    let mut done = open.clone();
    for (n, piece) in data.chunks(100_000).enumerate() {
        let path = format!("/api/uploads/{id}?offset={}", n * 100_000);
        let r = Call::new("PATCH", &path).auth(pair(&who.0, &who.1)).content(piece.to_vec()).send(h).await;
        assert_eq!(r.code(), 200, "{}", r.text());
        done = r.json();
    }
    assert_eq!((&done["complete"], &done["sha256"]), (&json!(true), &json!(sha256(data))));
    done
}

async fn fetch(h: &Arc<Hub>, who: &Id, path: &str) -> Resp {
    Call::new("GET", path).auth(pair(&who.0, &who.1)).send(h).await
}

#[tokio::test]
async fn a_file_and_a_long_text_are_whole_on_every_hub_and_go_with_the_unsend() {
    let w = World::new("mhfile").await;
    let (on, _, alerts) = w.plan(Some(0), [true; 3]).await;
    assert_eq!(on, [0, 1]);
    let alerts = alerts.unwrap();
    let photo: Vec<u8> = (0..250_000u32).map(|n| (n * 7 % 251) as u8).collect();
    let text = "long \u{e9} ".repeat(9_000);
    assert!(text.len() > 64 * 1024);
    let send = |id: &'static str, i: usize, file: String, body: String| {
        let digest = Content {
            from_owner: &w.from,
            to_owner: &w.to,
            conversation: "main",
            id,
            kind: None,
            sent_at: SENT,
            thread_id: None,
            reply_to: None,
            meta: &Value::Null,
            body_sha256: &sha256(text.as_bytes()),
            files: &[FileDigest { name: "photo.bin", bytes: photo.len() as u64, sha256: &sha256(&photo) }],
        }
        .digest()
        .unwrap();
        json!({"id":id,"to":w.b.0,"sent_at":SENT,"body":"","body_part":body,"attachments":[file],"copy":{
            "v":1,"conversation":"main","from_owner":w.from,"to_owner":w.to,"generation":"1",
            "intended_legs":2,"content_digest":digest,"push_selectors":alerts.legs[w.id(i)]}})
    };
    let handle = |v: &Value| v["id"].as_str().unwrap().to_owned();
    let mut sent = vec![];
    let mut handles = vec![];
    for &i in &on {
        let (file, body) = (stage(&w.hubs[i], &w.a, "photo.bin", &photo).await, stage(&w.hubs[i], &w.a, "body.txt", text.as_bytes()).await);
        let v = send("file", i, handle(&file), handle(&body));
        let first = post(&w.hubs[i], &w.a, "/api/send", v.clone()).await;
        let again = post(&w.hubs[i], &w.a, "/api/send", v).await;
        assert_eq!((&again["duplicate"], &again["route_facts"]), (&json!(true), &first["route_facts"]));
        w.verify(i, "file", &first).await;
        handles.push([handle(&file), handle(&body)]);
        sent.push(first);
    }
    assert_eq!(sent[0]["content_digest"], sent[1]["content_digest"]);
    w.settle("file", &on, &sent).await;
    assert_eq!(w.alerts().await, [(0, "desk".to_owned()), (1, "phone".to_owned())]);

    // one message, one file, and each hub alone can hand over all of it
    let desk = w.copies(&w.b, "desk", &DESK.2, "file").await;
    assert_eq!(desk.len(), 2);
    merged(&desk);
    for (k, &i) in on.iter().enumerate() {
        let f = &desk[k]["attachments"];
        assert_eq!(f, &json!([{"id":handles[k][0],"name":"photo.bin","bytes":photo.len(),"sha256":sha256(&photo)}]));
        assert_eq!(desk[k]["body_bytes"], text.len());
        let got = fetch(&w.hubs[i], &w.b, &format!("/api/attachments/{}", handles[k][0])).await;
        assert_eq!((got.code(), sha256(&got.body)), (200, sha256(&photo)), "hub {i}");
        let got = fetch(&w.hubs[i], &w.b, "/api/messages/file/body").await;
        assert_eq!((got.code(), got.text() == text), (200, true), "hub {i}");
    }
    // a handle is one hub's own
    assert_eq!(fetch(&w.hubs[1], &w.b, &format!("/api/attachments/{}", handles[0][0])).await.code(), 404);

    for (k, &i) in on.iter().enumerate() {
        assert_eq!(w.cancel(i, "file").await.json()["cancelled"], true);
        for id in &handles[k] {
            assert!(!w.hubs[i].cfg.data_dir.join("blobs").join(id).exists(), "hub {i} keeps {id}");
        }
    }

    // one hub lost its bytes before the send: refused there, accepted on the other
    let mut codes = vec![];
    for &i in &on {
        let (file, body) = (handle(&stage(&w.hubs[i], &w.a, "photo.bin", &photo).await), handle(&stage(&w.hubs[i], &w.a, "body.txt", text.as_bytes()).await));
        if i == 0 {
            std::fs::remove_file(w.hubs[i].cfg.data_dir.join("blobs").join(&file)).unwrap();
        }
        codes.push(call(&w.hubs[i], &w.a, "/api/send", send("half", i, file, body)).await.code());
    }
    assert_eq!(codes, [422, 200]);
}
