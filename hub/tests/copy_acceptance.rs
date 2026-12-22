//! Direct acceptance only. No live network, feature advertisement or relay.
#![cfg(feature = "copy-test")]
#[path = "copy_acceptance/payload.rs"]
mod payload;
mod support;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use ed25519_dalek::{Signature, VerifyingKey};
use mailhub::{db, Hub};
use orgtree_mailhub_routing::wire::{canonical, sha256, Content};
use serde_json::{json, Value};
use std::sync::Arc;
use support::{feeds::*, *};
async fn owner(h: &Hub, a: &Id) -> String {
    let c = h.db.get().await.unwrap();
    let row = db::query_one(
        &c,
        "SELECT fingerprint FROM identities WHERE slug=$1",
        &[&a.0],
    )
    .await
    .unwrap();
    mailhub::api::pictures::owner_token(&a.0, row.get(0))
}
async fn send_copy(h: &Arc<Hub>, a: &Id, v: Value) -> Resp {
    Call::new("POST", "/api/send")
        .auth(pair(&a.0, &a.1))
        .json(v)
        .send(h)
        .await
}
const SENT: &str = "2026-12-20T10:26:00.000Z";
#[tokio::test]
async fn signed_fact_is_stable_scoped_and_replayable() {
    let (_pg, _url, h) = feed_hub("copyfact", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let from = owner(&h, &a).await;
    let to = owner(&h, &b).await;
    let mut packet = json!({"id":"logical-1","to":b.0,"sent_at":SENT,"body":"test","copy":{
        "v":1,"conversation":"main","from_owner":from,"to_owner":to,"generation":"1","intended_legs":1
    }});
    let mut content = Content {
        from_owner: &from,
        to_owner: &to,
        conversation: "main",
        id: "logical-1",
        kind: None,
        sent_at: SENT,
        thread_id: None,
        reply_to: None,
        meta: &Value::Null,
        body_sha256: &sha256(b"test"),
        files: &[],
    };
    packet["copy"]["content_digest"] = json!(content.digest().unwrap());
    let r = send_copy(&h, &a, packet.clone()).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let result = r.json();
    let facts = &result["route_facts"];
    assert_eq!(facts["settled"], true);
    let f = &facts["facts"][0];
    assert_eq!(f["hub_id"], h.hub_id);
    assert_eq!(f["accepted_at"], result["received_at"]);
    let health = Call::new("GET", "/healthz").send(&h).await.json();
    let key = VerifyingKey::from_bytes(
        &B64.decode(health["route_key"]["public_key"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap(),
    )
    .unwrap();
    let signed = canonical(&json!([
        "mailhub/fact/v1",
        h.hub_id,
        f["name"],
        "logical-1",
        from,
        to,
        content.digest().unwrap(),
        result["received_at"],
        "1"
    ]))
    .unwrap();
    key.verify_strict(
        &signed,
        &Signature::from_slice(&B64.decode(f["signature"].as_str().unwrap()).unwrap()).unwrap(),
    )
    .unwrap();
    let retry = send_copy(&h, &a, packet.clone()).await.json();
    assert_eq!(retry["duplicate"], true);
    assert_eq!(retry["route_facts"], *facts);
    let history = Call::new("GET", &format!("/api/history?with={}", a.0))
        .auth(pair(&b.0, &b.1))
        .send(&h)
        .await
        .json();
    assert_eq!(history["messages"][0]["route_facts"], *facts);
    let mut changed = packet.clone();
    changed["body"] = json!("other");
    assert_eq!(send_copy(&h, &a, changed.clone()).await.code(), 422);
    let hash = sha256(b"other");
    content.body_sha256 = &hash;
    changed["copy"]["content_digest"] = json!(content.digest().unwrap());
    assert_eq!(send_copy(&h, &a, changed).await.code(), 409);
    let unsigned = packet.as_object_mut().unwrap();
    unsigned.remove("copy");
    assert_eq!(send_copy(&h, &a, packet).await.code(), 409);
}

fn inline(id: &str, a: &str, b: &str, to: &Id, topic: Option<&str>) -> Value {
    let convo = topic.map_or_else(|| String::from("main"), |t| format!("thread:{t}"));
    let digest = Content {
        from_owner: a,
        to_owner: b,
        conversation: &convo,
        id,
        kind: None,
        sent_at: SENT,
        thread_id: None,
        reply_to: None,
        meta: &Value::Null,
        body_sha256: &sha256(b"clip"),
        files: &[],
    }
    .digest()
    .unwrap();
    let mut v = json!({"id":id,"to":to.0,"sent_at":SENT,"body":"clip","copy":{
        "v":1,"conversation":convo,"from_owner":a,"to_owner":b,"generation":"1","intended_legs":1,
        "content_digest":digest}});
    if let Some(t) = topic {
        v["thread_id"] = json!(t)
    }
    v
}
async fn post(h: &Arc<Hub>, a: &Id, path: &str, body: Value) -> Value {
    let r = Call::new("POST", path)
        .auth(pair(&a.0, &a.1))
        .json(body)
        .send(h)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    r.json()
}
#[tokio::test]
async fn named_copy_survives_reopen_with_its_original_fact_and_local_reference() {
    let (_pg, url, h) = feed_hub("copythread", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let t = post(&h, &a, "/api/threads", json!({"with":b.0,"thread":"topic"})).await;
    let mut v = inline(
        "named",
        &owner(&h, &a).await,
        &owner(&h, &b).await,
        &b,
        Some("topic"),
    );
    v["thread_ref"] = t["thread"]["id"].clone();
    let first = post(&h, &a, "/api/threads/send", v.clone()).await;
    assert_eq!(first["thread_ref"], v["thread_ref"]);
    let key = Call::new("GET", "/healthz").send(&h).await.json()["route_key"].clone();
    let data = h.cfg.data_dir.clone();
    drop(h);
    let h = hub(&url, &data, &[("HUB_NAME", "new-name")]).await;
    assert_eq!(
        Call::new("GET", "/healthz").send(&h).await.json()["route_key"],
        key
    );
    let retry = post(&h, &a, "/api/threads/send", v.clone()).await;
    assert_eq!(retry["route_facts"], first["route_facts"]);
    assert_eq!(retry["duplicate"], true);
    for who in [&a, &b] {
        let sync = post(&h, who, "/api/sync", json!({"device_id":"test","wait":0})).await;
        let message = &sync["changes"][0]["message"];
        assert_eq!(message["thread_ref"], v["thread_ref"]);
        assert_eq!(message["thread"], "topic");
        assert_eq!(message["route_facts"], first["route_facts"]);
    }
    let poll = post(&h, &b, "/api/poll?wait=0", json!({})).await;
    assert_eq!(poll["messages"][0]["route_facts"], first["route_facts"]);
    v["thread_ref"] = json!("other");
    let r = Call::new("POST", "/api/threads/send")
        .auth(pair(&a.0, &a.1))
        .json(v)
        .send(&h)
        .await;
    assert_eq!(r.code(), 409);
    assert_eq!(r.json()["code"], "thread_changed");
}
/// How the thread stands after a copy that says it was written `age_ms` ago (None: says
/// nothing) reaches this hub, when the thread was closed here ten minutes ago.
async fn state_after(tag: &str, age_ms: Option<Value>, sent_at: &str) -> Value {
    let (_pg, _url, h) = feed_hub(tag, &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let t = post(&h, &a, "/api/threads", json!({"with":b.0,"thread":"topic"})).await;
    post(&h, &b, "/api/threads/state", json!({"with":a.0,"thread":"topic","state":"closed"})).await;
    let c = h.db.get().await.unwrap();
    db::execute(&c, "UPDATE threads SET state_at = state_at - interval '10 minutes'", &[]).await.unwrap();
    let (from, to) = (owner(&h, &a).await, owner(&h, &b).await);
    let mut v = inline("late", &from, &to, &b, Some("topic"));
    v["thread_ref"] = t["thread"]["id"].clone();
    v["sent_at"] = json!(sent_at);
    v["copy"]["content_digest"] = json!(Content {
        from_owner: &from,
        to_owner: &to,
        conversation: "thread:topic",
        id: "late",
        kind: None,
        sent_at,
        thread_id: None,
        reply_to: None,
        meta: &Value::Null,
        body_sha256: &sha256(b"clip"),
        files: &[],
    }
    .digest()
    .unwrap());
    if let Some(age) = age_ms {
        v["copy"]["age_ms"] = age;
    }
    assert_eq!(post(&h, &a, "/api/threads/send", v.clone()).await["duplicate"], false);
    // the message is there either way, and a retry with another age is the same message
    if v["copy"]["age_ms"].is_i64() {
        v["copy"]["age_ms"] = json!(0);
        assert_eq!(post(&h, &a, "/api/threads/send", v).await["duplicate"], true);
    }
    let poll = post(&h, &b, "/api/poll?wait=0", json!({})).await;
    assert_eq!(poll["messages"][0]["id"], "late");
    let list = Call::new("GET", &format!("/api/threads?with={}", a.0)).auth(pair(&b.0, &b.1)).send(&h).await.json();
    list["threads"][0]["state"].clone()
}
const MINUTE: i64 = 60_000;
/// One event of a thread, and how many minutes ago it happened.
#[derive(Clone, Copy, Debug)]
enum Did {
    Close(i64),
    Open(i64),
    Write(i64),
}
fn orders(events: &[Did]) -> Vec<Vec<Did>> {
    if events.len() < 2 {
        return vec![events.to_vec()];
    }
    (0..events.len())
        .flat_map(|i| {
            let mut rest = events.to_vec();
            let first = rest.remove(i);
            orders(&rest).into_iter().map(move |mut o| {
                o.insert(0, first);
                o
            })
        })
        .collect()
}
/// Hubs hear of the same events late and in any order. Each must end where the last event left it.
#[tokio::test]
async fn a_thread_ends_the_same_whatever_order_its_events_arrive_in() {
    use Did::*;
    let (_pg, _url, h) = feed_hub("copyorder", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let (from, to) = (owner(&h, &a).await, owner(&h, &b).await);
    let mut n = 0;
    for (events, end) in [
        (vec![Close(25), Write(24)], "open"),
        (vec![Close(25), Write(30)], "closed"),
        (vec![Close(30), Write(25), Close(20)], "closed"),
        (vec![Close(30), Write(28), Open(25)], "open"),
        (vec![Close(30), Open(25), Close(20), Write(22)], "closed"),
    ] {
        for order in orders(&events) {
            n += 1;
            let topic = format!("t{n}");
            // the limit of new threads a minute is not what this checks
            let c = h.db.get().await.unwrap();
            db::execute(&c, "UPDATE threads SET created_at = created_at - interval '2 minutes'", &[]).await.unwrap();
            drop(c);
            // the second thread stands for a hub that never gets the messages
            let mut ends = Vec::new();
            for (topic, all) in [(topic.clone(), true), (format!("{topic}x"), false)] {
                let t = post(&h, &a, "/api/threads", json!({"with":b.0,"thread":topic,"age_ms":60 * MINUTE})).await;
                for (i, did) in order.iter().enumerate() {
                    let (path, who, body) = match *did {
                        Write(_) if !all => continue,
                        Write(ago) => {
                            let mut v = inline(&format!("m{n}-{i}"), &from, &to, &b, Some(&topic));
                            v["thread_ref"] = t["thread"]["id"].clone();
                            v["copy"]["age_ms"] = json!(ago * MINUTE);
                            ("/api/threads/send", &a, v)
                        }
                        Close(ago) | Open(ago) => {
                            let state = if matches!(did, Close(_)) { "closed" } else { "open" };
                            // a stale if_rev beside the age is for older hubs
                            ("/api/threads/state", &b, json!({"with":a.0,"thread":topic,"state":state,"age_ms":ago * MINUTE,"if_rev":0}))
                        }
                    };
                    let r = Call::new("POST", path).auth(pair(&who.0, &who.1)).json(body).send(&h).await;
                    assert!(r.code() == 200 || (r.code() == 409 && r.json()["thread"].is_object()), "{order:?}: {}", r.text());
                    assert!(!r.text().contains("written_at"), "{}", r.text());
                }
                let list = Call::new("GET", &format!("/api/threads?q={topic}&with={}", a.0)).auth(pair(&b.0, &b.1)).send(&h).await.json();
                let got = list["threads"].as_array().unwrap().iter().find(|t| t["thread"] == topic.as_str()).unwrap();
                // iso times of one zone and width: they sort as text
                ends.push((got["state_at"].as_str().unwrap().to_string(), got["state"].clone()));
            }
            assert_eq!(ends[0].1, end, "{order:?}");
            // with both hubs in view an app takes the newest state; the same decision is as new on both
            let newest = if ends[1].0[..16] > ends[0].0[..16] { &ends[1] } else { &ends[0] };
            assert_eq!(newest.1, end, "{order:?}: {ends:?}");
        }
    }
}
#[tokio::test]
async fn an_age_dates_the_state_and_without_one_nothing_changes() {
    let (_pg, _url, h) = feed_hub("threadage", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let ago = |t: &Value| {
        let at = chrono::DateTime::parse_from_rfc3339(t["thread"]["state_at"].as_str().unwrap()).unwrap();
        (mailhub::clock::now() - at.with_timezone(&chrono::Utc)).num_seconds()
    };
    let near = |got: i64, minutes: i64| assert!((got - minutes * 60).abs() < 30, "{got}s for {minutes} min");
    let call = |path: &'static str, body: Value| Call::new("POST", path).auth(pair(&a.0, &a.1)).json(body).send(&h);
    // a copy of a thread keeps the time of the state it copies; a huge age is only old
    near(ago(&post(&h, &a, "/api/threads", json!({"with":b.0,"thread":"aged","age_ms":50 * MINUTE})).await), 50);
    assert_eq!(call("/api/threads", json!({"with":b.0,"thread":"huge","age_ms":i64::MAX})).await.code(), 200);
    near(ago(&post(&h, &a, "/api/threads/state", json!({"with":b.0,"thread":"aged","state":"closed","age_ms":40 * MINUTE})).await), 40);
    // decided earlier than what stands: refused with the thread, nothing changed
    let r = call("/api/threads/state", json!({"with":b.0,"thread":"aged","state":"open","age_ms":45 * MINUTE})).await;
    assert_eq!((r.code(), r.json()["thread"]["state"].clone()), (409, json!("closed")));
    // a clock set back since then: now
    near(ago(&post(&h, &a, "/api/threads/state", json!({"with":b.0,"thread":"aged","state":"open","age_ms":-MINUTE})).await), 0);
    for bad in [json!("5"), json!(1.5), json!(null)] {
        for (path, state) in [("/api/threads", Value::Null), ("/api/threads/state", json!("closed"))] {
            let mut body = json!({"with":b.0,"thread":"aged","age_ms":bad});
            if state.is_string() {
                body["state"] = state;
            }
            assert_eq!(call(path, body).await.code(), 422, "{path} {bad}");
        }
    }
    // no age: v2 as before, if_rev included
    near(ago(&post(&h, &a, "/api/threads", json!({"with":b.0,"thread":"plain"})).await), 0);
    assert_eq!(call("/api/threads/state", json!({"with":b.0,"thread":"plain","state":"closed","if_rev":99})).await.code(), 409);
    near(ago(&post(&h, &a, "/api/threads/state", json!({"with":b.0,"thread":"plain","state":"closed"})).await), 0);
}
#[tokio::test]
async fn a_copy_written_before_the_close_leaves_the_thread_closed() {
    // written an hour ago, whatever date the sender's clock puts on it
    for (tag, sent_at) in [("copylate", SENT), ("copylatefast", "2199-01-01T00:00:00.000Z")] {
        assert_eq!(state_after(tag, Some(json!(60 * MINUTE)), sent_at).await, "closed", "{sent_at}");
    }
}
#[tokio::test]
async fn a_copy_written_after_the_close_or_without_an_age_reopens_the_thread() {
    // a clock far behind doesn't hide a new message; an old app says no age; a clock set
    // back since the message was written gives a negative one
    for (tag, age) in [("copynew", Some(json!(5 * MINUTE))), ("copyold", None), ("copyback", Some(json!(-MINUTE)))] {
        assert_eq!(state_after(tag, age, "1999-01-01T00:00:00.000Z").await, "open", "{tag}");
    }
}
#[tokio::test]
async fn an_age_that_is_no_whole_number_is_refused() {
    let (_pg, _url, h) = feed_hub("copyage", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let mut v = inline("age", &owner(&h, &a).await, &owner(&h, &b).await, &b, None);
    for bad in [json!("5"), json!(null)] {
        v["copy"]["age_ms"] = bad;
        let r = send_copy(&h, &a, v.clone()).await;
        assert_eq!((r.code(), r.json()["code"].clone()), (422, json!("invalid_copy")));
    }
}
#[tokio::test]
async fn invalid_copy_fails_before_storage_and_legacy_stays_compatible() {
    let (_pg, _url, h) = feed_hub("copyinvalid", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let from = owner(&h, &a).await;
    let to = owner(&h, &b).await;
    let packet = inline("untouched", &from, &to, &b, None);
    for (path, value) in [
        ("/id", json!("../")),
        ("/body", json!("c\0lip")),
        ("/copy/generation", json!("01")),
        ("/copy/intended_legs", json!(0)),
        ("/copy/intended_legs", json!(2)),
        ("/copy/conversation", json!("thread:topic")),
    ] {
        let mut v = packet.clone();
        *v.pointer_mut(path).unwrap() = value;
        let r = send_copy(&h, &a, v).await;
        assert_eq!(r.code(), 422, "{}", r.text());
        assert_eq!(r.json()["code"], "invalid_copy");
    }
    let raw = packet.to_string().replace("\"v\":1", "\"v\":0,\"v\":1");
    let r = Call::new("POST", "/api/send")
        .auth(pair(&a.0, &a.1))
        .content(raw)
        .send(&h)
        .await;
    assert_eq!(r.code(), 422);
    let r = send_copy(
        &h,
        &a,
        inline("untouched", &from, &"0".repeat(64), &b, None),
    )
    .await;
    assert_eq!(r.code(), 409);
    assert_eq!(r.json()["code"], "owner_changed");
    let ordinary = post(
        &h,
        &a,
        "/api/send",
        json!({"to":b.0,"body":"old","id":"untouched"}),
    )
    .await;
    assert_eq!(ordinary["duplicate"], false);
    assert!(ordinary.get("route_facts").is_none());
    assert_eq!(send_copy(&h, &a, packet).await.code(), 409);
}
async fn browser(h: &Arc<Hub>, id: &Id, reg: &str) {
    post(h, id, "/api/sync", json!({"device_id":"browser","wait":0})).await;
    let wire: Value =
        serde_json::from_str(include_str!("../../docs/routing-wire-v1.json")).unwrap();
    let key = B64.decode(wire["p256dh"].as_str().unwrap()).unwrap();
    let c = h.db.get().await.unwrap();
    db::execute(&c,"INSERT INTO device_push (slug,device_id,registration,endpoint,destination,p256dh,auth,kind,vapid,navigate,notified_until,push_reactions,cancel_send)
    VALUES ($1,'browser',$4,'https://fixture.invalid/'||$4,$4,$2,$3,'webpush',$5,'https://fixture.invalid/',0,true,true)",
    &[&id.0,&key,&vec![3u8;16],&reg,&vec![2u8;32]]).await.unwrap();
}
async fn pending(h: &Arc<Hub>, id: &Id) -> i64 {
    let c = h.db.get().await.unwrap();
    db::query_one(
        &c,
        "SELECT pending::bigint FROM device_push WHERE slug=$1",
        &[&id.0],
    )
    .await
    .unwrap()
    .get(0)
}
#[tokio::test]
async fn selector_assignments_are_scoped_hidden_and_frozen_on_replay() {
    let (_pg, _url, h) = feed_hub("copyselect", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let from = owner(&h, &a).await;
    let to = owner(&h, &b).await;
    browser(&h, &a, "one").await;
    browser(&h, &b, "two").await;
    let v = post(
        &h,
        &a,
        "/api/sync",
        json!({"device_id":"browser","wait":0,
        "push_dedup":{"epoch":mailhub::clock::now().timestamp_millis()/86400000,"want":true}}),
    )
    .await;
    let selector = |id: &Id| {
        v["push_dedup"]["peers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["address"] == id.0)
            .unwrap()["entries"][0]["selector"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let make = |id: &str, selected: &str| {
        let mut packet = inline(id, &from, &to, &b, None);
        packet["copy"]["intended_legs"] = json!(2);
        packet["copy"]["push_selectors"] = json!({"to":[selected],"from":[]});
        packet
    };
    let baseline_a = pending(&h, &a).await;
    let baseline_b = pending(&h, &b).await;
    let hit = selector(&b);
    let miss = selector(&a);
    let r = post(&h, &a, "/api/send", make("first", &miss)).await;
    assert_eq!(r["route_facts"]["settled"], false);
    assert!(!r.to_string().contains(&miss));
    assert_eq!(pending(&h, &b).await, baseline_b);
    assert_eq!(
        post(&h, &a, "/api/send", make("first", &hit)).await["duplicate"],
        true
    );
    assert_eq!(pending(&h, &b).await, baseline_b);
    post(&h, &a, "/api/send", make("second", &hit)).await;
    assert_eq!(pending(&h, &b).await, baseline_b + 1);
    post(
        &h,
        &b,
        "/api/reactions",
        json!({"message_id":"second","emoji":"👍","op":"add"}),
    )
    .await;
    assert_eq!(pending(&h, &a).await, baseline_a);
    let c = h.db.get().await.unwrap();
    db::execute(
        &c,
        "UPDATE devices SET active_until=now()-interval '1 hour'",
        &[],
    )
    .await
    .unwrap();
    db::execute(
        &c,
        "UPDATE device_push SET next_attempt=now()-interval '1 minute',preview=true WHERE slug=$1",
        &[&b.0],
    )
    .await
    .unwrap();
    let notes = mailhub::push::fixture_payloads(&h).await.unwrap();
    assert_eq!(notes.len(), 1);
    assert_eq!(notes[0]["notification"]["body"], "clip");
    assert!(notes[0].get("app_badge").is_none());
    assert!(!notes[0].to_string().contains(&hit));
    db::execute(
        &c,
        "UPDATE device_push SET registration='changed',notified_until=999999 WHERE slug=$1",
        &[&b.0],
    )
    .await
    .unwrap();
    post(&h, &a, "/api/send", make("third", &hit)).await;
    assert_eq!(pending(&h, &b).await, baseline_b + 1);
    post(&h, &a, "/api/messages/first/cancel", json!({})).await;
    assert_eq!(pending(&h, &b).await, baseline_b + 1);
    let poll = post(&h, &b, "/api/poll?wait=0", json!({})).await;
    assert!(!poll.to_string().contains(&hit));
    assert!(!poll.to_string().contains("copy_targets"));
}

#[tokio::test]
async fn two_hubs_accept_one_logical_identity_without_relay_or_shared_keys() {
    let (pg, _, left) = feed_hub("copyleft", &[("HUB_NAME", "West")]).await;
    let url = pg.fresh_db("copyright").await;
    let data = left.cfg.data_dir.join("right");
    std::fs::create_dir_all(&data).unwrap();
    let right = hub(&url, &data, &[("HUB_NAME", "East")]).await;
    let a = register(&left, "alice").await;
    let b = register(&left, "bob").await;
    for id in [&a, &b] {
        post(
            &right,
            id,
            "/api/register",
            json!({"slug":id.0,"org_name":"fixture","username":"fixture","kind":"person"}),
        )
        .await;
    }
    let mut packet = inline(
        "both",
        &owner(&left, &a).await,
        &owner(&left, &b).await,
        &b,
        None,
    );
    packet["copy"]["intended_legs"] = json!(2);
    packet["copy"]["push_selectors"] = json!({"to":[],"from":[]});
    let (l, r, again) = tokio::join!(
        send_copy(&left, &a, packet.clone()),
        send_copy(&right, &a, packet.clone()),
        send_copy(&left, &a, packet)
    );
    for item in [&l, &r, &again] {
        assert_eq!(item.code(), 200, "{}", item.text())
    }
    let (l, r, again) = (l.json(), r.json(), again.json());
    assert_ne!(l["duplicate"], again["duplicate"]);
    assert_eq!(l["route_facts"], again["route_facts"]);
    assert_ne!(left.hub_id, right.hub_id);
    assert_eq!(l["content_digest"], r["content_digest"]);
    assert_ne!(
        l["route_facts"]["facts"][0]["signature"],
        r["route_facts"]["facts"][0]["signature"]
    );
    for (h, item) in [(&left, &l), (&right, &r)] {
        let fact = &item["route_facts"];
        assert_eq!(fact["settled"], false);
        assert_eq!(fact["facts"].as_array().unwrap().len(), 1);
        assert_eq!(fact["facts"][0]["hub_id"], h.hub_id);
        let v = post(h, &b, "/api/poll?wait=0", json!({})).await;
        assert_eq!(v["messages"].as_array().unwrap().len(), 1);
        assert_eq!(v["messages"][0]["route_facts"], *fact);
    }
}

async fn routes(h: &Arc<Hub>, id: &str, auth: String) -> Resp {
    Call::new("GET", &format!("/api/messages/{id}/routes"))
        .auth(auth)
        .send(h)
        .await
}

fn credentials(a: &Id) -> String {
    pair(&a.0, &a.1)
}

async fn replace(h: &Arc<Hub>, a: &Id) -> Id {
    post(h, a, "/api/unregister", json!({})).await;
    let new = (a.0.clone(), token_hex16());
    post(
        h,
        &new,
        "/api/register",
        json!({"slug":new.0,"org_name":"next","username":"next","kind":"person"}),
    )
    .await;
    new
}

async fn second_device(h: &Arc<Hub>, a: &Id) -> impl Fn() -> String {
    use ed25519_dalek::{Signer, SigningKey};
    let identity = SigningKey::from_bytes(&[47; 32]);
    let device = SigningKey::from_bytes(&[55; 32]);
    post(
        h,
        a,
        "/api/identity",
        json!({"identity_key":B64.encode(identity.verifying_key().to_bytes())}),
    )
    .await;
    let pk = B64.encode(device.verifying_key().to_bytes());
    let cert = mailhub::api::keys::device_certificate(&a.0, "second", &pk, SENT);
    let r = Call::new("POST", "/api/devices")
        .json(
            json!({"slug":a.0,"device_id":"second","public_key":pk,"created":SENT,
        "signature":B64.encode(identity.sign(cert.as_bytes()).to_bytes()),"name":"second"}),
        )
        .send(h)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let slug = a.0.clone();
    move || {
        let ms = chrono::Utc::now().timestamp_millis();
        let call = mailhub::auth::call_message(&slug, "second", ms);
        format!(
            "{}:dev1.second.{ms}.{}",
            slug,
            B64.encode(device.sign(call.as_bytes()).to_bytes())
        )
    }
}

#[tokio::test]
async fn retained_cancel_recovers_exact_fact_on_another_device() {
    let (_pg, url, h) = feed_hub("retained", &[]).await;
    let data = h.cfg.data_dir.clone();
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let other = register(&h, "other").await;
    let second = second_device(&h, &a).await;
    let v = inline(
        "retain",
        &owner(&h, &a).await,
        &owner(&h, &b).await,
        &b,
        None,
    );
    let mut facts = post(&h, &a, "/api/send", v.clone()).await["route_facts"].clone();
    let before = receipt_state(&h, &a, &b).await;
    let live = routes(&h, "retain", credentials(&b)).await;
    assert_eq!(live.code(), 200, "{}", live.text());
    assert_eq!(live.json(), json!({"route_facts":facts}));
    assert_eq!(routes(&h, "retain", second()).await.json(), live.json());
    assert_eq!(routes(&h, "retain", credentials(&other)).await.code(), 404);
    assert_eq!(routes(&h, "retain", String::new()).await.code(), 401);
    assert_eq!(
        routes(
            &h,
            "retain",
            format!("{} {}", credentials(&a), credentials(&b))
        )
        .await
        .code(),
        422
    );
    assert_eq!(before, receipt_state(&h, &a, &b).await);
    let cancel = "/api/messages/retain/cancel";
    assert_eq!(post(&h, &a, cancel, json!({})).await["cancelled"], true);
    assert_eq!(
        post(&h, &a, cancel, json!({})).await["already_cancelled"],
        true
    );
    drop(h);
    let h = hub(&url, &data, &[("HUB_NAME", "different")]).await;
    facts["outcomes"] = json!([{"hub_id":h.hub_id,"state":"cancelled"}]);
    let cancelled = receipt_state(&h, &a, &b).await;
    assert_eq!(
        routes(&h, "retain", second()).await.json(),
        json!({"route_facts":facts})
    );
    assert_eq!(routes(&h, "retain", credentials(&b)).await.code(), 404);
    assert_eq!(routes(&h, "retain", credentials(&other)).await.code(), 404);
    assert_eq!(cancelled, receipt_state(&h, &a, &b).await);
    assert_eq!(send_copy(&h, &a, v).await.code(), 409);
    let c = h.db.get().await.unwrap();
    assert!(
        db::query_opt(&c, "SELECT 1 FROM messages WHERE id='retain'", &[])
            .await
            .unwrap()
            .is_none()
    );
    let next = replace(&h, &a).await;
    assert_eq!(routes(&h, "retain", second()).await.code(), 401);
    assert_eq!(routes(&h, "retain", credentials(&next)).await.code(), 404);
    assert_eq!(
        Call::new("POST", cancel)
            .auth(credentials(&next))
            .json(json!({}))
            .send(&h)
            .await
            .code(),
        404
    );
}

#[tokio::test]
async fn retained_visibility_scopes_each_owner_and_keeps_partial_unsettled() {
    let (_pg, _url, h) = feed_hub("retainroles", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let from = owner(&h, &a).await;
    let to = owner(&h, &b).await;
    let mut v = inline("partial", &from, &to, &b, None);
    v["copy"]["intended_legs"] = json!(2);
    v["copy"]["push_selectors"] = json!({"to":[],"from":[]});
    let mut facts = post(&h, &a, "/api/send", v).await["route_facts"].clone();
    assert_eq!(facts["settled"], false);
    post(&h, &a, "/api/messages/partial/cancel", json!({})).await;
    facts["outcomes"] = json!([{"hub_id":h.hub_id,"state":"cancelled"}]);
    assert_eq!(
        routes(&h, "partial", credentials(&a)).await.json(),
        json!({"route_facts":facts})
    );
    post(
        &h,
        &a,
        "/api/send",
        json!({"id":"legacy","to":b.0,"body":"legacy"}),
    )
    .await;
    assert_eq!(routes(&h, "legacy", credentials(&a)).await.code(), 404);
    for id in ["live", "hidden"] {
        post(&h, &a, "/api/send", inline(id, &from, &to, &b, None)).await;
    }
    assert_eq!(
        Call::new("DELETE", "/api/messages/hidden")
            .auth(credentials(&a))
            .send(&h)
            .await
            .code(),
        200
    );
    assert_eq!(routes(&h, "hidden", credentials(&a)).await.code(), 404);
    assert_eq!(routes(&h, "hidden", credentials(&b)).await.code(), 200);
    let next = replace(&h, &a).await;
    assert_eq!(routes(&h, "live", credentials(&next)).await.code(), 404);
    assert_eq!(
        Call::new("POST", "/api/messages/live/cancel")
            .auth(credentials(&next))
            .json(json!({}))
            .send(&h)
            .await
            .code(),
        404
    );
    assert_eq!(routes(&h, "live", credentials(&b)).await.code(), 200);
    let next_b = replace(&h, &b).await;
    assert_eq!(routes(&h, "live", credentials(&next_b)).await.code(), 404);
    for (viewer, peer) in [(&next, &next_b), (&next_b, &next)] {
        let history = Call::new("GET", &format!("/api/history?with={}", peer.0))
            .auth(credentials(viewer))
            .send(&h)
            .await;
        assert_eq!(history.code(), 200);
        assert!(!history.text().contains("route_facts"));
        let sync = post(&h, viewer, "/api/sync", json!({"device_id":"new","wait":0})).await;
        assert!(!sync.to_string().contains("route_facts"));
        let conversations = Call::new("GET", "/api/conversations")
            .auth(credentials(viewer))
            .send(&h)
            .await;
        assert_eq!(conversations.code(), 200);
        assert!(!conversations.text().contains("route_facts"));
    }
    let poll = post(&h, &next_b, "/api/poll?wait=0", json!({})).await;
    assert!(!poll.to_string().contains("route_facts"));
}

async fn receipt_state(h: &Hub, a: &Id, b: &Id) -> Value {
    let c = h.db.get().await.unwrap();
    db::query_one(
        &c,
        "SELECT jsonb_build_array(
        (SELECT to_jsonb(m) FROM messages m WHERE id='retain'),
        (SELECT to_jsonb(t) FROM cancelled_messages t WHERE id='retain'),
        (SELECT jsonb_agg(to_jsonb(h) ORDER BY slug) FROM mailbox_heads h WHERE slug IN ($1,$2)))",
        &[&a.0, &b.0],
    )
    .await
    .unwrap()
    .get(0)
}

#[path = "copy_acceptance/unread.rs"]
mod unread;
#[path = "copy_acceptance/metadata.rs"]
mod metadata;
#[path = "copy_acceptance/local_outcomes.rs"]
mod local_outcomes;
#[path = "copy_acceptance/key_history.rs"]
mod key_history;
#[path = "copy_acceptance/key_listing.rs"]
mod key_listing;
#[path = "copy_acceptance/composition.rs"]
mod composition;

/// Reconstruct schema 30 in a disposable database, then let ordinary hub
/// startup migrate both live and already-cancelled signed direct copies.
#[tokio::test]
async fn populated_schema_30_preserves_live_receipts_without_inventing_lost_ones() {
    let (_pg, url, h) = feed_hub("receiptupgrade", &[]).await;
    let data = h.cfg.data_dir.clone();
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let from = owner(&h, &a).await;
    let to = owner(&h, &b).await;
    let live = inline("upgrade-live", &from, &to, &b, None);
    let lost = inline("upgrade-lost", &from, &to, &b, None);
    let original = post(&h, &a, "/api/send", live.clone()).await["route_facts"].clone();
    assert_eq!(original["settled"], true);
    post(&h, &a, "/api/send", lost.clone()).await;
    post(&h, &a, "/api/messages/upgrade-lost/cancel", json!({})).await;
    drop(h);

    let sql = sql_client(&url).await;
    sql.batch_execute(
        "BEGIN;
        DROP TABLE reclaimed_blobs;
        ALTER TABLE attachments DROP COLUMN upload_owner, DROP COLUMN recipient_owner, DROP COLUMN verified_sha256, DROP COLUMN name_tainted;
        ALTER TABLE uploads DROP COLUMN upload_owner, DROP COLUMN name_tainted;
        DROP TABLE route_update_log, route_update_heads;
        ALTER TABLE messages DROP COLUMN copy_plan;
        DROP VIEW route_key_listing;
        DROP TABLE route_public_keys;
        DELETE FROM hub_meta WHERE k='route_signer_initialized';
        DROP INDEX messages_unread_membership;
        DROP TABLE unread_epochs;
        ALTER TABLE cancelled_messages DROP COLUMN route_facts;
        UPDATE hub_meta SET v = to_jsonb(30::bigint) WHERE k = 'schema_version';
        COMMIT;",
    )
    .await
    .unwrap();
    let before = sql
        .query_one(
            "SELECT
        (SELECT count(*) FROM messages WHERE copy_envelope IS NOT NULL),
        (SELECT count(*) FROM cancelled_messages),
        (SELECT (v #>> '{}')::bigint FROM hub_meta WHERE k='schema_version')",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        (
            before.get::<_, i64>(0),
            before.get::<_, i64>(1),
            before.get::<_, i64>(2)
        ),
        (1, 1, 30)
    );

    let h = hub(&url, &data, &[]).await;
    let after=sql.query_one("SELECT (v #>> '{}')::bigint, (SELECT route_facts IS NULL FROM cancelled_messages WHERE id='upgrade-lost')
        FROM hub_meta WHERE k='schema_version'",&[]).await.unwrap();
    assert_eq!(after.get::<_, i64>(0), db::latest_schema());
    assert!(after.get::<_, bool>(1));
    assert_eq!(
        routes(&h, "upgrade-lost", credentials(&a)).await.code(),
        404
    );
    assert_eq!(send_copy(&h, &a, lost).await.code(), 409);
    for party in [&a, &b] {
        assert_eq!(
            routes(&h, "upgrade-live", credentials(party)).await.json(),
            json!({"route_facts":original})
        );
    }
    let replay = post(&h, &a, "/api/send", live).await;
    assert_eq!(replay["duplicate"], true);
    assert_eq!(replay["route_facts"], original);
    post(&h, &a, "/api/messages/upgrade-live/cancel", json!({})).await;
    drop(h);
    let h = hub(&url, &data, &[]).await;
    let mut expected = original;
    expected["outcomes"] = json!([{"hub_id":h.hub_id,"state":"cancelled"}]);
    assert_eq!(
        routes(&h, "upgrade-live", credentials(&a)).await.json(),
        json!({"route_facts":expected})
    );
    assert_eq!(
        routes(&h, "upgrade-live", credentials(&b)).await.code(),
        404
    );
}
