//! Run with default features (multi-hub delivery off) and with receiver-read alone. Prepare retained
//! evidence directly in a disposable DB, never through a product send path.
#![cfg(not(feature = "copy-test"))]
mod support;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use ed25519_dalek::{Signer, SigningKey};
use mailhub::{api::pictures::owner_token, auth::fingerprint, Hub};
use orgtree_mailhub_routing::wire::{canonical, sha256, Content};
use serde_json::{json, Value};
use std::sync::Arc;
use support::{feeds::*, *};

const READ: bool = cfg!(feature = "receiver-read");
// A hub whose operator turned multi-hub delivery off.
const OFF: &[(&str, &str)] = &[("HUB_MULTIHUB", "0")];
const GET: &str = "/api/messages/stored/routes";
const UNREAD: &str = "/api/unread-membership";

async fn post(h: &Arc<Hub>, a: &Id, path: &str, v: Value) -> Value {
    let r = Call::new("POST", path)
        .auth(pair(&a.0, &a.1))
        .json(v)
        .send(h)
        .await;
    assert_eq!(r.code(), 200, "{path}");
    r.json()
}
fn owner(a: &Id) -> String {
    owner_token(&a.0, &fingerprint(&a.1))
}

#[tokio::test]
async fn legacy_works_and_no_route_writes_or_advertisements() {
    let (_pg, url, h) = feed_hub("readgate", OFF).await;
    let a = register(&h, "sender").await;
    let b = register(&h, "reader").await;
    let health = Call::new("GET", "/healthz").send(&h).await.json();
    assert!(health.get("route_key").is_none() && health.get("route_keys").is_none());
    for flag in [
        "device_routes_v1",
        "message_copies_v1",
        "route_facts_v1",
        "push_ids_v1",
        "unread_membership_v1",
        "retained_copy_reads_v1",
    ] {
        assert!(!health["features"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f == flag));
    }
    let legacy = post(
        &h,
        &a,
        "/api/send",
        json!({"to":b.0,"id":"normal","body":"legacy"}),
    )
    .await;
    assert_eq!(legacy["duplicate"], false);
    let first = post(&h, &b, "/api/sync", json!({"device_id":"reader","wait":0})).await;
    assert!(first.get("route_updates").is_none());
    assert_eq!(first["changes"][0]["message"]["body"], "legacy");
    let sync = post(
        &h,
        &b,
        "/api/sync",
        json!({"device_id":"reader","wait":0,"route_updates":""}),
    )
    .await;
    assert_eq!(sync.get("route_updates").is_some(), READ);
    let query = json!({"hub_id":h.hub_id,"slug":b.0,"to_owner":owner(&b),"with":a.0,"from_owner":owner(&a),
        "thread":null,"thread_ref":null,"sync_cursor":sync["cursor"],"limit":2,"after":null});
    let page = Call::new("POST", UNREAD)
        .auth(pair(&b.0, &b.1))
        .json(query.clone())
        .send(&h)
        .await;
    if READ {
        assert_eq!(page.code(), 200);
        assert_eq!(page.json()["legacy_ids"], json!(["normal"]));
        assert_eq!(
            Call::new("POST", UNREAD).json(query).send(&h).await.code(),
            401
        );
        // Neither send variant may silently downgrade a copy into v2.
        for path in ["/api/send", "/api/threads/send"] {
            assert_eq!(
                Call::new("POST", path)
                    .auth(pair(&a.0, &a.1))
                    .json(json!({"to":b.0,"id":"blocked","body":"x","copy":{}}))
                    .send(&h)
                    .await
                    .code(),
                422
            );
        }
    } else {
        assert_eq!(page.code(), 404);
    }
    assert_eq!(
        Call::new("POST", GET)
            .auth(pair(&a.0, &a.1))
            .json(json!({}))
            .send(&h)
            .await
            .code(),
        405
    );
    let c = sql_client(&url).await;
    assert!(c.query_one("SELECT NOT EXISTS(SELECT FROM route_signing) AND NOT EXISTS(SELECT FROM route_public_keys)
        AND NOT EXISTS(SELECT FROM route_update_heads) AND NOT EXISTS(SELECT FROM messages WHERE id='blocked')",&[]).await.unwrap().get::<_,bool>(0));
}

#[tokio::test]
async fn retained_public_history_and_local_facts_are_owner_bound() {
    let (_pg, url, h) = feed_hub("readowner", OFF).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let from = owner(&a);
    let to = owner(&b);
    let sent = "2026-12-20T10:26:00.000Z";
    let msg = post(
        &h,
        &a,
        "/api/send",
        json!({"to":b.0,"id":"stored","body":"test","sent_at":sent}),
    )
    .await;
    let digest = Content {
        from_owner: &from,
        to_owner: &to,
        conversation: "main",
        id: "stored",
        kind: None,
        sent_at: sent,
        thread_id: None,
        reply_to: None,
        meta: &Value::Null,
        body_sha256: &sha256(b"test"),
        files: &[],
    }
    .digest()
    .unwrap();
    let key = SigningKey::from_bytes(&[73; 32]);
    let pk = key.verifying_key().to_bytes();
    let input = canonical(&json!([
        "mailhub/fact/v1",
        h.hub_id,
        "fixture",
        "stored",
        from,
        to,
        digest,
        msg["received_at"],
        "1"
    ]))
    .unwrap();
    let sig = B64.encode(key.sign(&input).to_bytes());
    let facts = json!({"generation":"1","settled":false,"facts":[{"hub_id":h.hub_id,"id":"stored","name":"fixture","from_owner":from,
        "to_owner":to,"content_digest":digest,"accepted_at":msg["received_at"],"key_version":"1","signature":sig}]});
    let env = json!({"conversation":"main","content_digest":digest,"route_facts":facts});
    let data = h.cfg.data_dir.clone();
    let id = h.hub_id.clone();
    drop(h);
    let c = sql_client(&url).await;
    c.execute("INSERT INTO route_public_keys(hub_id,version,public_key,is_current) VALUES($1,'1',$2,true)",&[&id,&&pk[..]]).await.unwrap();
    c.execute(
        "INSERT INTO hub_meta(k,v) VALUES('route_signer_initialized',$1)",
        &[&json!({"hub_id":id,"root":sha256(&pk)})],
    )
    .await
    .unwrap();
    c.execute(
        "UPDATE messages SET copy_envelope=$1 WHERE id='stored'",
        &[&env],
    )
    .await
    .unwrap();
    let h = hub(&url, &data, OFF).await;
    let health = Call::new("GET", "/healthz").send(&h).await.json();
    let get = |who: &Id| Call::new("GET", GET).auth(pair(&who.0, &who.1));
    let page = get(&b).send(&h).await;
    let s = post(
        &h,
        &b,
        "/api/sync",
        json!({"device_id":"reader","wait":0,"route_updates":""}),
    )
    .await;
    let row = &s["changes"][0]["message"];
    assert_eq!(row["id"], "stored");
    if !READ {
        assert_eq!(page.code(), 405);
        assert!(
            health.get("route_key").is_none()
                && row.get("route_facts").is_none()
                && s.get("route_updates").is_none()
        );
        return;
    }
    assert_eq!(health["route_key"]["public_key"], B64.encode(pk));
    assert_eq!(health["route_keys"][0], health["route_key"]);
    assert_eq!(page.json()["route_facts"], facts);
    assert_eq!(row["route_facts"], facts);
    assert_eq!(s["route_updates"]["reset"], true);
    assert_eq!(Call::new("GET", GET).send(&h).await.code(), 401);
    let mut next = facts.clone();
    next["settled"] = json!(true);
    assert_eq!(
        Call::new("POST", GET)
            .auth(pair(&a.0, &a.1))
            .json(next)
            .send(&h)
            .await
            .code(),
        405
    );
    assert_eq!(get(&a).send(&h).await.json()["route_facts"], facts);
    assert_eq!(
        Call::new("POST", "/api/send")
            .auth(pair(&a.0, &a.1))
            .json(json!({"id":"stored","body":"test","to":b.0}))
            .send(&h)
            .await
            .code(),
        409
    );
    c.execute(
        "INSERT INTO route_update_heads(owner,seq) VALUES($1,1)",
        &[&to],
    )
    .await
    .unwrap();
    c.execute(
        "INSERT INTO route_update_log(owner,seq,id,signature) VALUES($1,1,'stored',$2)",
        &[&to, &sig],
    )
    .await
    .unwrap();
    let delta = json!({"device_id":"reader","wait":0,"cursor":s["cursor"],"route_updates":s["route_updates"]["cursor"]});
    let news = post(&h, &b, "/api/sync", delta.clone()).await;
    assert_eq!(
        news["route_updates"]["changes"],
        json!([{"id":"stored","route_facts":facts}])
    );
    let q = json!({"hub_id":id,"slug":b.0,"to_owner":to,"with":a.0,"from_owner":from,"thread":null,
        "thread_ref":null,"sync_cursor":news["cursor"],"limit":2,"after":null});
    assert_eq!(
        post(&h, &b, UNREAD, q.clone()).await["routed"],
        json!([{"id":"stored","content_digest":digest}])
    );
    c.execute("UPDATE messages SET copy_envelope=jsonb_set(copy_envelope,'{route_facts,facts,0,name}',to_jsonb('other'::text)) WHERE id='stored'",&[]).await.unwrap();
    assert_eq!(get(&b).send(&h).await.code(), 404);
    assert_eq!(
        post(&h, &b, "/api/sync", delta.clone()).await["route_updates"]["changes"],
        json!([])
    );
    assert_eq!(
        Call::new("POST", UNREAD)
            .auth(pair(&b.0, &b.1))
            .json(q.clone())
            .send(&h)
            .await
            .code(),
        409
    );
    // A first-contact reader cannot tell a stripped row from ordinary v2.
    // No head was consumed on error. The same request can recover after repair.
    let replay = |who: &Id| {
        Call::new("POST", "/api/sync")
            .auth(pair(&who.0, &who.1))
            .json(json!({"device_id":"retry","wait":0}))
    };
    for change in [
        "signature",
        "duplicate",
        "digest",
        "missing",
        "shape",
        "files",
    ] {
        let mut damaged = env.clone();
        match change {
            "signature" => damaged["route_facts"]["facts"][0]["name"] = json!("other"),
            "duplicate" => {
                damaged["route_facts"]["facts"] = json!([facts["facts"][0], facts["facts"][0]])
            }
            "digest" => damaged["content_digest"] = json!(sha256(b"wrong")),
            "missing" => {
                damaged.as_object_mut().unwrap().remove("conversation");
            }
            "files" => damaged["attachments"] = json!([{"id":"other","bytes":1}]),
            _ => damaged["conversation"] = json!("thread:other"),
        }
        c.execute(
            "UPDATE messages SET copy_envelope=$1 WHERE id='stored'",
            &[&damaged],
        )
        .await
        .unwrap();
        for who in [&a, &b] {
            let res = replay(who).send(&h).await;
            assert_eq!(res.code(), 503, "{change}");
            assert!(res.json().get("cursor").is_none() && !res.text().contains("stored"));
        }
    }
    c.execute(
        "UPDATE messages SET copy_envelope=$1 WHERE id='stored'",
        &[&env],
    )
    .await
    .unwrap();
    assert_eq!(
        replay(&b).send(&h).await.json()["changes"][0]["message"]["route_facts"],
        facts
    );
    post(&h, &b, "/api/unregister", json!({})).await;
    let other = (b.0.clone(), token_hex16());
    post(
        &h,
        &other,
        "/api/register",
        json!({"slug":other.0,"org_name":"new","username":"new","kind":"person"}),
    )
    .await;
    assert_eq!(get(&other).send(&h).await.code(), 404);
    assert_eq!(get(&a).send(&h).await.json()["route_facts"], facts);
    assert_eq!(
        Call::new("POST", UNREAD)
            .auth(pair(&other.0, &other.1))
            .json(q)
            .send(&h)
            .await
            .code(),
        409
    );
    c.execute(
        "UPDATE messages SET state='queued', fetched_at=NULL WHERE id='stored'",
        &[],
    )
    .await
    .unwrap();
    let fresh = post(
        &h,
        &other,
        "/api/sync",
        json!({"device_id":"reader","wait":0,"route_updates":delta["route_updates"]}),
    )
    .await;
    assert!(!fresh.to_string().contains("stored"));
    post(
        &h,
        &other,
        "/api/sync",
        json!({"device_id":"reader","cursor":fresh["cursor"],"wait":0}),
    )
    .await;
    assert_eq!(
        c.query_one("SELECT state FROM messages WHERE id='stored'", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        "queued"
    );
    let withdrawn = post(&h, &other, "/api/poll?wait=0", json!({})).await;
    assert_eq!(withdrawn["messages"], json!([]));
    assert_eq!(
        post(&h, &other, "/api/ack", json!({"ids":["stored"]})).await["acked"],
        0
    );
    assert_eq!(fresh["route_updates"]["reset"], true);
    assert_eq!(fresh["route_updates"]["changes"], json!([]));
    assert!(fresh["changes"]
        .as_array()
        .unwrap()
        .iter()
        .all(|ev| ev["message"].get("route_facts").is_none()));
    assert_eq!(
        c.query_one("SELECT count(*) FROM route_signing", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        0
    );
    drop(h);
    let secure = hub(&url, &data, &[("HUB_SECURE", "1"), ("HUB_MULTIHUB", "0")]).await;
    let redacted = Call::new("GET", "/healthz").send(&secure).await.json();
    assert_eq!(redacted["secure"], true);
    assert!(redacted.get("route_key").is_none() && redacted.get("route_keys").is_none());
    let cfg = secure.cfg.clone();
    drop(secure);
    c.execute("UPDATE hub_meta SET v=jsonb_set(v,'{root}',to_jsonb('wrong'::text)) WHERE k='route_signer_initialized'",&[]).await.unwrap();
    assert!(mailhub::server::prepare(cfg.clone()).await.is_err());
    c.execute(
        "DELETE FROM hub_meta WHERE k='route_signer_initialized'",
        &[],
    )
    .await
    .unwrap();
    assert!(mailhub::server::prepare(cfg).await.is_err());
}

// Reserving a non-legacy row must not bypass either send guard. The
// reservation depends only on envelope presence, even before verification.
#[cfg(feature = "receiver-read")]
#[tokio::test]
async fn retained_ids_obey_send_guards_but_legacy_retries_survive() {
    let (_pg, url, h) = feed_hub("readguards", OFF).await;
    let a = register(&h, "sender").await;
    let b = register_kind(&h, "recipient", "org").await;
    let send = |id: &str, part: Value| {
        Call::new("POST", "/api/send")
            .auth(pair(&a.0, &a.1))
            .json(json!({"id":id,"to":b.0,"body":"original","body_part":part}))
    };
    for id in ["ordinary", "reserved"] {
        assert_eq!(send(id, Value::Null).send(&h).await.code(), 200);
    }
    let c = sql_client(&url).await;
    assert_eq!(
        c.execute(
            "UPDATE messages SET copy_envelope='{}' WHERE id='reserved'",
            &[]
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(send("reserved", Value::Null).send(&h).await.code(), 409);
    // Block alone exercises the locked decision. During lockdown a bad
    // body_part would instead give 422 if we skipped the pre-body decision.
    for (locked, blocked) in [(false, true), (true, true), (true, false)] {
        post(&h, &b, "/api/lockdown", json!({"on":locked,"allow":[]})).await;
        post(
            &h,
            &b,
            "/api/blocks",
            json!({"address":a.0,"blocked":blocked}),
        )
        .await;
        let refusal = send("unseen", Value::Null).send(&h).await;
        assert_eq!(refusal.code(), 403);
        let expected = refusal.json();
        assert_eq!(expected[if blocked { "blocked_by" } else { "locked" }], b.0);
        for part in [Value::Null, json!(false)] {
            if !locked && !part.is_null() {
                continue;
            }
            let result = send("reserved", part).send(&h).await;
            assert_eq!(result.code(), 403);
            assert_eq!(result.json(), expected);
        }
        let retry = send("ordinary", Value::Null).send(&h).await;
        assert_eq!(retry.code(), 200);
        assert_eq!(retry.json()["duplicate"], true);
    }
    assert_eq!(
        c.query_one("SELECT count(*) FROM messages WHERE body='original'", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        2
    );
}

#[cfg(feature = "receiver-read")]
#[tokio::test]
async fn withheld_poll_and_previews_do_not_publish_or_stamp_damaged_rows() {
    let (_pg, url, h) = feed_hub("readhold", OFF).await;
    let a = register(&h, "writer").await;
    let b = register(&h, "reader").await;
    let c = sql_client(&url).await;
    let t = post(&h, &a, "/api/threads", json!({"with":b.0,"thread":"topic"})).await;
    post(&h,&a,"/api/threads/send",json!({"to":b.0,"thread_id":"topic","thread_ref":t["thread"]["id"],"id":"hidden-named","body":"withheld"})).await;
    for id in ["normal", "hidden-main"] {
        post(&h, &a, "/api/send", json!({"to":b.0,"id":id,"body":id})).await;
    }
    let auth = || pair(&b.0, &b.1);
    c.execute(
        "UPDATE messages SET copy_envelope='null'::jsonb WHERE id='hidden-named'",
        &[],
    )
    .await
    .unwrap();
    c.execute(
        "UPDATE messages SET copy_envelope='[]'::jsonb WHERE id='hidden-main'",
        &[],
    )
    .await
    .unwrap();
    for path in ["/api/conversations?main=1", "/api/threads?state=all"] {
        let page = Call::new("GET", path).auth(auth()).send(&h).await;
        assert_eq!(page.code(), 200);
        assert!(!page.text().contains("hidden-") && !page.text().contains("withheld"));
    }
    let hist = Call::new("GET", &format!("/api/history?with={}", a.0))
        .auth(auth())
        .send(&h)
        .await;
    assert_eq!(hist.code(), 503);
    assert!(hist.json().get("before").is_none());
    let poll = post(&h, &b, "/api/poll?wait=0", json!({})).await;
    assert_eq!(poll["messages"].as_array().unwrap().len(), 1);
    assert_eq!(poll["messages"][0]["id"], "normal");
    assert!(poll["messages"][0].get("conversation").is_none());
    assert_eq!(c.query_one("SELECT count(*) FROM messages WHERE state='queued' AND fetched_at IS NULL AND (polled_at IS NOT NULL)=(id='normal')",&[]).await.unwrap().get::<_,i64>(0),3);
    let ack = post(
        &h,
        &b,
        "/api/ack",
        json!({"ids":["normal","hidden-named","hidden-main"]}),
    )
    .await;
    assert_eq!(ack["acked"], 1);
    assert_eq!(c.query_one("SELECT count(*) FROM messages WHERE state='queued' AND fetched_at IS NULL AND polled_at IS NULL AND id<>'normal'",&[]).await.unwrap().get::<_,i64>(0),2);
}

#[cfg(feature = "receiver-read")]
#[tokio::test]
async fn remaining_reservations_are_not_legacy_mail_or_unread_ids() {
    let (_pg, url, h) = feed_hub("readtrace", OFF).await;
    let a = register(&h, "writer").await;
    let b = register(&h, "reader").await;
    let c = sql_client(&url).await;
    let saved = post(
        &h,
        &b,
        "/api/sync",
        json!({"device_id":"reader","wait":0,"start":"now"}),
    )
    .await;
    post(
        &h,
        &a,
        "/api/send",
        json!({"to":b.0,"id":"reserved","body":"held"}),
    )
    .await;
    let head = post(
        &h,
        &b,
        "/api/sync",
        json!({"device_id":"reader","wait":0,"cursor":saved["cursor"]}),
    )
    .await;
    for set in [
        "copy_plan='[1,1]',copy_targets=NULL",
        "copy_plan=NULL,copy_targets='{}'",
    ] {
        c.execute(
            &format!("UPDATE messages SET {set} WHERE id='reserved'"),
            &[],
        )
        .await
        .unwrap();
        let auth = || pair(&b.0, &b.1);
        let page = Call::new("POST", "/api/sync")
            .auth(auth())
            .json(json!({"device_id":"reader","wait":0,"cursor":saved["cursor"]}))
            .send(&h)
            .await;
        assert_eq!(page.code(), 503);
        assert!(page.json().get("cursor").is_none());
        assert_eq!(Call::new("POST",UNREAD).auth(auth()).json(json!({"hub_id":h.hub_id,"slug":b.0,"to_owner":owner(&b),"with":a.0,"from_owner":owner(&a),
            "thread":null,"thread_ref":null,"sync_cursor":head["cursor"],"limit":2,"after":null})).send(&h).await.code(),409);
        assert_eq!(
            Call::new("GET", "/api/messages/reserved/body")
                .auth(auth())
                .send(&h)
                .await
                .code(),
            403
        );
        assert_eq!(
            post(&h, &b, "/api/poll?wait=0", json!({})).await["messages"],
            json!([])
        );
        // A cursor saved before the evidence was damaged cannot authorize custody.
        post(
            &h,
            &b,
            "/api/sync",
            json!({"device_id":"reader","wait":0,"cursor":head["cursor"]}),
        )
        .await;
        assert_eq!(
            c.query_one("SELECT state FROM messages WHERE id='reserved'", &[])
                .await
                .unwrap()
                .get::<_, String>(0),
            "queued"
        );
    }
}
