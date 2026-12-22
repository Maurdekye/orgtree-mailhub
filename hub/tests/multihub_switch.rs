//! Multi-hub delivery is on unless HUB_MULTIHUB=0, and off serves none of it.
#![cfg(feature = "multihub")]
mod support;
use mailhub::Hub;
use serde_json::{json, Value};
use std::sync::Arc;
use support::feeds::*;
use support::*;

const CAPS: [&str; 6] = ["device_routes_v1", "message_copies_v1", "push_ids_v1", "retained_copy_reads_v1", "route_facts_v1", "unread_membership_v1"];

async fn caps(h: &Arc<Hub>) -> Vec<String> {
    let v = Call::new("GET", "/healthz").send(h).await.json();
    let mut out: Vec<String> = v["features"].as_array().unwrap().iter()
        .filter_map(Value::as_str).filter(|f| CAPS.contains(f)).map(str::to_owned).collect();
    out.sort();
    out
}
async fn sync(h: &Arc<Hub>, id: &Id) -> Value {
    let epoch = mailhub::clock::now().timestamp_millis() / 86400000;
    let r = Call::new("POST", "/api/sync").auth(pair(&id.0, &id.1))
        .json(json!({"device_id":"d1","wait":0,"receiver_dedup_v1":true,
            "routes":{"advertise":"AAECAwQFBgcICQoLDA0ODw","generation":"1","want":true,"epoch":epoch},
            "push_dedup":{"want":true,"epoch":epoch}}))
        .send(h).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    r.json()
}
async fn send(h: &Arc<Hub>, a: &Id, b: &Id, id: &str, copy: bool) -> Resp {
    let mut body = json!({"from":a.0,"to":b.0,"id":id,"body":"hello"});
    if copy {
        body["copy"] = json!({"v":1});
    }
    Call::new("POST", "/api/send").auth(pair(&a.0, &a.1)).json(body).send(h).await
}

#[tokio::test(flavor = "multi_thread")]
async fn off_serves_no_multihub_surface() {
    let (_pg, _url, h) = feed_hub("mh_off", &[("HUB_MULTIHUB", "0")]).await;
    let (a, b) = (register(&h, "alice").await, register(&h, "bob").await);
    assert!(caps(&h).await.is_empty());
    let health = Call::new("GET", "/healthz").send(&h).await.json();
    assert!(health.get("route_key").is_none(), "off must not mint a signer");
    let v = sync(&h, &b).await;
    assert!(v.get("routes").is_none() && v.get("push_dedup").is_none(), "{v}");
    let r = send(&h, &a, &b, "off-copy", true).await;
    assert_eq!(r.code(), 422, "{}", r.text());
    assert!(r.text().contains("direct copy sends disabled"), "{}", r.text());
    let r = Call::new("POST", "/api/messages/off-copy/routes").auth(pair(&a.0, &a.1)).json(json!({})).send(&h).await;
    assert_eq!(r.code(), 405, "{}", r.text());
    // ordinary mail is untouched, retries included
    for _ in 0..2 {
        assert_eq!(send(&h, &a, &b, "plain", false).await.code(), 200);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn unset_advertises_and_serves() {
    let (_pg, _url, h) = feed_hub("mh_on", &[]).await;
    let (a, b) = (register(&h, "alice").await, register(&h, "bob").await);
    assert_eq!(caps(&h).await, CAPS);
    let health = Call::new("GET", "/healthz").send(&h).await.json();
    assert_eq!(health["route_key"]["version"], "1");
    let v = sync(&h, &b).await;
    assert!(v["routes"].is_object() && v["push_dedup"].is_object(), "{v}");
    // parsed as a copy now, and refused for its content
    let r = send(&h, &a, &b, "on-copy", true).await;
    assert_eq!((r.code(), r.json()["code"].clone()), (422, json!("invalid_copy")));
    assert_eq!(send(&h, &a, &b, "plain", false).await.code(), 200);
}

#[test]
fn only_a_plain_no_turns_it_off() {
    let on = |v: Option<&str>| {
        let mut vars = std::collections::HashMap::from([("HUB_DATABASE_URL".to_string(), "postgres://x@127.0.0.1/x".to_string())]);
        if let Some(v) = v {
            vars.insert("HUB_MULTIHUB".into(), v.into());
        }
        mailhub::Config::from_vars(&vars).map(|c| c.multihub)
    };
    // compose passes an empty value when the operator sets nothing
    for v in [None, Some(""), Some("1"), Some("true")] {
        assert!(on(v).unwrap(), "{v:?}");
    }
    for v in ["0", "false", " FALSE "] {
        assert!(!on(Some(v)).unwrap(), "{v:?}");
    }
    assert!(on(Some("maybe")).is_err());
}
