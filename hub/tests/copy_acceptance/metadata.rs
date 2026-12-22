use super::*;

pub(super) async fn publish(h: &Arc<Hub>, a: &Id, id: &str, f: &Value) -> Resp {
    Call::new("POST", &format!("/api/messages/{id}/routes"))
        .auth(credentials(a))
        .json(f.clone())
        .send(h)
        .await
}

async fn multi(h: &Arc<Hub>, a: &Id, b: &Id, id: &str) -> Value {
    let mut v = inline(id, &owner(h, a).await, &owner(h, b).await, b, None);
    v["copy"]["intended_legs"] = json!(2);
    v["copy"]["push_selectors"] = json!({"to":[],"from":[]});
    v
}

#[tokio::test]
async fn sender_merges_two_real_holders_seals_and_keeps_outcomes() {
    let (pg, _, h) = feed_hub("seal", &[]).await;
    let other_url = pg.fresh_db("other").await;
    let other = hub(&other_url, &h.cfg.data_dir.join("other"), &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    for id in [&a, &b] {
        post(
            &other,
            id,
            "/api/register",
            json!({"slug":id.0,"org_name":"test","username":"test","kind":"person"}),
        )
        .await;
    }
    let v = multi(&h, &a, &b, "retain").await;
    let local = post(&h, &a, "/api/send", v.clone()).await["route_facts"].clone();
    let remote = post(&other, &a, "/api/send", v.clone()).await["route_facts"].clone();
    let mut both = local.clone();
    both["facts"]
        .as_array_mut()
        .unwrap()
        .push(remote["facts"][0].clone());
    both["generation"] = json!("2");
    let before = receipt_state(&h, &a, &b).await;
    assert_eq!(publish(&h, &b, "retain", &both).await.code(), 404);
    let mut bad = both.clone();
    bad["facts"][0]["name"] = json!("Forged");
    assert_eq!(publish(&h, &a, "retain", &bad).await.code(), 409);
    bad = both.clone();
    bad["facts"][1]["to_owner"] = json!("f".repeat(64));
    assert_eq!(publish(&h, &a, "retain", &bad).await.code(), 409);
    bad = both.clone();
    bad["facts"][1]["signature"] = json!("bad");
    assert_eq!(publish(&h, &a, "retain", &bad).await.code(), 422);
    bad = both.clone();
    bad["outcomes"] = json!([{"hub_id":h.hub_id,"state":"cancelled"}]);
    assert_eq!(publish(&h, &a, "retain", &bad).await.code(), 409);
    assert_eq!(before, receipt_state(&h, &a, &b).await);
    let r = publish(&h, &a, "retain", &both).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["route_facts"], both);
    assert_eq!(
        publish(&h, &a, "retain", &local).await.json()["code"],
        "stale_generation"
    );
    let mut partial = local.clone();
    partial["generation"] = json!("2");
    partial["settled"] = json!(true);
    assert_eq!(publish(&h, &a, "retain", &partial).await.code(), 409);
    both["settled"] = json!(true);
    both["facts"].as_array_mut().unwrap().reverse();
    let sealed = publish(&h, &a, "retain", &both).await.json()["route_facts"].clone();
    assert_eq!(sealed["settled"], true);
    assert_eq!(sealed["facts"][0], local["facts"][0]);
    assert_eq!(
        routes(&h, "retain", credentials(&b)).await.json()["route_facts"],
        sealed
    );
    assert_eq!(before[2], receipt_state(&h, &a, &b).await[2]);
    for field in ["reopen", "remove", "add", "modify"] {
        let mut forged = sealed.clone();
        forged["generation"] = json!("3");
        match field {
            "reopen" => forged["settled"] = json!(false),
            "remove" => {
                forged["facts"].as_array_mut().unwrap().pop();
            }
            "add" => {
                let mut f = remote["facts"][0].clone();
                f["hub_id"] = json!(uuid::Uuid::new_v4().to_string());
                forged["facts"].as_array_mut().unwrap().push(f);
            }
            _ => forged["facts"][1]["name"] = json!("Modified"),
        }
        assert_eq!(
            publish(&h, &a, "retain", &forged).await.json()["code"],
            "copy_conflict"
        );
    }
    let mut attempt = sealed.clone();
    attempt["outcomes"] = json!([{"hub_id":other.hub_id,"state":"refused"}]);
    assert_eq!(publish(&h, &a, "retain", &attempt).await.code(), 200);
    attempt["outcomes"][0]["state"] = json!("cancelled");
    assert_eq!(publish(&h, &a, "retain", &attempt).await.code(), 409);
    attempt["generation"] = json!("3");
    attempt["outcomes"][0]["state"] = json!("pending");
    let cancel = Call::new("POST", "/api/messages/retain/cancel")
        .auth(credentials(&a))
        .json(json!({}));
    let (r, removed) = tokio::join!(publish(&h, &a, "retain", &attempt), cancel.send(&h));
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(removed.code(), 200);
    attempt["outcomes"][0]["state"] = json!("cancelled");
    let final_facts = publish(&h, &a, "retain", &attempt).await.json()["route_facts"].clone();
    assert_eq!(final_facts["facts"], sealed["facts"]);
    let outcomes = final_facts["outcomes"].as_array().unwrap();
    assert_eq!(outcomes.len(), 2);
    assert!(outcomes.iter().all(|o| o["state"] == "cancelled"));
    assert_eq!(routes(&h, "retain", credentials(&b)).await.code(), 404);
    attempt["outcomes"][0]["state"] = json!("pending");
    assert_eq!(
        publish(&h, &a, "retain", &attempt).await.json()["route_facts"],
        final_facts
    );
    assert_eq!(
        routes(&h, "retain", credentials(&a)).await.json()["route_facts"],
        final_facts
    );
    let replacement = replace(&h, &a).await;
    assert_eq!(
        publish(&h, &replacement, "retain", &attempt).await.code(),
        404
    );
}

async fn updates(h: &Arc<Hub>, id: &Id, device: &str, cursor: &Value) -> Value {
    post(
        h,
        id,
        "/api/sync",
        json!({"device_id":device,"wait":0,"route_updates":cursor}),
    )
    .await["route_updates"]
        .clone()
}
async fn poll_updates(h: &Arc<Hub>, id: &Id, cursor: &Value) -> Value {
    post(
        h,
        id,
        "/api/poll?wait=0",
        json!({"route_updates":{(id.0.clone()):cursor}}),
    )
    .await["route_updates"][&id.0]
        .clone()
}

#[tokio::test]
async fn metadata_replay_is_opt_in_bounded_and_separate_from_mail() {
    let (_pg, _url, h) = feed_hub("journal", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let start = updates(&h, &b, "reader", &json!("")).await;
    assert_eq!(start["reset"], true);
    assert_eq!(start["changes"], json!([]));
    let sync = &start["cursor"];
    let poll = poll_updates(&h, &a, &json!("")).await;
    assert_eq!(poll["reset"], true);
    let v = multi(&h, &a, &b, "retain").await;
    let mut f = post(&h, &a, "/api/send", v.clone()).await["route_facts"].clone();
    let before = receipt_state(&h, &a, &b).await;
    for i in 2..=66 {
        f["generation"] = json!(i.to_string());
        f["settled"] = json!(i == 66);
        let r = publish(&h, &a, "retain", &f).await;
        assert_eq!(r.code(), 200, "{}", r.text());
    }
    assert_eq!(publish(&h, &a, "retain", &f).await.code(), 200);
    let after = receipt_state(&h, &a, &b).await;
    assert_eq!(before[2], after[2]);
    let first = updates(&h, &b, "reader", sync).await;
    assert_eq!(first["reset"], false);
    assert_eq!(first["more"], true);
    assert_eq!(first["changes"].as_array().unwrap().len(), 64);
    assert_eq!(first["changes"][0], json!({"id":"retain","route_facts":f}));
    assert_eq!(first, updates(&h, &b, "reader", sync).await);
    let tail = updates(&h, &b, "reader", &first["cursor"]).await;
    assert_eq!(tail["more"], false);
    assert_eq!(tail["changes"].as_array().unwrap().len(), 2);
    assert_eq!(
        updates(&h, &b, "reader", &tail["cursor"]).await["changes"],
        json!([])
    );
    assert_eq!(updates(&h, &b, "second", sync).await["reset"], true);
    assert_eq!(updates(&h, &a, "reader", sync).await["reset"], true);
    assert_eq!(
        poll_updates(&h, &a, &poll["cursor"]).await["changes"][0]["route_facts"],
        f
    );
    assert_eq!(
        updates(&h, &a, "reader", &poll["cursor"]).await["reset"],
        true
    );
    assert!(post(&h, &a, "/api/poll?wait=0", json!({}))
        .await
        .get("route_updates")
        .is_none());
    let mut retry = v.clone();
    retry["copy"]["generation"] = json!("67");
    assert_eq!(send_copy(&h, &a, retry).await.code(), 409);
    let mut shrink = v.clone();
    shrink["copy"]["intended_legs"] = json!(1);
    assert_eq!(send_copy(&h, &a, shrink).await.code(), 409);
    assert_eq!(send_copy(&h, &a, v).await.json()["route_facts"], f);
    let next = replace(&h, &b).await;
    assert_eq!(updates(&h, &next, "reader", sync).await["reset"], true);
    assert_eq!(
        updates(&h, &next, "reader", &json!("bad")).await["changes"],
        json!([])
    );
}

#[tokio::test]
async fn metadata_cancel_filters_recipient_and_advances_its_cursor() {
    let (_pg, _url, h) = feed_hub("journal_cancel", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let sa = poll_updates(&h, &a, &json!("")).await;
    let sb = poll_updates(&h, &b, &json!("")).await;
    let v = multi(&h, &a, &b, "retain").await;
    post(&h, &a, "/api/send", v).await;
    post(&h, &a, "/api/messages/retain/cancel", json!({})).await;
    let ra = poll_updates(&h, &a, &sa["cursor"]).await;
    assert_eq!(
        ra["changes"][0]["route_facts"]["outcomes"][0]["state"],
        "cancelled"
    );
    let rb = poll_updates(&h, &b, &sb["cursor"]).await;
    assert_eq!(rb["changes"], json!([]));
    assert_ne!(rb["cursor"], sb["cursor"]);
    assert_eq!(rb["reset"], false);
    let c = h.db.get().await.unwrap();
    c.execute("UPDATE route_update_heads SET seq=seq+16384", &[])
        .await
        .unwrap();
    let expired = poll_updates(&h, &a, &sa["cursor"]).await;
    assert_eq!(expired["reset"], true);
    assert_eq!(expired["changes"], json!([]));
}

/// A device that was away reads on from its place through thousands of changes
/// (two for each message whose plan stays open), not from a reset.
#[tokio::test]
async fn metadata_keeps_a_long_absence_readable() {
    let (_pg, _url, h) = feed_hub("journal_long", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let away = poll_updates(&h, &b, &json!("")).await["cursor"].clone();
    let me = owner(&h, &b).await;
    let c = h.db.get().await.unwrap();
    c.execute("INSERT INTO route_update_heads(owner,seq) VALUES($1,16000)", &[&me]).await.unwrap();
    c.execute(
        "INSERT INTO route_update_log(owner,seq,id,signature)
         SELECT $1, n, 'swept' || n, 'x' FROM generate_series(1,16000) n",
        &[&me],
    )
    .await
    .unwrap();
    post(&h, &a, "/api/send", multi(&h, &a, &b, "last").await).await;
    let mut at = away.clone();
    let mut pages = 0;
    let found = loop {
        let r = poll_updates(&h, &b, &at).await;
        assert_eq!(r["reset"], false, "lost its place on page {pages}");
        if r["more"] == false {
            break r["changes"].clone();
        }
        at = r["cursor"].clone();
        pages += 1;
    };
    assert_eq!(found[0]["id"], "last");
    // a hub that kept fewer before its upgrade: the gap is a reset, never skipped
    c.execute("DELETE FROM route_update_log WHERE owner=$1 AND seq<=5000", &[&me]).await.unwrap();
    assert_eq!(poll_updates(&h, &b, &away).await["reset"], true);
    // the journal stays bounded
    c.execute("UPDATE route_update_heads SET seq=30000 WHERE owner=$1", &[&me]).await.unwrap();
    post(&h, &a, "/api/send", multi(&h, &a, &b, "bound").await).await;
    let oldest: i64 = c.query_one("SELECT min(seq) FROM route_update_log WHERE owner=$1", &[&me]).await.unwrap().get(0);
    assert_eq!(oldest, 30001 - 16384 + 1);
}

#[tokio::test]
async fn metadata_parked_poll_wakes_without_custody_or_mail_changes() {
    use std::{
        future::{poll_fn, Future},
        task::Poll,
        time::Duration,
    };
    let (_pg, _url, h) = feed_hub("journal_park", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let v = multi(&h, &a, &b, "retain").await;
    let mut f = post(&h, &a, "/api/send", v).await["route_facts"].clone();
    let start = poll_updates(&h, &a, &json!("")).await;
    let before = receipt_state(&h, &a, &b).await;
    let invalid = Call::new("POST", "/api/poll?wait=0")
        .auth(credentials(&b))
        .json(json!({"route_updates":{(a.0.clone()):""}}))
        .send(&h)
        .await;
    assert_eq!(invalid.code(), 422);
    assert_eq!(before, receipt_state(&h, &a, &b).await);

    let mut parked = Box::pin(
        Call::new("POST", "/api/poll?wait=55")
            .auth(credentials(&a))
            .json(json!({"route_updates":{(a.0.clone()):start["cursor"]}}))
            .send(&h),
    );
    let response = tokio::time::timeout(Duration::from_secs(5), async {
        poll_fn(|cx| {
            assert!(parked.as_mut().poll(cx).is_pending());
            if h.presence.fixture_parked(&a.0) == 1 {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        f["generation"] = json!("2");
        assert_eq!(publish(&h, &a, "retain", &f).await.code(), 200);
        parked.await
    })
    .await
    .expect("metadata failed to wake poll");
    assert_eq!(response.code(), 200);
    let answer = response.json();
    assert_eq!(
        answer["route_updates"][&a.0]["changes"],
        json!([{"id":"retain","route_facts":f}])
    );
    assert_eq!(answer["messages"], json!([]));
    assert_eq!(answer["receipts"], json!([]));
    let after = receipt_state(&h, &a, &b).await;
    let mut expected = before;
    expected[0]["copy_envelope"]["route_facts"] = f;
    assert_eq!(after, expected);
}
