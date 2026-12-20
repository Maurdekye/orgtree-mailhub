use super::*;

async fn publish(h: &Arc<Hub>, a: &Id, id: &str, f: &Value) -> Resp {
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
