use super::*;

async fn cancel(h: &Arc<Hub>, sender: &Id, id: &str) -> Resp {
    Call::new("POST", &format!("/api/messages/{id}/cancel"))
        .auth(credentials(sender))
        .send(h)
        .await
}

fn reported(h: &Hub, facts: &Value, state: &str) -> Value {
    let mut next = facts.clone();
    next["outcomes"] = json!([{"hub_id":h.hub_id, "state":state}]);
    next
}

async fn observe(h: &Arc<Hub>, second: &impl Fn() -> String, id: &str) -> Value {
    let answer = routes(h, id, second()).await;
    assert_eq!(answer.code(), 200);
    answer.json()["route_facts"].clone()
}

async fn journal(h: &Hub) -> Value {
    let c = h.db.get().await.unwrap();
    db::query_one(
        &c,
        "SELECT COALESCE(jsonb_agg(to_jsonb(u) ORDER BY owner),'[]'::jsonb) FROM route_update_heads u",
        &[],
    )
    .await
    .unwrap()
    .get(0)
}

#[tokio::test]
async fn local_refusal_cannot_be_invented_before_or_after_cancel() {
    let (_pg, _url, h) = feed_hub("refusal_order", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let second = second_device(&h, &a).await;
    let from = owner(&h, &a).await;
    let to = owner(&h, &b).await;
    for id in ["cancel-first", "retain"] {
        let facts = post(&h, &a, "/api/send", inline(id, &from, &to, &b, None)).await
            ["route_facts"]
            .clone();
        let refused = reported(&h, &facts, "refused");
        if id == "retain" {
            let before = receipt_state(&h, &a, &b).await;
            let pos = journal(&h).await;
            let fake = metadata::publish(&h, &a, id, &refused).await;
            assert_eq!(fake.code(), 409);
            assert_eq!(fake.json()["code"], "copy_conflict");
            assert_eq!(observe(&h, &second, id).await, facts);
            assert_eq!(receipt_state(&h, &a, &b).await, before);
            assert_eq!(journal(&h).await, pos);
        }
        assert_eq!(cancel(&h, &a, id).await.code(), 200);
        let cancelled = reported(&h, &facts, "cancelled");
        assert_eq!(observe(&h, &second, id).await, cancelled);
        let pos = journal(&h).await;
        let late = metadata::publish(&h, &a, id, &refused).await;
        assert_eq!(late.code(), 409);
        assert_eq!(late.json()["code"], "copy_conflict");
        assert_eq!(metadata::publish(&h, &a, id, &cancelled).await.code(), 200);
        assert_eq!(observe(&h, &second, id).await, cancelled);
        assert_eq!(journal(&h).await, pos);
    }
}

#[tokio::test]
async fn genuine_refusals_are_recorded_once_and_visible_to_the_other_sender_device() {
    let (_pg, _url, h) = feed_hub("refusal_read", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let second = second_device(&h, &a).await;
    let from = owner(&h, &a).await;
    let to = owner(&h, &b).await;
    for (id, state, reason) in [
        ("retain", "read", "already_read"),
        ("norr", "delivered", "already_delivered"),
        ("private", "seen", "already_delivered"),
    ] {
        let facts = post(&h, &a, "/api/send", inline(id, &from, &to, &b, None)).await
            ["route_facts"]
            .clone();
        let pending = reported(&h, &facts, "pending");
        assert_eq!(metadata::publish(&h, &a, id, &pending).await.code(), 200);
        let mut receipt = json!({"id":id,"state":state,"at":SENT});
        if state == "delivered" {
            receipt["read_receipts"] = json!(false);
        }
        assert_eq!(
            post(&h, &b, "/api/receipts", json!({"receipts":[receipt]})).await["recorded"],
            1
        );
        let before = receipt_state(&h, &a, &b).await;
        let pos = journal(&h).await;
        let refused = reported(&h, &facts, "refused");
        // Claiming a refusal must not act as a read probe.
        assert_eq!(metadata::publish(&h, &a, id, &refused).await.code(), 409);
        assert_eq!(observe(&h, &second, id).await, pending);
        assert_eq!(journal(&h).await, pos);
        let result = cancel(&h, &a, id).await;
        assert_eq!(result.code(), 409);
        let body = result.json();
        assert_eq!(body["reason"], reason);
        if state == "read" {
            assert_eq!(body["read_at"], SENT);
            assert!(body["now"].is_i64());
        } else {
            assert!(body.get("read_at").is_none());
        }
        assert_eq!(observe(&h, &second, id).await, refused);
        let recorded = journal(&h).await;
        assert_eq!(pos.as_array().unwrap().len(), 2);
        assert_eq!(recorded.as_array().unwrap().len(), 2);
        for (old, new) in pos
            .as_array()
            .unwrap()
            .iter()
            .zip(recorded.as_array().unwrap())
        {
            assert_eq!(old["owner"], new["owner"]);
            assert_eq!(
                old["seq"].as_i64().unwrap() + 1,
                new["seq"].as_i64().unwrap()
            );
        }
        assert_eq!(metadata::publish(&h, &a, id, &refused).await.code(), 200);
        assert_eq!(
            metadata::publish(&h, &a, id, &pending).await.json()["route_facts"],
            refused
        );
        let conflicting = reported(&h, &facts, "cancelled");
        assert_eq!(
            metadata::publish(&h, &a, id, &conflicting).await.code(),
            409
        );
        assert_eq!(cancel(&h, &a, id).await.json()["reason"], reason);
        assert_eq!(observe(&h, &second, id).await, refused);
        assert_eq!(journal(&h).await, recorded);
        assert_eq!(receipt_state(&h, &a, &b).await[2], before[2]);
    }
}

#[tokio::test]
async fn retained_prior_refusal_needs_a_new_explicit_attempt_before_deletion() {
    let (_pg, _url, h) = feed_hub("refusal_prior", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let second = second_device(&h, &a).await;
    let v = inline(
        "retain",
        &owner(&h, &a).await,
        &owner(&h, &b).await,
        &b,
        None,
    );
    let facts = post(&h, &a, "/api/send", v).await["route_facts"].clone();
    // Reconstruct the previously accepted report on a cancellable live copy.
    let refused = reported(&h, &facts, "refused");
    {
        let c = h.db.get().await.unwrap();
        let changed = db::execute(
            &c,
            "UPDATE messages SET copy_envelope=jsonb_set(copy_envelope,'{route_facts}',$1)
             WHERE id='retain'",
            &[&refused],
        )
        .await
        .unwrap();
        assert_eq!(changed, 1);
    }
    let before = receipt_state(&h, &a, &b).await;
    let pos = journal(&h).await;
    assert_eq!(observe(&h, &second, "retain").await, refused);
    let answer = cancel(&h, &a, "retain").await;
    assert_eq!(answer.code(), 409);
    assert_eq!(answer.json()["code"], "copy_conflict");
    assert_eq!(observe(&h, &second, "retain").await, refused);
    assert_eq!(receipt_state(&h, &a, &b).await, before);
    assert_eq!(journal(&h).await, pos);
    let mut next = reported(&h, &facts, "pending");
    next["generation"] = json!("2");
    assert_eq!(metadata::publish(&h, &a, "retain", &next).await.code(), 200);
    assert_eq!(observe(&h, &second, "retain").await, next);
    assert_eq!(cancel(&h, &a, "retain").await.code(), 200);
    assert_eq!(
        observe(&h, &second, "retain").await,
        reported(&h, &next, "cancelled")
    );
}

#[tokio::test]
async fn legacy_cancel_and_refusal_do_not_write_route_news() {
    let (_pg, _url, h) = feed_hub("legacy_outcomes", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    for id in ["ordinary", "read"] {
        post(
            &h,
            &a,
            "/api/send",
            json!({"id":id,"to":b.0,"body":"ordinary"}),
        )
        .await;
    }
    assert_eq!(
        post(
            &h,
            &b,
            "/api/receipts",
            json!({"receipts":[{"id":"read","state":"read","at":SENT}]})
        )
        .await["recorded"],
        1
    );
    let answer = cancel(&h, &a, "read").await;
    assert_eq!(answer.code(), 409);
    assert_eq!(answer.json()["reason"], "already_read");
    assert_eq!(answer.json()["read_at"], SENT);
    assert_eq!(
        cancel(&h, &a, "ordinary").await.json(),
        json!({"cancelled":true})
    );
    assert_eq!(
        cancel(&h, &a, "ordinary").await.json()["already_cancelled"],
        true
    );
    assert_eq!(journal(&h).await, json!([]));
    for id in ["ordinary", "read"] {
        assert_eq!(routes(&h, id, credentials(&a)).await.code(), 404);
    }
}

const LIMIT: usize = 64 * 1024;

fn encoded(v: &Value) -> usize {
    serde_json::to_vec(v).unwrap().len()
}

// Structural remote reports let us exercise the exact wire bound without
// provisioning a hundred hubs. Only the original local signature is trusted.
fn fill(mut page: Value, target: usize) -> Value {
    let mut remaining = target - encoded(&page);
    let mut extra = page["facts"][0].clone();
    extra["name"] = json!("x");
    let bytes = encoded(&extra) + 1; // comma
    let facts = page["facts"].as_array_mut().unwrap();
    let original = facts.len();
    while remaining >= bytes {
        extra["hub_id"] = json!(uuid::Uuid::new_v4().to_string());
        facts.push(extra.clone());
        remaining -= bytes;
    }
    // Only the appended names started with the single byte charged above.
    for f in &mut facts[original..] {
        let pad = remaining.min(126);
        f["name"] = json!("x".repeat(1 + pad));
        remaining -= pad;
        if remaining == 0 {
            break;
        }
    }
    assert_eq!(encoded(&page), target);
    page
}

#[tokio::test]
async fn manifest_replays_prior_limit_refusal_and_retries_at_next_generation() {
    let (_pg, _url, h) = feed_hub("manifest_retry", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let second = second_device(&h, &a).await;
    for (id, target) in [("old-limit", LIMIT - 128), ("full-limit", LIMIT)] {
        let mut v = inline(id, &owner(&h, &a).await, &owner(&h, &b).await, &b, None);
        v["copy"]["intended_legs"] = json!(200);
        v["copy"]["push_selectors"] = json!({"to":[],"from":[]});
        let local = post(&h, &a, "/api/send", v).await["route_facts"].clone();
        let room = encoded(&reported(&h, &local, "cancelled")) - encoded(&local);
        let target = if target == LIMIT {
            LIMIT - room
        } else {
            target
        };
        let base = fill(local, target);
        assert_eq!(metadata::publish(&h, &a, id, &base).await.code(), 200);
        let receipt = json!({"receipts":[{"id":id,"state":"read","at":SENT}]});
        assert_eq!(post(&h, &b, "/api/receipts", receipt).await["recorded"], 1);
        assert_eq!(cancel(&h, &a, id).await.json()["reason"], "already_read");
        let refused = reported(&h, &base, "refused");
        assert_eq!(observe(&h, &second, id).await, refused);
        let pos = journal(&h).await;
        assert_eq!(metadata::publish(&h, &a, id, &refused).await.code(), 200);
        assert_eq!(journal(&h).await, pos);
        let mut pending = reported(&h, &base, "pending");
        pending["generation"] = json!("2");
        assert_eq!(metadata::publish(&h, &a, id, &pending).await.code(), 200);
        assert_eq!(observe(&h, &second, id).await, pending);
        assert_eq!(cancel(&h, &a, id).await.json()["reason"], "already_read");
        assert_eq!(
            observe(&h, &second, id).await,
            reported(&h, &pending, "refused")
        );
    }
}

#[tokio::test]
async fn manifest_reserves_only_the_missing_bytes_for_local_cancellation() {
    let (_pg, _url, h) = feed_hub("manifest_cap", &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let second = second_device(&h, &a).await;
    for (id, state) in [
        ("empty", None),
        ("other", Some("remote")),
        ("present", Some("local")),
    ] {
        let mut v = inline(id, &owner(&h, &a).await, &owner(&h, &b).await, &b, None);
        v["copy"]["intended_legs"] = json!(200);
        v["copy"]["push_selectors"] = json!({"to":[],"from":[]});
        let original = post(&h, &a, "/api/send", v).await["route_facts"].clone();
        let mut base = original.clone();
        if let Some(side) = state {
            let mut holder = h.hub_id.clone();
            if side == "remote" {
                holder = uuid::Uuid::new_v4().to_string();
                let mut remote = base["facts"][0].clone();
                remote["hub_id"] = json!(holder);
                base["facts"].as_array_mut().unwrap().push(remote);
            }
            base["outcomes"] = json!([{"hub_id":holder,"state":"pending"}]);
        }
        let mut full = reported(&h, &base, "cancelled");
        if state == Some("remote") {
            full["outcomes"]
                .as_array_mut()
                .unwrap()
                .insert(0, base["outcomes"][0].clone());
        }
        let room = encoded(&full) - encoded(&base);
        let before = journal(&h).await;
        let over = fill(base.clone(), LIMIT - room + 1);
        assert!(encoded(&over) <= LIMIT);
        assert_eq!(metadata::publish(&h, &a, id, &over).await.code(), 422);
        assert_eq!(journal(&h).await, before);
        assert_eq!(observe(&h, &second, id).await, original);
        let exact = fill(base, LIMIT - room);
        assert_eq!(metadata::publish(&h, &a, id, &exact).await.code(), 200);
        full["facts"] = exact["facts"].clone();
        assert_eq!(encoded(&full), LIMIT);
        assert_eq!(cancel(&h, &a, id).await.code(), 200);
        assert_eq!(observe(&h, &second, id).await, full);
        let pos = journal(&h).await;
        assert_eq!(metadata::publish(&h, &a, id, &full).await.code(), 200);
        assert_eq!(journal(&h).await, pos);
    }
}
