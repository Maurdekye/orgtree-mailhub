//! Reconstruct schema 33 from a populated, disposable copy-test database.
//! Reopen the hub on the same PostgreSQL instance, without restarting PG.
use super::*;
use tokio_postgres::Client;

async fn identity(c: &Client) -> Value {
    // Never read the signing seed into the test process.
    c.query_one(
        "SELECT jsonb_build_object(
            'marker',(SELECT v FROM hub_meta WHERE k='route_signer_initialized'),
            'history',(SELECT jsonb_agg(to_jsonb(p) ORDER BY version) FROM route_key_listing p),
            'signer',(SELECT hub_id FROM route_signing))",
        &[],
    )
    .await
    .unwrap()
    .get(0)
}

async fn journal(c: &Client) -> Value {
    c.query_one(
        "SELECT jsonb_build_array(
            (SELECT jsonb_agg(to_jsonb(h) ORDER BY owner) FROM route_update_heads h),
            (SELECT jsonb_agg(to_jsonb(l) ORDER BY owner,seq) FROM route_update_log l))",
        &[],
    )
    .await
    .unwrap()
    .get(0)
}

async fn poll(h: &Arc<Hub>, sender: &Id, cursor: &Value) -> Value {
    post(
        h,
        sender,
        "/api/poll?wait=0",
        json!({"route_updates":{(sender.0.clone()):cursor}}),
    )
    .await["route_updates"][&sender.0]
        .clone()
}

#[tokio::test]
async fn populated_33_upgrade_keeps_identity_facts_and_replays_34_outcomes() {
    assert!(std::env::var_os("HUB_TEST_DATABASE_URL").is_none());
    let (_pg, url, h) = feed_hub("composed", &[]).await;
    let cfg = h.cfg.clone();
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let second = second_device(&h, &a).await;
    let from = owner(&h, &a).await;
    let to = owner(&h, &b).await;
    let mut live = inline("live", &from, &to, &b, None);
    live["copy"]["generation"] = json!("17");
    let mut multi = inline("partial", &from, &to, &b, None);
    multi["copy"]["intended_legs"] = json!(2);
    multi["copy"]["push_selectors"] = json!({"to":[],"from":[]});
    let mut read = post(&h, &a, "/api/send", live.clone()).await["route_facts"].clone();
    let mut partial = post(&h, &a, "/api/send", multi.clone()).await["route_facts"].clone();
    let mut gone = post(&h, &a, "/api/send", inline("gone", &from, &to, &b, None)).await
        ["route_facts"]
        .clone();
    assert_eq!(
        post(&h, &a, "/api/messages/gone/cancel", json!({})).await["cancelled"],
        true
    );
    gone["outcomes"] = json!([{"hub_id":h.hub_id,"state":"cancelled"}]);
    assert_eq!(
        post(
            &h,
            &b,
            "/api/receipts",
            json!({"receipts":[{"id":"live","state":"read","at":SENT}]})
        )
        .await["recorded"],
        1
    );
    let history = Call::new("GET", "/healthz").send(&h).await.json()["route_keys"].clone();
    assert_eq!(history.as_array().unwrap().len(), 1);
    let c = sql_client(&url).await;
    let original = identity(&c).await;
    assert_eq!(original["marker"]["hub_id"], h.hub_id);
    assert_eq!(original["signer"], h.hub_id);
    assert_eq!(original["history"][0]["is_current"], true);
    drop(h);
    c.batch_execute(
        "BEGIN;
        DROP TABLE reclaimed_blobs;
        ALTER TABLE attachments DROP COLUMN upload_owner, DROP COLUMN recipient_owner, DROP COLUMN verified_sha256, DROP COLUMN name_tainted;
        ALTER TABLE uploads DROP COLUMN upload_owner, DROP COLUMN name_tainted;
        DROP TABLE route_update_log, route_update_heads;
        ALTER TABLE messages DROP COLUMN copy_plan;
        UPDATE hub_meta SET v=to_jsonb(33::bigint) WHERE k='schema_version';
        COMMIT;",
    )
    .await
    .unwrap();
    assert!(c
        .query_one(
            "SELECT v='33'::jsonb AND to_regclass('mailhub.route_update_heads') IS NULL
        FROM hub_meta WHERE k='schema_version'",
            &[]
        )
        .await
        .unwrap()
        .get::<_, bool>(0));

    let h = mailhub::server::prepare(cfg.clone()).await.unwrap();
    assert_eq!(identity(&c).await, original);
    assert_eq!(
        Call::new("GET", "/healthz").send(&h).await.json()["route_keys"],
        history
    );
    let state: Value = c
        .query_one(
            "SELECT jsonb_build_array(
        (SELECT v FROM hub_meta WHERE k='schema_version'),
        (SELECT copy_plan FROM messages WHERE id='live'),
        (SELECT copy_plan FROM messages WHERE id='partial'),
        (SELECT read_at FROM messages WHERE id='live'))",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(state, json!([db::latest_schema(), ["17", 1], null, SENT]));
    for (id, expected) in [("live", &read), ("partial", &partial), ("gone", &gone)] {
        assert_eq!(
            &routes(&h, id, second()).await.json()["route_facts"],
            expected
        );
    }
    assert_eq!(routes(&h, "gone", credentials(&b)).await.code(), 404);
    let replay = post(&h, &a, "/api/send", live.clone()).await;
    assert_eq!(replay["duplicate"], true);
    assert_eq!(replay["route_facts"], read);
    // An unsealed schema 33 copy never recorded its original leg count.
    assert_eq!(send_copy(&h, &a, multi).await.code(), 409);
    assert_eq!(journal(&c).await, json!([null, null]));

    let start = poll(&h, &a, &json!("")).await;
    assert_eq!(start["reset"], true);
    let refusal = Call::new("POST", "/api/messages/live/cancel")
        .auth(credentials(&a))
        .send(&h)
        .await;
    assert_eq!(refusal.code(), 409);
    assert_eq!(refusal.json()["reason"], "already_read");
    read["outcomes"] = json!([{"hub_id":h.hub_id,"state":"refused"}]);
    assert_eq!(
        post(&h, &a, "/api/messages/partial/cancel", json!({})).await["cancelled"],
        true
    );
    partial["outcomes"] = json!([{"hub_id":h.hub_id,"state":"cancelled"}]);
    let saved = journal(&c).await;
    assert_eq!(saved[0].as_array().unwrap().len(), 2);
    assert_eq!(saved[1].as_array().unwrap().len(), 4);
    drop(h);

    // Same process: replay an existing cursor. A process restart would
    // reset the private cursor and recover through the owner-scoped GET.
    let h = mailhub::server::prepare(cfg.clone()).await.unwrap();
    assert_eq!(identity(&c).await, original);
    assert_eq!(journal(&c).await, saved);
    let page = poll(&h, &a, &start["cursor"]).await;
    assert_eq!(page["reset"], false);
    assert_eq!(
        page["changes"],
        json!([
            {"id":"live","route_facts":read},{"id":"partial","route_facts":partial}
        ])
    );
    assert_eq!(
        routes(&h, "partial", second()).await.json()["route_facts"],
        partial
    );
    assert_eq!(routes(&h, "partial", credentials(&b)).await.code(), 404);
    assert_eq!(send_copy(&h, &a, live).await.json()["route_facts"], read);
    assert_eq!(metadata::publish(&h, &a, "live", &read).await.code(), 200);
    assert_eq!(
        metadata::publish(&h, &a, "partial", &partial).await.code(),
        200
    );
    assert_eq!(journal(&c).await, saved);
    drop(h);

    // A public listing alone cannot establish that the signer was restored.
    assert_eq!(
        c.execute("DELETE FROM route_signing", &[]).await.unwrap(),
        1
    );
    let public_only = identity(&c).await;
    assert_eq!(public_only["history"], original["history"]);
    assert!(mailhub::server::prepare(cfg).await.is_err());
    assert_eq!(identity(&c).await, public_only);
    assert_eq!(journal(&c).await, saved);
}

#[tokio::test]
async fn journal_alone_prevents_signer_reinitialization_after_partial_restore() {
    assert!(std::env::var_os("HUB_TEST_DATABASE_URL").is_none());
    let (_pg, url, h) = feed_hub("journalrestore", &[]).await;
    let cfg = h.cfg.clone();
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    let v = inline(
        "expired",
        &owner(&h, &a).await,
        &owner(&h, &b).await,
        &b,
        None,
    );
    post(&h, &a, "/api/send", v).await;
    post(&h, &a, "/api/messages/expired/cancel", json!({})).await;
    drop(h);
    let c = sql_client(&url).await;
    c.batch_execute(
        "BEGIN;
        DELETE FROM cancelled_messages WHERE id='expired';
        DELETE FROM route_signing;
        DELETE FROM route_public_keys;
        DELETE FROM hub_meta WHERE k='route_signer_initialized';
        COMMIT;",
    )
    .await
    .unwrap();
    assert!(c
        .query_one(
            "SELECT NOT EXISTS(SELECT 1 FROM messages)
        AND NOT EXISTS(SELECT 1 FROM cancelled_messages)",
            &[]
        )
        .await
        .unwrap()
        .get::<_, bool>(0));
    for heads_only in [false, true] {
        if heads_only {
            assert_eq!(
                c.execute("DELETE FROM route_update_log", &[])
                    .await
                    .unwrap(),
                4
            );
        }
        let saved = journal(&c).await;
        assert_eq!(saved[0].as_array().unwrap().len(), 2);
        let before = identity(&c).await;
        assert_eq!(before, json!({"marker":null,"history":null,"signer":null}));
        assert!(mailhub::server::prepare(cfg.clone()).await.is_err());
        assert_eq!(identity(&c).await, before);
        assert_eq!(journal(&c).await, saved);
    }
}
