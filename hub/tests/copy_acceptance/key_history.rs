use super::*;

#[tokio::test]
async fn key_history_atomic_creation_upgrade_and_mismatch() {
    let pg = TestPg::start();
    let url = pg.fresh_db("history").await;
    let data = std::env::temp_dir().join(format!("key-history-{}", token_hex16()));
    let cfg = mailhub::Config::from_vars(
        &[
            ("HUB_DATABASE_URL".to_owned(), url.clone()),
            ("HUB_DATA".to_owned(), data.to_str().unwrap().to_owned()),
            ("HUB_NAME".to_owned(), "fixture".to_owned()),
        ]
        .into_iter()
        .collect(),
    )
    .unwrap();
    let db = db::Db::new(&cfg).unwrap();
    db.migrate().await.unwrap();
    let c = sql_client(&url).await;
    c.batch_execute("ALTER TABLE route_public_keys ADD CONSTRAINT fault CHECK (false)")
        .await
        .unwrap();
    assert!(mailhub::server::prepare(cfg.clone()).await.is_err());
    assert_eq!(
        c.query_one("SELECT count(*) FROM route_signing", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        0
    );
    assert_eq!(
        c.query_one(
            "SELECT count(*) FROM hub_meta WHERE k='route_signer_initialized'",
            &[]
        )
        .await
        .unwrap()
        .get::<_, i64>(0),
        0
    );
    c.batch_execute("ALTER TABLE route_public_keys DROP CONSTRAINT fault")
        .await
        .unwrap();
    let h = mailhub::server::prepare(cfg.clone()).await.unwrap();
    let health = Call::new("GET", "/healthz").send(&h).await.json();
    let published = health["route_key"].clone();
    assert_eq!(published["version"], "1");
    drop(h);
    // Rebuild a populated pre-history schema, then migrate without starting a hub.
    c.batch_execute(
        "DROP TABLE reclaimed_blobs;
        ALTER TABLE attachments DROP COLUMN upload_owner, DROP COLUMN recipient_owner, DROP COLUMN verified_sha256, DROP COLUMN name_tainted;
        ALTER TABLE uploads DROP COLUMN upload_owner, DROP COLUMN name_tainted;
        DROP TABLE route_update_log, route_update_heads;
        ALTER TABLE messages DROP COLUMN copy_plan;
        DROP VIEW route_key_listing; DROP TABLE route_public_keys;
        DELETE FROM hub_meta WHERE k='route_signer_initialized';
        UPDATE hub_meta SET v=to_jsonb(32::bigint) WHERE k='schema_version'",
    )
    .await
    .unwrap();
    db.migrate().await.unwrap();
    let row = c
        .query_one(
            "SELECT hub_id,version,public_key,is_current FROM route_key_listing",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), health["hub_id"].as_str().unwrap());
    assert_eq!(row.get::<_, String>(1), "1");
    assert_eq!(
        B64.encode(row.get::<_, Vec<u8>>(2)),
        published["public_key"].as_str().unwrap()
    );
    assert!(row.get::<_, bool>(3));
    let h = mailhub::server::prepare(cfg.clone()).await.unwrap();
    assert_eq!(
        Call::new("GET", "/healthz").send(&h).await.json()["route_key"],
        published
    );
    drop(h);
    let marker: Value = c
        .query_one(
            "SELECT v FROM hub_meta WHERE k='route_signer_initialized'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(marker["hub_id"], health["hub_id"]);
    assert_eq!(marker["root"], sha256(&row.get::<_, Vec<u8>>(2)));
    c.execute("UPDATE hub_meta SET v=jsonb_set(v,'{hub_id}',to_jsonb($1::text)) WHERE k='route_signer_initialized'",
        &[&uuid::Uuid::new_v4().to_string()]).await.unwrap();
    assert!(mailhub::server::prepare(cfg.clone()).await.is_err());
    c.execute(
        "UPDATE hub_meta SET v=$1 WHERE k='route_signer_initialized'",
        &[&marker],
    )
    .await
    .unwrap();
    let other = ed25519_dalek::SigningKey::from_bytes(&[9; 32]).verifying_key();
    c.execute(
        "UPDATE route_public_keys SET public_key=$1",
        &[&other.as_bytes().as_slice()],
    )
    .await
    .unwrap();
    assert!(mailhub::server::prepare(cfg.clone()).await.is_err());
    c.execute("DELETE FROM route_public_keys", &[])
        .await
        .unwrap();
    assert!(mailhub::server::prepare(cfg).await.is_err());
    assert_eq!(
        c.query_one("SELECT count(*) FROM route_public_keys", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        0
    );
}

// Force independent partial restores. Never retain a fixture seed outside PostgreSQL.
#[tokio::test]
async fn key_history_missing_signer_never_reinitializes_signed_hub() {
    let pg = TestPg::start();
    for case in [
        "legacy_live",
        "legacy_cancel",
        "live",
        "cancel",
        "marker",
        "changed_uuid",
    ] {
        let url = pg.fresh_db(case).await;
        let data = std::env::temp_dir().join(format!("restore-{}", token_hex16()));
        let h = hub(&url, &data, &[]).await;
        let cfg = h.cfg.clone();
        let old_id = h.hub_id.clone();
        if case != "marker" && case != "changed_uuid" {
            let a = register(&h, "alice").await;
            let b = register(&h, "bob").await;
            let value = inline(
                "restore",
                &owner(&h, &a).await,
                &owner(&h, &b).await,
                &b,
                None,
            );
            post(&h, &a, "/api/send", value).await;
            if case.ends_with("cancel") {
                post(&h, &a, "/api/messages/restore/cancel", json!({})).await;
            }
        }
        drop(h);
        let c = sql_client(&url).await;
        let legacy = case.starts_with("legacy");
        c.batch_execute("DELETE FROM route_signing; DELETE FROM route_public_keys")
            .await
            .unwrap();
        if !matches!(case, "marker" | "changed_uuid") {
            // No marker either. Only the retained receipt can prevent a new key.
            c.batch_execute("DELETE FROM hub_meta WHERE k='route_signer_initialized'")
                .await
                .unwrap();
        }
        if legacy {
            c.batch_execute(
                "DROP TABLE reclaimed_blobs;
                ALTER TABLE attachments DROP COLUMN upload_owner, DROP COLUMN recipient_owner, DROP COLUMN verified_sha256, DROP COLUMN name_tainted;
                ALTER TABLE uploads DROP COLUMN upload_owner, DROP COLUMN name_tainted;
                DROP TABLE route_update_log, route_update_heads;
                ALTER TABLE messages DROP COLUMN copy_plan;
                DROP VIEW route_key_listing; DROP TABLE route_public_keys;
                UPDATE hub_meta SET v=to_jsonb(32::bigint) WHERE k='schema_version'",
            )
            .await
            .unwrap();
        }
        if case == "changed_uuid" {
            c.execute(
                "UPDATE hub_meta SET v=to_jsonb($1::text) WHERE k='hub_id'",
                &[&uuid::Uuid::new_v4().to_string()],
            )
            .await
            .unwrap();
        }
        assert!(
            mailhub::server::prepare(cfg.clone()).await.is_err(),
            "unexpected rekey of {case}"
        );
        assert!(
            mailhub::server::prepare(cfg).await.is_err(),
            "retry rekeyed {case}"
        );
        let state = c
            .query_one(
                "SELECT (SELECT count(*) FROM route_signing),
            (SELECT (v #>> '{}')::bigint FROM hub_meta WHERE k='schema_version'),
            (SELECT count(*) FROM messages WHERE copy_envelope IS NOT NULL),
            (SELECT count(*) FROM cancelled_messages WHERE route_facts IS NOT NULL),
            (SELECT v->>'hub_id' FROM hub_meta WHERE k='route_signer_initialized')",
                &[],
            )
            .await
            .unwrap();
        assert_eq!(state.get::<_, i64>(0), 0);
        assert_eq!(
            state.get::<_, i64>(1),
            if legacy { 32 } else { db::latest_schema() }
        );
        assert_eq!(state.get::<_, i64>(2), i64::from(case.ends_with("live")));
        assert_eq!(state.get::<_, i64>(3), i64::from(case.ends_with("cancel")));
        if legacy {
            assert!(c
                .query_one(
                    "SELECT to_regclass('mailhub.route_public_keys') IS NULL",
                    &[]
                )
                .await
                .unwrap()
                .get::<_, bool>(0));
        } else {
            assert_eq!(
                c.query_one("SELECT count(*) FROM route_public_keys", &[])
                    .await
                    .unwrap()
                    .get::<_, i64>(0),
                0
            );
        }
        let expected = matches!(case, "marker" | "changed_uuid").then_some(old_id);
        assert_eq!(state.get::<_, Option<String>>(4), expected);
    }
}
