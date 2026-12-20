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
        "DROP VIEW route_key_listing; DROP TABLE route_public_keys;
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
