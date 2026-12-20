use super::*;
use std::process::{Command, Output};

fn cli(url: &str) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_orgtree-mailhub"));
    for (key, _) in std::env::vars_os() {
        if key
            .to_string_lossy()
            .to_ascii_uppercase()
            .starts_with("HUB_")
        {
            cmd.env_remove(key);
        }
    }
    cmd.args(["route-key", "list", "--json"])
        .env("HUB_DATABASE_URL", url)
        .env("HUB_LOG_VERBOSE", "1")
        .output()
        .expect("inspect route keys")
}

fn unavailable(url: &str) {
    let out = cli(url);
    assert!(!out.status.success() && out.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&out.stderr).trim()
            == "orgtree-mailhub: route key history unavailable"
    );
}

fn confirm(url: &str, expected: &Value) {
    let out = cli(url);
    assert!(out.status.success() && out.stderr.is_empty());
    let view: Value = serde_json::from_slice(&out.stdout).expect("one JSON document");
    assert_eq!(&view, expected);
}

#[tokio::test]
async fn key_listing_seed_denied_and_public_rotation_vectors() {
    // A temporary role belongs only in our own disposable cluster.
    assert!(
        std::env::var_os("HUB_TEST_DATABASE_URL").is_none(),
        "run this role fixture with HUB_TEST_PG only"
    );
    // Configuration failures must also keep their details out of diagnostics.
    unavailable("host=local.invalid password=synthetic");
    unavailable("invalid_field=synthetic");
    let pg = TestPg::start();
    let url = pg.fresh_db("inspect").await;
    let c = sql_client(&url).await;
    unavailable(&url);
    assert!(c
        .query_one("SELECT to_regclass('mailhub.hub_meta') IS NULL", &[])
        .await
        .unwrap()
        .get::<_, bool>(0));
    let cfg = mailhub::Config::from_vars(
        &[
            ("HUB_DATABASE_URL".to_owned(), url.clone()),
            ("HUB_NAME".to_owned(), "fixture".to_owned()),
        ]
        .into_iter()
        .collect(),
    )
    .unwrap();
    db::Db::new(&cfg).unwrap().migrate().await.unwrap();

    let password = token_hex16();
    assert!(password.bytes().all(|b| b.is_ascii_hexdigit()));
    c.batch_execute(&format!(
        "CREATE ROLE inspector LOGIN PASSWORD '{password}' NOSUPERUSER NOINHERIT;
        GRANT USAGE ON SCHEMA mailhub TO inspector;
        GRANT SELECT ON mailhub.route_key_listing TO inspector;"
    ))
    .await
    .unwrap();
    let local = url.split_once('@').unwrap().1;
    assert!(local.starts_with("127.0.0.1:"));
    let reader = format!("postgres://inspector:{password}@{local}");
    let restricted = sql_client(&reader).await;
    for sql in [
        "SELECT seed FROM route_signing LIMIT 0",
        "SELECT * FROM hub_meta LIMIT 0",
        "SELECT * FROM route_public_keys LIMIT 0",
    ] {
        let e = restricted
            .query(sql, &[])
            .await
            .expect_err("no base table access");
        assert_eq!(
            e.code(),
            Some(&tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE)
        );
    }
    unavailable(&reader);
    unavailable(&url);
    assert_eq!(
        c.query_one(
            "SELECT (SELECT count(*) FROM hub_meta WHERE k='hub_id') +
        (SELECT count(*) FROM route_signing) + (SELECT count(*) FROM route_public_keys)",
            &[]
        )
        .await
        .unwrap()
        .get::<_, i64>(0),
        0
    );

    let fixture: Value =
        serde_json::from_str(include_str!("../../../docs/route-key-comparison-v1.json")).unwrap();
    let wire: Value =
        serde_json::from_str(include_str!("../../../docs/routing-wire-v1.json")).unwrap();
    let rot = &wire["rotation"];
    let id = rot["input"][1].as_str().unwrap();
    let first = B64.decode(rot["public_key"].as_str().unwrap()).unwrap();
    let next = B64.decode(rot["input"][4].as_str().unwrap()).unwrap();
    let endorsement = B64.decode(rot["signature"].as_str().unwrap()).unwrap();
    c.execute(
        "INSERT INTO hub_meta(k,v) VALUES('hub_id',to_jsonb($1::text))",
        &[&id],
    )
    .await
    .unwrap();
    c.execute("INSERT INTO route_public_keys (hub_id,version,public_key,is_current) VALUES($1,'1',$2,true)",&[&id,&first]).await.unwrap();
    confirm(&reader, &fixture["initial"]);
    // CLI sees only the last committed public state, even mid-rotation.
    c.batch_execute("BEGIN; UPDATE route_public_keys SET is_current=false")
        .await
        .unwrap();
    c.execute(
        "INSERT INTO route_public_keys (hub_id,version,public_key,previous,endorsement,is_current)
        VALUES($1,'2',$2,'1',$3,true)",
        &[&id, &next, &endorsement],
    )
    .await
    .unwrap();
    confirm(&reader, &fixture["initial"]);
    c.batch_execute("COMMIT").await.unwrap();
    confirm(&reader, &fixture["rotated"]);
    for fault in [
        "UPDATE hub_meta SET v=to_jsonb('unrelated'::text) WHERE k='hub_id'",
        "UPDATE route_public_keys SET is_current=false",
        "UPDATE route_public_keys SET previous='3' WHERE version='2'",
        "UPDATE route_public_keys SET endorsement=set_byte(endorsement,0,0) WHERE version='2'",
        "DELETE FROM route_public_keys WHERE version='1'",
        "DROP INDEX route_one_current; UPDATE route_public_keys SET is_current=true",
    ] {
        c.batch_execute(&format!("BEGIN; {fault}; COMMIT"))
            .await
            .unwrap();
        unavailable(&reader);
        // Reconstruct the exact public fixture after each committed fault.
        c.batch_execute("DELETE FROM route_public_keys; CREATE UNIQUE INDEX IF NOT EXISTS route_one_current ON route_public_keys(hub_id) WHERE is_current").await.unwrap();
        c.execute(
            "UPDATE hub_meta SET v=to_jsonb($1::text) WHERE k='hub_id'",
            &[&id],
        )
        .await
        .unwrap();
        c.execute("INSERT INTO route_public_keys(hub_id,version,public_key,previous,endorsement,is_current)
            VALUES ($1,'1',$2,NULL,NULL,false),($1,'2',$3,'1',$4,true)",&[&id,&first,&next,&endorsement]).await.unwrap();
        confirm(&reader, &fixture["rotated"]);
    }
}
