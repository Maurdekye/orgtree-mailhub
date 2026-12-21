//! Isolated PostgreSQL 18 controls for Account Observation Slice A:
//! migration `0036_account_incarnation.sql` (schema 35 -> 36), populated
//! backfill, unique/NOT NULL/CHECK enforcement, BEFORE UPDATE immutability
//! trigger, idempotent constraint reconstruction when the column already
//! exists, fail-closed migration on corrupt pre-existing rows, and
//! `import-sqlite --merge` incarnation preservation.
//!
//! Strictly ignored by default; runs ONLY against a disposable isolated PG18
//! cluster (`HUB_TEST_PG=<folder> HUB_TEST_PG_ISOLATED=1`).

mod support;

use std::collections::{BTreeSet, HashMap};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};

use mailhub::db::{self, Db};
use mailhub::{import, Config};
use support::{sha256_hex, sql_client, token_hex16, TestPg};

const MIGRATION_0036_SQL: &str = include_str!("../migrations/0036_account_incarnation.sql");

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn create(prefix: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("{prefix}-{}", token_hex16()));
        std::fs::create_dir_all(&dir).expect("create temp fixture dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn require_isolated_pg() {
    assert_eq!(
        std::env::var_os("HUB_TEST_PG_ISOLATED").as_deref(),
        Some(OsStr::new("1")),
        "Slice A PG18 controls require HUB_TEST_PG_ISOLATED=1"
    );
    assert!(
        std::env::var_os("HUB_TEST_DATABASE_URL").is_none(),
        "Slice A PG18 controls refuse shared HUB_TEST_DATABASE_URL"
    );
    assert!(
        std::env::var_os("HUB_TEST_PG").is_some(),
        "Slice A PG18 controls require disposable HUB_TEST_PG"
    );
}

fn db_for_url(url: &str, data: &Path) -> Db {
    let vars: HashMap<String, String> = [
        ("HUB_DATABASE_URL", url),
        ("HUB_DATA", data.to_str().unwrap()),
        ("HUB_DB_POOL", "4"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    let cfg = Config::from_vars(&vars).expect("test config");
    Db::new(&cfg).expect("test db pool")
}

fn is_canonical_uuid_v4(s: &str) -> bool {
    if s.len() != 36 || !s.is_ascii() {
        return false;
    }
    let b = s.as_bytes();
    b[8] == b'-'
        && b[13] == b'-'
        && b[18] == b'-'
        && b[23] == b'-'
        && b[14] == b'4'
        && matches!(b[19], b'8' | b'9' | b'a' | b'b')
        && matches!(
            uuid::Uuid::parse_str(s),
            Ok(parsed) if !parsed.is_nil() && parsed.to_string() == s
        )
}

fn pg_sqlstate(err: &tokio_postgres::Error) -> Option<&str> {
    err.code().map(|s| s.code())
}

fn anyhow_pg_sqlstate(err: &anyhow::Error) -> Option<&str> {
    err.chain()
        .find_map(|cause| cause.downcast_ref::<tokio_postgres::Error>())
        .and_then(pg_sqlstate)
}

async fn downgrade_36_to_35(sql: &tokio_postgres::Client) {
    sql.batch_execute(
        "BEGIN;
         DROP TRIGGER IF EXISTS identities_immutable_incarnation ON mailhub.identities;
         DROP FUNCTION IF EXISTS mailhub.guard_identities_incarnation();
         DROP INDEX IF EXISTS mailhub.identities_account_incarnation_uidx;
         ALTER TABLE mailhub.identities DROP COLUMN IF EXISTS account_incarnation;
         UPDATE mailhub.hub_meta SET v = to_jsonb(35::bigint) WHERE k = 'schema_version';
         COMMIT;",
    )
    .await
    .expect("downgrade fresh schema 36 fixture to schema 35");
}

async fn schema_version(sql: &tokio_postgres::Client) -> i64 {
    sql.query_one(
        "SELECT (v #>> '{}')::bigint FROM mailhub.hub_meta WHERE k = 'schema_version'",
        &[],
    )
    .await
    .expect("read schema_version")
    .get(0)
}

#[tokio::test]
#[ignore = "requires HUB_TEST_PG_ISOLATED=1"]
async fn populated_upgrade_35_to_36_backfills_unique_immutable_incarnations() {
    require_isolated_pg();
    let pg = TestPg::start();
    let url = pg.fresh_db("obs_a_backfill").await;
    let data = TempDirGuard::create("orgtree-obs-a-backfill");
    let db = db_for_url(&url, data.path());

    assert_eq!(db::latest_schema(), 36);
    assert_eq!(db.migrate().await.unwrap(), 36);

    let sql = sql_client(&url).await;
    downgrade_36_to_35(&sql).await;
    assert_eq!(schema_version(&sql).await, 35);

    // Populate three schema-35 identities before upgrading to schema 36.
    let rows = [
        ("alpha.a1", sha256_hex("secret-alpha")),
        ("beta.b2", sha256_hex("secret-beta")),
        ("gamma.c3", sha256_hex("secret-gamma")),
    ];
    for (slug, fp) in &rows {
        sql.execute(
            "INSERT INTO mailhub.identities (slug, fingerprint, org_name, username, blurb, kind, registered_at)
             VALUES ($1, $2, 'Org', 'user', '', 'agent/org', now())",
            &[slug, fp],
        )
        .await
        .unwrap();
    }

    assert_eq!(db.migrate().await.unwrap(), 36);
    assert_eq!(schema_version(&sql).await, 36);

    let mut seen = BTreeSet::new();
    let mut alpha_inc = String::new();
    for (slug, _) in &rows {
        let inc: String = sql
            .query_one(
                "SELECT account_incarnation FROM mailhub.identities WHERE slug = $1",
                &[slug],
            )
            .await
            .unwrap()
            .get(0);
        assert!(
            is_canonical_uuid_v4(&inc),
            "backfilled incarnation is not canonical UUIDv4: {inc}"
        );
        assert!(
            seen.insert(inc.clone()),
            "duplicate backfilled incarnation: {inc}"
        );
        if *slug == "alpha.a1" {
            alpha_inc = inc;
        }
    }
    assert_eq!(seen.len(), 3);

    // CHECK rejects nil, v1, v7, wrong variant, uppercase, and trailing newline (23514).
    let valid_v4_nl = format!("{}\n", uuid::Uuid::new_v4());
    let invalid_incarnations = [
        "00000000-0000-0000-0000-000000000000",
        "11111111-1111-1111-8111-111111111111",
        "01945000-0000-7000-8000-000000000001",
        "11111111-1111-4111-c111-111111111111",
        "11111111-1111-4111-8111-11111111111A",
        valid_v4_nl.as_str(),
    ];
    for (idx, bad) in invalid_incarnations.iter().enumerate() {
        let slug = format!("bad.chk.{idx}");
        let fp = sha256_hex(&slug);
        let err = sql
            .execute(
                "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
                 VALUES ($1, $2, now(), $3)",
                &[&slug, &fp, bad],
            )
            .await
            .unwrap_err();
        assert_eq!(
            pg_sqlstate(&err),
            Some("23514"),
            "expected CHECK violation 23514 for {bad:?}, got {err}"
        );
    }

    // NOT NULL rejects NULL (23502).
    let null_fp = sha256_hex("bad.null");
    let err_null = sql
        .execute(
            "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
             VALUES ('bad.null', $1, now(), NULL)",
            &[&null_fp],
        )
        .await
        .unwrap_err();
    assert_eq!(pg_sqlstate(&err_null), Some("23502"));

    // UNIQUE rejects colliding incarnation (23505).
    let dup_fp = sha256_hex("bad.dup");
    let err_dup = sql
        .execute(
            "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
             VALUES ('bad.dup', $1, now(), $2)",
            &[&dup_fp, &alpha_inc],
        )
        .await
        .unwrap_err();
    assert_eq!(pg_sqlstate(&err_dup), Some("23505"));

    // BEFORE UPDATE immutability trigger rejects mutating account_incarnation or fingerprint (23001).
    let other_v4 = uuid::Uuid::new_v4().to_string();
    let err_upd_inc = sql
        .execute(
            "UPDATE mailhub.identities SET account_incarnation = $1 WHERE slug = 'alpha.a1'",
            &[&other_v4],
        )
        .await
        .unwrap_err();
    assert_eq!(pg_sqlstate(&err_upd_inc), Some("23001"));

    let other_fp = sha256_hex("other-secret");
    let err_upd_fp = sql
        .execute(
            "UPDATE mailhub.identities SET fingerprint = $1 WHERE slug = 'alpha.a1'",
            &[&other_fp],
        )
        .await
        .unwrap_err();
    assert_eq!(pg_sqlstate(&err_upd_fp), Some("23001"));

    // Benign metadata/status/key-rotation updates succeed and preserve account_incarnation.
    let updated = sql
        .execute(
            "UPDATE mailhub.identities
                SET org_name = 'Renamed',
                    last_seen = now(),
                    active_at = now(),
                    status = 'busy',
                    key_version = 1,
                    shared_key_enabled = false,
                    roster_seq = nextval('mailhub.roster_seq')
              WHERE slug = 'alpha.a1'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(updated, 1);
    let kept_inc: String = sql
        .query_one(
            "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'alpha.a1'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(kept_inc, alpha_inc);

    // Delete + re-insert with identical slug and secret mints a strictly distinct UUIDv4.
    assert_eq!(
        sql.execute(
            "DELETE FROM mailhub.identities WHERE slug = 'alpha.a1'",
            &[]
        )
        .await
        .unwrap(),
        1
    );
    sql.execute(
        "INSERT INTO mailhub.identities (slug, fingerprint, org_name, username, blurb, kind, registered_at)
         VALUES ($1, $2, 'Org', 'user', '', 'agent/org', now())",
        &[&rows[0].0, &rows[0].1],
    )
    .await
    .unwrap();
    let recreated_inc: String = sql
        .query_one(
            "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'alpha.a1'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(is_canonical_uuid_v4(&recreated_inc));
    assert_ne!(recreated_inc, alpha_inc);

    drop(sql);
    drop(db);
    drop(pg);
}

#[tokio::test]
#[ignore = "requires HUB_TEST_PG_ISOLATED=1"]
async fn idempotent_0036_reconstructs_missing_constraints_when_column_exists() {
    require_isolated_pg();
    let pg = TestPg::start();
    let url = pg.fresh_db("obs_a_idemp").await;
    let data = TempDirGuard::create("orgtree-obs-a-idemp");
    let db = db_for_url(&url, data.path());

    assert_eq!(db.migrate().await.unwrap(), 36);
    let sql = sql_client(&url).await;
    downgrade_36_to_35(&sql).await;

    // Pre-existing unconstrained nullable TEXT column + non-unique index with matching name.
    sql.batch_execute(
        "ALTER TABLE mailhub.identities ADD COLUMN account_incarnation TEXT;
         CREATE INDEX identities_account_incarnation_uidx ON mailhub.identities (account_incarnation);",
    )
    .await
    .unwrap();

    let inc_one = uuid::Uuid::new_v4().to_string();
    let inc_two = uuid::Uuid::new_v4().to_string();
    let fp_one = sha256_hex("pre-one");
    let fp_two = sha256_hex("pre-two");
    sql.execute(
        "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
         VALUES ('pre.one', $1, now(), $2), ('pre.two', $3, now(), $4)",
        &[&fp_one, &inc_one, &fp_two, &inc_two],
    )
    .await
    .unwrap();

    // Migration 0036 must normalize collation/default/NOT NULL, replace index with UNIQUE,
    // reconstruct and validate CHECK, and install the BEFORE UPDATE trigger.
    assert_eq!(db.migrate().await.unwrap(), 36);
    assert_eq!(schema_version(&sql).await, 36);

    let got_one: String = sql
        .query_one(
            "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'pre.one'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let got_two: String = sql
        .query_one(
            "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'pre.two'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(got_one, inc_one);
    assert_eq!(got_two, inc_two);

    // Inspect pg_catalog directly to confirm every reconstructed guard exists and is validated.
    let catalog = sql
        .query_one(
            "SELECT
                a.attnotnull,
                col.collname::text,
                EXISTS (
                    SELECT 1 FROM pg_catalog.pg_index ix
                    JOIN pg_catalog.pg_class ic ON ic.oid = ix.indexrelid
                    JOIN pg_catalog.pg_namespace in_ns ON in_ns.oid = ic.relnamespace
                    WHERE in_ns.nspname = 'mailhub'
                      AND ic.relname = 'identities_account_incarnation_uidx'
                      AND ix.indrelid = c.oid
                      AND ix.indisunique
                ),
                EXISTS (
                    SELECT 1 FROM pg_catalog.pg_constraint con
                    WHERE con.conrelid = c.oid
                      AND con.conname = 'identities_account_incarnation_uuid4_chk'
                      AND con.contype = 'c'
                      AND con.convalidated
                ),
                EXISTS (
                    SELECT 1 FROM pg_catalog.pg_trigger tr
                    WHERE tr.tgrelid = c.oid
                      AND tr.tgname = 'identities_immutable_incarnation'
                      AND NOT tr.tgisinternal
                )
             FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attname = 'account_incarnation'
             JOIN pg_catalog.pg_collation col ON col.oid = a.attcollation
             WHERE n.nspname = 'mailhub' AND c.relname = 'identities'",
            &[],
        )
        .await
        .unwrap();
    assert!(catalog.get::<_, bool>(0), "NOT NULL not reconstructed");
    assert_eq!(catalog.get::<_, String>(1), "C");
    assert!(catalog.get::<_, bool>(2), "UNIQUE index not reconstructed");
    assert!(
        catalog.get::<_, bool>(3),
        "validated CHECK not reconstructed"
    );
    assert!(catalog.get::<_, bool>(4), "immutability trigger missing");

    // Reconstructed DEFAULT mints a fresh distinct UUIDv4 when omitted.
    let fp_three = sha256_hex("pre-three");
    sql.execute(
        "INSERT INTO mailhub.identities (slug, fingerprint, registered_at)
         VALUES ('pre.three', $1, now())",
        &[&fp_three],
    )
    .await
    .unwrap();
    let got_three: String = sql
        .query_one(
            "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'pre.three'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(is_canonical_uuid_v4(&got_three));
    assert_ne!(got_three, inc_one);
    assert_ne!(got_three, inc_two);

    // Re-running raw 0036 SQL a second time is strictly idempotent and preserves values.
    sql.batch_execute(MIGRATION_0036_SQL).await.unwrap();
    let after_rerun: String = sql
        .query_one(
            "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'pre.one'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(after_rerun, inc_one);

    // Reconstructed CHECK, UNIQUE, and trigger actively reject violations.
    let bad_fp = sha256_hex("bad-v1");
    assert_eq!(
        pg_sqlstate(
            &sql.execute(
                "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
                 VALUES ('bad.v1', $1, now(), '11111111-1111-1111-8111-111111111111')",
                &[&bad_fp],
            )
            .await
            .unwrap_err()
        ),
        Some("23514")
    );
    assert_eq!(
        pg_sqlstate(
            &sql.execute(
                "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
                 VALUES ('bad.dup', $1, now(), $2)",
                &[&bad_fp, &inc_one],
            )
            .await
            .unwrap_err()
        ),
        Some("23505")
    );
    let fresh_v4 = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        pg_sqlstate(
            &sql.execute(
                "UPDATE mailhub.identities SET account_incarnation = $1 WHERE slug = 'pre.one'",
                &[&fresh_v4],
            )
            .await
            .unwrap_err()
        ),
        Some("23001")
    );

    drop(sql);
    drop(db);
    drop(pg);
}

#[tokio::test]
#[ignore = "requires HUB_TEST_PG_ISOLATED=1"]
async fn preexisting_column_invalid_or_duplicate_rows_fail_closed_at_35() {
    require_isolated_pg();
    let pg = TestPg::start();
    let url = pg.fresh_db("obs_a_failclosed").await;
    let data = TempDirGuard::create("orgtree-obs-a-failclosed");
    let db = db_for_url(&url, data.path());

    assert_eq!(db.migrate().await.unwrap(), 36);
    let sql = sql_client(&url).await;
    downgrade_36_to_35(&sql).await;

    sql.batch_execute("ALTER TABLE mailhub.identities ADD COLUMN account_incarnation TEXT;")
        .await
        .unwrap();

    // Case 1: Pre-existing non-v4 UUID fails closed on CHECK reconstruction (23514).
    let fp1 = sha256_hex("fc-one");
    sql.execute(
        "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
         VALUES ('fc.one', $1, now(), '11111111-1111-1111-8111-111111111111')",
        &[&fp1],
    )
    .await
    .unwrap();
    let err_v1 = db.migrate().await.unwrap_err();
    assert_eq!(anyhow_pg_sqlstate(&err_v1), Some("23514"));
    assert_eq!(schema_version(&sql).await, 35);

    // Case 2: Pre-existing duplicate valid UUIDv4 fails closed on UNIQUE index (23505).
    let shared_v4 = uuid::Uuid::new_v4().to_string();
    let fp2 = sha256_hex("fc-two");
    sql.execute(
        "UPDATE mailhub.identities SET account_incarnation = $1 WHERE slug = 'fc.one'",
        &[&shared_v4],
    )
    .await
    .unwrap();
    sql.execute(
        "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
         VALUES ('fc.two', $1, now(), $2)",
        &[&fp2, &shared_v4],
    )
    .await
    .unwrap();
    let err_dup = db.migrate().await.unwrap_err();
    assert_eq!(anyhow_pg_sqlstate(&err_dup), Some("23505"));
    assert_eq!(schema_version(&sql).await, 35);

    // Case 3: Pre-existing NULL fails closed on NOT NULL (23502).
    sql.execute(
        "UPDATE mailhub.identities SET account_incarnation = NULL WHERE slug = 'fc.two'",
        &[],
    )
    .await
    .unwrap();
    let err_null = db.migrate().await.unwrap_err();
    assert_eq!(anyhow_pg_sqlstate(&err_null), Some("23502"));
    assert_eq!(schema_version(&sql).await, 35);

    // Case 4: Repairing the second row to a distinct valid UUIDv4 lets migration succeed.
    let second_v4 = uuid::Uuid::new_v4().to_string();
    sql.execute(
        "UPDATE mailhub.identities SET account_incarnation = $1 WHERE slug = 'fc.two'",
        &[&second_v4],
    )
    .await
    .unwrap();
    assert_eq!(db.migrate().await.unwrap(), 36);
    assert_eq!(schema_version(&sql).await, 36);

    drop(sql);
    drop(db);
    drop(pg);
}

#[tokio::test]
#[ignore = "requires HUB_TEST_PG_ISOLATED=1"]
async fn import_sqlite_merge_preserves_existing_and_mints_new_incarnations() {
    require_isolated_pg();
    let pg = TestPg::start();
    let url = pg.fresh_db("obs_a_merge").await;
    let work = TempDirGuard::create("orgtree-obs-a-merge");
    let v1_dir = work.path().join("v1");
    let blobs_dir = work.path().join("v2_blobs");
    std::fs::create_dir_all(&v1_dir).unwrap();
    std::fs::create_dir_all(&blobs_dir).unwrap();
    let sqlite_path = v1_dir.join("hub.sqlite3");

    let db = db_for_url(&url, work.path());
    assert_eq!(db.migrate().await.unwrap(), 36);

    let sql = sql_client(&url).await;
    let keep_fp = sha256_hex("keep-existing-secret");
    sql.execute(
        "INSERT INTO mailhub.identities (slug, fingerprint, org_name, username, blurb, kind, registered_at)
         VALUES ('keep.one', $1, 'Existing Org', 'keep', '', 'agent/org', now())",
        &[&keep_fp],
    )
    .await
    .unwrap();
    let keep_inc: String = sql
        .query_one(
            "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'keep.one'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(is_canonical_uuid_v4(&keep_inc));

    // Build minimal v1 SQLite store containing one colliding slug and one new slug.
    let fresh_fp = sha256_hex("fresh-imported-secret");
    let colliding_sqlite_fp = sha256_hex("different-sqlite-secret");
    {
        let con = rusqlite::Connection::open(&sqlite_path).unwrap();
        con.execute_batch(
            "CREATE TABLE orgs (
                slug TEXT PRIMARY KEY,
                fingerprint TEXT NOT NULL,
                org_name TEXT NOT NULL,
                username TEXT NOT NULL,
                blurb TEXT NOT NULL,
                registered_at TEXT NOT NULL,
                last_seen TEXT,
                kind TEXT NOT NULL
            );
            CREATE TABLE attachments (
                id TEXT PRIMARY KEY,
                owner_slug TEXT NOT NULL,
                name TEXT NOT NULL,
                bytes INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                message_id TEXT
            );
            CREATE TABLE messages (
                id TEXT PRIMARY KEY,
                from_slug TEXT NOT NULL,
                to_slug TEXT NOT NULL,
                body TEXT NOT NULL,
                kind TEXT,
                thread_id TEXT,
                sent_at TEXT,
                received_at TEXT NOT NULL,
                state TEXT,
                fetched_at TEXT,
                delivered_at TEXT,
                read_at TEXT,
                receipts_pushed INTEGER,
                attachments TEXT
            );",
        )
        .unwrap();
        con.execute(
            "INSERT INTO orgs (slug, fingerprint, org_name, username, blurb, registered_at, last_seen, kind)
             VALUES (?1, ?2, 'SQLite Collide', 'keep', '', '2026-10-08T12:00:00.000Z', NULL, 'org')",
            rusqlite::params!["keep.one", colliding_sqlite_fp],
        )
        .unwrap();
        con.execute(
            "INSERT INTO orgs (slug, fingerprint, org_name, username, blurb, registered_at, last_seen, kind)
             VALUES (?1, ?2, 'Fresh Imported', 'fresh', '', '2026-10-08T12:00:00.000Z', NULL, 'org')",
            rusqlite::params!["fresh.two", fresh_fp],
        )
        .unwrap();
    }

    let report = import::import(&db, &sqlite_path, &blobs_dir, import::Mode::Merge)
        .await
        .expect("import-sqlite --merge on schema 36");
    assert_eq!(report.json["mode"], "merge");
    assert_eq!(report.json["orgs"], 1);
    assert_eq!(report.json["skipped_existing"], 1);

    let keep_row = sql
        .query_one(
            "SELECT fingerprint, account_incarnation FROM mailhub.identities WHERE slug = 'keep.one'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(keep_row.get::<_, String>(0), keep_fp);
    assert_eq!(keep_row.get::<_, String>(1), keep_inc);

    let fresh_row = sql
        .query_one(
            "SELECT fingerprint, kind, account_incarnation FROM mailhub.identities WHERE slug = 'fresh.two'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(fresh_row.get::<_, String>(0), fresh_fp);
    assert_eq!(fresh_row.get::<_, String>(1), "agent/org");
    let fresh_inc: String = fresh_row.get(2);
    assert!(is_canonical_uuid_v4(&fresh_inc));
    assert_ne!(fresh_inc, keep_inc);

    drop(sql);
    drop(db);
    drop(pg);
}
