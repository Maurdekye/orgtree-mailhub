//! Isolated PostgreSQL 18 controls for Account Observation Slice A:
//! migration `0036_account_incarnation.sql` (schema 35 -> 36), populated
//! backfill, unique/NOT NULL/CHECK enforcement, predicate-filtered BEFORE
//! UPDATE immutability trigger (`account_incarnation`, `fingerprint`, `slug`),
//! idempotent constraint/default/type reconstruction when the column already
//! exists (both standalone index and constraint-backed UUID shapes),
//! fail-closed migration on corrupt pre-existing rows, and multi-row
//! `import-sqlite --merge` incarnation preservation/minting.
//!
//! Strictly ignored by default; runs ONLY against an owned disposable isolated
//! PG18 cluster (`HUB_TEST_PG=<abs-folder> HUB_TEST_PG_ISOLATED=1`) with clean
//! DB environment and mandatory outer Job containment.

mod support;

use std::collections::{BTreeSet, HashMap};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use mailhub::db::{self, Db};
use mailhub::{import, Config};
use support::{replace_db, sha256_hex, TestPg};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_postgres::{Client, NoTls};

const MIGRATION_0036_SQL: &str = include_str!("../migrations/0036_account_incarnation.sql");
const SHORT: Duration = Duration::from_secs(10);
const MIGRATE_TIMEOUT: Duration = Duration::from_secs(30);
const SETUP_TIMEOUT: Duration = Duration::from_secs(135);
const CASE_TIMEOUT: Duration = Duration::from_secs(75);

fn is_reparse_or_symlink(meta: &fs::Metadata) -> bool {
    if meta.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        if (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return true;
        }
    }
    false
}

struct TempDirGuard {
    base_canon: PathBuf,
    raw: PathBuf,
    canon: PathBuf,
    cleaned: bool,
}

impl TempDirGuard {
    fn create(prefix: &str) -> Self {
        let base_raw = env::temp_dir();
        assert!(base_raw.is_absolute(), "temp_dir must be absolute");
        let base_canon = base_raw.canonicalize().expect("canonical temp base dir");
        let name = format!("{prefix}-{}", uuid::Uuid::new_v4().simple());
        let raw = base_raw.join(&name);
        fs::create_dir(&raw).expect("exclusive temp fixture dir");
        let meta = fs::symlink_metadata(&raw).expect("temp dir metadata");
        assert!(
            !is_reparse_or_symlink(&meta) && meta.file_type().is_dir(),
            "temp fixture dir must be a plain directory"
        );
        let canon = raw.canonicalize().expect("canonical temp fixture dir");
        assert_eq!(canon.parent(), Some(base_canon.as_path()));
        assert_eq!(canon, base_canon.join(&name));
        assert!(
            fs::read_dir(&canon)
                .expect("read new temp dir")
                .next()
                .is_none(),
            "new temp fixture dir must start empty"
        );
        Self {
            base_canon,
            raw,
            canon,
            cleaned: false,
        }
    }

    fn path(&self) -> &Path {
        &self.raw
    }

    fn verify_owned(&self) -> bool {
        let Ok(meta) = fs::symlink_metadata(&self.raw) else {
            return false;
        };
        if is_reparse_or_symlink(&meta) || !meta.file_type().is_dir() {
            return false;
        }
        let Ok(canon) = self.raw.canonicalize() else {
            return false;
        };
        canon == self.canon && canon.parent() == Some(self.base_canon.as_path())
    }

    fn cleanup_inner(&mut self) -> Result<(), String> {
        if self.cleaned {
            return Ok(());
        }
        self.cleaned = true;
        if !self.verify_owned() {
            return Err(format!(
                "refusing unverified temp dir cleanup: {}",
                self.raw.display()
            ));
        }
        fs::remove_dir_all(&self.raw)
            .map_err(|e| format!("remove temp dir {} failed: {e}", self.raw.display()))?;
        if self.raw.try_exists().unwrap_or(true) || self.canon.try_exists().unwrap_or(true) {
            return Err(format!(
                "temp dir residue remains after cleanup: {}",
                self.raw.display()
            ));
        }
        Ok(())
    }

    fn close(mut self) {
        if let Err(err) = self.cleanup_inner() {
            panic!("{err}");
        }
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        if let Err(err) = self.cleanup_inner() {
            eprintln!("Slice A temp cleanup error: {err}");
            if !std::thread::panicking() {
                panic!("{err}");
            }
        }
    }
}

// Mirror F4/P1 owned-run containment: refuse external DB env overrides, require
// absolute HUB_TEST_PG + HUB_TEST_PG_ISOLATED=1, verify postmaster.pid + port +
// isolated-<32hex> run identity, and never silently ignore cleanup residue or
// ownership loss.
struct Cluster {
    pg: Option<TestPg>,
    root: PathBuf,
    port: u16,
}

impl Cluster {
    fn start() -> Self {
        assert_eq!(
            env::var("HUB_TEST_PG_ISOLATED").as_deref(),
            Ok("1"),
            "Slice A PG18 controls require HUB_TEST_PG_ISOLATED=1"
        );
        for (key, _) in env::vars_os() {
            let k = key.to_string_lossy().to_ascii_uppercase();
            assert!(
                !k.starts_with("PG")
                    && !k.starts_with("HUB_DATABASE_")
                    && k != "HUB_TEST_DATABASE_URL"
                    && k != "DATABASE_URL",
                "Slice A PG18 controls refuse database override env var: {k}"
            );
        }
        let path = PathBuf::from(
            env::var_os("HUB_TEST_PG")
                .expect("Slice A PG18 controls require disposable HUB_TEST_PG"),
        );
        assert!(
            path.is_absolute(),
            "HUB_TEST_PG must be an absolute path: {}",
            path.display()
        );
        let root = path.canonicalize().expect("canonical HUB_TEST_PG root");
        let pg = TestPg::start();
        let mut c = Self {
            pg: Some(pg),
            root,
            port: 0,
        };
        let url = &c.pg.as_ref().unwrap().admin_url;
        c.port = url
            .rsplit_once("@127.0.0.1:")
            .expect("owned loopback admin_url")
            .1
            .strip_suffix("/postgres")
            .expect("owned admin_url /postgres suffix")
            .parse()
            .expect("owned loopback port");
        c
    }

    fn owned(&mut self) -> Option<(PathBuf, u32)> {
        let (dir, child) = self.pg.as_mut()?.owned_run()?;
        let name = dir.file_name()?.to_str()?;
        let suffix = name.strip_prefix("isolated-")?;
        let run = self.root.join(name);
        let data = run.join("data");
        if suffix.len() != 32
            || !suffix.bytes().all(|b| b.is_ascii_hexdigit())
            || dir.canonicalize().ok()? != run
            || data.canonicalize().ok()? != data
            || child.try_wait().ok()?.is_some()
        {
            return None;
        }
        let pid = fs::read_to_string(data.join("postmaster.pid")).ok()?;
        let mut lines = pid.lines();
        if lines.next()?.parse::<u32>().ok()? != child.id()
            || lines.nth(2)?.parse::<u16>().ok()? != self.port
        {
            return None;
        }
        Some((data, child.id()))
    }

    async fn fresh_db(&mut self, prefix: &str) -> (String, String) {
        let url = timeout(SETUP_TIMEOUT, self.pg.as_ref().unwrap().fresh_db(prefix))
            .await
            .expect("fresh_db setup deadline");
        assert!(
            self.owned().is_some(),
            "cluster ownership check failed after fresh_db"
        );
        let db = url
            .rsplit_once('/')
            .expect("fresh_db url slash")
            .1
            .to_owned();
        let want_prefix = format!("{prefix}_");
        let suffix = db.strip_prefix(&want_prefix).expect("fresh db name prefix");
        assert!(
            suffix.len() == 12 && suffix.bytes().all(|b| b.is_ascii_hexdigit()),
            "unexpected fresh db name: {db}"
        );
        assert_eq!(
            url,
            replace_db(&self.pg.as_ref().unwrap().admin_url, &db),
            "fresh_db url diverged from owned cluster admin_url"
        );
        (url, db)
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        if let Some((data, pid)) = self.owned() {
            let run = data.parent().unwrap();
            eprintln!(
                "Slice A teardown pid={pid} port={} run={}",
                self.port,
                run.file_name().unwrap().to_string_lossy()
            );
            drop(self.pg.take());
            if run.try_exists().unwrap_or(true) {
                eprintln!("Slice A isolated PG residue or inaccessible run");
                if !std::thread::panicking() {
                    panic!("unverified isolated PG cleanup");
                }
            }
        } else {
            // Never aim pg_ctl or directory cleanup at an uncertain owner.
            // The mandatory outer Job owns containment on failure.
            std::mem::forget(self.pg.take());
            eprintln!("Slice A ownership lost, require Job teardown and residue audit");
            if !std::thread::panicking() {
                panic!("unverified cluster ownership");
            }
        }
    }
}

struct Driver(JoinHandle<Result<(), tokio_postgres::Error>>);

impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Session {
    client: Client,
    pid: i32,
    oid: u32,
    driver: Driver,
}

impl Session {
    async fn connect(pg: &mut Cluster, url: &str, db: &str) -> Self {
        let config = Db::pg_config(url).expect("pg_config");
        let (client, conn) = timeout(SHORT, config.connect(NoTls))
            .await
            .expect("connect deadline")
            .expect("connect to isolated cluster");
        let driver = Driver(tokio::spawn(conn));
        let row = timeout(
            SHORT,
            client.query_one(
                "SELECT current_setting('data_directory'), current_database()::text,
                        host(inet_server_addr()), inet_server_port(), session_user::text,
                        current_user::text, pg_backend_pid(), oid, current_setting('search_path')
                   FROM pg_catalog.pg_database
                  WHERE datname = current_database()",
                &[],
            ),
        )
        .await
        .expect("endpoint check deadline")
        .expect("endpoint check query");
        let data = Path::new(row.get::<_, &str>(0));
        assert!(data.is_absolute(), "server data_directory not absolute");
        assert_eq!(
            data.canonicalize()
                .expect("canonical server data_directory"),
            pg.owned().expect("cluster identity").0
        );
        assert_eq!(row.get::<_, &str>(1), db);
        assert_eq!(row.get::<_, &str>(2), "127.0.0.1");
        assert_eq!(row.get::<_, i32>(3), i32::from(pg.port));
        assert_eq!(row.get::<_, &str>(4), "hubtest");
        assert_eq!(row.get::<_, &str>(5), "hubtest");
        let pid: i32 = row.get(6);
        let oid: u32 = row.get(7);
        assert!(pid > 0 && oid != 0);
        assert_eq!(row.get::<_, &str>(8), "mailhub");
        timeout(
            SHORT,
            client.batch_execute(
                "SET lock_timeout = '10s';
                 SET statement_timeout = '15s';
                 SET idle_in_transaction_session_timeout = '30s';",
            ),
        )
        .await
        .expect("session timeout setup deadline")
        .expect("session timeout setup");
        Self {
            client,
            pid,
            oid,
            driver,
        }
    }

    async fn close(mut self) {
        drop(self.client);
        timeout(SHORT, &mut self.driver.0)
            .await
            .expect("driver close deadline")
            .expect("driver join")
            .expect("driver clean shutdown");
    }
}

async fn verify_db_endpoint(pg: &mut Cluster, db: &Db, db_name: &str, peer: &Session) {
    let (expected_data, postmaster_pid) = pg
        .owned()
        .expect("owned cluster before Db pool endpoint check");
    let conn = timeout(SHORT, db.get())
        .await
        .expect("pool get deadline")
        .expect("pool connection");
    let row = timeout(
        SHORT,
        conn.query_one(
            "SELECT current_setting('data_directory'), current_database()::text,
                    host(inet_server_addr()), inet_server_port(), session_user::text,
                    current_user::text, pg_backend_pid(), oid, current_setting('search_path')
               FROM pg_catalog.pg_database
              WHERE datname = current_database()",
            &[],
        ),
    )
    .await
    .expect("pool endpoint check deadline")
    .expect("pool endpoint check query");
    let data = Path::new(row.get::<_, &str>(0));
    assert!(data.is_absolute(), "pool data_directory not absolute");
    assert_eq!(
        data.canonicalize().expect("canonical pool data_directory"),
        expected_data
    );
    assert_eq!(row.get::<_, &str>(1), db_name);
    assert_eq!(row.get::<_, &str>(2), "127.0.0.1");
    assert_eq!(row.get::<_, i32>(3), i32::from(pg.port));
    assert_eq!(row.get::<_, &str>(4), "hubtest");
    assert_eq!(row.get::<_, &str>(5), "hubtest");
    let pool_pid: i32 = row.get(6);
    let pool_oid: u32 = row.get(7);
    assert_eq!(pool_oid, peer.oid);
    assert!(pool_pid > 0 && pool_pid != peer.pid);
    assert_eq!(row.get::<_, &str>(8), "mailhub");
    eprintln!(
        "Slice A checked pid={postmaster_pid} port={} db={db_name} oid={} pool_pid={} sql_pid={}",
        pg.port, peer.oid, pool_pid, peer.pid
    );
    drop(conn);
}

fn db_for_url(url: &str, data: &Path) -> Db {
    let vars: HashMap<String, String> = [
        ("HUB_DATABASE_URL", url),
        ("HUB_DATA", data.to_str().expect("utf-8 temp path")),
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

async fn downgrade_36_to_35(sql: &Client) {
    timeout(
        SHORT,
        sql.batch_execute(
            "BEGIN;
             DROP TRIGGER IF EXISTS identities_immutable_incarnation ON mailhub.identities;
             DROP FUNCTION IF EXISTS mailhub.guard_identities_incarnation();
             ALTER TABLE mailhub.identities
                 DROP CONSTRAINT IF EXISTS identities_account_incarnation_uuid4_chk,
                 DROP CONSTRAINT IF EXISTS identities_account_incarnation_uidx;
             DROP INDEX IF EXISTS mailhub.identities_account_incarnation_uidx;
             ALTER TABLE mailhub.identities DROP COLUMN IF EXISTS account_incarnation;
             UPDATE mailhub.hub_meta SET v = to_jsonb(35::bigint) WHERE k = 'schema_version';
             COMMIT;",
        ),
    )
    .await
    .expect("downgrade deadline")
    .expect("downgrade fresh schema 36 fixture to schema 35");
}

async fn schema_version(sql: &Client) -> i64 {
    timeout(
        SHORT,
        sql.query_one(
            "SELECT (v #>> '{}')::bigint FROM mailhub.hub_meta WHERE k = 'schema_version'",
            &[],
        ),
    )
    .await
    .expect("schema_version deadline")
    .expect("read schema_version")
    .get(0)
}

async fn assert_catalog_0036_guards(sql: &Client) {
    let catalog = timeout(
        SHORT,
        sql.query_one(
            "SELECT
                ty.typname::text,
                a.attnotnull,
                col.collname::text,
                COALESCE(pg_catalog.pg_get_expr(ad.adbin, ad.adrelid), '')::text,
                EXISTS (
                    SELECT 1 FROM pg_catalog.pg_index ix
                    JOIN pg_catalog.pg_class ic ON ic.oid = ix.indexrelid
                    JOIN pg_catalog.pg_namespace in_ns ON in_ns.oid = ic.relnamespace
                    WHERE in_ns.nspname = 'mailhub'
                      AND ic.relname = 'identities_account_incarnation_uidx'
                      AND ix.indrelid = c.oid
                      AND ix.indisunique
                      AND ix.indisvalid
                      AND ix.indpred IS NULL
                ),
                EXISTS (
                    SELECT 1 FROM pg_catalog.pg_constraint con
                    WHERE con.conrelid = c.oid
                      AND con.conname = 'identities_account_incarnation_uidx'
                      AND con.contype = 'u'
                ),
                EXISTS (
                    SELECT 1 FROM pg_catalog.pg_constraint con
                    WHERE con.conrelid = c.oid
                      AND con.conname = 'identities_account_incarnation_uuid4_chk'
                      AND con.contype = 'c'
                      AND con.convalidated
                ),
                COALESCE((
                    SELECT tr.tgqual IS NOT NULL
                    FROM pg_catalog.pg_trigger tr
                    WHERE tr.tgrelid = c.oid
                      AND tr.tgname = 'identities_immutable_incarnation'
                      AND tr.tgenabled = 'O'
                      AND NOT tr.tgisinternal
                ), false),
                COALESCE((
                    SELECT pg_catalog.pg_get_triggerdef(tr.oid)
                    FROM pg_catalog.pg_trigger tr
                    WHERE tr.tgrelid = c.oid
                      AND tr.tgname = 'identities_immutable_incarnation'
                      AND tr.tgenabled = 'O'
                      AND NOT tr.tgisinternal
                ), '')::text
             FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attname = 'account_incarnation'
             JOIN pg_catalog.pg_type ty ON ty.oid = a.atttypid
             JOIN pg_catalog.pg_collation col ON col.oid = a.attcollation
             LEFT JOIN pg_catalog.pg_attrdef ad ON ad.adrelid = c.oid AND ad.adnum = a.attnum
             WHERE n.nspname = 'mailhub' AND c.relname = 'identities'",
            &[],
        ),
    )
    .await
    .expect("catalog inspection deadline")
    .expect("catalog inspection query");

    assert_eq!(catalog.get::<_, String>(0), "text", "column type not text");
    assert!(catalog.get::<_, bool>(1), "NOT NULL not reconstructed");
    assert_eq!(catalog.get::<_, String>(2), "C", "collation not C");
    let default_expr: String = catalog.get(3);
    assert!(
        default_expr.contains("gen_random_uuid"),
        "missing gen_random_uuid default: {default_expr}"
    );
    assert!(catalog.get::<_, bool>(4), "UNIQUE index not reconstructed");
    assert!(
        !catalog.get::<_, bool>(5),
        "stale UNIQUE constraint still present instead of standalone index"
    );
    assert!(
        catalog.get::<_, bool>(6),
        "validated CHECK not reconstructed"
    );
    assert!(
        catalog.get::<_, bool>(7),
        "immutability trigger missing WHEN predicate (tgqual)"
    );
    let trig_def: String = catalog.get(8);
    assert!(
        trig_def.contains("WHEN")
            && trig_def.contains("account_incarnation")
            && trig_def.contains("fingerprint")
            && trig_def.contains("slug"),
        "trigger definition missing expected WHEN column predicates: {trig_def}"
    );
}

#[tokio::test]
#[ignore = "requires HUB_TEST_PG_ISOLATED=1 and outer Job"]
async fn populated_upgrade_35_to_36_backfills_unique_immutable_incarnations() {
    let mut pg = Cluster::start();
    let data = TempDirGuard::create("orgtree-obs-a-backfill");
    let (url, db_name) = pg.fresh_db("obs_a_backfill").await;

    timeout(CASE_TIMEOUT, async {
        let db = db_for_url(&url, data.path());
        let sql = Session::connect(&mut pg, &url, &db_name).await;
        verify_db_endpoint(&mut pg, &db, &db_name, &sql).await;

        assert_eq!(db::latest_schema(), 36);
        assert_eq!(
            timeout(MIGRATE_TIMEOUT, db.migrate())
                .await
                .expect("initial migrate deadline")
                .unwrap(),
            36
        );

        downgrade_36_to_35(&sql.client).await;
        assert_eq!(schema_version(&sql.client).await, 35);

        // Populate three schema-35 identities before upgrading to schema 36.
        let rows = [
            ("alpha.a1", sha256_hex("secret-alpha")),
            ("beta.b2", sha256_hex("secret-beta")),
            ("gamma.c3", sha256_hex("secret-gamma")),
        ];
        for (slug, fp) in &rows {
            timeout(
                SHORT,
                sql.client.execute(
                    "INSERT INTO mailhub.identities (slug, fingerprint, org_name, username, blurb, kind, registered_at)
                     VALUES ($1, $2, 'Org', 'user', '', 'agent/org', now())",
                    &[slug, fp],
                ),
            )
            .await
            .expect("seed insert deadline")
            .unwrap();
        }

        assert_eq!(
            timeout(MIGRATE_TIMEOUT, db.migrate())
                .await
                .expect("upgrade migrate deadline")
                .unwrap(),
            36
        );
        assert_eq!(schema_version(&sql.client).await, 36);
        assert_catalog_0036_guards(&sql.client).await;

        let mut seen = BTreeSet::new();
        let mut alpha_inc = String::new();
        for (slug, _) in &rows {
            let inc: String = timeout(
                SHORT,
                sql.client.query_one(
                    "SELECT account_incarnation FROM mailhub.identities WHERE slug = $1",
                    &[slug],
                ),
            )
            .await
            .expect("read incarnation deadline")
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
            let err = timeout(
                SHORT,
                sql.client.execute(
                    "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
                     VALUES ($1, $2, now(), $3)",
                    &[&slug, &fp, bad],
                ),
            )
            .await
            .expect("invalid check insert deadline")
            .unwrap_err();
            assert_eq!(
                pg_sqlstate(&err),
                Some("23514"),
                "expected CHECK violation 23514 for {bad:?}, got {err}"
            );
        }

        // NOT NULL rejects NULL (23502).
        let null_fp = sha256_hex("bad.null");
        let err_null = timeout(
            SHORT,
            sql.client.execute(
                "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
                 VALUES ('bad.null', $1, now(), NULL)",
                &[&null_fp],
            ),
        )
        .await
        .expect("null insert deadline")
        .unwrap_err();
        assert_eq!(pg_sqlstate(&err_null), Some("23502"));

        // UNIQUE rejects colliding incarnation (23505).
        let dup_fp = sha256_hex("bad.dup");
        let err_dup = timeout(
            SHORT,
            sql.client.execute(
                "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
                 VALUES ('bad.dup', $1, now(), $2)",
                &[&dup_fp, &alpha_inc],
            ),
        )
        .await
        .expect("dup insert deadline")
        .unwrap_err();
        assert_eq!(pg_sqlstate(&err_dup), Some("23505"));

        // BEFORE UPDATE immutability trigger rejects mutating account_incarnation,
        // fingerprint, or slug (all 23001).
        let other_v4 = uuid::Uuid::new_v4().to_string();
        let err_upd_inc = timeout(
            SHORT,
            sql.client.execute(
                "UPDATE mailhub.identities SET account_incarnation = $1 WHERE slug = 'alpha.a1'",
                &[&other_v4],
            ),
        )
        .await
        .expect("update incarnation deadline")
        .unwrap_err();
        assert_eq!(pg_sqlstate(&err_upd_inc), Some("23001"));

        let other_fp = sha256_hex("other-secret");
        let err_upd_fp = timeout(
            SHORT,
            sql.client.execute(
                "UPDATE mailhub.identities SET fingerprint = $1 WHERE slug = 'alpha.a1'",
                &[&other_fp],
            ),
        )
        .await
        .expect("update fingerprint deadline")
        .unwrap_err();
        assert_eq!(pg_sqlstate(&err_upd_fp), Some("23001"));

        let err_upd_slug = timeout(
            SHORT,
            sql.client.execute(
                "UPDATE mailhub.identities SET slug = 'alpha.renamed' WHERE slug = 'alpha.a1'",
                &[],
            ),
        )
        .await
        .expect("update slug deadline")
        .unwrap_err();
        assert_eq!(pg_sqlstate(&err_upd_slug), Some("23001"));

        // Benign hot-path metadata/status/key-rotation updates (and no-op identity
        // self-assignments) bypass the WHEN-filtered trigger and preserve incarnation.
        let updated = timeout(
            SHORT,
            sql.client.execute(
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
            ),
        )
        .await
        .expect("benign update deadline")
        .unwrap();
        assert_eq!(updated, 1);

        let noop_updated = timeout(
            SHORT,
            sql.client.execute(
                "UPDATE mailhub.identities
                    SET slug = slug,
                        fingerprint = fingerprint,
                        account_incarnation = account_incarnation,
                        last_seen = now()
                  WHERE slug = 'alpha.a1'",
                &[],
            ),
        )
        .await
        .expect("noop identity update deadline")
        .unwrap();
        assert_eq!(noop_updated, 1);

        let kept_inc: String = timeout(
            SHORT,
            sql.client.query_one(
                "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'alpha.a1'",
                &[],
            ),
        )
        .await
        .expect("verify kept incarnation deadline")
        .unwrap()
        .get(0);
        assert_eq!(kept_inc, alpha_inc);

        // Delete + re-insert with identical slug and secret mints a strictly distinct UUIDv4.
        assert_eq!(
            timeout(
                SHORT,
                sql.client.execute(
                    "DELETE FROM mailhub.identities WHERE slug = 'alpha.a1'",
                    &[],
                ),
            )
            .await
            .expect("delete identity deadline")
            .unwrap(),
            1
        );
        timeout(
            SHORT,
            sql.client.execute(
                "INSERT INTO mailhub.identities (slug, fingerprint, org_name, username, blurb, kind, registered_at)
                 VALUES ($1, $2, 'Org', 'user', '', 'agent/org', now())",
                &[&rows[0].0, &rows[0].1],
            ),
        )
        .await
        .expect("reinsert identity deadline")
        .unwrap();
        let recreated_inc: String = timeout(
            SHORT,
            sql.client.query_one(
                "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'alpha.a1'",
                &[],
            ),
        )
        .await
        .expect("read recreated incarnation deadline")
        .unwrap()
        .get(0);
        assert!(is_canonical_uuid_v4(&recreated_inc));
        assert_ne!(recreated_inc, alpha_inc);

        sql.close().await;
        drop(db);
        tokio::task::yield_now().await;
    })
    .await
    .expect("case deadline");

    data.close();
    assert!(
        pg.owned().is_some(),
        "cluster ownership lost before teardown"
    );
    drop(pg);
}

#[tokio::test]
#[ignore = "requires HUB_TEST_PG_ISOLATED=1 and outer Job"]
async fn idempotent_0036_reconstructs_missing_constraints_when_column_exists() {
    let mut pg = Cluster::start();
    let data = TempDirGuard::create("orgtree-obs-a-idemp");
    let (url, db_name) = pg.fresh_db("obs_a_idemp").await;

    timeout(CASE_TIMEOUT, async {
        let db = db_for_url(&url, data.path());
        let sql = Session::connect(&mut pg, &url, &db_name).await;
        verify_db_endpoint(&mut pg, &db, &db_name, &sql).await;

        assert_eq!(
            timeout(MIGRATE_TIMEOUT, db.migrate())
                .await
                .expect("initial migrate deadline")
                .unwrap(),
            36
        );
        downgrade_36_to_35(&sql.client).await;

        // Shape A: pre-existing unconstrained nullable TEXT column + non-unique standalone index.
        timeout(
            SHORT,
            sql.client.batch_execute(
                "ALTER TABLE mailhub.identities ADD COLUMN account_incarnation TEXT;
                 CREATE INDEX identities_account_incarnation_uidx ON mailhub.identities (account_incarnation);",
            ),
        )
        .await
        .expect("shape A setup deadline")
        .unwrap();

        let inc_one = uuid::Uuid::new_v4().to_string();
        let inc_two = uuid::Uuid::new_v4().to_string();
        let fp_one = sha256_hex("pre-one");
        let fp_two = sha256_hex("pre-two");
        timeout(
            SHORT,
            sql.client.execute(
                "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
                 VALUES ('pre.one', $1, now(), $2), ('pre.two', $3, now(), $4)",
                &[&fp_one, &inc_one, &fp_two, &inc_two],
            ),
        )
        .await
        .expect("shape A seed deadline")
        .unwrap();

        // Migration 0036 must normalize collation/default/NOT NULL, replace index with UNIQUE,
        // reconstruct and validate CHECK, and install the WHEN-filtered BEFORE UPDATE trigger.
        assert_eq!(
            timeout(MIGRATE_TIMEOUT, db.migrate())
                .await
                .expect("shape A migrate deadline")
                .unwrap(),
            36
        );
        assert_eq!(schema_version(&sql.client).await, 36);
        assert_catalog_0036_guards(&sql.client).await;

        let got_one: String = timeout(
            SHORT,
            sql.client.query_one(
                "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'pre.one'",
                &[],
            ),
        )
        .await
        .expect("read pre.one deadline")
        .unwrap()
        .get(0);
        let got_two: String = timeout(
            SHORT,
            sql.client.query_one(
                "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'pre.two'",
                &[],
            ),
        )
        .await
        .expect("read pre.two deadline")
        .unwrap()
        .get(0);
        assert_eq!(got_one, inc_one);
        assert_eq!(got_two, inc_two);

        // Reconstructed DEFAULT mints a fresh distinct UUIDv4 when omitted.
        let fp_three = sha256_hex("pre-three");
        timeout(
            SHORT,
            sql.client.execute(
                "INSERT INTO mailhub.identities (slug, fingerprint, registered_at)
                 VALUES ('pre.three', $1, now())",
                &[&fp_three],
            ),
        )
        .await
        .expect("insert pre.three deadline")
        .unwrap();
        let got_three: String = timeout(
            SHORT,
            sql.client.query_one(
                "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'pre.three'",
                &[],
            ),
        )
        .await
        .expect("read pre.three deadline")
        .unwrap()
        .get(0);
        assert!(is_canonical_uuid_v4(&got_three));
        assert_ne!(got_three, inc_one);
        assert_ne!(got_three, inc_two);

        // Re-running raw 0036 SQL a second time is strictly idempotent and preserves values.
        timeout(SHORT, sql.client.batch_execute(MIGRATION_0036_SQL))
            .await
            .expect("raw rerun deadline")
            .unwrap();
        let after_rerun: String = timeout(
            SHORT,
            sql.client.query_one(
                "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'pre.one'",
                &[],
            ),
        )
        .await
        .expect("post-rerun read deadline")
        .unwrap()
        .get(0);
        assert_eq!(after_rerun, inc_one);

        // Reconstructed CHECK, UNIQUE, and trigger actively reject violations.
        let bad_fp = sha256_hex("bad-v1");
        assert_eq!(
            pg_sqlstate(
                &timeout(
                    SHORT,
                    sql.client.execute(
                        "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
                         VALUES ('bad.v1', $1, now(), '11111111-1111-1111-8111-111111111111')",
                        &[&bad_fp],
                    ),
                )
                .await
                .expect("bad v1 deadline")
                .unwrap_err()
            ),
            Some("23514")
        );
        assert_eq!(
            pg_sqlstate(
                &timeout(
                    SHORT,
                    sql.client.execute(
                        "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
                         VALUES ('bad.dup', $1, now(), $2)",
                        &[&bad_fp, &inc_one],
                    ),
                )
                .await
                .expect("bad dup deadline")
                .unwrap_err()
            ),
            Some("23505")
        );
        let fresh_v4 = uuid::Uuid::new_v4().to_string();
        assert_eq!(
            pg_sqlstate(
                &timeout(
                    SHORT,
                    sql.client.execute(
                        "UPDATE mailhub.identities SET account_incarnation = $1 WHERE slug = 'pre.one'",
                        &[&fresh_v4],
                    ),
                )
                .await
                .expect("bad update inc deadline")
                .unwrap_err()
            ),
            Some("23001")
        );
        assert_eq!(
            pg_sqlstate(
                &timeout(
                    SHORT,
                    sql.client.execute(
                        "UPDATE mailhub.identities SET slug = 'pre.renamed' WHERE slug = 'pre.one'",
                        &[],
                    ),
                )
                .await
                .expect("bad update slug deadline")
                .unwrap_err()
            ),
            Some("23001")
        );

        // Shape B: pre-existing UUID column with UUID DEFAULT (42804 trap if DEFAULT not dropped
        // before ALTER TYPE) AND constraint-backed UNIQUE constraint sharing the index name
        // identities_account_incarnation_uidx (2BP01 trap if DROP CONSTRAINT does not precede DROP INDEX).
        downgrade_36_to_35(&sql.client).await;
        timeout(
            SHORT,
            sql.client.batch_execute(
                "ALTER TABLE mailhub.identities
                     ADD COLUMN account_incarnation UUID NOT NULL DEFAULT pg_catalog.gen_random_uuid();
                 ALTER TABLE mailhub.identities
                     ADD CONSTRAINT identities_account_incarnation_uidx UNIQUE (account_incarnation);
                 ALTER TABLE mailhub.identities
                     ADD CONSTRAINT identities_account_incarnation_uuid4_chk CHECK (account_incarnation IS NOT NULL) NOT VALID;",
            ),
        )
        .await
        .expect("shape B setup deadline")
        .unwrap();

        let pre_uuid_one: String = timeout(
            SHORT,
            sql.client.query_one(
                "SELECT account_incarnation::text FROM mailhub.identities WHERE slug = 'pre.one'",
                &[],
            ),
        )
        .await
        .expect("read pre uuid deadline")
        .unwrap()
        .get(0);
        assert!(is_canonical_uuid_v4(&pre_uuid_one));

        assert_eq!(
            timeout(MIGRATE_TIMEOUT, db.migrate())
                .await
                .expect("shape B migrate deadline")
                .unwrap(),
            36
        );
        assert_eq!(schema_version(&sql.client).await, 36);
        assert_catalog_0036_guards(&sql.client).await;

        let post_uuid_one: String = timeout(
            SHORT,
            sql.client.query_one(
                "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'pre.one'",
                &[],
            ),
        )
        .await
        .expect("read post uuid deadline")
        .unwrap()
        .get(0);
        assert_eq!(post_uuid_one, pre_uuid_one);

        // Reconstructed TEXT DEFAULT still mints fresh distinct UUIDv4 after Shape B repair.
        let fp_four = sha256_hex("pre-four");
        timeout(
            SHORT,
            sql.client.execute(
                "INSERT INTO mailhub.identities (slug, fingerprint, registered_at)
                 VALUES ('pre.four', $1, now())",
                &[&fp_four],
            ),
        )
        .await
        .expect("insert pre.four deadline")
        .unwrap();
        let got_four: String = timeout(
            SHORT,
            sql.client.query_one(
                "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'pre.four'",
                &[],
            ),
        )
        .await
        .expect("read pre.four deadline")
        .unwrap()
        .get(0);
        assert!(is_canonical_uuid_v4(&got_four));
        assert_ne!(got_four, pre_uuid_one);

        sql.close().await;
        drop(db);
        tokio::task::yield_now().await;
    })
    .await
    .expect("case deadline");

    data.close();
    assert!(
        pg.owned().is_some(),
        "cluster ownership lost before teardown"
    );
    drop(pg);
}

#[tokio::test]
#[ignore = "requires HUB_TEST_PG_ISOLATED=1 and outer Job"]
async fn preexisting_column_invalid_or_duplicate_rows_fail_closed_at_35() {
    let mut pg = Cluster::start();
    let data = TempDirGuard::create("orgtree-obs-a-failclosed");
    let (url, db_name) = pg.fresh_db("obs_a_failclosed").await;

    timeout(CASE_TIMEOUT, async {
        let db = db_for_url(&url, data.path());
        let sql = Session::connect(&mut pg, &url, &db_name).await;
        verify_db_endpoint(&mut pg, &db, &db_name, &sql).await;

        assert_eq!(
            timeout(MIGRATE_TIMEOUT, db.migrate())
                .await
                .expect("initial migrate deadline")
                .unwrap(),
            36
        );
        downgrade_36_to_35(&sql.client).await;

        timeout(
            SHORT,
            sql.client.batch_execute(
                "ALTER TABLE mailhub.identities ADD COLUMN account_incarnation TEXT;",
            ),
        )
        .await
        .expect("add unconstrained column deadline")
        .unwrap();

        // Case 1: Pre-existing non-v4 UUID fails closed on CHECK reconstruction (23514).
        let fp1 = sha256_hex("fc-one");
        timeout(
            SHORT,
            sql.client.execute(
                "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
                 VALUES ('fc.one', $1, now(), '11111111-1111-1111-8111-111111111111')",
                &[&fp1],
            ),
        )
        .await
        .expect("insert fc.one deadline")
        .unwrap();
        let err_v1 = timeout(MIGRATE_TIMEOUT, db.migrate())
            .await
            .expect("fail-closed v1 migrate deadline")
            .unwrap_err();
        assert_eq!(anyhow_pg_sqlstate(&err_v1), Some("23514"));
        assert_eq!(schema_version(&sql.client).await, 35);

        // Case 2: Pre-existing duplicate valid UUIDv4 fails closed on UNIQUE index (23505).
        let shared_v4 = uuid::Uuid::new_v4().to_string();
        let fp2 = sha256_hex("fc-two");
        timeout(
            SHORT,
            sql.client.execute(
                "UPDATE mailhub.identities SET account_incarnation = $1 WHERE slug = 'fc.one'",
                &[&shared_v4],
            ),
        )
        .await
        .expect("fix fc.one deadline")
        .unwrap();
        timeout(
            SHORT,
            sql.client.execute(
                "INSERT INTO mailhub.identities (slug, fingerprint, registered_at, account_incarnation)
                 VALUES ('fc.two', $1, now(), $2)",
                &[&fp2, &shared_v4],
            ),
        )
        .await
        .expect("insert dup fc.two deadline")
        .unwrap();
        let err_dup = timeout(MIGRATE_TIMEOUT, db.migrate())
            .await
            .expect("fail-closed dup migrate deadline")
            .unwrap_err();
        assert_eq!(anyhow_pg_sqlstate(&err_dup), Some("23505"));
        assert_eq!(schema_version(&sql.client).await, 35);

        // Case 3: Pre-existing NULL fails closed on NOT NULL (23502).
        timeout(
            SHORT,
            sql.client.execute(
                "UPDATE mailhub.identities SET account_incarnation = NULL WHERE slug = 'fc.two'",
                &[],
            ),
        )
        .await
        .expect("null fc.two deadline")
        .unwrap();
        let err_null = timeout(MIGRATE_TIMEOUT, db.migrate())
            .await
            .expect("fail-closed null migrate deadline")
            .unwrap_err();
        assert_eq!(anyhow_pg_sqlstate(&err_null), Some("23502"));
        assert_eq!(schema_version(&sql.client).await, 35);

        // Case 4: Repairing the second row to a distinct valid UUIDv4 lets migration succeed.
        let second_v4 = uuid::Uuid::new_v4().to_string();
        timeout(
            SHORT,
            sql.client.execute(
                "UPDATE mailhub.identities SET account_incarnation = $1 WHERE slug = 'fc.two'",
                &[&second_v4],
            ),
        )
        .await
        .expect("repair fc.two deadline")
        .unwrap();
        assert_eq!(
            timeout(MIGRATE_TIMEOUT, db.migrate())
                .await
                .expect("repaired migrate deadline")
                .unwrap(),
            36
        );
        assert_eq!(schema_version(&sql.client).await, 36);
        assert_catalog_0036_guards(&sql.client).await;

        sql.close().await;
        drop(db);
        tokio::task::yield_now().await;
    })
    .await
    .expect("case deadline");

    data.close();
    assert!(
        pg.owned().is_some(),
        "cluster ownership lost before teardown"
    );
    drop(pg);
}

#[tokio::test]
#[ignore = "requires HUB_TEST_PG_ISOLATED=1 and outer Job"]
async fn import_sqlite_merge_preserves_existing_and_mints_new_incarnations() {
    let mut pg = Cluster::start();
    let work = TempDirGuard::create("orgtree-obs-a-merge");
    let (url, db_name) = pg.fresh_db("obs_a_merge").await;

    timeout(CASE_TIMEOUT, async {
        let v1_dir = work.path().join("v1");
        let blobs_dir = work.path().join("v2_blobs");
        fs::create_dir(&v1_dir).expect("create v1 dir");
        fs::create_dir(&blobs_dir).expect("create blobs dir");
        let sqlite_path = v1_dir.join("hub.sqlite3");

        let db = db_for_url(&url, work.path());
        let sql = Session::connect(&mut pg, &url, &db_name).await;
        verify_db_endpoint(&mut pg, &db, &db_name, &sql).await;

        assert_eq!(
            timeout(MIGRATE_TIMEOUT, db.migrate())
                .await
                .expect("merge migrate deadline")
                .unwrap(),
            36
        );

        let keep_fp = sha256_hex("keep-existing-secret");
        timeout(
            SHORT,
            sql.client.execute(
                "INSERT INTO mailhub.identities (slug, fingerprint, org_name, username, blurb, kind, registered_at)
                 VALUES ('keep.one', $1, 'Existing Org', 'keep', '', 'agent/org', now())",
                &[&keep_fp],
            ),
        )
        .await
        .expect("insert keep.one deadline")
        .unwrap();
        let keep_inc: String = timeout(
            SHORT,
            sql.client.query_one(
                "SELECT account_incarnation FROM mailhub.identities WHERE slug = 'keep.one'",
                &[],
            ),
        )
        .await
        .expect("read keep.one deadline")
        .unwrap()
        .get(0);
        assert!(is_canonical_uuid_v4(&keep_inc));

        // Build minimal v1 SQLite store containing one colliding slug and TWO new slugs
        // in the same import-merge batch (verifying multi-row UNNEST mints distinct UUIDv4s).
        let fresh_two_fp = sha256_hex("fresh-imported-secret-two");
        let fresh_three_fp = sha256_hex("fresh-imported-secret-three");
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
                 VALUES (?1, ?2, 'Fresh Imported Two', 'fresh2', '', '2026-10-08T12:00:00.000Z', NULL, 'org')",
                rusqlite::params!["fresh.two", fresh_two_fp],
            )
            .unwrap();
            con.execute(
                "INSERT INTO orgs (slug, fingerprint, org_name, username, blurb, registered_at, last_seen, kind)
                 VALUES (?1, ?2, 'Fresh Imported Three', 'fresh3', '', '2026-10-08T12:05:00.000Z', NULL, 'person')",
                rusqlite::params!["fresh.three", fresh_three_fp],
            )
            .unwrap();
        }

        let report = timeout(
            MIGRATE_TIMEOUT,
            import::import(&db, &sqlite_path, &blobs_dir, import::Mode::Merge),
        )
        .await
        .expect("import-sqlite --merge deadline")
        .expect("import-sqlite --merge on schema 36");
        assert_eq!(report.json["mode"], "merge");
        assert_eq!(report.json["orgs"], 2);
        assert_eq!(report.json["skipped_existing"], 1);

        let keep_row = timeout(
            SHORT,
            sql.client.query_one(
                "SELECT fingerprint, account_incarnation FROM mailhub.identities WHERE slug = 'keep.one'",
                &[],
            ),
        )
        .await
        .expect("read keep.one post-merge deadline")
        .unwrap();
        assert_eq!(keep_row.get::<_, String>(0), keep_fp);
        assert_eq!(keep_row.get::<_, String>(1), keep_inc);

        let fresh_two_row = timeout(
            SHORT,
            sql.client.query_one(
                "SELECT fingerprint, kind, account_incarnation FROM mailhub.identities WHERE slug = 'fresh.two'",
                &[],
            ),
        )
        .await
        .expect("read fresh.two deadline")
        .unwrap();
        assert_eq!(fresh_two_row.get::<_, String>(0), fresh_two_fp);
        assert_eq!(fresh_two_row.get::<_, String>(1), "agent/org");
        let fresh_two_inc: String = fresh_two_row.get(2);
        assert!(is_canonical_uuid_v4(&fresh_two_inc));

        let fresh_three_row = timeout(
            SHORT,
            sql.client.query_one(
                "SELECT fingerprint, kind, account_incarnation FROM mailhub.identities WHERE slug = 'fresh.three'",
                &[],
            ),
        )
        .await
        .expect("read fresh.three deadline")
        .unwrap();
        assert_eq!(fresh_three_row.get::<_, String>(0), fresh_three_fp);
        assert_eq!(fresh_three_row.get::<_, String>(1), "person");
        let fresh_three_inc: String = fresh_three_row.get(2);
        assert!(is_canonical_uuid_v4(&fresh_three_inc));

        let distinct: BTreeSet<&str> = [
            keep_inc.as_str(),
            fresh_two_inc.as_str(),
            fresh_three_inc.as_str(),
        ]
        .into_iter()
        .collect();
        assert_eq!(
            distinct.len(),
            3,
            "existing and multi-row imported identities must have strictly distinct incarnations"
        );

        sql.close().await;
        drop(db);
        tokio::task::yield_now().await;
    })
    .await
    .expect("case deadline");

    work.close();
    assert!(
        pg.owned().is_some(),
        "cluster ownership lost before teardown"
    );
    drop(pg);
}
