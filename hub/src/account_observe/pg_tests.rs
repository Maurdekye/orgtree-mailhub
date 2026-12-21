//! Deterministic isolated PostgreSQL 18 contention, lock-order, timeout,
//! post-release rate-limiter, and interruption/cleanup controls for Account
//! Observation Slice B (`feature = "account-observe"`).
//!
//! Strictly ignored by default; runs ONLY against an owned disposable isolated
//! PG18 cluster (`HUB_TEST_PG=<abs-folder> HUB_TEST_PG_ISOLATED=1`) with clean
//! DB environment and mandatory outer Job containment.

#[path = "../../tests/support/mod.rs"]
mod support;

use std::collections::HashMap;
use std::env;
use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use deadpool_postgres::{Object, Transaction as PoolTransaction};
use ed25519_dalek::{Signer, SigningKey};
use http::{HeaderMap, HeaderValue};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::{timeout, Instant};
use tokio_postgres::{Client, NoTls, Transaction as PgTransaction};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::config::Config;
use crate::tokens::TokenKind;
use support::{replace_db, TestPg};

const SHORT: Duration = Duration::from_secs(10);
const SETUP_TIMEOUT: Duration = Duration::from_secs(135);
const CASE_TIMEOUT: Duration = Duration::from_secs(75);
const TOKEN_ID: &str = "tok_0123456789abcdef";
const REQ_UUID4: &str = "550e8400-e29b-41d4-a716-446655440000";
const SLUG: &str = "alice.obs";
const SECRET: &str = "slice-b-shared-secret";
const DEV_ID: &str = "laptop.obs.1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LockTable {
    Tokens,
    Identities,
    Devices,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Plain,
    StatementTimeout,
    ReaderFirst(LockTable),
    WriterFirst(LockTable),
    PauseAfter(LockTable),
}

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
        let name = format!("{prefix}-{}", Uuid::new_v4().simple());
        let raw = base_raw.join(&name);
        fs::create_dir(&raw).expect("exclusive temp fixture dir");
        let meta = fs::symlink_metadata(&raw).expect("temp dir metadata");
        assert!(!is_reparse_or_symlink(&meta) && meta.file_type().is_dir());
        let canon = raw.canonicalize().expect("canonical temp fixture dir");
        assert_eq!(canon.parent(), Some(base_canon.as_path()));
        assert_eq!(canon, base_canon.join(&name));
        assert!(fs::read_dir(&canon).unwrap().next().is_none());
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

    fn cleanup_inner(&mut self) -> Result<(), String> {
        if self.cleaned {
            return Ok(());
        }
        self.cleaned = true;
        let meta = fs::symlink_metadata(&self.raw)
            .map_err(|e| format!("temp metadata {} failed: {e}", self.raw.display()))?;
        if is_reparse_or_symlink(&meta) || !meta.file_type().is_dir() {
            return Err(format!("unverified temp dir: {}", self.raw.display()));
        }
        let canon = self
            .raw
            .canonicalize()
            .map_err(|e| format!("canonical temp {} failed: {e}", self.raw.display()))?;
        if canon != self.canon || canon.parent() != Some(self.base_canon.as_path()) {
            return Err(format!("temp dir drifted: {}", self.raw.display()));
        }
        fs::remove_dir_all(&self.raw)
            .map_err(|e| format!("remove temp dir {} failed: {e}", self.raw.display()))?;
        if self.raw.try_exists().unwrap_or(true) || self.canon.try_exists().unwrap_or(true) {
            return Err(format!("temp dir residue: {}", self.raw.display()));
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
            eprintln!("Slice B temp cleanup error: {err}");
            if !std::thread::panicking() {
                panic!("{err}");
            }
        }
    }
}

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
            "Slice B PG18 controls require HUB_TEST_PG_ISOLATED=1"
        );
        for (key, _) in env::vars_os() {
            let k = key.to_string_lossy().to_ascii_uppercase();
            assert!(
                !k.starts_with("PG")
                    && !k.starts_with("HUB_DATABASE_")
                    && k != "HUB_TEST_DATABASE_URL"
                    && k != "DATABASE_URL",
                "Slice B PG18 controls refuse database override env var: {k}"
            );
        }
        let path = PathBuf::from(
            env::var_os("HUB_TEST_PG")
                .expect("Slice B PG18 controls require disposable HUB_TEST_PG"),
        );
        assert!(path.is_absolute());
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
            .unwrap()
            .1
            .strip_suffix("/postgres")
            .unwrap()
            .parse()
            .unwrap();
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
        assert!(self.owned().is_some());
        let db = url.rsplit_once('/').unwrap().1.to_owned();
        let suffix = db.strip_prefix(&format!("{prefix}_")).unwrap();
        assert!(suffix.len() == 12 && suffix.bytes().all(|b| b.is_ascii_hexdigit()));
        assert_eq!(url, replace_db(&self.pg.as_ref().unwrap().admin_url, &db));
        (url, db)
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        if let Some((data, pid)) = self.owned() {
            let run = data.parent().unwrap();
            eprintln!(
                "Slice B teardown pid={pid} port={} run={}",
                self.port,
                run.file_name().unwrap().to_string_lossy()
            );
            drop(self.pg.take());
            if run.try_exists().unwrap_or(true) {
                eprintln!("Slice B isolated PG residue or inaccessible run");
                if !std::thread::panicking() {
                    panic!("unverified isolated PG cleanup");
                }
            }
        } else {
            std::mem::forget(self.pg.take());
            eprintln!("Slice B ownership lost, require Job teardown and residue audit");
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

struct Target {
    data: PathBuf,
    port: u16,
    name: String,
}

#[derive(Debug, PartialEq, Eq)]
struct SessionInfo {
    pid: i32,
    oid: u32,
    settings: Vec<String>,
}

#[derive(Debug, PartialEq, Eq)]
struct Borrower {
    object: String,
    session: SessionInfo,
}

impl Target {
    async fn inspect(&self, c: &Client) -> SessionInfo {
        let r = timeout(
            SHORT,
            c.query_one(
                "SELECT current_setting('data_directory'), current_database()::text,
                        host(inet_server_addr()), inet_server_port(), session_user::text,
                        current_user::text, pg_backend_pid(), oid, current_setting('search_path'),
                        ARRAY[
                            current_setting('statement_timeout'),
                            current_setting('lock_timeout'),
                            current_setting('idle_in_transaction_session_timeout'),
                            current_setting('transaction_isolation'),
                            current_setting('transaction_read_only')
                        ]
                   FROM pg_catalog.pg_database
                  WHERE datname = current_database()",
                &[],
            ),
        )
        .await
        .expect("inspect deadline")
        .expect("inspect query");
        let data = Path::new(r.get::<_, &str>(0));
        assert!(data.is_absolute());
        assert_eq!(data.canonicalize().unwrap(), self.data);
        assert_eq!(r.get::<_, &str>(1), self.name);
        assert_eq!(r.get::<_, &str>(2), "127.0.0.1");
        assert_eq!(r.get::<_, i32>(3), i32::from(self.port));
        assert_eq!(r.get::<_, &str>(4), "hubtest");
        assert_eq!(r.get::<_, &str>(5), "hubtest");
        assert_eq!(r.get::<_, &str>(8), "mailhub");
        let info = SessionInfo {
            pid: r.get(6),
            oid: r.get(7),
            settings: r.get(9),
        };
        assert!(info.pid > 0 && info.oid != 0);
        info
    }

    async fn inspect_a(&self, c: &Object) -> Borrower {
        Borrower {
            object: Object::id(c).to_string(),
            session: self.inspect(c).await,
        }
    }
}

const OPT_NONE: u8 = 0;
const OPT_FALSE: u8 = 1;
const OPT_TRUE: u8 = 2;

const SQL_NONE: u8 = 0;
const SQL_40001: u8 = 1;
const SQL_55P03: u8 = 2;
const SQL_57014: u8 = 3;

fn encode_some_bool(v: bool) -> u8 {
    if v {
        OPT_TRUE
    } else {
        OPT_FALSE
    }
}

fn decode_opt_bool(v: u8) -> Option<bool> {
    match v {
        OPT_NONE => None,
        OPT_FALSE => Some(false),
        OPT_TRUE => Some(true),
        other => unreachable!("invalid opt bool state: {other}"),
    }
}

fn decode_sqlstate(v: u8) -> Option<&'static str> {
    match v {
        SQL_NONE => None,
        SQL_40001 => Some("40001"),
        SQL_55P03 => Some("55P03"),
        SQL_57014 => Some("57014"),
        other => unreachable!("invalid sqlstate tag: {other}"),
    }
}

pub(super) struct Audit<'a> {
    target: &'a Target,
    a: &'a Borrower,
    b_pid: i32,
    observer_sql: Option<&'a Client>,
    mode: Mode,
    checked: AtomicBool,
    clean_ended: AtomicU8,
    tx_ok: AtomicU8,
    witness: AtomicBool,
    rate_limit_checked_idle: AtomicBool,
    ready: Notify,
    attempting: Notify,
    sqlstate: AtomicU8,
}

const _: fn() = || {
    fn assert_sync<T: Sync>(_: &T) {}
    fn assert_send<T: Send>(_: &T) {}
    fn assert_future_send<F: std::future::Future + Send>(_: &F) {}
    fn assert_audit_and_hooks(
        audit: &Audit<'_>,
        obj: &Object,
        tx: &PoolTransaction<'_>,
        hub: &Hub,
        ingress: &ParsedIngress,
    ) {
        assert_sync(audit);
        assert_send(&audit);
        assert_future_send(&audit.checked(obj));
        assert_future_send(&audit.before_queries(tx));
        assert_future_send(&audit.before_table_query(LockTable::Tokens, tx));
        assert_future_send(&audit.after_table_query(LockTable::Tokens, tx, None));
        assert_future_send(&audit.before_rate_limit());
        assert_future_send(&observe_snapshot(hub, ingress, None, Some(audit)));
    }
    let _ = assert_audit_and_hooks;
};

async fn wait_blocked(c: &PgTransaction<'_>, holder: i32, waiter: i32) {
    timeout(SHORT, async {
        loop {
            let pids: Vec<i32> = c
                .query_one("SELECT pg_blocking_pids($1)", &[&waiter])
                .await
                .unwrap()
                .get(0);
            if !pids.is_empty() {
                assert_eq!(pids, vec![holder]);
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("no pg_blocking_pids witness");
}

impl Audit<'_> {
    fn checked_flag(&self) -> bool {
        self.checked.load(Ordering::Acquire)
    }

    fn clean_ended_val(&self) -> Option<bool> {
        decode_opt_bool(self.clean_ended.load(Ordering::Acquire))
    }

    fn tx_ok_val(&self) -> Option<bool> {
        decode_opt_bool(self.tx_ok.load(Ordering::Acquire))
    }

    fn witness_flag(&self) -> bool {
        self.witness.load(Ordering::Acquire)
    }

    fn rate_limit_checked_idle_flag(&self) -> bool {
        self.rate_limit_checked_idle.load(Ordering::Acquire)
    }

    fn sqlstate_val(&self) -> Option<&'static str> {
        decode_sqlstate(self.sqlstate.load(Ordering::Acquire))
    }

    pub(super) async fn checked(&self, c: &Object) {
        assert_eq!(self.target.inspect_a(c).await, *self.a);
        assert!(!self.checked.swap(true, Ordering::AcqRel));
    }

    pub(super) async fn before_queries(&self, tx: &PoolTransaction<'_>) {
        assert!(self.checked_flag());
        let r = tx
            .query_one(
                "SELECT current_setting('transaction_isolation'),
                        current_setting('transaction_read_only'),
                        current_setting('lock_timeout'),
                        current_setting('statement_timeout'),
                        current_setting('idle_in_transaction_session_timeout'),
                        pg_backend_pid()",
                &[],
            )
            .await
            .unwrap();
        for (i, expected) in ["repeatable read", "off", "100ms", "500ms", "2s"]
            .iter()
            .enumerate()
        {
            assert_eq!(r.get::<_, &str>(i), *expected);
        }
        assert_eq!(r.get::<_, i32>(5), self.a.session.pid);
        if self.mode == Mode::StatementTimeout {
            // Force statement_timeout (57014) to beat 100ms lock_timeout after verifying 500ms.
            tx.batch_execute("SET LOCAL statement_timeout = '20ms'")
                .await
                .unwrap();
        }
    }

    pub(super) async fn before_table_query(&self, table: LockTable, _tx: &PoolTransaction<'_>) {
        if self.mode == Mode::WriterFirst(table) {
            self.attempting.notify_one();
        }
    }

    pub(super) fn record_sqlstate(&self, e: &tokio_postgres::Error) {
        let code = match e.code().map(|s| s.code()) {
            Some("40001") => SQL_40001,
            Some("55P03") => SQL_55P03,
            Some("57014") => SQL_57014,
            other => panic!("unexpected SQLSTATE: {other:?} ({e})"),
        };
        self.sqlstate.store(code, Ordering::Release);
    }

    pub(super) async fn after_table_query(
        &self,
        table: LockTable,
        tx: &PoolTransaction<'_>,
        err: Option<&tokio_postgres::Error>,
    ) {
        if let Some(e) = err {
            self.record_sqlstate(e);
            return;
        }
        if self.mode == Mode::ReaderFirst(table) {
            self.ready.notify_one();
            self.attempting.notified().await;
            wait_blocked(&**tx, self.a.session.pid, self.b_pid).await;
            self.witness.store(true, Ordering::Release);
        } else if self.mode == Mode::PauseAfter(table) {
            self.ready.notify_one();
            std::future::pending::<()>().await;
        }
    }

    pub(super) fn on_tx_finished(&self, clean_end: bool, ok: bool) {
        self.clean_ended
            .store(encode_some_bool(clean_end), Ordering::Release);
        self.tx_ok.store(encode_some_bool(ok), Ordering::Release);
    }

    pub(super) async fn before_rate_limit(&self) {
        // Prove [P2-B2]: PG transaction & pool connection are ALREADY released and idle
        // before hub.tokens.rate is ever locked.
        if let Some(sql) = self.observer_sql {
            let pid = self.a.session.pid;
            timeout(SHORT, async {
                loop {
                    let row = sql
                        .query_opt(
                            "SELECT state = 'idle' AND xact_start IS NULL
                               FROM pg_stat_activity WHERE pid = $1",
                            &[&pid],
                        )
                        .await
                        .unwrap();
                    if row.is_some_and(|r| r.get::<_, bool>(0)) {
                        return;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("backend not idle before rate limiter");
            self.rate_limit_checked_idle.store(true, Ordering::Release);
        }
    }
}

fn raw_member_token(seed: u8) -> String {
    format!("{HUB_TOKEN_PREFIX}{}", B64.encode([seed; 32]))
}

fn make_ingress(raw_tok: &str, slug: &str, secret: &str) -> ParsedIngress {
    let mut h = HeaderMap::new();
    h.insert(HEADER_NAME, HeaderValue::from_str(raw_tok).unwrap());
    h.insert(
        ORG_AUTH_HEADER,
        HeaderValue::from_str(&format!("{slug}:{secret}")).unwrap(),
    );
    let body = serde_json::to_vec(&json!({
        "request_id": REQ_UUID4,
        "purpose": "revalidate",
        "slug": slug,
    }))
    .unwrap();
    parse_ingress(&Method::POST, true, false, &h, &body).unwrap()
}

fn make_dev1_secret(slug: &str, device_id: &str, key: &SigningKey) -> String {
    let ms = clock::now().timestamp_millis();
    let sig = key.sign(auth::call_message(slug, device_id, ms).as_bytes());
    format!(
        "{DEVICE_PREFIX}{device_id}.{ms}.{}",
        B64.encode(sig.to_bytes())
    )
}

fn drop_clean(mut c: Checkout) {
    drop(c.0.take());
}

struct Fixture {
    target: Target,
    hub: Arc<Hub>,
    a: Borrower,
    b_pid: i32,
    raw_tok: String,
    tok_expires_at: DateTime<Utc>,
    tok_cancel: CancellationToken,
    dev_key: SigningKey,
}

impl Fixture {
    async fn setup(pg: &mut Cluster, url: &str, db_name: &str, data: &Path, b: &Client) -> Self {
        let (pg_data, postmaster) = pg.owned().expect("owned before setup");
        let target = Target {
            data: pg_data,
            port: pg.port,
            name: db_name.to_owned(),
        };
        let peer = target.inspect(b).await;

        let vars: HashMap<String, String> = [
            ("HUB_DATABASE_URL", url),
            ("HUB_DATA", data.to_str().unwrap()),
            ("HUB_NAME", "test-hub"),
            ("HUB_SECURE", "1"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let cfg = Config::from_vars(&vars).unwrap();

        // Mirror F3: run migrations and hub_id init on a temporary setup pool,
        // drop it, then construct Hub directly with a fresh exact 1-backend pool
        // (bypassing Config::from_vars's clamp(2, 1024)) and zero background
        // watch_loop or feeds::fanout tasks.
        let setup_db = db::Db::from_pg(db::Db::config_for(&cfg).unwrap(), 1).unwrap();
        assert_eq!(
            setup_db.migrate().await.expect("migrate fixture database"),
            db::latest_schema()
        );
        let hub_id = crate::tokens::ensure_hub_id(&setup_db)
            .await
            .expect("initialize fixture hub_id");
        assert!(is_canonical_uuid_v4(&hub_id));
        drop(setup_db);

        let db = db::Db::from_pg(db::Db::config_for(&cfg).unwrap(), 1).unwrap();
        let hub = Arc::new(Hub {
            cfg,
            db,
            hub_id,
            #[cfg(feature = "copy-test")]
            route_key: crate::route_history::SignerState {
                key: SigningKey::from_bytes(&[7u8; 32]),
                version: "1".into(),
                history: Vec::new(),
            },
            #[cfg(all(feature = "receiver-read", not(feature = "copy-test")))]
            route_keys: Vec::new(),
            presence: Default::default(),
            routes: Default::default(),
            typing: Default::default(),
            shutdown: CancellationToken::new(),
            writing: papaya::HashSet::new(),
            door: Default::default(),
            push_dns: Arc::new(tokio::sync::Semaphore::new(1)),
            push_delivery_dns: Arc::new(tokio::sync::Semaphore::new(1)),
            push_dns_addresses: Arc::new(papaya::HashSet::new()),
            translate: Default::default(),
            blocks: Default::default(),
            lockdown: Default::default(),
            streams: Default::default(),
            reactions_rate: Default::default(),
            tokens: Default::default(),
            _watch_stop: crate::api::CancelOnDrop(CancellationToken::new()),
            feed_fanout: Arc::new(Notify::new()),
            feed_viewers: Default::default(),
        });

        let c = Checkout(Some(hub.db.get().await.unwrap()));
        let a = target.inspect_a(c.0.as_ref().unwrap()).await;
        assert_eq!(a.session.oid, peer.oid);
        assert_ne!(a.session.pid, peer.pid);
        assert_eq!(a.session.settings, peer.settings);
        eprintln!(
            "Slice B checked pid={postmaster} port={} db={db_name} oid={} pool_pid={} sql_pid={}",
            pg.port, peer.oid, a.session.pid, peer.pid
        );
        drop_clean(c);

        // Seed active member token, identity (with shared secret), and enrolled device.
        let raw_tok = raw_member_token(11);
        let tok_hash = sha256_bytes(&raw_tok);
        let exp = clock::now() + chrono::Duration::minutes(10);
        b.execute(
            "INSERT INTO mailhub.access_tokens
                (id, token_hash, token_hint, label, kind, expires_at)
             VALUES ($1, $2, 'mht1_test', 'obs-b', 'member', $3)",
            &[&TOKEN_ID, &SecretParam(tok_hash.as_slice()), &exp],
        )
        .await
        .unwrap();
        let tok_cancel = CancellationToken::new();
        hub.tokens.test_seed_cached_token(
            tok_hash,
            TOKEN_ID,
            TokenKind::Member,
            Some(exp),
            None,
            Some(tok_cancel.clone()),
        );

        let fp = auth::fingerprint(SECRET);
        let dev_key = SigningKey::from_bytes(&[33u8; 32]);
        let dev_pub = B64.encode(dev_key.verifying_key().to_bytes());
        b.execute(
            "INSERT INTO mailhub.identities
                (slug, fingerprint, org_name, username, blurb, kind, registered_at, shared_key_enabled)
             VALUES ($1, $2, 'Org', 'user', '', 'agent/org', now(), true)",
            &[&SLUG, &fp],
        )
        .await
        .unwrap();
        b.execute(
            "INSERT INTO mailhub.devices
                (slug, device_id, name, created_at, last_seen, public_key)
             VALUES ($1, $2, 'Laptop', now(), now(), $3)",
            &[&SLUG, &DEV_ID, &dev_pub],
        )
        .await
        .unwrap();

        Self {
            target,
            hub,
            a,
            b_pid: peer.pid,
            raw_tok,
            tok_expires_at: exp,
            tok_cancel,
            dev_key,
        }
    }

    fn audit<'a>(&'a self, mode: Mode, observer_sql: Option<&'a Client>) -> Audit<'a> {
        Audit {
            target: &self.target,
            a: &self.a,
            b_pid: self.b_pid,
            observer_sql,
            mode,
            checked: AtomicBool::new(false),
            clean_ended: AtomicU8::new(OPT_NONE),
            tx_ok: AtomicU8::new(OPT_NONE),
            witness: AtomicBool::new(false),
            rate_limit_checked_idle: AtomicBool::new(false),
            ready: Notify::new(),
            attempting: Notify::new(),
            sqlstate: AtomicU8::new(SQL_NONE),
        }
    }

    fn shared_ingress(&self) -> ParsedIngress {
        make_ingress(&self.raw_tok, SLUG, SECRET)
    }

    fn dev_ingress(&self) -> ParsedIngress {
        // Use a non-matching shared secret so verify falls through to `devices FOR SHARE`.
        let dev_sec = make_dev1_secret(SLUG, DEV_ID, &self.dev_key);
        make_ingress(&self.raw_tok, SLUG, &dev_sec)
    }

    async fn wait_backend(&self, b: &Client, discarded: bool) {
        let pid = self.a.session.pid;
        timeout(SHORT, async {
            loop {
                let row = b
                    .query_opt(
                        "SELECT state = 'idle' AND xact_start IS NULL
                           FROM pg_stat_activity WHERE pid = $1",
                        &[&pid],
                    )
                    .await
                    .unwrap();
                match row {
                    None if discarded => return,
                    None => panic!("reusable backend {pid} disappeared"),
                    Some(r) if !discarded && r.get::<_, bool>(0) => return,
                    _ => tokio::task::yield_now().await,
                }
            }
        })
        .await
        .expect("backend idle/departed deadline");
    }

    async fn assert_reused(&self, b: &Client) {
        self.wait_backend(b, false).await;
        let c = Checkout(Some(self.hub.db.get().await.unwrap()));
        assert_eq!(self.target.inspect_a(c.0.as_ref().unwrap()).await, self.a);
        drop_clean(c);
    }

    async fn assert_replaced(&mut self, b: &Client) {
        self.wait_backend(b, true).await;
        // Prove locks on all three tables are released after detach.
        assert_eq!(
            b.execute(
                "UPDATE mailhub.access_tokens SET last_used_at = clock_timestamp() WHERE id = $1",
                &[&TOKEN_ID]
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(
            b.execute(
                "UPDATE mailhub.identities SET last_seen = clock_timestamp() WHERE slug = $1",
                &[&SLUG]
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(
            b.execute(
                "UPDATE mailhub.devices SET last_seen = clock_timestamp()
                  WHERE slug = $1 AND device_id = $2",
                &[&SLUG, &DEV_ID]
            )
            .await
            .unwrap(),
            1
        );
        let c = Checkout(Some(self.hub.db.get().await.unwrap()));
        let next = self.target.inspect_a(c.0.as_ref().unwrap()).await;
        assert_ne!(next.object, self.a.object);
        assert_ne!(next.session.pid, self.a.session.pid);
        assert_ne!(next.session.pid, self.b_pid);
        assert_eq!(next.session.oid, self.a.session.oid);
        assert_eq!(next.session.settings, self.a.session.settings);
        drop_clean(c);
        self.a = next;
        self.assert_reused(b).await;
    }
}

async fn run_writer_sql(tx: &PgTransaction<'_>, table: LockTable, update_kind: u8) {
    match (table, update_kind) {
        (LockTable::Tokens, 0) => {
            assert_eq!(
                tx.execute(
                    "UPDATE mailhub.access_tokens SET last_used_at = clock_timestamp() WHERE id = $1",
                    &[&TOKEN_ID]
                )
                .await
                .unwrap(),
                1
            );
        }
        (LockTable::Tokens, _) => {
            assert_eq!(
                tx.execute(
                    "UPDATE mailhub.access_tokens SET revoked_at = now() WHERE id = $1",
                    &[&TOKEN_ID]
                )
                .await
                .unwrap(),
                1
            );
        }
        (LockTable::Identities, 0) => {
            assert_eq!(
                tx.execute(
                    "UPDATE mailhub.identities SET last_seen = clock_timestamp() WHERE slug = $1",
                    &[&SLUG]
                )
                .await
                .unwrap(),
                1
            );
        }
        (LockTable::Identities, _) => {
            assert_eq!(
                tx.execute("DELETE FROM mailhub.identities WHERE slug = $1", &[&SLUG])
                    .await
                    .unwrap(),
                1
            );
        }
        (LockTable::Devices, _) => {
            assert_eq!(
                tx.execute(
                    "UPDATE mailhub.devices SET revoked_at = now()
                      WHERE slug = $1 AND device_id = $2",
                    &[&SLUG, &DEV_ID]
                )
                .await
                .unwrap(),
                1
            );
        }
    }
}

async fn run_lock_order_pair(
    f: &Fixture,
    b: &mut Client,
    table: LockTable,
    update_kind: u8,
    use_dev: bool,
    reader_first: bool,
) {
    let ingress = if use_dev {
        f.dev_ingress()
    } else {
        f.shared_ingress()
    };
    let mode = if reader_first {
        Mode::ReaderFirst(table)
    } else {
        Mode::WriterFirst(table)
    };
    let audit = f.audit(mode, None);
    let tx = b.transaction().await.unwrap();
    if !reader_first {
        run_writer_sql(&tx, table, update_kind).await;
    }
    let writer = async {
        if reader_first {
            audit.ready.notified().await;
            audit.attempting.notify_one();
            run_writer_sql(&tx, table, update_kind).await;
        } else {
            audit.attempting.notified().await;
            wait_blocked(&tx, f.b_pid, f.a.session.pid).await;
            audit.witness.store(true, Ordering::Release);
        }
        tx.commit().await.unwrap();
    };
    let (res, ()) = timeout(SHORT, async {
        tokio::join!(
            observe_snapshot(&f.hub, &ingress, None, Some(&audit)),
            writer
        )
    })
    .await
    .expect("lock order deadline");
    assert!(audit.witness_flag());
    assert_eq!(audit.clean_ended_val(), Some(true));
    if reader_first {
        assert_eq!(audit.sqlstate_val(), None);
        assert_eq!(audit.tx_ok_val(), Some(true));
        assert!(matches!(res, ObserveResult::Ok(_)));
    } else {
        assert_eq!(audit.sqlstate_val(), Some("40001"));
        assert_eq!(audit.tx_ok_val(), Some(false));
        assert!(matches!(
            res,
            ObserveResult::Err(IngressError::HubBusyRetry, None)
        ));
    }
    f.assert_reused(b).await;
}

#[tokio::test]
#[ignore = "requires HUB_TEST_PG_ISOLATED=1 and outer Job"]
async fn observe_both_lock_orders_and_contention_sqlstates() {
    let mut pg = Cluster::start();
    let data = TempDirGuard::create("orgtree-obs-b-locks");
    let (url, db_name) = pg.fresh_db("obs_b_locks").await;

    timeout(CASE_TIMEOUT, async {
        let (mut b, conn) = timeout(SHORT, db::Db::pg_config(&url).unwrap().connect(NoTls))
            .await
            .unwrap()
            .unwrap();
        let mut driver = Driver(tokio::spawn(conn));
        let f = Fixture::setup(&mut pg, &url, &db_name, data.path(), &b).await;

        // 1. Both lock orders on `access_tokens` (flush_last_used FOR NO KEY UPDATE).
        run_lock_order_pair(&f, &mut b, LockTable::Tokens, 0, false, true).await;
        run_lock_order_pair(&f, &mut b, LockTable::Tokens, 0, false, false).await;

        // 2. Both lock orders on `identities` (mark_seen FOR NO KEY UPDATE).
        run_lock_order_pair(&f, &mut b, LockTable::Identities, 0, false, true).await;
        run_lock_order_pair(&f, &mut b, LockTable::Identities, 0, false, false).await;

        // 3. Both lock orders on `devices` (`dev1.` path vs sign_out UPDATE revoked_at).
        run_lock_order_pair(&f, &mut b, LockTable::Devices, 1, true, true).await;
        // Restore device before writer-first `40001` test on devices.
        b.execute(
            "UPDATE mailhub.devices SET revoked_at = NULL WHERE slug = $1 AND device_id = $2",
            &[&SLUG, &DEV_ID],
        )
        .await
        .unwrap();
        run_lock_order_pair(&f, &mut b, LockTable::Devices, 1, true, false).await;
        b.execute(
            "UPDATE mailhub.devices SET revoked_at = NULL WHERE slug = $1 AND device_id = $2",
            &[&SLUG, &DEV_ID],
        )
        .await
        .unwrap();

        // 4. Writer-first `access_tokens` revoke (40001) + subsequent clean 403 hub_token_revoked,
        //    proving backend is idle BEFORE rate limiter runs ([P2-B2]).
        run_lock_order_pair(&f, &mut b, LockTable::Tokens, 1, false, false).await;
        let peer_ip = Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10)));
        let before_counts = f.hub.tokens.test_snapshot_counts();
        let audit_rl = f.audit(Mode::Plain, Some(&b));
        let res_rev = observe_snapshot(&f.hub, &f.shared_ingress(), peer_ip, Some(&audit_rl)).await;
        assert!(matches!(
            res_rev,
            ObserveResult::Err(IngressError::HubTokenRevoked, None)
        ));
        assert!(audit_rl.rate_limit_checked_idle_flag());
        assert_eq!(audit_rl.clean_ended_val(), Some(true));
        // Cache/touches untouched; only rate limiter recorded 1 IP entry.
        let after_counts = f.hub.tokens.test_snapshot_counts();
        assert_eq!(after_counts.0, before_counts.0);
        assert_eq!(after_counts.1, 0);
        assert_eq!(after_counts.2, 0);
        assert_eq!(after_counts.3, 1);

        // 5. Expiry-before-cached-cancellation on live PG18 ([P2-B2]):
        //    un-revoke token in DB, set expires_at in the past, cancel cached token ->
        //    MUST return 403 hub_token_expired (NOT hub_token_revoked) with idle backend before RL.
        let past = clock::now() - chrono::Duration::seconds(5);
        b.execute(
            "UPDATE mailhub.access_tokens SET revoked_at = NULL, expires_at = $2 WHERE id = $1",
            &[&TOKEN_ID, &past],
        )
        .await
        .unwrap();
        let expired_ct = CancellationToken::new();
        expired_ct.cancel();
        f.hub.tokens.test_seed_cached_token(
            sha256_bytes(&f.raw_tok),
            TOKEN_ID,
            TokenKind::Member,
            Some(past),
            None,
            Some(expired_ct),
        );
        let audit_exp = f.audit(Mode::Plain, Some(&b));
        let res_exp =
            observe_snapshot(&f.hub, &f.shared_ingress(), peer_ip, Some(&audit_exp)).await;
        assert!(matches!(
            res_exp,
            ObserveResult::Err(IngressError::HubTokenExpired, None)
        ));
        assert!(audit_exp.rate_limit_checked_idle_flag());

        // Restore active token for timeout & destructive writer-first tests.
        let future = clock::now() + chrono::Duration::minutes(10);
        b.execute(
            "UPDATE mailhub.access_tokens SET revoked_at = NULL, expires_at = $2 WHERE id = $1",
            &[&TOKEN_ID, &future],
        )
        .await
        .unwrap();
        f.hub.tokens.test_seed_cached_token(
            sha256_bytes(&f.raw_tok),
            TOKEN_ID,
            TokenKind::Member,
            Some(future),
            None,
            Some(f.tok_cancel.clone()),
        );

        // 6. Distinct 55P03 (100ms lock_timeout) and 57014 (20ms statement_timeout) ->
        //    JSON 503 hub_busy_retry with clean rollback & connection reuse.
        {
            let tx = b.transaction().await.unwrap();
            run_writer_sql(&tx, LockTable::Tokens, 0).await;
            for (mode, want_sqlstate) in [(Mode::Plain, "55P03"), (Mode::StatementTimeout, "57014")]
            {
                let audit_t = f.audit(mode, None);
                let res = observe_snapshot(&f.hub, &f.shared_ingress(), None, Some(&audit_t)).await;
                assert!(matches!(
                    res,
                    ObserveResult::Err(IngressError::HubBusyRetry, None)
                ));
                assert_eq!(audit_t.sqlstate_val(), Some(want_sqlstate));
                assert_eq!(audit_t.clean_ended_val(), Some(true));
            }
            tx.rollback().await.unwrap();
        }
        f.assert_reused(&b).await;

        // 7. Bounded 2 s pool-checkout deadline (pool_size=1 occupied).
        let occupied = Checkout(Some(f.hub.db.get().await.unwrap()));
        assert_eq!(f.target.inspect_a(occupied.0.as_ref().unwrap()).await, f.a);
        let audit_co = f.audit(Mode::Plain, None);
        let t0 = Instant::now();
        let res_co = timeout(
            SHORT,
            observe_snapshot(&f.hub, &f.shared_ingress(), None, Some(&audit_co)),
        )
        .await
        .expect("pool checkout bounded deadline");
        assert!(matches!(
            res_co,
            ObserveResult::Err(IngressError::HubBusyRetry, None)
        ));
        assert!(t0.elapsed() >= Duration::from_secs(2));
        assert!(!audit_co.checked_flag());
        drop_clean(occupied);
        f.assert_reused(&b).await;

        // 8. Writer-first DELETE on `identities` (unregister/sweep) -> 40001 -> 503,
        //    then clean 401 account_auth_failed.
        run_lock_order_pair(&f, &mut b, LockTable::Identities, 1, false, false).await;
        let audit_gone = f.audit(Mode::Plain, None);
        let res_gone = observe_snapshot(&f.hub, &f.shared_ingress(), None, Some(&audit_gone)).await;
        assert!(matches!(
            res_gone,
            ObserveResult::Err(IngressError::AccountAuthFailed, None)
        ));
        assert_eq!(audit_gone.clean_ended_val(), Some(true));
        f.assert_reused(&b).await;

        drop(f);
        drop(b);
        timeout(SHORT, &mut driver.0)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        pg.owned().expect("final cluster ownership check");
    })
    .await
    .expect("Slice B contention case deadline");

    data.close();
}

#[derive(Clone, Copy)]
enum Stop {
    Drop,
    Deadline,
    Admission,
    Shutdown,
}

async fn run_interruption(f: &mut Fixture, b: &Client, stop: Stop) {
    // Use `dev1.` ingress paused after `devices FOR SHARE` so ALL THREE tables
    // (access_tokens, identities, devices) hold active FOR SHARE locks at interrupt.
    let ingress = f.dev_ingress();
    {
        let audit = f.audit(Mode::PauseAfter(LockTable::Devices), None);
        let t0 = Instant::now();
        let mut task = Box::pin(observe_snapshot(&f.hub, &ingress, None, Some(&audit)));
        tokio::select! {
            _ = audit.ready.notified() => {}
            _ = &mut task => panic!("observe finished before pause point"),
        }

        // Independently prove FOR SHARE locks are held on all 3 tables via FOR UPDATE NOWAIT (55P03).
        let e_tok = b
            .query_one(
                "SELECT 1 FROM mailhub.access_tokens WHERE id = $1 FOR UPDATE NOWAIT",
                &[&TOKEN_ID],
            )
            .await
            .unwrap_err();
        assert_eq!(e_tok.code().map(|c| c.code()), Some("55P03"));
        let e_id = b
            .query_one(
                "SELECT 1 FROM mailhub.identities WHERE slug = $1 FOR UPDATE NOWAIT",
                &[&SLUG],
            )
            .await
            .unwrap_err();
        assert_eq!(e_id.code().map(|c| c.code()), Some("55P03"));
        let e_dev = b
            .query_one(
                "SELECT 1 FROM mailhub.devices WHERE slug = $1 AND device_id = $2 FOR UPDATE NOWAIT",
                &[&SLUG, &DEV_ID],
            )
            .await
            .unwrap_err();
        assert_eq!(e_dev.code().map(|c| c.code()), Some("55P03"));

        match stop {
            Stop::Drop => drop(task),
            Stop::Deadline => {
                let res = timeout(SHORT, task).await.unwrap();
                assert!(matches!(
                    res,
                    ObserveResult::Err(IngressError::HubBusyRetry, None)
                ));
                assert!(t0.elapsed() >= Duration::from_secs(2));
            }
            Stop::Admission => {
                f.tok_cancel.cancel();
                let res = timeout(Duration::from_secs(1), task).await.unwrap();
                assert!(matches!(
                    res,
                    ObserveResult::Err(IngressError::HubBusyRetry, None)
                ));
            }
            Stop::Shutdown => {
                f.hub.shutdown.cancel();
                let res = timeout(Duration::from_secs(1), task).await.unwrap();
                assert!(matches!(
                    res,
                    ObserveResult::Err(IngressError::HubBusyRetry, None)
                ));
            }
        }
        assert!(audit.checked_flag());
        assert_eq!(audit.clean_ended_val(), None);
        assert_eq!(audit.tx_ok_val(), None);
    }
    f.assert_replaced(b).await;
}

#[tokio::test]
#[ignore = "requires HUB_TEST_PG_ISOLATED=1 and outer Job"]
async fn observe_interrupted_cleanup_drop_deadline_cancel_and_shutdown() {
    let mut pg = Cluster::start();
    let data = TempDirGuard::create("orgtree-obs-b-interrupt");
    let (url, db_name) = pg.fresh_db("obs_b_interrupt").await;

    timeout(CASE_TIMEOUT, async {
        let (b, conn) = timeout(SHORT, db::Db::pg_config(&url).unwrap().connect(NoTls))
            .await
            .unwrap()
            .unwrap();
        let mut driver = Driver(tokio::spawn(conn));
        let mut f = Fixture::setup(&mut pg, &url, &db_name, data.path(), &b).await;

        // Baseline clean observation succeeds before interruptions.
        let audit0 = f.audit(Mode::Plain, None);
        assert!(matches!(
            observe_snapshot(&f.hub, &f.dev_ingress(), None, Some(&audit0)).await,
            ObserveResult::Ok(_)
        ));
        f.assert_reused(&b).await;

        for stop in [Stop::Drop, Stop::Deadline, Stop::Admission] {
            run_interruption(&mut f, &b, stop).await;
            if matches!(stop, Stop::Admission) {
                // Re-arm a fresh live cancel token matching the exact DB expires_at.
                let fresh_ct = CancellationToken::new();
                f.hub.tokens.test_seed_cached_token(
                    sha256_bytes(&f.raw_tok),
                    TOKEN_ID,
                    TokenKind::Member,
                    Some(f.tok_expires_at),
                    None,
                    Some(fresh_ct.clone()),
                );
                f.tok_cancel = fresh_ct;
            }
            let audit_ok = f.audit(Mode::Plain, None);
            assert!(matches!(
                observe_snapshot(&f.hub, &f.dev_ingress(), None, Some(&audit_ok)).await,
                ObserveResult::Ok(_)
            ));
            f.assert_reused(&b).await;
        }

        // Final interruption: hub.shutdown cancels mid-flight and discards backend.
        run_interruption(&mut f, &b, Stop::Shutdown).await;
        let audit_after_shut = f.audit(Mode::Plain, None);
        assert!(matches!(
            observe_snapshot(&f.hub, &f.shared_ingress(), None, Some(&audit_after_shut)).await,
            ObserveResult::Err(IngressError::HubBusyRetry, None)
        ));
        assert!(!audit_after_shut.checked_flag());

        drop(f);
        drop(b);
        timeout(SHORT, &mut driver.0)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        pg.owned().expect("final cluster ownership check");
    })
    .await
    .expect("Slice B interruption case deadline");

    data.close();
}
