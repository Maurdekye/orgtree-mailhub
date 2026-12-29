//! Only for a fresh isolated TestPg clone under the external Job.
//! No handler, startup, watcher, migration runner or ordinary cache refill.
use super::{
    support::{self, TestPg},
    *,
};
use crate::{
    tokens::{sha256_bytes, TokenRecord, VerifyOutcome},
    Config,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use http::HeaderMap;
use std::{
    cell::Cell,
    env, fs,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{sync::Notify, task::JoinHandle, time::timeout};
use tokio_postgres::{Client, GenericClient, NoTls, Transaction};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const SHORT: Duration = Duration::from_secs(5);
const TOKEN: &str = "tok_0123456789abcdef";
const INSTANCE: &str = "95ab826a-1406-46a2-b5be-dfb138ae3d98";

// Same owned-run checks as proof_lifecycle.rs. The caller must check the
// exact template root and audit process/port/residue on exit.
struct Cluster {
    pg: Option<TestPg>,
    root: PathBuf,
    port: u16,
}

impl Cluster {
    fn start() -> Self {
        assert_eq!(env::var("HUB_TEST_PG_ISOLATED").as_deref(), Ok("1"));
        for (key, _) in env::vars_os() {
            let k = key.to_string_lossy().to_ascii_uppercase();
            assert!(
                !k.starts_with("PG")
                    && !k.starts_with("HUB_DATABASE_")
                    && k != "HUB_TEST_DATABASE_URL"
                    && k != "DATABASE_URL",
                "database override"
            );
        }
        let path = PathBuf::from(env::var_os("HUB_TEST_PG").unwrap());
        assert!(path.is_absolute());
        let root = path.canonicalize().unwrap();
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
}

impl Drop for Cluster {
    fn drop(&mut self) {
        if let Some((data, pid)) = self.owned() {
            let run = data.parent().unwrap();
            eprintln!(
                "F3 teardown pid={pid} port={} run={}",
                self.port,
                run.file_name().unwrap().to_string_lossy()
            );
            drop(self.pg.take());
            if run.try_exists().unwrap_or(true) {
                eprintln!("F3 isolated PG residue or inaccessible run");
                if !std::thread::panicking() {
                    panic!("unverified cleanup");
                }
            }
        } else {
            // Never aim pg_ctl or directory cleanup at an uncertain owner.
            // The mandatory outer Job owns containment on failure.
            std::mem::forget(self.pg.take());
            eprintln!("F3 ownership lost, require Job teardown and residue audit");
            if !std::thread::panicking() {
                panic!("unverified cluster");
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
struct Session {
    pid: i32,
    oid: u32,
    settings: Vec<String>,
}
impl Target {
    async fn inspect(&self, c: &Client) -> Session {
        let r=c.query_one("SELECT current_setting('data_directory'),current_database()::text,
            host(inet_server_addr()),inet_server_port(),session_user::text,current_user::text,
            pg_backend_pid(),oid,current_setting('search_path'), ARRAY[
            current_setting('statement_timeout'),current_setting('lock_timeout'),
            current_setting('idle_in_transaction_session_timeout'),current_setting('transaction_isolation'),
            current_setting('transaction_read_only')] FROM pg_catalog.pg_database
            WHERE datname=current_database()", &[]).await.unwrap();
        let data = Path::new(r.get::<_, &str>(0));
        assert!(data.is_absolute());
        assert_eq!(data.canonicalize().unwrap(), self.data);
        assert_eq!(r.get::<_, &str>(1), self.name);
        assert_eq!(r.get::<_, &str>(2), "127.0.0.1");
        assert_eq!(r.get::<_, i32>(3), i32::from(self.port));
        for i in [4usize, 5] {
            assert_eq!(r.get::<_, &str>(i), "hubtest");
        }
        assert_eq!(r.get::<_, &str>(8), "mailhub");
        let s = Session {
            pid: r.get(6),
            oid: r.get(7),
            settings: r.get(9),
        };
        assert!(s.pid > 0 && s.oid != 0);
        s
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Borrower {
    object: String,
    session: Session,
}

impl Target {
    async fn inspect_a(&self, c: &Object) -> Borrower {
        Borrower {
            object: Object::id(c).to_string(),
            session: self.inspect(c).await,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Plain,
    StatementTimeout,
    ReaderFirst,
    RevokeFirst,
    Pause,
}

pub(super) struct Audit<'a> {
    target: &'a Target,
    a: &'a Borrower,
    b: i32,
    mode: Mode,
    checked: Cell<bool>,
    pub(super) ended: Cell<Option<bool>>,
    witness: Cell<bool>,
    ready: Notify,
    attempting: Notify,
    sqlstate: Cell<Option<&'static str>>,
}

async fn blocked(c: &impl GenericClient, holder: i32, waiter: i32) {
    timeout(SHORT, async {
        loop {
            let pids: Vec<i32> = c
                .query_one("SELECT pg_blocking_pids($1)", &[&waiter])
                .await
                .unwrap()
                .get(0);
            if !pids.is_empty() {
                assert_eq!(pids, vec![holder]);
                eprintln!("F3 waiter={waiter} blocked solely by {holder}");
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("no blocker witness");
}

impl Audit<'_> {
    pub(super) async fn checked(&self, c: &Object) {
        assert_eq!(self.target.inspect_a(c).await, *self.a);
        assert!(!self.checked.replace(true));
    }

    pub(super) async fn before_query(&self, tx: &deadpool_postgres::Transaction<'_>) {
        assert!(self.checked.get());
        let r = tx.query_one(
            "SELECT current_setting('transaction_isolation'),
            current_setting('transaction_read_only'),current_setting('lock_timeout'),
            current_setting('statement_timeout'),current_setting('idle_in_transaction_session_timeout'),
            pg_backend_pid()", &[]
        ).await.unwrap();
        for (i, expected) in ["repeatable read", "off", "100ms", "500ms", "2s"]
            .iter()
            .enumerate()
        {
            assert_eq!(r.get::<_, &str>(i), *expected);
        }
        assert_eq!(r.get::<_, i32>(5), self.a.session.pid);
        // Force the statement deadline to win over the real 100 ms lock
        // timeout in just this negative case, after checking all settings.
        if self.mode == Mode::StatementTimeout {
            tx.batch_execute("SET LOCAL statement_timeout='20ms'")
                .await
                .unwrap();
        }
        if self.mode == Mode::RevokeFirst {
            self.attempting.notify_one();
        }
    }

    pub(super) async fn after_query(
        &self,
        tx: &deadpool_postgres::Transaction<'_>,
        result: &Result<Option<tokio_postgres::Row>, tokio_postgres::Error>,
    ) {
        if let Err(e) = result {
            let code = match e.code().map(|s| s.code()) {
                Some("40001") => "40001",
                Some("55P03") => "55P03",
                Some("57014") => "57014",
                _ => panic!("unexpected query error"),
            };
            self.sqlstate.set(Some(code));
            eprintln!("F3 SQLSTATE={code}");
            return;
        }
        if self.mode == Mode::ReaderFirst || self.mode == Mode::Pause {
            assert!(matches!(result, Ok(Some(_))));
            self.ready.notify_one();
            if self.mode == Mode::Pause {
                std::future::pending::<()>().await
            }
            self.attempting.notified().await;
            blocked(&**tx, self.a.session.pid, self.b).await;
            self.witness.set(true);
        }
    }
}

struct Fixture {
    target: Target,
    hub: Hub,
    headers: HeaderMap,
    token: AdmittedToken,
    a: Borrower,
    b: i32,
}

fn raw() -> String {
    format!("mht1_{}", URL_SAFE_NO_PAD.encode([0u8; 32]))
}

fn cached(hub: &Hub) -> AdmittedToken {
    match hub.tokens.verify_raw(&raw(), clock::now()) {
        VerifyOutcome::Active(t) => t,
        _ => panic!("synthetic cache no longer active"),
    }
}

fn fixture_hub(url: &str) -> Hub {
    let cfg = Config::from_vars(
        &[
            ("HUB_DATABASE_URL".into(), url.into()),
            ("HUB_SECURE".into(), "1".into()),
        ]
        .into_iter()
        .collect(),
    )
    .unwrap();
    let db = db::Db::from_pg(db::Db::config_for(&cfg).unwrap(), 1).unwrap();
    Hub {
        cfg,
        db,
        hub_id: INSTANCE.into(),
        slug: Default::default(),
        route_key: None,
        route_keys: Vec::new(),
        presence: Default::default(),
        typing: Default::default(),
        shutdown: CancellationToken::new(),
        writing: papaya::HashSet::new(),
        door: Default::default(),
        push_dns: Arc::new(tokio::sync::Semaphore::new(1)),
        push_delivery_dns: Arc::new(tokio::sync::Semaphore::new(1)),
        push_dns_addresses: Arc::new(papaya::HashSet::new()),
        translate: Default::default(),
        streams: Default::default(),
        blocks: Default::default(),
        lockdown: Default::default(),
        reactions_rate: Default::default(),
        tokens: Default::default(),
        _watch_stop: crate::api::CancelOnDrop(CancellationToken::new()),
        feed_fanout: Arc::new(Notify::new()),
        feed_viewers: Default::default(),
        routes: Default::default(), checked: Default::default(),
    }
}

impl Fixture {
    async fn setup(pg: &mut Cluster, url: &str, name: &str, b: &Client) -> Self {
        let hub = fixture_hub(url);
        let (data, postmaster) = pg.owned().expect("owned before setup");
        let target = Target {
            data,
            port: pg.port,
            name: name.into(),
        };
        let peer = target.inspect(b).await;
        let c = Checkout(Some(hub.db.get().await.unwrap()));
        let a = target.inspect_a(c.0.as_ref().unwrap()).await;
        assert_eq!(a.session.oid, peer.oid);
        assert_ne!(a.session.pid, peer.pid);
        assert_eq!(a.session.settings, peer.settings);
        eprintln!(
            "F3 checked pid={postmaster} port={} db={name} oid={} A={} B={} object={}",
            pg.port, peer.oid, a.session.pid, peer.pid, a.object
        );
        drop_clean(c);
        // Exact table only. No unrelated ALTERs or migration bookkeeping.
        let (ddl, _) = include_str!("../../../../migrations/0026_secure_hubs.sql")
            .split_once("CREATE INDEX IF NOT EXISTS access_tokens_active_idx")
            .unwrap();
        b.batch_execute("SET statement_timeout='4s'; SET lock_timeout='2s'; CREATE SCHEMA mailhub")
            .await
            .unwrap();
        b.batch_execute(ddl).await.unwrap();
        let end = clock::now() + chrono::Duration::minutes(10);
        assert_eq!(end.timestamp_subsec_nanos() % 1_000_000, 0);
        let hash = sha256_bytes(&raw());
        assert_eq!(
            b.execute(
                "INSERT INTO mailhub.access_tokens
            (id,token_hash,token_hint,label,kind,expires_at) VALUES ($1,$2,'-','db','member',$3)",
                &[&SecretParam(TOKEN), &SecretParam(hash.as_slice()), &end]
            )
            .await
            .unwrap(),
            1
        );
        // Use the real fast path, with no watcher or reload on the test pool.
        let member = TokenRecord {
            id: TOKEN.into(),
            kind: TokenKind::Member,
            label: "cache".into(),
            expires_at: Some(end),
            revoked_at: None,
        };
        {
            let mut state = hub.tokens.state.write().unwrap();
            state.by_hash.insert(hash, member.clone());
            state.by_id.insert(TOKEN.into(), member);
            state.cancels.insert(TOKEN.into(), CancellationToken::new());
        }
        let token = cached(&hub);
        let mut headers = HeaderMap::new();
        headers.insert(crate::tokens::HEADER_NAME, raw().parse().unwrap());
        Self {
            target,
            hub,
            headers,
            token,
            a,
            b: peer.pid,
        }
    }

    fn probe(&self) -> Probe<'_> {
        Probe {
            private_mode: true,
            scope: super::super::Scope {
                request: Uuid::from_u128(7),
                policy_generation: 1,
                fixed_secure: true,
                instance: INSTANCE,
            },
            headers: &self.headers,
            admitted: Some(&self.token),
            loaded: &[],
            shutdown: false,
        }
    }

    fn audit(&self, mode: Mode) -> Audit<'_> {
        Audit {
            target: &self.target,
            a: &self.a,
            b: self.b,
            mode,
            checked: Cell::new(false),
            ended: Cell::new(None),
            witness: Cell::new(false),
            ready: Notify::new(),
            attempting: Notify::new(),
            sqlstate: Cell::new(None),
        }
    }

    async fn expect(&self, yes: bool) {
        let audit = self.audit(Mode::Plain);
        assert_eq!(observe(&self.hub, &self.probe(), &audit).await, yes);
        assert!(audit.checked.get());
        assert_eq!(audit.ended.get(), Some(yes));
        assert_eq!(audit.sqlstate.get(), None);
    }

    async fn refused_before_checkout(&self, probe: &Probe<'_>) {
        let audit = self.audit(Mode::Plain);
        assert!(!observe(&self.hub, probe, &audit).await);
        assert!(!audit.checked.get());
    }

    async fn idle(&self, b: &Client, discarded: bool) {
        let pid = self.a.session.pid;
        timeout(SHORT, async {
            loop {
                let row = b
                    .query_opt(
                        "SELECT state='idle' AND xact_start IS NULL
                    FROM pg_stat_activity WHERE pid=$1",
                        &[&pid],
                    )
                    .await
                    .unwrap();
                match row {
                    None if discarded => break,
                    None => panic!("lost reusable backend"),
                    Some(r) if !discarded && r.get::<_, bool>(0) => break,
                    _ => tokio::task::yield_now().await,
                }
            }
        })
        .await
        .expect("backend state deadline");
        eprintln!("F3 A={pid} departed={discarded}");
    }

    async fn reuse(&self, b: &Client) {
        self.idle(b, false).await;
        let c = Checkout(Some(self.hub.db.get().await.unwrap()));
        assert_eq!(self.target.inspect_a(c.0.as_ref().unwrap()).await, self.a);
        drop_clean(c);
    }

    async fn replacement(&mut self, b: &Client) {
        // Neither pool capacity nor a changed object ID proves lock release.
        self.idle(b, true).await;
        assert_eq!(
            b.execute(
                "UPDATE mailhub.access_tokens SET last_used_at=clock_timestamp() WHERE id=$1",
                &[&SecretParam(TOKEN)]
            )
            .await
            .unwrap(),
            1
        );
        let c = Checkout(Some(self.hub.db.get().await.unwrap()));
        let next = self.target.inspect_a(c.0.as_ref().unwrap()).await;
        assert_ne!(next.object, self.a.object);
        assert_ne!(next.session.pid, self.a.session.pid);
        assert_ne!(next.session.pid, self.b);
        assert_eq!(next.session.oid, self.a.session.oid);
        assert_eq!(next.session.settings, self.a.session.settings);
        eprintln!(
            "F3 replacement old={} new={} A={} B={} oid={}",
            self.a.object, next.object, next.session.pid, self.b, next.session.oid
        );
        drop_clean(c);
        self.a = next;
        self.reuse(b).await;
    }
}

// Only for a checked fixture checkout that never started a transaction.
fn drop_clean(mut c: Checkout) {
    drop(c.0.take());
}

async fn revoke(tx: &Transaction<'_>) {
    assert_eq!(
        tx.execute(
            "UPDATE mailhub.access_tokens SET revoked_at=COALESCE(revoked_at,$2) WHERE id=$1",
            &[&SecretParam(TOKEN), &clock::now()]
        )
        .await
        .unwrap(),
        1
    );
}

async fn current(f: &mut Fixture, b: &mut Client) {
    f.expect(true).await;
    f.reuse(b).await;
    let end = f.token.expires_at.unwrap();
    assert!(live(
        &f.hub,
        &f.probe(),
        &f.token,
        end - chrono::Duration::milliseconds(1)
    ));
    assert!(!live(&f.hub, &f.probe(), &f.token, end));
    f.token.expires_at = None;
    f.expect(false).await;
    b.batch_execute("UPDATE mailhub.access_tokens SET expires_at=NULL")
        .await
        .unwrap();
    f.expect(true).await;
    f.hub.cfg.runtime_config_file = Some("absent.json".into());
    f.refused_before_checkout(&f.probe()).await;
    f.hub.cfg.runtime_config_file = None;
    f.hub.cfg.secure = false;
    f.refused_before_checkout(&f.probe()).await;
    f.hub.cfg.secure = true;
    let mut other = f.probe();
    other.scope.instance = "95ab826a-1406-46a2-b5be-dfb138ae3d99";
    f.refused_before_checkout(&other).await;
    for bad in [
        "tok_0123456789abcdeF",
        "tok_0123456789abcde",
        "key_0123456789abcdef",
    ] {
        f.token.id = bad.into();
        f.refused_before_checkout(&f.probe()).await;
    }
    f.token.id = "tok_1111111111111111".into();
    f.expect(false).await;
    f.token.id = TOKEN.into();
    f.headers.insert(
        crate::tokens::HEADER_NAME,
        format!("mht1_{}", URL_SAFE_NO_PAD.encode([1u8; 32]))
            .parse()
            .unwrap(),
    );
    f.expect(false).await;
    f.headers
        .insert(crate::tokens::HEADER_NAME, raw().parse().unwrap());
    b.batch_execute("UPDATE mailhub.access_tokens SET kind='operator'")
        .await
        .unwrap();
    f.expect(false).await;
    b.batch_execute("DELETE FROM mailhub.access_tokens")
        .await
        .unwrap();
    f.expect(false).await;
    f.reuse(b).await;
}

async fn race(f: &Fixture, b: &mut Client, reader_first: bool) {
    f.expect(true).await;
    let audit = f.audit(if reader_first {
        Mode::ReaderFirst
    } else {
        Mode::RevokeFirst
    });
    let probe = f.probe();
    let tx = b.transaction().await.unwrap();
    if !reader_first {
        revoke(&tx).await;
    }
    let revoker = async {
        if reader_first {
            audit.ready.notified().await;
            audit.attempting.notify_one();
            revoke(&tx).await;
        } else {
            audit.attempting.notified().await;
            blocked(&tx, f.b, f.a.session.pid).await;
            audit.witness.set(true);
        }
        tx.commit().await.unwrap();
    };
    let (value, ()) = timeout(SHORT, async {
        tokio::join!(observe(&f.hub, &probe, &audit), revoker)
    })
    .await
    .expect("ordering deadline");
    assert!(audit.witness.get());
    assert_eq!(
        audit.sqlstate.get(),
        if reader_first { None } else { Some("40001") }
    );
    assert_eq!(value, reader_first);
    assert_eq!(audit.ended.get(), Some(reader_first));
    f.reuse(b).await;
    let stale = cached(&f.hub);
    assert!(f.hub.tokens.is_active_member_id(TOKEN));
    assert_eq!(stale.id, f.token.id);
    assert!(live(&f.hub, &probe, &stale, clock::now()));
    assert!(b
        .query_one(
            "SELECT revoked_at IS NOT NULL FROM mailhub.access_tokens",
            &[]
        )
        .await
        .unwrap()
        .get::<_, bool>(0));
    f.expect(false).await;
    f.reuse(b).await;
}

async fn timeouts(f: &Fixture, b: &mut Client) {
    let tx = b.transaction().await.unwrap();
    revoke(&tx).await;
    for (mode, code) in [(Mode::Plain, "55P03"), (Mode::StatementTimeout, "57014")] {
        let audit = f.audit(mode);
        assert!(!observe(&f.hub, &f.probe(), &audit).await);
        assert_eq!(audit.sqlstate.get(), Some(code));
        assert_eq!(audit.ended.get(), Some(false));
    }
    tx.rollback().await.unwrap();
    f.reuse(b).await;
    let occupied = Checkout(Some(f.hub.db.get().await.unwrap()));
    assert_eq!(f.target.inspect_a(occupied.0.as_ref().unwrap()).await, f.a);
    let audit = f.audit(Mode::Plain);
    let start = Instant::now();
    assert!(!timeout(SHORT, observe(&f.hub, &f.probe(), &audit))
        .await
        .unwrap());
    assert!(start.elapsed() >= Duration::from_secs(2));
    assert!(!audit.checked.get());
    drop_clean(occupied);
    f.reuse(b).await;
    f.expect(true).await;
}

#[derive(Clone, Copy)]
enum Stop {
    Drop,
    Deadline,
    Admission,
    Shutdown,
}

async fn interrupted(f: &mut Fixture, b: &Client, stop: Stop) {
    {
        let audit = f.audit(Mode::Pause);
        let probe = f.probe();
        let start = Instant::now();
        let mut task = Box::pin(observe(&f.hub, &probe, &audit));
        tokio::select! {
            _ = audit.ready.notified()=>(),
            _ = &mut task=>panic!("did not reach locked observation"),
        }
        // Confirm the lock independently before interrupting the future.
        let err = b
            .query_one(
                "SELECT 1 FROM mailhub.access_tokens WHERE id=$1 FOR UPDATE NOWAIT",
                &[&SecretParam(TOKEN)],
            )
            .await
            .err()
            .expect("B must see the locked row");
        assert_eq!(err.code().unwrap().code(), "55P03");
        match stop {
            Stop::Drop => drop(task),
            Stop::Deadline => {
                assert!(!timeout(SHORT, task).await.unwrap());
                assert!(start.elapsed() >= Duration::from_secs(2));
            }
            Stop::Admission | Stop::Shutdown => {
                match stop {
                    Stop::Admission => f.token.cancel.cancel(),
                    _ => f.hub.shutdown.cancel(),
                }
                assert!(!timeout(Duration::from_secs(1), task).await.unwrap());
            }
        }
        assert!(audit.checked.get());
        assert_eq!(audit.ended.get(), None);
    }
    f.replacement(b).await;
}

enum Case {
    Current,
    ReaderFirst,
    RevokeFirst,
    Timeouts,
    Discard,
    Shutdown,
}
async fn run(case: Case) {
    let mut pg = Cluster::start();
    let url = timeout(
        Duration::from_secs(135),
        pg.pg.as_ref().unwrap().fresh_db("f3"),
    )
    .await
    .expect("setup deadline");
    let name = url.rsplit_once('/').unwrap().1;
    let suffix = name.strip_prefix("f3_").unwrap();
    assert!(suffix.len() == 12 && suffix.bytes().all(|x| x.is_ascii_hexdigit()));
    assert!(url == support::replace_db(&pg.pg.as_ref().unwrap().admin_url, name));
    timeout(Duration::from_secs(40), async {
        let (mut b, connection) = db::Db::pg_config(&url)
            .unwrap()
            .connect(NoTls)
            .await
            .unwrap();
        let mut driver = Driver(tokio::spawn(connection));
        let mut f = Fixture::setup(&mut pg, &url, name, &b).await;
        match case {
            Case::Current => current(&mut f, &mut b).await,
            Case::ReaderFirst => race(&f, &mut b, true).await,
            Case::RevokeFirst => race(&f, &mut b, false).await,
            Case::Timeouts => timeouts(&f, &mut b).await,
            Case::Discard => {
                for stop in [Stop::Drop, Stop::Deadline, Stop::Admission] {
                    f.expect(true).await;
                    interrupted(&mut f, &b, stop).await;
                }
            }
            Case::Shutdown => interrupted(&mut f, &b, Stop::Shutdown).await,
        }
        drop(f);
        drop(b);
        timeout(SHORT, &mut driver.0)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        pg.owned().expect("final cluster check");
    })
    .await
    .expect("F3 fixture deadline");
}

#[tokio::test]
#[ignore = "fresh isolated PostgreSQL under the guarded F3 runner"]
async fn current_row_and_rollback() {
    run(Case::Current).await;
}

#[tokio::test]
#[ignore = "fresh isolated PostgreSQL under the guarded F3 runner"]
async fn member_before_revoke() {
    run(Case::ReaderFirst).await;
}

#[tokio::test]
#[ignore = "fresh isolated PostgreSQL under the guarded F3 runner"]
async fn revoke_before_member() {
    run(Case::RevokeFirst).await;
}

#[tokio::test]
#[ignore = "fresh isolated PostgreSQL under the guarded F3 runner"]
async fn lock_and_checkout_timeouts() {
    run(Case::Timeouts).await;
}

#[tokio::test]
#[ignore = "fresh isolated PostgreSQL under the guarded F3 runner"]
async fn drop_deadline_and_admission_cancel() {
    run(Case::Discard).await;
}

#[tokio::test]
#[ignore = "fresh isolated PostgreSQL under the guarded F3 runner"]
async fn shutdown_while_locked() {
    run(Case::Shutdown).await;
}
