//! P1. Known-key visibility under real row locks. Supplied admission, E/W,
//! predecessor labels, receipt eligibility and size decision. No transport,
//! issuance or migration-runner claim. TestPg disables crash durability.
mod support;

use serde_json::{json, Value};
use std::{
    env, fs,
    path::{Path, PathBuf},
    time::Duration,
};
use support::TestPg;
use tokio::{sync::oneshot, task::JoinHandle, time::timeout};
use tokio_postgres::{Client, GenericClient, IsolationLevel, NoTls, Transaction};

const SHORT: Duration = Duration::from_secs(5);

// No external URL, pool or replacement connection. Keep TestPg's usual
// bounded Drop cleanup only if it still owns this exact path and process.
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
                "P1 teardown pid={pid} port={} run={}",
                self.port,
                run.file_name().unwrap().to_string_lossy()
            );
            drop(self.pg.take());
            if run.try_exists().unwrap_or(true) {
                eprintln!("P1 isolated PG residue or inaccessible run");
                if !std::thread::panicking() {
                    panic!("unverified cleanup");
                }
            }
        } else {
            // Never aim pg_ctl or directory cleanup at an uncertain owner.
            // The mandatory outer Job owns containment on failure.
            std::mem::forget(self.pg.take());
            eprintln!("P1 ownership lost, require Job teardown and residue audit");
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

struct Session {
    client: Client,
    pid: i32,
    oid: u32,
    driver: Driver,
}

impl Session {
    async fn connect(pg: &mut Cluster, url: &str, db: &str) -> Self {
        let config = mailhub::db::Db::pg_config(url).unwrap();
        let (client, conn) = timeout(SHORT, config.connect(NoTls))
            .await
            .unwrap()
            .unwrap();
        let driver = Driver(tokio::spawn(conn));
        let row = timeout(
            SHORT,
            client.query_one(
                "SELECT current_setting('data_directory'),current_database()::text,
             host(inet_server_addr()),inet_server_port(),session_user::text,current_user::text,
             pg_backend_pid(),oid,current_setting('search_path')
             FROM pg_catalog.pg_database WHERE datname=current_database()",
                &[],
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let data = Path::new(row.get::<_, &str>(0));
        assert!(data.is_absolute());
        assert_eq!(
            data.canonicalize().unwrap(),
            pg.owned().expect("cluster identity").0
        );
        assert_eq!(row.get::<_, &str>(1), db);
        assert_eq!(row.get::<_, &str>(2), "127.0.0.1");
        assert_eq!(row.get::<_, i32>(3), i32::from(pg.port));
        for i in [4usize, 5] {
            assert_eq!(row.get::<_, &str>(i), "hubtest");
        }
        assert_eq!(row.get::<_, &str>(8), "mailhub");
        Self {
            pid: row.get(6),
            oid: row.get(7),
            client,
            driver,
        }
    }

    async fn close(mut self) {
        drop(self.client);
        timeout(SHORT, &mut self.driver.0)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

// Empty SQL shapes only. No schema-version bookkeeping or Rust key backfill.
const SETUP: &str = concat!(
    "BEGIN; CREATE SCHEMA mailhub;\n",
    include_str!("../migrations/0001_v1_records.sql"), "\n",
    include_str!("../migrations/0002_reply_to.sql"), "\n",
    include_str!("../migrations/0003_sync.sql"), "\n",
    include_str!("../migrations/sync_backfill.sql"), "\n",
    include_str!("../migrations/0004_history.sql"), "\n",
    include_str!("../migrations/0005_long_bodies.sql"), "\n",
    include_str!("../migrations/0006_transfers.sql"), "\n",
    include_str!("../migrations/0007_device_keys.sql"), "\n",
    include_str!("../migrations/0008_active_devices.sql"), "\n",
    include_str!("../migrations/0009_unifiedpush.sql"), "\n",
    include_str!("../migrations/0010_message_meta.sql"), "\n",
    include_str!("../migrations/0011_status.sql"), "\n",
    include_str!("../migrations/0012_invisible.sql"), "\n",
    include_str!("../migrations/0013_translation.sql"), "\n",
    include_str!("../migrations/0014_webpush.sql"), "\n",
    include_str!("../migrations/0015_last_active.sql"), "\n",
    include_str!("../migrations/0016_blocks.sql"), "\n",
    include_str!("../migrations/0017_lockdown.sql"), "\n",
    include_str!("../migrations/0018_profile_times.sql"), "\n",
    include_str!("../migrations/0019_threads.sql"), "\n",
    include_str!("../migrations/0020_private_read.sql"), "\n",
    include_str!("../migrations/0021_client_kinds.sql"), "\n",
    include_str!("../migrations/0022_cancel_send.sql"), "\n",
    include_str!("../migrations/0023_thread_pictures.sql"), "\n",
    include_str!("../migrations/0024_reactions.sql"), "\n",
    include_str!("../migrations/0025_cancel_read_claim.sql"), "\n",
    include_str!("../migrations/0026_secure_hubs.sql"), "\n",
    include_str!("../migrations/0027_feeds.sql"), "\n",
    include_str!("../migrations/0028_feed_references.sql"), "\n",
    include_str!("../migrations/0029_receiver_routes.sql"), "\n",
    include_str!("../migrations/0030_copy_receipts.sql"), "\n",
    include_str!("../migrations/0031_cancelled_copy_facts.sql"), "\n",
    include_str!("../migrations/0032_unread_snapshot.sql"), "\n",
    include_str!("../migrations/0033_route_public_keys.sql"), "\n",
    include_str!("../migrations/0034_route_news.sql"), "\n",
    include_str!("../migrations/0035_verified_uploads.sql"), "\n",
    "CREATE SCHEMA p1;
     CREATE TABLE p1.admission(epoch text,win text,is_open boolean);
     INSERT INTO p1.admission VALUES ('E','W',true);
     CREATE TABLE p1.guard(slug text PRIMARY KEY,owner_fp text,device text,binding text,
         last_complete text,position text,witness int);
     INSERT INTO p1.guard VALUES ('sender','owner','device','b1','P/K1/C1','P/K1/C1',0);
     INSERT INTO mailhub.identities(slug,fingerprint,registered_at) VALUES ('sender','owner',now());
     INSERT INTO mailhub.messages(n,id,from_slug,to_slug,body,received_at,state,fetched_at,receipts_pushed)
       VALUES (41,'ordinary','sender','other','body',now(),'fetched','2026-01-01 00:00:00+00',false),
              (42,'control','sender','peer','untouched',now(),'fetched','2026-01-01 00:00:00+00',false);
     COMMIT;"
);

// Each observation is one nonlocking statement on a fresh READ COMMITTED
// snapshot. Compare entire records, including timestamps, privacy and control.
async fn snapshot(c: &impl GenericClient) -> Value {
    c.query_one(
        "SELECT jsonb_build_object(
      'mail',(SELECT jsonb_agg(to_jsonb(m) ORDER BY n) FROM mailhub.messages m),
      'guard',to_jsonb(g),'admission',to_jsonb(e),'identity',to_jsonb(i))
      FROM p1.guard g CROSS JOIN p1.admission e CROSS JOIN mailhub.identities i",
        &[],
    )
    .await
    .unwrap()
    .get(0)
}

async fn begin(c: &mut Client) -> Transaction<'_> {
    c.build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .start()
        .await
        .unwrap()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Open,
    Witness,
    Replace,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Case {
    Normal,
    Epoch,
    Window,
    Owner,
    Prior,
    Oversize,
    OwedGone,
    AfterClaim,
    ShortUpdate,
    AfterBoth,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResultAt {
    Admission,
    Identity,
    Prior,
    Size,
    Debt,
    ClaimOnly,
    ZeroRows,
    Both,
    Applied,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Identity,
    Owner,
}

fn announce(barrier: &mut Option<(Stage, oneshot::Sender<()>)>, at: Stage) {
    if barrier.as_ref().is_some_and(|(want, _)| *want == at) {
        barrier.take().unwrap().1.send(()).unwrap();
    }
}

// In an observation case the observer never waits for a lock. Each awaited
// pair of assertions is the acknowledgement before the next writer statement.
async fn pause(tx: &Transaction<'_>, observer: Option<(&Client, &Value)>, both: bool) {
    if let Some((b, prior)) = observer {
        let mut writer = prior.clone();
        writer["mail"][0]["receipts_pushed"] = json!(true);
        if both {
            writer["guard"]["position"] = json!("P/K2/H2");
        }
        assert_eq!(snapshot(tx).await, writer);
        assert_eq!(&snapshot(b).await, prior);
        eprintln!("P1 writer claim=true successor={both}, observer old/old");
    }
}

async fn attempt(
    tx: &Transaction<'_>,
    op: Op,
    case: Case,
    observer: Option<(&Client, &Value)>,
    mut barrier: Option<(Stage, oneshot::Sender<()>)>,
) -> ResultAt {
    let epoch = if case == Case::Epoch { "old" } else { "E" };
    let win = if case == Case::Window { "closed" } else { "W" };
    if tx
        .query_opt(
            "SELECT 1 FROM p1.admission WHERE epoch=$1 AND win=$2 AND is_open FOR SHARE",
            &[&epoch, &win],
        )
        .await
        .unwrap()
        .is_none()
    {
        return ResultAt::Admission;
    }
    announce(&mut barrier, Stage::Identity);
    if op == Op::Replace {
        assert_eq!(
            tx.execute(
                "UPDATE mailhub.identities SET fingerprint='replacement'
            WHERE slug='sender' AND fingerprint='owner'",
                &[]
            )
            .await
            .unwrap(),
            1
        );
        return ResultAt::Applied;
    }
    let owner = if case == Case::Owner {
        "other"
    } else {
        "owner"
    };
    if tx
        .query_opt(
            "SELECT 1 FROM mailhub.identities WHERE slug='sender' AND fingerprint=$1 FOR SHARE",
            &[&owner],
        )
        .await
        .unwrap()
        .is_none()
    {
        return ResultAt::Identity;
    }
    announce(&mut barrier, Stage::Owner);
    let guard = tx
        .query_one(
            "SELECT position,last_complete FROM p1.guard
      WHERE slug='sender' AND owner_fp=$1 AND device='device' AND binding='b1' FOR UPDATE",
            &[&owner],
        )
        .await
        .unwrap();
    let predecessor = if case == Case::Prior {
        "P/K0/C0"
    } else {
        "P/K1/C1"
    };
    if guard.get::<_, &str>(0) != predecessor || guard.get::<_, &str>(1) != predecessor {
        return ResultAt::Prior;
    }
    if op == Op::Witness {
        assert_eq!(
            tx.execute(
                "UPDATE p1.guard SET witness=witness+1 WHERE slug='sender'
            AND position='P/K1/C1' AND witness=0",
                &[]
            )
            .await
            .unwrap(),
            1
        );
        return ResultAt::Applied;
    }

    // Fixed ordinary sender news is independent of the held recipient event.
    let due = tx
        .query_opt(
            "SELECT n FROM mailhub.messages WHERE n=41 AND id='ordinary'
      AND from_slug='sender' AND to_slug='other' AND sender_deleted_at IS NULL
      AND copy_envelope IS NULL AND copy_plan IS NULL AND copy_targets IS NULL
      AND state='fetched' AND fetched_at='2026-01-01 00:00:00+00'
      AND delivered_at IS NULL AND read_at IS NULL AND seen_at IS NULL
      AND polled_at IS NULL AND NOT delivered_no_read_receipts AND NOT receipts_pushed FOR UPDATE",
            &[],
        )
        .await
        .unwrap();
    if due.is_none() {
        return ResultAt::Debt;
    }
    if case == Case::Oversize {
        return ResultAt::Size;
    }
    let claim = tx
        .query_one(
            "UPDATE mailhub.messages SET receipts_pushed=true
      WHERE n=41 AND id='ordinary' AND from_slug='sender' AND NOT receipts_pushed
      RETURNING n,id,from_slug",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        (
            claim.get::<_, i64>(0),
            claim.get::<_, &str>(1),
            claim.get::<_, &str>(2)
        ),
        (41, "ordinary", "sender")
    );
    pause(tx, observer, false).await;
    if case == Case::AfterClaim {
        return ResultAt::ClaimOnly;
    }
    let expected = if case == Case::ShortUpdate {
        "mismatch"
    } else {
        predecessor
    };
    let changed = tx
        .execute(
            "UPDATE p1.guard SET position='P/K2/H2'
      WHERE slug='sender' AND owner_fp=$1 AND device='device' AND binding='b1'
      AND position=$2 AND last_complete='P/K1/C1'",
            &[&owner, &expected],
        )
        .await
        .unwrap();
    if changed == 0 {
        assert_eq!(case, Case::ShortUpdate);
        pause(tx, observer, false).await;
        return ResultAt::ZeroRows;
    }
    assert_eq!(changed, 1);
    pause(tx, observer, true).await;
    if case == Case::AfterBoth {
        ResultAt::Both
    } else {
        ResultAt::Applied
    }
}

async fn finish(tx: Transaction<'_>, result: ResultAt) {
    if result == ResultAt::Applied {
        tx.commit().await.unwrap();
    } else {
        tx.rollback().await.unwrap();
    }
}

async fn observe(a: &mut Client, b: &Client) {
    for (case, want) in [
        (Case::Epoch, ResultAt::Admission),
        (Case::Window, ResultAt::Admission),
        (Case::Owner, ResultAt::Identity),
        (Case::Prior, ResultAt::Prior),
        (Case::Oversize, ResultAt::Size),
        (Case::OwedGone, ResultAt::Debt),
        (Case::AfterClaim, ResultAt::ClaimOnly),
        (Case::ShortUpdate, ResultAt::ZeroRows),
        (Case::AfterBoth, ResultAt::Both),
        (Case::Normal, ResultAt::Applied),
    ] {
        let gone = case == Case::OwedGone;
        if gone {
            assert_eq!(
                a.execute(
                    "UPDATE mailhub.messages SET receipts_pushed=true WHERE n=41",
                    &[]
                )
                .await
                .unwrap(),
                1
            );
        }
        let mut baseline = snapshot(b).await;
        assert_eq!(baseline["mail"][0]["receipts_pushed"], gone);
        let tx = begin(a).await;
        let result = attempt(&tx, Op::Open, case, Some((b, &baseline)), None).await;
        assert_eq!(result, want);
        finish(tx, result).await;
        if result == ResultAt::Applied {
            // The SQL commit was confirmed. Lose only a modeled answer,
            // leaving both persisted records observable below.
            let (answer, inbox) = oneshot::channel();
            answer.send(("ordinary", "P/K2/H2")).unwrap();
            drop(inbox);
            baseline["mail"][0]["receipts_pushed"] = json!(true);
            baseline["guard"]["position"] = json!("P/K2/H2");
        }
        assert_eq!(snapshot(b).await, baseline);
        assert_eq!(snapshot(a).await, baseline);
        eprintln!("P1 {case:?} {result:?} both snapshots match");
        if gone {
            assert_eq!(
                a.execute(
                    "UPDATE mailhub.messages SET receipts_pushed=false WHERE n=41",
                    &[]
                )
                .await
                .unwrap(),
                1
            );
        }
    }

    // Known successful commit with its reply discarded. Neither the old
    // action nor another open may reuse C1. No reclaim or reset.
    let committed = snapshot(b).await;
    for op in [Op::Witness, Op::Open] {
        let tx = begin(a).await;
        assert_eq!(
            attempt(&tx, op, Case::Normal, None, None).await,
            ResultAt::Prior
        );
        tx.rollback().await.unwrap();
        assert_eq!(snapshot(b).await, committed);
    }
    for supplied in ["P/K1/C1", "P/K2/H2", "0"] {
        let tx = begin(a).await;
        tx.query_one(
            "SELECT 1 FROM p1.admission WHERE epoch='E' AND win='W' AND is_open FOR SHARE",
            &[],
        )
        .await
        .unwrap();
        tx.query_one("SELECT 1 FROM mailhub.identities WHERE slug='sender' AND fingerprint='owner' FOR SHARE", &[]).await.unwrap();
        let count = tx
            .execute(
                "UPDATE p1.guard SET binding='b2',position='0'
            WHERE slug='sender' AND owner_fp='owner' AND device='device'
              AND binding='b1' AND last_complete='P/K1/C1' AND position='P/K2/H2' AND $1::text='0'",
                &[&supplied],
            )
            .await
            .unwrap();
        assert_eq!(count, if supplied == "0" { 1 } else { 0 });
        if count == 1 {
            tx.commit().await.unwrap();
        } else {
            tx.rollback().await.unwrap();
        }
        let mut expected = committed.clone();
        if supplied == "0" {
            expected["guard"]["binding"] = json!("b2");
            expected["guard"]["position"] = json!("0");
        }
        assert_eq!(snapshot(b).await, expected);
    }
}

// B is not a snapshot observer during contention. Both futures run in
// this scope, so a timeout also drops the actors and their transactions.
async fn race(holder: &mut Session, waiter: &mut Session, first: Op, second: Op) {
    let holder_pid = holder.pid;
    let waiter_pid = waiter.pid;
    let mut expected = snapshot(&holder.client).await;
    let tx = begin(&mut holder.client).await;
    assert_eq!(
        attempt(&tx, first, Case::Normal, None, None).await,
        ResultAt::Applied
    );
    let replacement = first == Op::Replace || second == Op::Replace;
    let stage = if replacement {
        Stage::Identity
    } else {
        Stage::Owner
    };
    let (send, recv) = oneshot::channel();
    let waiting = async {
        let t = begin(&mut waiter.client).await;
        let result = attempt(&t, second, Case::Normal, None, Some((stage, send))).await;
        finish(t, result).await;
        result
    };
    let releasing = async {
        timeout(SHORT, async {
            recv.await.expect("waiter must reach the specified lock");
            loop {
                let blockers: Vec<i32> = tx
                    .query_one("SELECT pg_blocking_pids($1)", &[&waiter_pid])
                    .await
                    .unwrap()
                    .get(0);
                if !blockers.is_empty() {
                    assert_eq!(blockers, vec![holder_pid]);
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("missing blocker evidence before lock deadline");
        eprintln!("P1 {stage:?} waiter={waiter_pid} blocked solely by {holder_pid} before commit");
        tx.commit().await.unwrap();
    };
    let ((), out) = timeout(Duration::from_secs(20), async {
        tokio::join!(releasing, waiting)
    })
    .await
    .expect("actor deadline");
    let want = match (first, second) {
        (Op::Replace, Op::Open) => ResultAt::Identity,
        (Op::Open, Op::Witness) => ResultAt::Prior,
        (Op::Witness, Op::Open) | (Op::Open, Op::Replace) => ResultAt::Applied,
        _ => unreachable!(),
    };
    assert_eq!(out, want);
    if first != Op::Replace {
        expected["mail"][0]["receipts_pushed"] = json!(true);
        expected["guard"]["position"] = json!("P/K2/H2");
    }
    if first == Op::Witness {
        expected["guard"]["witness"] = json!(1);
    }
    if replacement {
        expected["identity"]["fingerprint"] = json!("replacement");
    }
    assert_eq!(snapshot(&holder.client).await, expected);
    assert_eq!(snapshot(&waiter.client).await, expected);
    // Separate answer-time check after both commits. Never disclose to
    // the replacement, even if the original sender's claim committed.
    let still_owner = holder
        .client
        .query_opt(
            "SELECT 1 FROM mailhub.identities
        WHERE slug='sender' AND fingerprint='owner'",
            &[],
        )
        .await
        .unwrap()
        .is_some();
    assert_eq!(still_owner, !replacement);
    eprintln!("P1 {first:?} then {second:?} waiter={out:?} current owner={still_owner}");
}

async fn run(order: Option<(Op, Op)>) {
    let mut pg = Cluster::start();
    let url = timeout(
        Duration::from_secs(135),
        pg.pg.as_ref().unwrap().fresh_db("p1"),
    )
    .await
    .expect("setup deadline");
    let db = url.rsplit_once('/').unwrap().1;
    let suffix = db.strip_prefix("p1_").unwrap();
    assert!(suffix.len() == 12 && suffix.bytes().all(|b| b.is_ascii_hexdigit()));
    assert!(url == support::replace_db(&pg.pg.as_ref().unwrap().admin_url, db));
    timeout(Duration::from_secs(75), async {
        let mut a = Session::connect(&mut pg, &url, db).await;
        let mut b = Session::connect(&mut pg, &url, db).await;
        assert_eq!(a.oid, b.oid);
        assert!(a.oid != 0 && a.pid > 0 && b.pid > 0 && a.pid != b.pid);
        let (_, pid) = pg.owned().expect("owned cluster before setup");
        eprintln!(
            "P1 checked data and role, pid={pid} port={} db={db} oid={} A={} B={}",
            pg.port, a.oid, a.pid, b.pid
        );
        for session in [&a, &b] {
            session
                .client
                .batch_execute(
                    "SET lock_timeout='10s'; SET statement_timeout='15s';
                SET idle_in_transaction_session_timeout='30s';
                SET default_transaction_isolation='read committed';",
                )
                .await
                .unwrap();
        }
        a.client.batch_execute(SETUP).await.unwrap();
        let initial = snapshot(&a.client).await;
        assert_eq!(initial, snapshot(&b.client).await);
        assert_eq!(initial["mail"].as_array().unwrap().len(), 2);
        for (index, id) in ["ordinary", "control"].iter().enumerate() {
            let row = &initial["mail"][index];
            assert_eq!(row["id"], *id);
            assert_eq!(row["receipts_pushed"], false);
            assert_eq!(row["polled_at"], Value::Null);
        }
        match order {
            None => observe(&mut a.client, &b.client).await,
            Some((Op::Replace, second)) => race(&mut b, &mut a, Op::Replace, second).await,
            Some((first, second)) => race(&mut a, &mut b, first, second).await,
        }
        a.close().await;
        b.close().await;
    })
    .await
    .expect("session deadline");
}

#[tokio::test]
#[ignore = "requires isolated TestPg and outer Job"]
async fn claim_visibility_and_rollback() {
    run(None).await;
}

#[tokio::test]
#[ignore = "requires isolated TestPg and outer Job"]
async fn witness_before_successor() {
    run(Some((Op::Witness, Op::Open))).await;
}

#[tokio::test]
#[ignore = "requires isolated TestPg and outer Job"]
async fn successor_before_witness() {
    run(Some((Op::Open, Op::Witness))).await;
}

#[tokio::test]
#[ignore = "requires isolated TestPg and outer Job"]
async fn replacement_before_open() {
    run(Some((Op::Replace, Op::Open))).await;
}

#[tokio::test]
#[ignore = "requires isolated TestPg and outer Job"]
async fn open_before_replacement() {
    run(Some((Op::Open, Op::Replace))).await;
}
