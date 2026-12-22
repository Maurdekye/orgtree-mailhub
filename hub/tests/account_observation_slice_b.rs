//! End-to-end HTTP and isolated PostgreSQL 18 controls for Account Observation
//! Slice B (`POST /api/account/v1/observe`, opt-in feature `account-observe`,
//! default-off).
//!
//! - When `account-observe` is OFF: offline control verifies `FEATURES` and
//!   migration level remain intact without advertising account observation.
//! - When `account-observe` is ON: isolated PG18 controls (`#[ignore]`) verify
//!   the full HTTP lifecycle on main and public listeners, zero DB/cache/touch
//!   writes, same-secret unregister/remove/re-register incarnation turnover,
//!   profile & `keys.rs` rotation invariance, `dev1.` & padded/corrupt key `503`,
//!   member-before-account precedence, expiry-before-cached-cancellation, per-IP
//!   `429`, 4-table RLS/inheritance refusal, and corrupt `hub_meta`/token/fp `503`.

#[cfg(feature = "account-observe")]
mod support;

#[cfg(not(feature = "account-observe"))]
#[test]
fn account_observe_disabled_by_default_keeps_features_clean() {
    assert!(!mailhub::api::ops::FEATURES
        .iter()
        .any(|f| f.contains("account_observ") || f.contains("account-observ")));
    assert_eq!(mailhub::db::latest_schema(), 37);
}

#[cfg(feature = "account-observe")]
mod pg_http_controls {
    use std::collections::HashMap;
    use std::env;
    use std::fs;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::Duration;

    use axum::body::Body;
    use axum::extract::ConnectInfo;
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
    use chrono::{DateTime, Utc};
    use ed25519_dalek::{Signer, SigningKey};
    use http::{header, HeaderMap, Method, Request, StatusCode};
    use http_body_util::BodyExt as _;
    use mailhub::api::keys::{device_certificate, rotation_statement};
    use mailhub::api::pictures::owner_token;
    use mailhub::api::{self, sync};
    use mailhub::auth;
    use mailhub::clock;
    use mailhub::db::Db;
    use mailhub::{server, Config, Hub};
    use serde_json::{json, Value};
    use sha2::{Digest, Sha256};
    use tokio::task::JoinHandle;
    use tokio::time::timeout;
    use tokio_postgres::{Client, NoTls};
    use uuid::Uuid;

    use super::support::{replace_db, Call, TestPg};

    const OBSERVE_PATH: &str = "/api/account/v1/observe";
    const OBSERVE_SLASH_PATH: &str = "/api/account/v1/observe/";
    const SHORT: Duration = Duration::from_secs(10);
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
            assert!(data.is_absolute());
            assert_eq!(
                data.canonicalize().unwrap(),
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

    async fn verify_hub_endpoint(pg: &mut Cluster, hub: &Hub, db_name: &str, peer: &Session) {
        let (expected_data, postmaster_pid) = pg
            .owned()
            .expect("owned cluster before hub pool endpoint check");
        let conn = timeout(SHORT, hub.db.get())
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
        assert!(data.is_absolute());
        assert_eq!(data.canonicalize().unwrap(), expected_data);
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
            "Slice B checked pid={postmaster_pid} port={} db={db_name} oid={} pool_pid={} sql_pid={}",
            pg.port, peer.oid, pool_pid, peer.pid
        );
        drop(conn);
    }

    async fn prepare_secure_hub(url: &str, data: &Path) -> Arc<Hub> {
        let vars: HashMap<String, String> = [
            ("HUB_DATABASE_URL", url),
            ("HUB_DATA", data.to_str().unwrap()),
            ("HUB_NAME", "test-hub"),
            ("HUB_SECURE", "1"),
            ("HUB_WEB_ORIGINS", "*"),
            ("HUB_DB_POOL", "4"),
            ("HUB_TOKEN_RECONCILE_MS", "600000"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let cfg = Config::from_vars(&vars).expect("test config");
        server::prepare(cfg).await.expect("prepare secure hub")
    }

    fn make_raw_token(seed: u8) -> (String, Vec<u8>) {
        let raw = format!("mht1_{}", B64.encode([seed; 32]));
        let hash = Sha256::digest(raw.as_bytes()).to_vec();
        (raw, hash)
    }

    async fn insert_token(
        sql: &Client,
        id: &str,
        hash: &[u8],
        kind: &str,
        expires_at: Option<DateTime<Utc>>,
        revoked_at: Option<DateTime<Utc>>,
    ) {
        timeout(
            SHORT,
            sql.execute(
                "INSERT INTO mailhub.access_tokens
                    (id, token_hash, token_hint, label, kind, created_at, expires_at, revoked_at)
                 VALUES ($1, $2, 'mht1_test', $1, $3, now(), $4, $5)",
                &[&id, &hash, &kind, &expires_at, &revoked_at],
            ),
        )
        .await
        .expect("insert token deadline")
        .expect("insert token");
    }

    async fn send_observe(
        hub: &Arc<Hub>,
        public: bool,
        peer_ip: Option<IpAddr>,
        method: Method,
        path: &str,
        hub_token: Option<&str>,
        org_auth: Option<&str>,
        origin: Option<&str>,
        body: Vec<u8>,
    ) -> (StatusCode, HeaderMap, Vec<u8>) {
        let mut b = Request::builder()
            .method(method)
            .uri(path)
            .header("host", "hub");
        if let Some(t) = hub_token {
            b = b.header("x-hub-token", t);
        }
        if let Some(a) = org_auth {
            b = b.header("x-org-auth", a);
        }
        if let Some(o) = origin {
            b = b.header(header::ORIGIN, o);
        }
        let mut req = b.body(Body::from(body)).unwrap();
        if let Some(ip) = peer_ip {
            req.extensions_mut()
                .insert(ConnectInfo(SocketAddr::new(ip, 44_444)));
        }
        let resp = if public {
            api::dispatch_public(hub.clone(), req).await
        } else {
            api::dispatch(hub.clone(), req).await
        };
        let (parts, body) = resp.into_parts();
        let bytes = body.collect().await.unwrap().to_bytes().to_vec();
        (parts.status, parts.headers, bytes)
    }

    fn assert_no_store_no_cors(hdrs: &HeaderMap) {
        assert_eq!(hdrs.get(header::CONTENT_TYPE).unwrap(), "application/json");
        assert_eq!(hdrs.get(header::CACHE_CONTROL).unwrap(), "no-store");
        assert!(hdrs.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).is_none());
        assert!(hdrs.get(header::ACCESS_CONTROL_ALLOW_METHODS).is_none());
        assert!(hdrs.get(header::ACCESS_CONTROL_ALLOW_HEADERS).is_none());
        assert!(hdrs.get(header::ACCESS_CONTROL_EXPOSE_HEADERS).is_none());
        assert!(hdrs.get(header::VARY).is_none());
        assert!(hdrs.get(header::LOCATION).is_none());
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
                Uuid::parse_str(s),
                Ok(parsed) if !parsed.is_nil() && parsed.to_string() == s
            )
    }

    fn observe_body(purpose: &str, slug: &str) -> (String, Vec<u8>) {
        let req_id = Uuid::new_v4().to_string();
        let bytes = serde_json::to_vec(&json!({
            "request_id": req_id,
            "purpose": purpose,
            "slug": slug,
        }))
        .unwrap();
        (req_id, bytes)
    }

    fn make_dev1_header(slug: &str, device_id: &str, unix_ms: i64, key: &SigningKey) -> String {
        let sig = key.sign(auth::call_message(slug, device_id, unix_ms).as_bytes());
        format!(
            "{slug}:dev1.{device_id}.{unix_ms}.{}",
            B64.encode(sig.to_bytes())
        )
    }

    #[tokio::test]
    #[ignore = "requires HUB_TEST_PG_ISOLATED=1 and outer Job"]
    async fn observe_lifecycle_zero_writes_dev1_rotation_and_member_precedence() {
        let mut pg = Cluster::start();
        let data = TempDirGuard::create("orgtree-obs-b-life");
        let (url, db_name) = pg.fresh_db("obs_b_life").await;

        timeout(CASE_TIMEOUT, async {
            let hub = prepare_secure_hub(&url, data.path()).await;
            let sql = Session::connect(&mut pg, &url, &db_name).await;
            verify_hub_endpoint(&mut pg, &hub, &db_name, &sql).await;

            // Seed tokens:
            // - tok_a (creator of identity), tok_b (active rotated member),
            // - tok_cold (inserted directly in DB, never loaded into hub.tokens cache),
            // - tok_op (active operator), tok_rev (revoked), tok_exp (expired).
            let (raw_a, hash_a) = make_raw_token(1);
            let (raw_b, hash_b) = make_raw_token(2);
            let (raw_cold, hash_cold) = make_raw_token(3);
            let (raw_op, hash_op) = make_raw_token(4);
            let (raw_rev, hash_rev) = make_raw_token(5);
            let (raw_exp, hash_exp) = make_raw_token(6);
            let (raw_unknown, _) = make_raw_token(7);

            let future = clock::now() + chrono::Duration::minutes(10);
            let past = clock::now() - chrono::Duration::seconds(5);
            let id_a = "tok_aaaaaaaaaaaaaaaa";
            let id_b = "tok_bbbbbbbbbbbbbbbb";
            let id_cold = "tok_cccccccccccccccc";
            let id_op = "tok_dddddddddddddddd";
            let id_rev = "tok_eeeeeeeeeeeeeeee";
            let id_exp = "tok_ffffffffffffffff";

            insert_token(&sql.client, id_a, &hash_a, "member", Some(future), None).await;
            insert_token(&sql.client, id_b, &hash_b, "member", Some(future), None).await;
            insert_token(&sql.client, id_op, &hash_op, "operator", Some(future), None).await;
            insert_token(
                &sql.client,
                id_rev,
                &hash_rev,
                "member",
                Some(future),
                Some(past),
            )
            .await;
            // Insert tok_exp briefly active so hub.tokens.reload() caches it, then expire it.
            let soon = clock::now() + chrono::Duration::milliseconds(200);
            insert_token(&sql.client, id_exp, &hash_exp, "member", Some(soon), None).await;
            hub.tokens.reload(&hub.db).await.unwrap();
            tokio::time::sleep(Duration::from_millis(250)).await;
            // Trigger natural-expiry cancellation in memory (just like watch_loop).
            hub.tokens.reconcile_memory(&hub.cfg);

            // Insert cold token AFTER reload so hub.tokens.state never caches it.
            insert_token(
                &sql.client,
                id_cold,
                &hash_cold,
                "member",
                Some(future),
                None,
            )
            .await;
            assert!(!hub.tokens.is_active_member_id(id_cold));

            // 1. Register `alice.1` under `tok_a`.
            let slug = "alice.1";
            let secret = "shared-secret-lifecycle-01";
            let auth_hdr = format!("{slug}:{secret}");
            let reg = Call::new("POST", "/api/register")
                .header("x-hub-token", raw_a.as_str())
                .auth(auth_hdr.as_str())
                .json(json!({ "slug": slug, "org_name": "Alice", "username": "alice" }))
                .send(&hub)
                .await;
            assert_eq!(reg.code(), 200, "register failed: {}", reg.text());
            let created_by: Option<String> = sql
                .client
                .query_one(
                    "SELECT created_by_token_id FROM mailhub.identities WHERE slug = $1",
                    &[&slug],
                )
                .await
                .unwrap()
                .get(0);
            assert_eq!(created_by.as_deref(), Some(id_a));

            // Record exact DB state before observe calls (tok_b + tok_cold have last_used_at=NULL).
            let snap_before = sql
                .client
                .query_one(
                    "SELECT
                        (SELECT last_used_at FROM mailhub.access_tokens WHERE id = $1),
                        (SELECT last_used_at FROM mailhub.access_tokens WHERE id = $2),
                        (SELECT last_seen FROM mailhub.identities WHERE slug = $3),
                        (SELECT roster_seq FROM mailhub.identities WHERE slug = $3)",
                    &[&id_b, &id_cold, &slug],
                )
                .await
                .unwrap();
            let b_used_0: Option<DateTime<Utc>> = snap_before.get(0);
            let cold_used_0: Option<DateTime<Utc>> = snap_before.get(1);
            let seen_0: Option<DateTime<Utc>> = snap_before.get(2);
            let rseq_0: i64 = snap_before.get(3);
            assert!(b_used_0.is_none() && cold_used_0.is_none());

            // 2. Observe under rotated `tok_b` on BOTH main and public listeners:
            //    member_id == tok_b != created_by_token_id (tok_a), <= 1,024 B, no-store, no CORS.
            let expected_owner = owner_token(slug, &auth::fingerprint(secret));
            let mut inc_1 = String::new();
            for public in [false, true] {
                let (req_id, body) = observe_body("register", slug);
                let (st, hdrs, bytes) = send_observe(
                    &hub,
                    public,
                    None,
                    Method::POST,
                    OBSERVE_PATH,
                    Some(&raw_b),
                    Some(&auth_hdr),
                    Some("https://chat.example.com"),
                    body,
                )
                .await;
                assert_eq!(st, StatusCode::OK);
                assert_no_store_no_cors(&hdrs);
                assert!(bytes.len() <= 1_024);
                let j: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(j["schema"], "mailhub.account_observation.v1");
                assert_eq!(j["request_id"], req_id);
                assert_eq!(j["purpose"], "register");
                assert_eq!(j["hub_id"], hub.hub_id);
                assert_eq!(j["member_id"], id_b);
                assert_ne!(j["member_id"], id_a);
                assert_eq!(j["slug"], slug);
                assert_eq!(j["owner"], expected_owner);
                assert_eq!(j["auth_kind"], "shared_secret");
                assert!(j["device_id"].is_null());
                let inc = j["account_incarnation"].as_str().unwrap();
                assert!(is_canonical_uuid_v4(inc));
                if inc_1.is_empty() {
                    inc_1 = inc.to_string();
                } else {
                    assert_eq!(inc, inc_1);
                }
            }

            // 3. Cold-cache member token succeeds via authoritative DB without mutating hub.tokens cache.
            let (_, body_cold) = observe_body("revalidate", slug);
            let (st_cold, hdrs_cold, bytes_cold) = send_observe(
                &hub,
                false,
                None,
                Method::POST,
                OBSERVE_PATH,
                Some(&raw_cold),
                Some(&auth_hdr),
                Some("https://chat.example.com"),
                body_cold,
            )
            .await;
            assert_eq!(st_cold, StatusCode::OK);
            assert_no_store_no_cors(&hdrs_cold);
            assert_eq!(
                serde_json::from_slice::<Value>(&bytes_cold).unwrap()["member_id"],
                id_cold
            );
            assert!(
                !hub.tokens.is_active_member_id(id_cold),
                "observe must never populate hub.tokens.state cache"
            );

            // 4. Member-before-account precedence + expiry-before-cached-cancellation:
            //    bad org secret paired with invalid/revoked/expired/operator token returns 403 hub_token_*.
            let wrong_org = format!("{slug}:wrong-secret");
            for (tok, want_code) in [
                (raw_unknown.as_str(), "hub_token_invalid"),
                (raw_rev.as_str(), "hub_token_revoked"),
                (raw_exp.as_str(), "hub_token_expired"),
                (raw_op.as_str(), "hub_token_scope"),
            ] {
                let (_, body) = observe_body("revalidate", slug);
                let (st, hdrs, bytes) = send_observe(
                    &hub,
                    false,
                    None,
                    Method::POST,
                    OBSERVE_PATH,
                    Some(tok),
                    Some(&wrong_org),
                    Some("https://chat.example.com"),
                    body,
                )
                .await;
                assert_eq!(st, StatusCode::FORBIDDEN, "expected 403 for {want_code}");
                assert_no_store_no_cors(&hdrs);
                assert_eq!(
                    serde_json::from_slice::<Value>(&bytes).unwrap()["code"],
                    want_code
                );
            }

            // Valid member token + bad org secret -> uniform 401 account_auth_failed.
            for bad_pair in [wrong_org.as_str(), "nobody.9:some-secret"] {
                let bad_slug = bad_pair.split_once(':').unwrap().0;
                let (_, body) = observe_body("revalidate", bad_slug);
                let (st, hdrs, bytes) = send_observe(
                    &hub,
                    false,
                    None,
                    Method::POST,
                    OBSERVE_PATH,
                    Some(&raw_b),
                    Some(bad_pair),
                    Some("https://chat.example.com"),
                    body,
                )
                .await;
                assert_eq!(st, StatusCode::UNAUTHORIZED);
                assert_no_store_no_cors(&hdrs);
                assert_eq!(
                    serde_json::from_slice::<Value>(&bytes).unwrap()["code"],
                    "account_auth_failed"
                );
            }

            // Flush any pending touches and prove ZERO writes across 200/401/403 calls.
            hub.tokens.flush_last_used(&hub.db).await;
            let snap_after = sql
                .client
                .query_one(
                    "SELECT
                        (SELECT last_used_at FROM mailhub.access_tokens WHERE id = $1),
                        (SELECT last_used_at FROM mailhub.access_tokens WHERE id = $2),
                        (SELECT last_seen FROM mailhub.identities WHERE slug = $3),
                        (SELECT roster_seq FROM mailhub.identities WHERE slug = $3)",
                    &[&id_b, &id_cold, &slug],
                )
                .await
                .unwrap();
            assert_eq!(snap_after.get::<_, Option<DateTime<Utc>>>(0), b_used_0);
            assert_eq!(snap_after.get::<_, Option<DateTime<Utc>>>(1), cold_used_0);
            assert_eq!(snap_after.get::<_, Option<DateTime<Utc>>>(2), seen_0);
            assert_eq!(snap_after.get::<_, i64>(3), rseq_0);

            // 5. Per-IP rate limiter (429 + Retry-After + no-store) after 10 bad tokens;
            //    valid active member token bypasses IP block; active operator token does not bump it.
            let rl_ip = Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 42)));
            // Operator scope refusals never trigger rate limiting (12 calls -> still 403 hub_token_scope).
            for _ in 0..12 {
                let (_, body) = observe_body("revalidate", slug);
                let (st, hdrs, bytes) = send_observe(
                    &hub,
                    false,
                    rl_ip,
                    Method::POST,
                    OBSERVE_PATH,
                    Some(&raw_op),
                    Some(&auth_hdr),
                    None,
                    body,
                )
                .await;
                assert_eq!(st, StatusCode::FORBIDDEN);
                assert_no_store_no_cors(&hdrs);
                assert_eq!(
                    serde_json::from_slice::<Value>(&bytes).unwrap()["code"],
                    "hub_token_scope"
                );
            }
            for i in 0..11 {
                let (_, body) = observe_body("revalidate", slug);
                let (st, hdrs, bytes) = send_observe(
                    &hub,
                    false,
                    rl_ip,
                    Method::POST,
                    OBSERVE_PATH,
                    Some(&raw_unknown),
                    Some(&auth_hdr),
                    None,
                    body,
                )
                .await;
                assert_no_store_no_cors(&hdrs);
                let j: Value = serde_json::from_slice(&bytes).unwrap();
                if i < 10 {
                    assert_eq!(st, StatusCode::FORBIDDEN);
                    assert_eq!(j["code"], "hub_token_invalid");
                } else {
                    assert_eq!(st, StatusCode::TOO_MANY_REQUESTS);
                    assert_eq!(j["code"], "hub_token_rate_limited");
                    assert!(hdrs.get(header::RETRY_AFTER).is_some());
                }
            }
            // Valid active member token STILL bypasses the IP block -> 200 OK.
            let (_, body_bypass) = observe_body("revalidate", slug);
            let (st_bypass, hdrs_bypass, _) = send_observe(
                &hub,
                false,
                rl_ip,
                Method::POST,
                OBSERVE_PATH,
                Some(&raw_b),
                Some(&auth_hdr),
                None,
                body_bypass,
            )
            .await;
            assert_eq!(st_bypass, StatusCode::OK);
            assert_no_store_no_cors(&hdrs_bypass);

            // 6. Profile refresh preserves `account_incarnation`.
            let prof = Call::new("POST", "/api/profile")
                .header("x-hub-token", raw_a.as_str())
                .auth(auth_hdr.as_str())
                .json(json!({ "slug": slug, "org_name": "Alice Renamed", "blurb": "hi" }))
                .send(&hub)
                .await;
            assert_eq!(prof.code(), 200, "profile failed: {}", prof.text());
            let (_, body_prof) = observe_body("revalidate", slug);
            let (st_p, _, bytes_p) = send_observe(
                &hub,
                false,
                None,
                Method::POST,
                OBSERVE_PATH,
                Some(&raw_b),
                Some(&auth_hdr),
                None,
                body_prof,
            )
            .await;
            assert_eq!(st_p, StatusCode::OK);
            assert_eq!(
                serde_json::from_slice::<Value>(&bytes_p).unwrap()["account_incarnation"],
                inc_1
            );

            // 7. Device keys (`keys.rs` rotation turning `shared_key_enabled = false`) preserve
            //    `account_incarnation`; shared secret -> 401; active unpadded `dev1.` -> 200;
            //    revoked/skewed/padded `dev1.` -> 401.
            let id_key_1 = SigningKey::from_bytes(&[10u8; 32]);
            let id_key_2 = SigningKey::from_bytes(&[20u8; 32]);
            let dev_keep_key = SigningKey::from_bytes(&[30u8; 32]);
            let dev_drop_key = SigningKey::from_bytes(&[40u8; 32]);
            let id_pub_1 = B64.encode(id_key_1.verifying_key().to_bytes());
            let id_pub_2 = B64.encode(id_key_2.verifying_key().to_bytes());
            let dev_keep_pub = B64.encode(dev_keep_key.verifying_key().to_bytes());
            let dev_drop_pub = B64.encode(dev_drop_key.verifying_key().to_bytes());

            let set_id = Call::new("POST", "/api/identity")
                .header("x-hub-token", raw_a.as_str())
                .auth(auth_hdr.as_str())
                .json(json!({ "slug": slug, "identity_key": id_pub_1 }))
                .send(&hub)
                .await;
            assert_eq!(set_id.code(), 200, "set_identity failed: {}", set_id.text());

            let created = clock::now_iso();
            for (did, dpub) in [("dev.keep", &dev_keep_pub), ("dev.drop", &dev_drop_pub)] {
                let cert = device_certificate(slug, did, dpub, &created);
                let sig = B64.encode(id_key_1.sign(cert.as_bytes()).to_bytes());
                let enrol = Call::new("POST", "/api/devices")
                    .header("x-hub-token", raw_a.as_str())
                    .json(json!({
                        "slug": slug,
                        "device_id": did,
                        "public_key": dpub,
                        "created": created,
                        "signature": sig,
                    }))
                    .send(&hub)
                    .await;
                assert_eq!(enrol.code(), 200, "enrol {did} failed: {}", enrol.text());
            }

            // Sign out `dev.drop` with rotation -> turns `shared_key_enabled = false`, `key_version = 1`.
            let rot_msg = rotation_statement(slug, "dev.drop", &id_pub_2, 1);
            let rot_sig = B64.encode(id_key_1.sign(rot_msg.as_bytes()).to_bytes());
            let dev_keep_hdr = make_dev1_header(
                slug,
                "dev.keep",
                clock::now().timestamp_millis(),
                &dev_keep_key,
            );
            let sign_out = Call::new("DELETE", "/api/devices/dev.drop")
                .header("x-hub-token", raw_a.as_str())
                .auth(dev_keep_hdr.as_str())
                .json(json!({
                    "identity_key": id_pub_2,
                    "signature": rot_sig,
                    "sealed": { "dev.keep": "sealed-key-blob" },
                }))
                .send(&hub)
                .await;
            assert_eq!(sign_out.code(), 200, "sign_out failed: {}", sign_out.text());

            // Shared secret now rejected (401); active `dev.keep` succeeds with same incarnation.
            let (_, body_sh) = observe_body("revalidate", slug);
            let (st_sh, _, bytes_sh) = send_observe(
                &hub,
                false,
                None,
                Method::POST,
                OBSERVE_PATH,
                Some(&raw_b),
                Some(&auth_hdr),
                None,
                body_sh,
            )
            .await;
            assert_eq!(st_sh, StatusCode::UNAUTHORIZED);
            assert_eq!(
                serde_json::from_slice::<Value>(&bytes_sh).unwrap()["code"],
                "account_auth_failed"
            );

            let now_ms = clock::now().timestamp_millis();
            let active_dev_hdr = make_dev1_header(slug, "dev.keep", now_ms, &dev_keep_key);
            let (_, body_dev) = observe_body("revalidate", slug);
            let (st_dev, hdrs_dev, bytes_dev) = send_observe(
                &hub,
                false,
                None,
                Method::POST,
                OBSERVE_PATH,
                Some(&raw_b),
                Some(&active_dev_hdr),
                None,
                body_dev,
            )
            .await;
            assert_eq!(st_dev, StatusCode::OK);
            assert_no_store_no_cors(&hdrs_dev);
            let j_dev: Value = serde_json::from_slice(&bytes_dev).unwrap();
            assert_eq!(j_dev["auth_kind"], "device_key");
            assert_eq!(j_dev["device_id"], "dev.keep");
            assert_eq!(j_dev["owner"], expected_owner);
            assert_eq!(j_dev["account_incarnation"], inc_1);

            // Revoked device, skewed `dev1.`, and padded `dev1.` signature -> uniform 401.
            let revoked_dev_hdr = make_dev1_header(slug, "dev.drop", now_ms, &dev_drop_key);
            let skewed_dev_hdr = make_dev1_header(
                slug,
                "dev.keep",
                now_ms - auth::CALL_SKEW_MS - 5_000,
                &dev_keep_key,
            );
            let padded_dev_hdr = format!("{active_dev_hdr}==");
            for bad_dev in [&revoked_dev_hdr, &skewed_dev_hdr, &padded_dev_hdr] {
                let (_, body) = observe_body("revalidate", slug);
                let (st, hdrs, bytes) = send_observe(
                    &hub,
                    false,
                    None,
                    Method::POST,
                    OBSERVE_PATH,
                    Some(&raw_b),
                    Some(bad_dev),
                    None,
                    body,
                )
                .await;
                assert_eq!(st, StatusCode::UNAUTHORIZED);
                assert_no_store_no_cors(&hdrs);
                assert_eq!(
                    serde_json::from_slice::<Value>(&bytes).unwrap()["code"],
                    "account_auth_failed"
                );
            }

            // 8. Same-secret delete & re-register via POST /api/unregister, and again via
            //    sync::remove_addresses (CLI/sweep delete path): distinct account_incarnation,
            //    identical slug & owner.
            let unreg = Call::new("POST", "/api/unregister")
                .header("x-hub-token", raw_a.as_str())
                .auth(active_dev_hdr.as_str())
                .json(json!({ "slug": slug }))
                .send(&hub)
                .await;
            assert_eq!(unreg.code(), 200, "unregister failed: {}", unreg.text());

            let reg2 = Call::new("POST", "/api/register")
                .header("x-hub-token", raw_a.as_str())
                .auth(auth_hdr.as_str())
                .json(json!({ "slug": slug, "org_name": "Alice 2", "username": "alice" }))
                .send(&hub)
                .await;
            assert_eq!(reg2.code(), 200);
            let (_, body_2) = observe_body("register", slug);
            let (st_2, _, bytes_2) = send_observe(
                &hub,
                false,
                None,
                Method::POST,
                OBSERVE_PATH,
                Some(&raw_b),
                Some(&auth_hdr),
                None,
                body_2,
            )
            .await;
            assert_eq!(st_2, StatusCode::OK);
            let j2: Value = serde_json::from_slice(&bytes_2).unwrap();
            let inc_2 = j2["account_incarnation"].as_str().unwrap().to_string();
            assert!(is_canonical_uuid_v4(&inc_2));
            assert_ne!(inc_2, inc_1);
            assert_eq!(j2["slug"], slug);
            assert_eq!(j2["owner"], expected_owner);

            // Sweep / CLI remove-address delete path -> same-secret re-register -> distinct inc_3.
            let removed = sync::remove_addresses(&hub.db, &[slug.to_string()])
                .await
                .unwrap();
            assert_eq!(removed.len(), 1);
            let reg3 = Call::new("POST", "/api/register")
                .header("x-hub-token", raw_a.as_str())
                .auth(auth_hdr.as_str())
                .json(json!({ "slug": slug, "org_name": "Alice 3", "username": "alice" }))
                .send(&hub)
                .await;
            assert_eq!(reg3.code(), 200);
            let (_, body_3) = observe_body("register", slug);
            let (st_3, _, bytes_3) = send_observe(
                &hub,
                false,
                None,
                Method::POST,
                OBSERVE_PATH,
                Some(&raw_b),
                Some(&auth_hdr),
                None,
                body_3,
            )
            .await;
            assert_eq!(st_3, StatusCode::OK);
            let j3: Value = serde_json::from_slice(&bytes_3).unwrap();
            let inc_3 = j3["account_incarnation"].as_str().unwrap().to_string();
            assert!(is_canonical_uuid_v4(&inc_3));
            assert_ne!(inc_3, inc_1);
            assert_ne!(inc_3, inc_2);
            assert_eq!(j3["owner"], expected_owner);

            // Trailing-slash route stays 404 JSON + no-store even with valid credentials.
            let (_, body_sl) = observe_body("revalidate", slug);
            let (st_sl, hdrs_sl, bytes_sl) = send_observe(
                &hub,
                false,
                None,
                Method::POST,
                OBSERVE_SLASH_PATH,
                Some(&raw_b),
                Some(&auth_hdr),
                Some("https://chat.example.com"),
                body_sl,
            )
            .await;
            assert_eq!(st_sl, StatusCode::NOT_FOUND);
            assert_no_store_no_cors(&hdrs_sl);
            assert_eq!(
                serde_json::from_slice::<Value>(&bytes_sl).unwrap(),
                json!({ "detail": "Not Found" })
            );

            sql.close().await;
            drop(hub);
            pg.owned().expect("final cluster ownership check");
        })
        .await
        .expect("Slice B lifecycle case deadline");

        data.close();
    }

    #[tokio::test]
    #[ignore = "requires HUB_TEST_PG_ISOLATED=1 and outer Job"]
    async fn observe_schema_rls_and_corrupt_state_fail_closed_503() {
        let mut pg = Cluster::start();
        let data = TempDirGuard::create("orgtree-obs-b-corrupt");
        let (url, db_name) = pg.fresh_db("obs_b_corrupt").await;

        timeout(CASE_TIMEOUT, async {
            let hub = prepare_secure_hub(&url, data.path()).await;
            let sql = Session::connect(&mut pg, &url, &db_name).await;
            verify_hub_endpoint(&mut pg, &hub, &db_name, &sql).await;

            // `/healthz` and `FEATURES` never advertise `account-observe`.
            let (raw_tok, hash_tok) = make_raw_token(55);
            let tok_id = "tok_1234567890abcdef";
            let future = clock::now() + chrono::Duration::minutes(10);
            insert_token(&sql.client, tok_id, &hash_tok, "member", Some(future), None).await;
            hub.tokens.reload(&hub.db).await.unwrap();

            let hz = Call::new("GET", "/healthz")
                .header("x-hub-token", raw_tok.as_str())
                .send(&hub)
                .await;
            assert_eq!(hz.code(), 200);
            let hz_json = hz.json();
            let feats = hz_json["features"].as_array().unwrap();
            assert!(!feats.iter().any(|f| {
                f.as_str()
                    .is_some_and(|s| s.contains("account_observ") || s.contains("account-observ"))
            }));

            let slug = "corrupt.1";
            let secret = "secret-corrupt-test";
            let fp = auth::fingerprint(secret);
            let auth_hdr = format!("{slug}:{secret}");
            let dev_key = SigningKey::from_bytes(&[77u8; 32]);
            let dev_pub = B64.encode(dev_key.verifying_key().to_bytes());
            sql.client
                .execute(
                    "INSERT INTO mailhub.identities
                        (slug, fingerprint, org_name, username, blurb, kind, registered_at, shared_key_enabled)
                     VALUES ($1, $2, 'Org', 'u', '', 'agent/org', now(), true)",
                    &[&slug, &fp],
                )
                .await
                .unwrap();
            sql.client
                .execute(
                    "INSERT INTO mailhub.devices
                        (slug, device_id, name, created_at, last_seen, public_key)
                     VALUES ($1, 'dev1', 'Dev', now(), now(), $2)",
                    &[&slug, &dev_pub],
                )
                .await
                .unwrap();

            fn safe_response_code(bytes: &[u8]) -> Option<String> {
                let val: Value = serde_json::from_slice(bytes).ok()?;
                let code = val.get("code")?.as_str()?;
                if !code.is_empty()
                    && code.len() <= 64
                    && code
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
                {
                    Some(code.to_string())
                } else {
                    Some("<non-canonical>".to_string())
                }
            }

            async fn read_identities_inheritance(client: &Client) -> (bool, bool, i64) {
                let row = timeout(
                    SHORT,
                    client.query_one(
                        "SELECT
                            c.relhassubclass,
                            pg_catalog.pg_get_userbyid(c.relowner)::text = current_user::text,
                            (SELECT count(*) FROM pg_catalog.pg_inherits i WHERE i.inhparent = c.oid)
                         FROM pg_catalog.pg_class c
                         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                         WHERE n.nspname = 'mailhub'
                           AND c.relname = 'identities'
                           AND c.relkind = 'r'",
                        &[],
                    ),
                )
                .await
                .expect("identities catalog readback deadline")
                .expect("identities catalog readback query");
                (
                    row.get::<_, bool>(0),
                    row.get::<_, bool>(1),
                    row.get::<_, i64>(2),
                )
            }

            let assert_ok = |hub: &Arc<Hub>, tok: &str, hdr: &str, stage: &str| {
                let hub = hub.clone();
                let tok = tok.to_string();
                let hdr = hdr.to_string();
                let stage = stage.to_string();
                async move {
                    let (_, body) = observe_body("revalidate", slug);
                    let (st, hdrs, bytes) = send_observe(
                        &hub,
                        false,
                        None,
                        Method::POST,
                        OBSERVE_PATH,
                        Some(&tok),
                        Some(&hdr),
                        None,
                        body,
                    )
                    .await;
                    let status = st.as_u16();
                    let code = safe_response_code(&bytes);
                    let code_disp = code.as_deref().unwrap_or("<none>");
                    super::support::trace(|| {
                        format!("observe stage={stage} expect=200 status={status} code={code_disp}")
                    });
                    assert_eq!(
                        st,
                        StatusCode::OK,
                        "stage={stage} status={status} code={code_disp}"
                    );
                    assert_no_store_no_cors(&hdrs);
                }
            };
            let assert_503_unavail = |hub: &Arc<Hub>, tok: &str, hdr: &str, stage: &str| {
                let hub = hub.clone();
                let tok = tok.to_string();
                let hdr = hdr.to_string();
                let stage = stage.to_string();
                async move {
                    let (_, body) = observe_body("revalidate", slug);
                    let (st, hdrs, bytes) = send_observe(
                        &hub,
                        false,
                        None,
                        Method::POST,
                        OBSERVE_PATH,
                        Some(&tok),
                        Some(&hdr),
                        None,
                        body,
                    )
                    .await;
                    let status = st.as_u16();
                    let code = safe_response_code(&bytes);
                    let code_disp = code.as_deref().unwrap_or("<none>");
                    super::support::trace(|| {
                        format!("observe stage={stage} expect=503 status={status} code={code_disp}")
                    });
                    assert_eq!(
                        st,
                        StatusCode::SERVICE_UNAVAILABLE,
                        "stage={stage} status={status} code={code_disp}"
                    );
                    assert_no_store_no_cors(&hdrs);
                    assert_eq!(
                        code.as_deref(),
                        Some("hub_state_unavailable"),
                        "stage={stage} status={status} code={code_disp}"
                    );
                }
            };

            assert_ok(&hub, &raw_tok, &auth_hdr, "initial_shared_secret").await;

            // 1. Padded (44-char with `=`) and corrupt stored `devices.public_key` MUST fail
            //    closed with 503 hub_state_unavailable (NEVER false 401 clear, [P2-B3]).
            let padded_pub = format!("{dev_pub}=");
            sql.client
                .execute(
                    "UPDATE mailhub.identities SET shared_key_enabled = false WHERE slug = $1",
                    &[&slug],
                )
                .await
                .unwrap();
            let dev_hdr = make_dev1_header(
                slug,
                "dev1",
                clock::now().timestamp_millis(),
                &dev_key,
            );
            assert_ok(&hub, &raw_tok, &dev_hdr, "dev1_baseline").await;

            for (bad_pub, stage) in [
                (padded_pub.as_str(), "padded_44_char_devices_public_key"),
                ("not-valid-base64!!!", "corrupt_devices_public_key"),
            ] {
                sql.client
                    .execute(
                        "UPDATE mailhub.devices SET public_key = $2 WHERE slug = $1 AND device_id = 'dev1'",
                        &[&slug, &bad_pub],
                    )
                    .await
                    .unwrap();
                assert_503_unavail(&hub, &raw_tok, &dev_hdr, stage).await;
            }
            sql.client
                .execute(
                    "UPDATE mailhub.devices SET public_key = $2 WHERE slug = $1 AND device_id = 'dev1'",
                    &[&slug, &dev_pub],
                )
                .await
                .unwrap();
            sql.client
                .execute(
                    "UPDATE mailhub.identities SET shared_key_enabled = true WHERE slug = $1",
                    &[&slug],
                )
                .await
                .unwrap();
            assert_ok(&hub, &raw_tok, &auth_hdr, "after_devices_public_key_restore").await;

            // 2. Corrupt stored `identities.fingerprint` (non-64-hex) -> 503 hub_state_unavailable
            //    (NEVER false 401 clear, [P2-B3]).
            sql.client
                .batch_execute(
                    "ALTER TABLE mailhub.identities DISABLE TRIGGER identities_immutable_incarnation;
                     UPDATE mailhub.identities SET fingerprint = 'NOT_CANONICAL_HEX' WHERE slug = 'corrupt.1';
                     ALTER TABLE mailhub.identities ENABLE TRIGGER identities_immutable_incarnation;",
                )
                .await
                .unwrap();
            assert_503_unavail(&hub, &raw_tok, &auth_hdr, "corrupt_stored_fingerprint").await;
            sql.client
                .execute(
                    "ALTER TABLE mailhub.identities DISABLE TRIGGER identities_immutable_incarnation",
                    &[],
                )
                .await
                .unwrap();
            sql.client
                .execute(
                    "UPDATE mailhub.identities SET fingerprint = $2 WHERE slug = $1",
                    &[&slug, &fp],
                )
                .await
                .unwrap();
            sql.client
                .execute(
                    "ALTER TABLE mailhub.identities ENABLE TRIGGER identities_immutable_incarnation",
                    &[],
                )
                .await
                .unwrap();
            assert_ok(&hub, &raw_tok, &auth_hdr, "after_fingerprint_restore").await;

            // 3. Corrupt stored `access_tokens.id` (non-tok_<16hex>) -> 503 hub_state_unavailable.
            let (raw_bad_id, hash_bad_id) = make_raw_token(66);
            insert_token(
                &sql.client,
                "bad_token_id_format",
                &hash_bad_id,
                "member",
                Some(future),
                None,
            )
            .await;
            assert_503_unavail(&hub, &raw_bad_id, &auth_hdr, "corrupt_access_tokens_id").await;

            // 4. Corrupt/mismatched/missing `hub_meta.hub_id` -> 503 hub_state_unavailable.
            let other_uuid = Uuid::new_v4().to_string();
            sql.client
                .execute(
                    "UPDATE mailhub.hub_meta SET v = pg_catalog.to_jsonb($1::text) WHERE k = 'hub_id'",
                    &[&other_uuid],
                )
                .await
                .unwrap();
            assert_503_unavail(&hub, &raw_tok, &auth_hdr, "mismatched_hub_meta_hub_id").await;
            sql.client
                .execute("DELETE FROM mailhub.hub_meta WHERE k = 'hub_id'", &[])
                .await
                .unwrap();
            assert_503_unavail(&hub, &raw_tok, &auth_hdr, "missing_hub_meta_hub_id").await;
            sql.client
                .execute(
                    "INSERT INTO mailhub.hub_meta (k, v) VALUES ('hub_id', pg_catalog.to_jsonb($1::text))",
                    &[&hub.hub_id],
                )
                .await
                .unwrap();
            assert_ok(&hub, &raw_tok, &auth_hdr, "after_hub_meta_hub_id_restore").await;

            // 5. RLS enabled on ANY of the 4 guarded tables -> 503 hub_state_unavailable.
            for tbl in ["hub_meta", "access_tokens", "identities", "devices"] {
                sql.client
                    .batch_execute(&format!("ALTER TABLE mailhub.{tbl} ENABLE ROW LEVEL SECURITY"))
                    .await
                    .unwrap();
                let stage_on = format!("rls_enabled_{tbl}");
                assert_503_unavail(&hub, &raw_tok, &auth_hdr, &stage_on).await;
                sql.client
                    .batch_execute(&format!(
                        "ALTER TABLE mailhub.{tbl} DISABLE ROW LEVEL SECURITY"
                    ))
                    .await
                    .unwrap();
                let stage_off = format!("after_rls_disabled_{tbl}");
                assert_ok(&hub, &raw_tok, &auth_hdr, &stage_off).await;
            }

            // 6. Table inheritance (`relhassubclass`) on `identities` -> 503 hub_state_unavailable.
            //    PostgreSQL 18 may retain `pg_class.relhassubclass = true` after dropping a former
            //    child until a standalone `ANALYZE` runs as the table owner outside a transaction
            //    (`acquire_inherited_sample_rows` clears `relhassubclass` when no child remains).
            timeout(
                SHORT,
                sql.client.batch_execute(
                    "CREATE TABLE mailhub.identities_child () INHERITS (mailhub.identities)",
                ),
            )
            .await
            .expect("create identities_child deadline")
            .expect("create identities_child");
            let (has_sub_with_child, owner_ok_with_child, child_count_with_child) =
                read_identities_inheritance(&sql.client).await;
            super::support::trace(|| {
                format!(
                    "observe stage=identities_child_created relhassubclass={has_sub_with_child} children={child_count_with_child} owner_ok={owner_ok_with_child}"
                )
            });
            assert!(
                has_sub_with_child && owner_ok_with_child && child_count_with_child == 1,
                "stage=identities_child_created relhassubclass={has_sub_with_child} children={child_count_with_child} owner_ok={owner_ok_with_child}"
            );
            assert_503_unavail(&hub, &raw_tok, &auth_hdr, "identities_inheritance_child").await;

            // Commit the child drop first, then run standalone `ANALYZE mailhub.identities`
            // outside any transaction as table owner (`hubtest`) and read back `relhassubclass=false`
            // before asserting 200 recovery.
            timeout(
                SHORT,
                sql.client
                    .batch_execute("DROP TABLE mailhub.identities_child"),
            )
            .await
            .expect("drop identities_child deadline")
            .expect("drop identities_child");
            let (has_sub_after_drop, owner_ok_after_drop, child_count_after_drop) =
                read_identities_inheritance(&sql.client).await;
            super::support::trace(|| {
                format!(
                    "observe stage=identities_child_dropped relhassubclass={has_sub_after_drop} children={child_count_after_drop} owner_ok={owner_ok_after_drop}"
                )
            });
            assert!(
                owner_ok_after_drop && child_count_after_drop == 0,
                "stage=identities_child_dropped relhassubclass={has_sub_after_drop} children={child_count_after_drop} owner_ok={owner_ok_after_drop}"
            );

            timeout(
                SHORT,
                sql.client.batch_execute("ANALYZE mailhub.identities"),
            )
            .await
            .expect("analyze identities deadline")
            .expect("analyze identities");
            let (has_sub_after_analyze, owner_ok_after_analyze, child_count_after_analyze) =
                read_identities_inheritance(&sql.client).await;
            super::support::trace(|| {
                format!(
                    "observe stage=identities_after_analyze relhassubclass={has_sub_after_analyze} children={child_count_after_analyze} owner_ok={owner_ok_after_analyze}"
                )
            });
            assert!(
                !has_sub_after_analyze && owner_ok_after_analyze && child_count_after_analyze == 0,
                "stage=identities_after_analyze relhassubclass={has_sub_after_analyze} children={child_count_after_analyze} owner_ok={owner_ok_after_analyze}"
            );
            assert_ok(
                &hub,
                &raw_tok,
                &auth_hdr,
                "after_identities_inheritance_cleared",
            )
            .await;

            sql.close().await;
            drop(hub);
            pg.owned().expect("final cluster ownership check");
        })
        .await
        .expect("Slice B schema/RLS/corrupt case deadline");

        data.close();
    }
}
