//! Secure hubs (Mail hub 2.10.0, schema 26, feature `secure_hubs`):
//! optional per-hub access tokens (`HUB_SECURE`, runtime `secure`), CLI token &
//! invite management, `POST /api/tokens/redeem`, `/healthz` redaction + `hub_id`,
//! pre-reservation WebSocket auth (`X-Hub-Token` + un-echoed `Sec-WebSocket-Protocol`),
//! invalid-only peer-IP rate limiting (with valid token & invite bypass), and
//! live revocation / natural expiry / runtime flip enforcement.
//!
//!     HUB_TEST_PG=<folder> cargo test --test secure_hubs -- --nocapture

mod support;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::{SinkExt, StreamExt};
use mailhub::{server, Config, Hub};
use serde_json::{json, Value};
use support::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;

const PROTO: &str = "orgtree-hub-stream.1";
const CHAT_ORIGIN: &str = "https://chat.example.com";

fn bin_path() -> &'static str {
    env!("CARGO_BIN_EXE_orgtree-mailhub")
}

fn run_cli(db_url: &str, data: &std::path::Path, args: &[&str]) -> std::process::Output {
    Command::new(bin_path())
        .args(args)
        .env("HUB_DATABASE_URL", db_url)
        .env("HUB_DATA", data)
        .env("HUB_NAME", "test-hub")
        .output()
        .expect("run orgtree-mailhub CLI")
}

fn cli_json(db_url: &str, data: &std::path::Path, args: &[&str]) -> Value {
    let out = run_cli(db_url, data, args);
    assert!(
        out.status.success(),
        "CLI {:?} failed (status {:?}):\nstdout: {}\nstderr: {}",
        args,
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "CLI {:?} output was not JSON ({e}): {}",
            args,
            String::from_utf8_lossy(&out.stdout)
        )
    })
}

struct LiveRig {
    hub: Arc<Hub>,
    url: String,
    data: PathBuf,
    full: SocketAddr,
    door: SocketAddr,
    serving: tokio::task::JoinHandle<()>,
    _pg: TestPg,
}

impl Drop for LiveRig {
    fn drop(&mut self) {
        self.hub.shutdown.cancel();
        self.hub.presence.wake_all();
        self.serving.abort();
        let _ = std::fs::remove_dir_all(&self.data);
    }
}

async fn start_rig(tag: &str, extra: &[(&str, &str)]) -> LiveRig {
    let pg = TestPg::start();
    let url = pg.fresh_db(tag).await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-sec-{tag}-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, extra).await;
    let full_l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let door_l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (full, door) = (full_l.local_addr().unwrap(), door_l.local_addr().unwrap());
    let _ = hub.door.set(door);
    let stop = hub.shutdown.clone();
    let (a, b) = (hub.clone(), hub.clone());
    let (s1, s2) = (stop.clone(), stop);
    let serving = tokio::spawn(async move {
        let f = axum::serve(
            full_l,
            server::full_app(a).into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(s1.cancelled_owned());
        let d = axum::serve(
            door_l,
            server::public_app(b).into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(s2.cancelled_owned());
        let _ = tokio::join!(
            std::future::IntoFuture::into_future(f),
            std::future::IntoFuture::into_future(d)
        );
    });
    LiveRig { hub, url, data, full, door, serving, _pg: pg }
}

async fn http_req(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> (u16, HashMap<String, String>, Value, String) {
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();
    let mut req = client.request(
        method.parse().unwrap(),
        format!("http://{addr}{path}"),
    );
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    if let Some(b) = body {
        req = req
            .header("content-type", "application/json")
            .body(serde_json::to_vec(&b).unwrap());
    }
    let resp = req.send().await.expect("HTTP request to test hub");
    let status = resp.status().as_u16();
    let mut hdrs = HashMap::new();
    for (k, v) in resp.headers() {
        if let Ok(s) = v.to_str() {
            hdrs.insert(k.as_str().to_ascii_lowercase(), s.to_string());
        }
    }
    let text = resp.text().await.unwrap_or_default();
    let parsed = serde_json::from_str::<Value>(&text).unwrap_or(Value::Null);
    (status, hdrs, parsed, text)
}

async fn raw_http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> (u16, String, String) {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: hub\r\n");
    if !headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("connection")) {
        req.push_str("Connection: close\r\n");
    }
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            break;
        }
        match tokio::time::timeout(rem, s.read(&mut chunk)).await {
            Ok(Ok(0)) | Err(_) => break,
            Ok(Ok(n)) => {
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head_str = String::from_utf8_lossy(&buf[..pos]);
                    let content_len = head_str
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.trim()
                                .eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())
                                .flatten()
                        });
                    if let Some(cl) = content_len {
                        if buf.len() >= pos + 4 + cl {
                            break;
                        }
                    }
                }
            }
            Ok(Err(_)) => break,
        }
    }
    let text = String::from_utf8_lossy(&buf).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = head.split_whitespace().nth(1).and_then(|c| c.parse().ok()).unwrap_or(0);
    (status, head.to_ascii_lowercase(), body.to_string())
}

fn ws_upgrade_headers<'a>(extra: &[(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
    let mut v = vec![
        ("Upgrade", "websocket"),
        ("Connection", "Upgrade"),
        ("Sec-WebSocket-Version", "13"),
        ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="),
    ];
    if !extra.iter().any(|(k, _)| k.eq_ignore_ascii_case("sec-websocket-protocol")) {
        v.push(("Sec-WebSocket-Protocol", PROTO));
    }
    v.extend_from_slice(extra);
    v
}

#[tokio::test]
async fn default_off_config_precedence_and_stable_hub_id() {
    // Strict HUB_SECURE parsing: invalid values must fail startup cleanly.
    let mut vars: HashMap<String, String> = [
        ("HUB_DATABASE_URL", "postgres://x@localhost/y"),
        ("HUB_SECURE", "maybe"),
    ]
    .iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    assert!(Config::from_vars(&vars).is_err(), "HUB_SECURE=maybe must fail startup");
    for bad in ["yes", "no", "on", "off", "2"] {
        vars.insert("HUB_SECURE".into(), bad.into());
        assert!(Config::from_vars(&vars).is_err(), "HUB_SECURE={bad} must fail startup");
    }
    for ok_val in ["", "0", "false", "FALSE", "1", "true", "TRUE"] {
        vars.insert("HUB_SECURE".into(), ok_val.into());
        assert!(Config::from_vars(&vars).is_ok(), "HUB_SECURE={ok_val} must parse");
    }

    let pg = TestPg::start();
    let url = pg.fresh_db("sec_cfg").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-seccfg-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let rt_file = data.join("runtime.json");

    // 1. Default OFF: open hub advertises secure_hubs, secure=false, stable hub_id.
    let h1 = hub(&url, &data, &[("HUB_RUNTIME_CONFIG_FILE", rt_file.to_str().unwrap())]).await;
    let r = Call::new("GET", "/healthz").send(&h1).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let j = r.json();
    assert!(
        j["features"].as_array().unwrap().contains(&json!("secure_hubs")),
        "/healthz must advertise secure_hubs: {j}"
    );
    assert_eq!(j["secure"], json!(false), "default must be secure=false: {j}");
    let hub_id = j["hub_id"].as_str().expect("hub_id string in /healthz").to_string();
    assert!(!hub_id.is_empty());

    // Restart on the same DB keeps the identical hub_id.
    h1.shutdown.cancel();
    drop(h1);
    let h2 = hub(&url, &data, &[("HUB_RUNTIME_CONFIG_FILE", rt_file.to_str().unwrap())]).await;
    let j2 = Call::new("GET", "/healthz").send(&h2).await.json();
    assert_eq!(j2["hub_id"], json!(hub_id), "hub_id must persist across restarts");

    // 2. Older runtime file without `secure` keeps env default (false).
    std::fs::write(&rt_file, r#"{"max_attachment_bytes": 1048576}"#).unwrap();
    let r = Call::new("GET", "/healthz").send(&h2).await;
    assert_eq!(r.code(), 200);
    assert_eq!(r.json()["secure"], json!(false));

    // 3. Valid `secure: true` in runtime file enables enforcement even without max_attachment_bytes.
    std::fs::write(&rt_file, r#"{"secure": true}"#).unwrap();
    let r = Call::new("GET", "/healthz").send(&h2).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    assert_eq!(r.json()["secure"], json!(true));
    let reg = Call::new("POST", "/api/register")
        .json(json!({"slug": "a.cfg.111111"}))
        .send(&h2)
        .await;
    assert_eq!(reg.code(), 403, "{}", reg.text());
    assert_eq!(reg.json()["code"], json!("hub_token_required"));

    // 4. Malformed JSON or non-bool `secure` fails CLOSED (503 hub_config_invalid) on both /healthz and /api/*.
    for bad_file in ["{ not json", r#"{"secure": "true"}"#, r#"{"secure": 1}"#, r#"{"secure": null}"#] {
        std::fs::write(&rt_file, bad_file).unwrap();
        let hz = Call::new("GET", "/healthz").send(&h2).await;
        assert_eq!(hz.code(), 503, "{bad_file} -> healthz: {}", hz.text());
        assert_eq!(hz.json()["code"], json!("hub_config_invalid"), "{bad_file}");
        let api = Call::new("GET", "/api/roster").send(&h2).await;
        assert_eq!(api.code(), 503, "{bad_file} -> roster: {}", api.text());
        assert_eq!(api.json()["code"], json!("hub_config_invalid"), "{bad_file}");
    }

    let _ = std::fs::remove_dir_all(&data);
}

#[tokio::test]
async fn cli_tokens_invites_redeem_and_route_gating_matrix() {
    mailhub::log::arm_capture();
    let rig = start_rig("sec_gate", &[("HUB_SECURE", "1"), ("HUB_WEB_ORIGINS", CHAT_ORIGIN)]).await;

    // 1. CLI mints member + operator tokens and invites.
    let member = cli_json(&rig.url, &rig.data, &["token", "create", "--label", "laptop", "--json"]);
    let member_id = member["id"].as_str().expect("member id").to_string();
    let member_tok = member["token"].as_str().expect("member raw token").to_string();
    assert!(member_id.starts_with("tok_") && member_id.len() == 20, "{member}");
    assert!(member_tok.starts_with("mht1_") && member_tok.len() == 48, "{member}");
    assert_eq!(member["kind"], json!("member"));
    assert_eq!(member["token_hint"], json!(&member_tok[..9]));

    let operator = cli_json(
        &rig.url,
        &rig.data,
        &["token", "create", "--label", "ops-console", "--kind", "operator", "--json"],
    );
    let operator_tok = operator["token"].as_str().expect("operator token").to_string();
    assert_eq!(operator["kind"], json!("operator"));

    // token list must NEVER include raw tokens.
    let listed = cli_json(&rig.url, &rig.data, &["token", "list", "--json"]);
    let listed_str = listed.to_string();
    assert!(!listed_str.contains(&member_tok), "token list leaked member token!");
    assert!(!listed_str.contains(&operator_tok), "token list leaked operator token!");

    // 2. Single-use & multi-use invite redemption works on main port AND door.
    let inv1 = cli_json(
        &rig.url,
        &rig.data,
        &["invite", "create", "--label", "Phone setup", "--uses", "1", "--expires", "10m", "--json"],
    );
    let inv1_code = inv1["invite"].as_str().expect("invite code").to_string();
    assert!(inv1_code.starts_with("mhi1_") && inv1_code.len() == 27, "{inv1}");

    let (st, hdrs, body, _) = http_req(
        rig.door,
        "POST",
        "/api/tokens/redeem",
        &[("Origin", CHAT_ORIGIN)],
        Some(json!({"invite": inv1_code, "label": "My Phone"})),
    )
    .await;
    assert_eq!(st, 201, "{body}");
    assert_eq!(hdrs.get("cache-control").map(String::as_str), Some("no-store"));
    assert_eq!(hdrs.get("access-control-allow-origin").map(String::as_str), Some(CHAT_ORIGIN));
    assert_eq!(body["kind"], json!("member"));
    assert_eq!(body["label"], json!("My Phone"));
    let redeemed_tok = body["token"].as_str().expect("redeemed token").to_string();
    assert!(redeemed_tok.starts_with("mht1_"));

    // Second redemption of single-use invite fails with invite_used.
    let (st, _, body, _) = http_req(
        rig.door,
        "POST",
        "/api/tokens/redeem",
        &[],
        Some(json!({"invite": inv1_code, "label": "Second Phone"})),
    )
    .await;
    assert_eq!(st, 403, "{body}");
    assert_eq!(body["code"], json!("invite_used"), "{body}");

    // Multi-use invite (--uses 2) allows 2 redemptions, refuses 3rd.
    let inv2 = cli_json(
        &rig.url,
        &rig.data,
        &["invite", "create", "--label", "Team", "--uses", "2", "--expires", "10m", "--json"],
    );
    let inv2_code = inv2["invite"].as_str().unwrap().to_string();
    for i in 1..=2 {
        let (st, _, b, _) = http_req(
            rig.full,
            "POST",
            "/api/tokens/redeem",
            &[],
            Some(json!({"invite": inv2_code, "label": format!("dev-{i}")})),
        )
        .await;
        assert_eq!(st, 201, "use {i}: {b}");
    }
    let (st, _, b, _) = http_req(
        rig.full,
        "POST",
        "/api/tokens/redeem",
        &[],
        Some(json!({"invite": inv2_code})),
    )
    .await;
    assert_eq!(st, 403);
    assert_eq!(b["code"], json!("invite_used"), "{b}");

    // Revoked invite fails with invite_invalid.
    let inv3 = cli_json(
        &rig.url,
        &rig.data,
        &["invite", "create", "--label", "Revoked", "--uses", "1", "--expires", "10m", "--json"],
    );
    let inv3_id = inv3["id"].as_str().unwrap().to_string();
    let inv3_code = inv3["invite"].as_str().unwrap().to_string();
    let _ = cli_json(&rig.url, &rig.data, &["invite", "revoke", &inv3_id, "--json"]);
    let (st, _, b, _) = http_req(
        rig.full,
        "POST",
        "/api/tokens/redeem",
        &[],
        Some(json!({"invite": inv3_code})),
    )
    .await;
    assert_eq!(st, 403);
    assert_eq!(b["code"], json!("invite_invalid"), "{b}");

    // Wait briefly so hub's LISTEN or reload picks up CLI tokens (and reload explicitly if needed).
    tokio::time::sleep(Duration::from_millis(150)).await;

    // 3. CORS preflight advertises X-Hub-Token without requiring a token.
    let (st, hdrs, _, _) = http_req(
        rig.door,
        "OPTIONS",
        "/api/send",
        &[
            ("Origin", CHAT_ORIGIN),
            ("Access-Control-Request-Method", "POST"),
            ("Access-Control-Request-Headers", "content-type, x-org-auth, x-hub-token"),
        ],
        None,
    )
    .await;
    assert_eq!(st, 204);
    assert!(
        hdrs.get("access-control-allow-headers").is_some_and(|h| h.contains("X-Hub-Token")),
        "CORS allow-headers missing X-Hub-Token: {hdrs:?}"
    );

    // 4. /healthz redaction: unauthed hides orgs/queued/door/translation, sets door_redacted=true on main port.
    let (st, _, hz_unauthed, _) = http_req(rig.full, "GET", "/healthz", &[], None).await;
    assert_eq!(st, 200);
    assert_eq!(hz_unauthed["secure"], json!(true));
    assert!(hz_unauthed["hub_id"].is_string());
    assert!(hz_unauthed.get("orgs").is_none(), "unauthed healthz leaked orgs: {hz_unauthed}");
    assert!(hz_unauthed.get("queued").is_none(), "unauthed healthz leaked queued: {hz_unauthed}");
    assert!(hz_unauthed.get("door").is_none(), "unauthed healthz leaked door: {hz_unauthed}");
    assert!(hz_unauthed.get("translation").is_none(), "unauthed healthz leaked translation: {hz_unauthed}");
    assert_eq!(hz_unauthed["door_redacted"], json!(true));

    // /healthz with member token: shows orgs, queued, door, token.valid=true; hides translation.
    let (st, _, hz_mem, _) = http_req(
        rig.full,
        "GET",
        "/healthz",
        &[("X-Hub-Token", &member_tok)],
        None,
    )
    .await;
    assert_eq!(st, 200, "{hz_mem}");
    assert!(hz_mem["orgs"].is_number(), "{hz_mem}");
    assert!(hz_mem["queued"].is_number(), "{hz_mem}");
    assert!(hz_mem["door"].is_object(), "{hz_mem}");
    assert!(hz_mem.get("translation").is_none(), "member healthz leaked translation: {hz_mem}");
    assert_eq!(hz_mem["token"]["valid"], json!(true));
    assert_eq!(hz_mem["token"]["kind"], json!("member"));

    // /healthz with operator token on main port: shows everything including translation & secure_source.
    let (st, _, hz_op, _) = http_req(
        rig.full,
        "GET",
        "/healthz",
        &[("X-Hub-Token", &operator_tok)],
        None,
    )
    .await;
    assert_eq!(st, 200, "{hz_op}");
    assert!(hz_op["translation"].is_object(), "{hz_op}");
    assert_eq!(hz_op["secure_source"], json!("env"));
    assert_eq!(hz_op["token"]["kind"], json!("operator"));

    // 5. Operator UI: GET / open shell; /ui/data & /ui/messages require operator token.
    let (st, _, _, html) = http_req(rig.full, "GET", "/", &[], None).await;
    assert_eq!(st, 200);
    assert!(html.contains("X-Hub-Token"), "operator UI shell must prompt for operator token");

    for ui_path in ["/ui/data", "/ui/messages"] {
        let (st, _, b, _) = http_req(rig.full, "GET", ui_path, &[], None).await;
        assert_eq!(st, 403, "{ui_path} unauthed: {b}");
        assert_eq!(b["code"], json!("hub_token_required"));

        let (st, _, b, _) = http_req(rig.full, "GET", ui_path, &[("X-Hub-Token", &member_tok)], None).await;
        assert_eq!(st, 403, "{ui_path} member: {b}");
        assert_eq!(b["code"], json!("hub_token_scope"));

        let (st, _, _, _) = http_req(rig.full, "GET", ui_path, &[("X-Hub-Token", &operator_tok)], None).await;
        assert_eq!(st, 200, "{ui_path} operator");
    }

    // 6. Unknown /api/* path checks hub token BEFORE 404 (no path oracle), with CORS headers preserved!
    let (st, hdrs, b, _) = http_req(
        rig.door,
        "GET",
        "/api/does-not-exist",
        &[("Origin", CHAT_ORIGIN)],
        None,
    )
    .await;
    assert_eq!(st, 403, "{b}");
    assert_eq!(b["code"], json!("hub_token_required"));
    assert_eq!(hdrs.get("access-control-allow-origin").map(String::as_str), Some(CHAT_ORIGIN));

    let (st, _, _, _) = http_req(
        rig.door,
        "GET",
        "/api/does-not-exist",
        &[("X-Hub-Token", &member_tok)],
        None,
    )
    .await;
    assert_eq!(st, 404);

    // 7. Operator token rejected on client /api/* routes with hub_token_scope.
    let (st, _, b, _) = http_req(
        rig.full,
        "GET",
        "/api/roster",
        &[("X-Hub-Token", &operator_tok)],
        None,
    )
    .await;
    assert_eq!(st, 403, "{b}");
    assert_eq!(b["code"], json!("hub_token_scope"));

    // 8. Valid member token + bad X-Org-Auth still returns 401 (orthogonal auth!).
    let (st, _, _, _) = http_req(
        rig.door,
        "GET",
        "/api/roster",
        &[("X-Hub-Token", &member_tok), ("X-Org-Auth", "nobody:wrong")],
        None,
    )
    .await;
    assert_eq!(st, 401);

    // 9. Register with valid member token succeeds and records created_by_token_id;
    // zero loopback exemption verified because full/door are both on 127.0.0.1!
    let slug = format!("alice.sec.{}", token_hex3());
    let sec = token_hex16();
    let (st, _, b, _) = http_req(
        rig.full,
        "POST",
        "/api/register",
        &[("X-Org-Auth", &pair(&slug, &sec))],
        Some(json!({"slug": slug, "org_name": "Alice"})),
    )
    .await;
    assert_eq!(st, 403, "loopback must NOT be exempt: {b}");
    assert_eq!(b["code"], json!("hub_token_required"));

    let (st, _, b, _) = http_req(
        rig.full,
        "POST",
        "/api/register",
        &[("X-Hub-Token", &member_tok), ("X-Org-Auth", &pair(&slug, &sec))],
        Some(json!({"slug": slug, "org_name": "Alice"})),
    )
    .await;
    assert_eq!(st, 200, "{b}");

    let sql = sql_client(&rig.url).await;
    let creator: Option<String> = sql
        .query_one("SELECT created_by_token_id FROM identities WHERE slug = $1", &[&slug])
        .await
        .unwrap()
        .get(0);
    assert_eq!(creator.as_deref(), Some(member_id.as_str()));

    // 10. Zero raw tokens or invite codes leaked into stdout request logs!
    let logs = mailhub::log::captured_lines().join("\n");
    for secret in [&member_tok, &operator_tok, &redeemed_tok, &inv1_code, &inv2_code, &inv3_code] {
        assert!(!logs.contains(secret), "stdout log leaked secret!");
    }
}

#[tokio::test]
async fn rate_limiter_counts_only_invalid_credentials_and_bypasses_valid_tokens_and_invites() {
    let rig = start_rig("sec_rl", &[("HUB_SECURE", "1"), ("HUB_WEB_ORIGINS", CHAT_ORIGIN)]).await;
    let member = cli_json(&rig.url, &rig.data, &["token", "create", "--label", "good", "--json"]);
    let good_tok = member["token"].as_str().unwrap().to_string();
    let inv = cli_json(
        &rig.url,
        &rig.data,
        &["invite", "create", "--label", "good-inv", "--uses", "1", "--expires", "10m", "--json"],
    );
    let good_inv = inv["invite"].as_str().unwrap().to_string();

    // 1. 20 tokenless requests from 127.0.0.1 must ALL return 403 hub_token_required (NEVER 429).
    for i in 0..20 {
        let (st, _, b, _) = http_req(
            rig.door,
            "POST",
            "/api/register",
            &[],
            Some(json!({"slug": "legacy.client.111111"})),
        )
        .await;
        assert_eq!(st, 403, "missing-token req {i} must stay 403, got {st} {b}");
        assert_eq!(b["code"], json!("hub_token_required"));
    }

    // 2. 10 invalid presented tokens -> 403 hub_token_invalid; 11th -> 429 hub_token_rate_limited.
    for i in 0..10 {
        let (st, _, b, _) = http_req(
            rig.door,
            "GET",
            "/api/roster",
            &[("X-Hub-Token", "mht1_definitely_bogus_token_value_12345678901")],
            None,
        )
        .await;
        assert_eq!(st, 403, "bad-token attempt {i}: {b}");
        assert_eq!(b["code"], json!("hub_token_invalid"));
    }
    let (st, hdrs, b, _) = http_req(
        rig.door,
        "GET",
        "/api/roster",
        &[
            ("Origin", CHAT_ORIGIN),
            ("X-Hub-Token", "mht1_definitely_bogus_token_value_12345678901"),
        ],
        None,
    )
    .await;
    assert_eq!(st, 429, "11th bad token must be 429: {b}");
    assert_eq!(b["code"], json!("hub_token_rate_limited"));
    assert!(hdrs.contains_key("retry-after"), "429 must include Retry-After: {hdrs:?}");
    assert_eq!(hdrs.get("access-control-allow-origin").map(String::as_str), Some(CHAT_ORIGIN));

    // 3. While 127.0.0.1 is throttled, a valid token STILL bypasses the IP block!
    let slug = format!("good.rl.{}", token_hex3());
    let sec = token_hex16();
    let (st, _, b, _) = http_req(
        rig.door,
        "POST",
        "/api/register",
        &[("X-Hub-Token", &good_tok), ("X-Org-Auth", &pair(&slug, &sec))],
        Some(json!({"slug": slug, "org_name": "Good"})),
    )
    .await;
    assert_eq!(st, 200, "valid token must bypass IP block: {b}");

    // 4. Fable P2: while 127.0.0.1 is throttled, a bogus invite gets 429,
    //    but a VALID unspent invite STILL succeeds 201!
    let (st, _, b, _) = http_req(
        rig.door,
        "POST",
        "/api/tokens/redeem",
        &[],
        Some(json!({"invite": "mhi1_bogus_invite_code_000"})),
    )
    .await;
    assert_eq!(st, 429, "bogus invite on throttled IP must be 429: {b}");
    assert_eq!(b["code"], json!("hub_token_rate_limited"));

    let (st, _, b, _) = http_req(
        rig.door,
        "POST",
        "/api/tokens/redeem",
        &[],
        Some(json!({"invite": good_inv, "label": "Legit New Device"})),
    )
    .await;
    assert_eq!(st, 201, "valid invite must bypass shared-IP 429 block (P2): {b}");
}

#[tokio::test]
async fn ws_pre_reservation_subprotocol_and_live_revocation() {
    // Small HUB_STREAM_MAX=2 proves tokenless upgrades are rejected BEFORE Reservation::take().
    let rig = start_rig(
        "sec_ws",
        &[
            ("HUB_SECURE", "1"),
            ("HUB_WEB_ORIGINS", CHAT_ORIGIN),
            ("HUB_STREAM_MAX", "2"),
        ],
    )
    .await;

    let tok_a = cli_json(&rig.url, &rig.data, &["token", "create", "--label", "native-a", "--json"]);
    let tok_a_id = tok_a["id"].as_str().unwrap().to_string();
    let tok_a_raw = tok_a["token"].as_str().unwrap().to_string();
    let tok_b = cli_json(&rig.url, &rig.data, &["token", "create", "--label", "browser-b", "--json"]);
    let tok_b_raw = tok_b["token"].as_str().unwrap().to_string();

    let slug = format!("ws.sec.{}", token_hex3());
    let sec = token_hex16();
    let auth = pair(&slug, &sec);
    let (st, _, b, _) = http_req(
        rig.full,
        "POST",
        "/api/register",
        &[("X-Hub-Token", &tok_a_raw), ("X-Org-Auth", &auth)],
        Some(json!({"slug": slug, "org_name": "WS"})),
    )
    .await;
    assert_eq!(st, 200, "{b}");

    // 1. Tokenless WS upgrade rejected 403 with non-empty JSON body BEFORE taking any stream slot.
    for _ in 0..10 {
        let (st, _, body) = raw_http(
            rig.full,
            "GET",
            "/api/stream",
            &ws_upgrade_headers(&[("Origin", CHAT_ORIGIN)]),
        )
        .await;
        assert_eq!(st, 403, "tokenless WS upgrade must be 403: {body}");
        let j: Value = serde_json::from_str(&body).expect("non-empty JSON body on WS 403");
        assert_eq!(j["code"], json!("hub_token_required"));
    }

    // 2. Sending token in BOTH X-Hub-Token and Sec-WebSocket-Protocol -> 400.
    let dual_proto = format!("{PROTO}, orgtree-hub-token.{tok_a_raw}");
    let (st, _, body) = raw_http(
        rig.full,
        "GET",
        "/api/stream",
        &ws_upgrade_headers(&[
            ("X-Hub-Token", &tok_a_raw),
            ("Sec-WebSocket-Protocol", &dual_proto),
        ]),
    )
    .await;
    assert_eq!(st, 400, "dual token carrier must be 400: {body}");

    // 3. Browser WS with Sec-WebSocket-Protocol: orgtree-hub-stream.1, orgtree-hub-token.<tok>:
    //    succeeds, echoes ONLY orgtree-hub-stream.1 (NEVER echoes the token!).
    let browser_proto = format!("{PROTO}, orgtree-hub-token.{tok_b_raw}");
    let mut breq = format!("ws://{}/api/stream", rig.door).into_client_request().unwrap();
    breq.headers_mut().insert("origin", CHAT_ORIGIN.parse().unwrap());
    breq.headers_mut().insert("sec-websocket-protocol", browser_proto.parse().unwrap());
    let (mut bws, bresp) = tokio_tungstenite::connect_async(breq)
        .await
        .expect("browser WS with subprotocol token must upgrade");
    let echoed = bresp
        .headers()
        .get("sec-websocket-protocol")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert_eq!(echoed, PROTO, "101 must echo ONLY {PROTO}, never the token! got {echoed:?}");
    bws.send(Message::Text(json!({"type": "hello", "v": 1, "auth": auth}).to_string().into()))
        .await
        .unwrap();
    let msg = tokio::time::timeout(Duration::from_secs(3), bws.next()).await.unwrap().unwrap().unwrap();
    let welcome: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
    assert_eq!(welcome["type"], json!("welcome"));

    // 4. Native WS with X-Hub-Token + parked HTTP /api/poll + parked /api/link/take,
    //    then CLI revoke -> WS closes 4403, parked HTTP calls wake immediately with 403!
    let mut nreq = format!("ws://{}/api/stream", rig.full).into_client_request().unwrap();
    nreq.headers_mut().insert("sec-websocket-protocol", PROTO.parse().unwrap());
    nreq.headers_mut().insert("x-hub-token", tok_a_raw.parse().unwrap());
    nreq.headers_mut().insert("x-org-auth", auth.parse().unwrap());
    let (mut nws, _) = tokio_tungstenite::connect_async(nreq).await.expect("native WS upgrade");
    nws.send(Message::Text(json!({"type": "hello", "v": 1}).to_string().into())).await.unwrap();
    let w = tokio::time::timeout(Duration::from_secs(3), nws.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(serde_json::from_str::<Value>(w.to_text().unwrap()).unwrap()["type"], json!("welcome"));

    // Park an HTTP /api/poll?wait=20 and an HTTP /api/link/take{wait:20} under tok_a.
    let full_addr = rig.full;
    let tok_a_poll = tok_a_raw.clone();
    let auth_poll = auth.clone();
    let poll_task = tokio::spawn(async move {
        http_req(
            full_addr,
            "POST",
            "/api/poll?wait=20",
            &[("X-Hub-Token", &tok_a_poll), ("X-Org-Auth", &auth_poll)],
            None,
        )
        .await
    });
    let tok_a_link = tok_a_raw.clone();
    let link_task = tokio::spawn(async move {
        http_req(
            full_addr,
            "POST",
            "/api/link/take",
            &[("X-Hub-Token", &tok_a_link)],
            Some(json!({"code": "ABCD-EFGH-1234", "wait": 20})),
        )
        .await
    });

    tokio::time::sleep(Duration::from_millis(200)).await;
    let t0 = Instant::now();
    let rev = cli_json(&rig.url, &rig.data, &["token", "revoke", &tok_a_id, "--json"]);
    assert_eq!(rev["id"], json!(tok_a_id));
    let created = rev["created_identities"].as_array().expect("created_identities array");
    assert!(
        created.contains(&json!(slug)),
        "revoke must report created_identities containing {slug}: {rev}"
    );

    // Native WS must receive CloseFrame 4403 quickly (<3s).
    let close_ev = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(Ok(frame)) = nws.next().await {
            if let Message::Close(cf) = frame {
                return cf;
            }
        }
        None
    })
    .await
    .expect("WS did not close on revoke");
    let cf = close_ev.expect("expected CloseFrame on revoke");
    assert_eq!(u16::from(cf.code), 4403, "expected 4403 close frame, got {cf:?}");
    assert_eq!(cf.reason.as_str(), "hub_token_revoked");

    // Parked HTTP poll & link/take must wake immediately (<3s, way before 20s timeout) with 403!
    let (pst, _, pb, _) = tokio::time::timeout(Duration::from_secs(3), poll_task)
        .await
        .expect("parked poll did not wake on revoke")
        .unwrap();
    assert_eq!(pst, 403, "parked poll after revoke: {pb}");
    assert_eq!(pb["code"], json!("hub_token_revoked"));

    let (lst, _, lb, _) = tokio::time::timeout(Duration::from_secs(3), link_task)
        .await
        .expect("parked link/take did not wake on revoke")
        .unwrap();
    assert_eq!(lst, 403, "parked link/take after revoke: {lb}");
    assert_eq!(lb["code"], json!("hub_token_revoked"));
    assert!(t0.elapsed() < Duration::from_secs(5));

    // Browser WS under tok_b (unrevoked) stays unaffected.
    bws.send(Message::Text(json!({"type": "poll", "id": 1, "body": {"wait": 0}}).to_string().into()))
        .await
        .unwrap();
    let ans = tokio::time::timeout(Duration::from_secs(3), bws.next()).await.unwrap().unwrap().unwrap();
    let ans_j: Value = serde_json::from_str(ans.to_text().unwrap()).unwrap();
    assert_eq!(ans_j["status"], json!(200), "{ans_j}");
}

#[tokio::test]
async fn natural_expiry_and_live_runtime_secure_flip() {
    let pg = TestPg::start();
    let url = pg.fresh_db("sec_flip").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-secflip-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let rt_file = data.join("runtime.json");
    std::fs::write(&rt_file, r#"{"secure": false}"#).unwrap();

    let rig = {
        let hub = hub(
            &url,
            &data,
            &[
                ("HUB_RUNTIME_CONFIG_FILE", rt_file.to_str().unwrap()),
                ("HUB_TOKEN_RECONCILE_MS", "100"),
            ],
        )
        .await;
        let full_l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let door_l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (full, door) = (full_l.local_addr().unwrap(), door_l.local_addr().unwrap());
        let _ = hub.door.set(door);
        let stop = hub.shutdown.clone();
        let (a, b) = (hub.clone(), hub.clone());
        let (s1, s2) = (stop.clone(), stop);
        let serving = tokio::spawn(async move {
            let f = axum::serve(
                full_l,
                server::full_app(a).into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(s1.cancelled_owned());
            let d = axum::serve(
                door_l,
                server::public_app(b).into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(s2.cancelled_owned());
            let _ = tokio::join!(
                std::future::IntoFuture::into_future(f),
                std::future::IntoFuture::into_future(d)
            );
        });
        LiveRig { hub, url: url.clone(), data: data.clone(), full, door, serving, _pg: pg }
    };

    // 1. Open hub: stage & validate a token via /healthz while secure=false.
    let short = cli_json(
        &rig.url,
        &rig.data,
        &["token", "create", "--label", "short-lived", "--expires", "2s", "--json"],
    );
    let short_tok = short["token"].as_str().unwrap().to_string();
    let (st, _, hz, _) = http_req(
        rig.full,
        "GET",
        "/healthz",
        &[("X-Hub-Token", &short_tok)],
        None,
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(hz["secure"], json!(false));
    assert_eq!(hz["token"]["valid"], json!(true), "staging token check on open hub: {hz}");

    // 2. Open a tokenless WS stream while secure=false, then flip runtime.json to secure=true
    //    with ZERO other HTTP traffic -> WS must close 4403 hub_token_required!
    let slug = format!("open.flip.{}", token_hex3());
    let sec = token_hex16();
    let auth = pair(&slug, &sec);
    let (st, _, _, _) = http_req(
        rig.full,
        "POST",
        "/api/register",
        &[("X-Org-Auth", &auth)],
        Some(json!({"slug": slug, "org_name": "Open"})),
    )
    .await;
    assert_eq!(st, 200);

    let mut req = format!("ws://{}/api/stream", rig.full).into_client_request().unwrap();
    req.headers_mut().insert("sec-websocket-protocol", PROTO.parse().unwrap());
    req.headers_mut().insert("x-org-auth", auth.parse().unwrap());
    let (mut open_ws, _) = tokio_tungstenite::connect_async(req).await.expect("open WS");
    open_ws.send(Message::Text(json!({"type": "hello", "v": 1}).to_string().into())).await.unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), open_ws.next()).await.unwrap().unwrap().unwrap();

    // Also open a second WS authenticated with the 2s short-lived token!
    let mut sreq = format!("ws://{}/api/stream", rig.full).into_client_request().unwrap();
    sreq.headers_mut().insert("sec-websocket-protocol", PROTO.parse().unwrap());
    sreq.headers_mut().insert("x-hub-token", short_tok.parse().unwrap());
    sreq.headers_mut().insert("x-org-auth", auth.parse().unwrap());
    let (mut exp_ws, _) = tokio_tungstenite::connect_async(sreq).await.expect("expiring WS");
    exp_ws.send(Message::Text(json!({"type": "hello", "v": 1}).to_string().into())).await.unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), exp_ws.next()).await.unwrap().unwrap().unwrap();

    // Flip runtime.json -> secure: true (zero other requests!).
    std::fs::write(&rt_file, r#"{"secure": true}"#).unwrap();

    let close_open = tokio::time::timeout(Duration::from_secs(4), async {
        while let Some(Ok(frame)) = open_ws.next().await {
            if let Message::Close(cf) = frame {
                return cf;
            }
        }
        None
    })
    .await
    .expect("tokenless WS did not close on runtime flip to secure=true")
    .expect("expected CloseFrame on open WS");
    assert_eq!(u16::from(close_open.code), 4403);
    assert_eq!(close_open.reason.as_str(), "hub_token_required");

    // Now wait for short_tok's 2s natural expiry (zero admin action) -> exp_ws closes 4403 hub_token_expired!
    let close_exp = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(Ok(frame)) = exp_ws.next().await {
            if let Message::Close(cf) = frame {
                return cf;
            }
        }
        None
    })
    .await
    .expect("expiring WS did not close on natural expiry")
    .expect("expected CloseFrame on expiring WS");
    assert_eq!(u16::from(close_exp.code), 4403);
    assert_eq!(close_exp.reason.as_str(), "hub_token_expired");

    // Expired token on HTTP returns 403 hub_token_expired.
    let (st, _, b, _) = http_req(
        rig.full,
        "GET",
        "/api/roster",
        &[("X-Hub-Token", &short_tok), ("X-Org-Auth", &auth)],
        None,
    )
    .await;
    assert_eq!(st, 403, "{b}");
    assert_eq!(b["code"], json!("hub_token_expired"));

    // Flip back to secure=false -> tokenless traffic works again.
    std::fs::write(&rt_file, r#"{"secure": false}"#).unwrap();
    let (st, _, _, _) = http_req(
        rig.full,
        "GET",
        "/api/roster",
        &[("X-Org-Auth", &auth)],
        None,
    )
    .await;
    assert_eq!(st, 200);
}
