//! Shareable `.mailhub-invite` files (Mail hub 2.10.1):
//! `orgtree-mailhub invite create` writes a `.mailhub-invite` file by default,
//! supports optional `--hub` / `HUB_PUBLIC_ADVERTISE` / `--no-hub` / `--out` / `--force`,
//! keeps `--json` backwards-compatible for scripts, never leaks `mhi1_` to stdout
//! on file output, and never leaves orphan DB rows when flags or paths fail validation.
//!
//!     HUB_TEST_PG=<folder> cargo test --test invite_files -- --nocapture

mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;

use mailhub::{server, Hub};
use serde_json::{json, Value};
use support::*;

fn bin_path() -> &'static str {
    env!("CARGO_BIN_EXE_orgtree-mailhub")
}

fn run_cli_in(
    cwd: &Path,
    db_url: &str,
    data: &Path,
    extra_env: &[(&str, &str)],
    remove_env: &[&str],
    args: &[&str],
) -> Output {
    let mut cmd = Command::new(bin_path());
    cmd.current_dir(cwd)
        .args(args)
        .env("HUB_DATABASE_URL", db_url)
        .env("HUB_DATA", data)
        .env_remove("HUB_NAME")
        .env_remove("HUB_PUBLIC_ADVERTISE");
    for k in remove_env {
        cmd.env_remove(k);
    }
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    cmd.output().expect("run orgtree-mailhub CLI")
}

fn list_invites(cwd: &Path, db_url: &str, data: &Path) -> Vec<Value> {
    let out = run_cli_in(cwd, db_url, data, &[], &[], &["invite", "list", "--all", "--json"]);
    assert!(
        out.status.success(),
        "invite list failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: Value = serde_json::from_slice(&out.stdout).expect("invite list JSON");
    parsed["invites"].as_array().cloned().unwrap_or_default()
}

struct LiveRig {
    hub: Arc<Hub>,
    url: String,
    data: PathBuf,
    work: PathBuf,
    full: SocketAddr,
    serving: tokio::task::JoinHandle<()>,
    _pg: TestPg,
}

impl Drop for LiveRig {
    fn drop(&mut self) {
        self.hub.shutdown.cancel();
        self.hub.presence.wake_all();
        self.serving.abort();
        let _ = std::fs::remove_dir_all(&self.data);
        let _ = std::fs::remove_dir_all(&self.work);
    }
}

async fn start_rig(tag: &str, extra: &[(&str, &str)]) -> LiveRig {
    let pg = TestPg::start();
    let url = pg.fresh_db(tag).await;
    let suffix = token_hex16();
    let data = std::env::temp_dir().join(format!("orgtree-hub-invfile-data-{tag}-{suffix}"));
    let work = std::env::temp_dir().join(format!("orgtree-hub-invfile-work-{tag}-{suffix}"));
    std::fs::create_dir_all(&data).unwrap();
    std::fs::create_dir_all(&work).unwrap();
    let hub = hub(&url, &data, extra).await;
    let full_l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let full = full_l.local_addr().unwrap();
    let stop = hub.shutdown.clone();
    let a = hub.clone();
    let serving = tokio::spawn(async move {
        let f = axum::serve(
            full_l,
            server::full_app(a).into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(stop.cancelled_owned());
        let _ = f.await;
    });
    LiveRig { hub, url, data, work, full, serving, _pg: pg }
}

async fn redeem_code(addr: SocketAddr, invite: &str) -> (u16, Value) {
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let payload = serde_json::to_vec(&json!({ "invite": invite, "label": "invite-file-test" })).unwrap();
    let resp = client
        .post(format!("http://{addr}/api/tokens/redeem"))
        .header("content-type", "application/json")
        .body(payload)
        .send()
        .await
        .expect("POST /api/tokens/redeem");
    let status = resp.status().as_u16();
    let bytes = resp.bytes().await.expect("redeem body");
    let body: Value = serde_json::from_slice(&bytes).expect("redeem JSON");
    (status, body)
}

#[tokio::test]
async fn invite_create_default_writes_addressless_file_without_echoing_secret() {
    let rig = start_rig("inv_default", &[("HUB_SECURE", "1"), ("HUB_NAME", "Vault Hub")]).await;

    // Default `invite create` (no --hub, no HUB_PUBLIC_ADVERTISE, no --out, no --json)
    // MUST succeed without an address and write a `.mailhub-invite` file in cwd.
    let out = run_cli_in(
        &rig.work,
        &rig.url,
        &rig.data,
        &[("HUB_NAME", "Vault Hub")],
        &[],
        &["invite", "create", "--label", "Alex's phone", "--uses", "1", "--expires", "30m"],
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "default invite create failed:\nstdout: {stdout}\nstderr: {stderr}");

    // Must never echo raw mhi1_ secret to stdout when writing a file.
    assert!(!stdout.contains("mhi1_"), "default file mode must not echo invite secret to stdout:\n{stdout}");

    // Exactly one .mailhub-invite file must have been written in cwd.
    let files: Vec<PathBuf> = std::fs::read_dir(&rig.work)
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("mailhub-invite"))
        .collect();
    assert_eq!(files.len(), 1, "expected 1 .mailhub-invite file in cwd, got {files:?}\nstdout: {stdout}");

    let file_path = &files[0];
    let file_name = file_path.file_name().unwrap().to_string_lossy();
    assert!(stdout.contains(file_name.as_ref()), "stdout should mention written filename {file_name}:\n{stdout}");

    let raw = std::fs::read_to_string(file_path).expect("read .mailhub-invite");
    let doc: Value = serde_json::from_str(&raw).expect("valid JSON");
    assert_eq!(doc["format"], json!("orgtree-mailhub-invite"));
    assert_eq!(doc["version"], json!(1));
    assert!(doc.get("hubs").is_none(), "address-less file must omit hubs: {doc}");
    assert_eq!(doc["hub_name"], json!("Vault Hub"));
    assert_eq!(doc["hub_id"], json!(rig.hub.hub_id));
    assert_eq!(doc["label"], json!("Alex's phone"));
    assert!(doc["expires_at"].as_str().is_some_and(|s| s.ends_with('Z')));
    let code = doc["invite"].as_str().expect("invite string");
    assert!(code.starts_with("mhi1_"), "expected mhi1_ invite code, got {code:?}");

    // Wait-free redemption against the live hub succeeds.
    let (status, redeemed) = redeem_code(rig.full, code).await;
    assert_eq!(status, 201, "expected 201 redeem, got {status}: {redeemed}");
    assert!(redeemed["token"].as_str().is_some_and(|t| t.starts_with("mht1_")));
}

#[tokio::test]
async fn invite_create_hubs_flags_public_advertise_out_force_and_validation() {
    let rig = start_rig("inv_flags", &[("HUB_SECURE", "1")]).await;

    // 1. Explicit --hub (repeatable) + --out <path>, without HUB_NAME env -> hub_name omitted.
    let target = rig.work.join("custom.mailhub-invite");
    let out = run_cli_in(
        &rig.work,
        &rig.url,
        &rig.data,
        &[],
        &[],
        &[
            "invite",
            "create",
            "--label",
            "Laptop",
            "--hub",
            "https://mailhub.example.com/",
            "--hub",
            "http://100.64.1.2:7378",
            "--out",
            target.to_str().unwrap(),
        ],
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "--hub + --out failed:\nstdout: {stdout}\nstderr: {stderr}");
    assert!(!stdout.contains("mhi1_"), "--out <path> must not leak mhi1_ to stdout:\n{stdout}");

    let doc: Value = serde_json::from_str(&std::fs::read_to_string(&target).unwrap()).unwrap();
    assert_eq!(doc["format"], json!("orgtree-mailhub-invite"));
    assert_eq!(doc["version"], json!(1));
    assert_eq!(doc["hubs"], json!(["https://mailhub.example.com", "http://100.64.1.2:7378"]));
    assert!(doc.get("hub_name").is_none(), "unset HUB_NAME must not leak host/pod name: {doc}");
    assert_eq!(doc["hub_id"], json!(rig.hub.hub_id));
    assert_eq!(list_invites(&rig.work, &rig.url, &rig.data).len(), 1);

    // 2. Existing destination without --force MUST fail BEFORE inserting into DB.
    let dup = run_cli_in(
        &rig.work,
        &rig.url,
        &rig.data,
        &[],
        &[],
        &["invite", "create", "--label", "Overwrite fail", "--out", target.to_str().unwrap()],
    );
    assert!(!dup.status.success(), "existing --out without --force must fail");
    assert_eq!(
        list_invites(&rig.work, &rig.url, &rig.data).len(),
        1,
        "failed --out without --force must not insert an orphan DB invite"
    );

    // 3. Invalid --hub URL MUST fail BEFORE inserting into DB.
    for bad_hub in ["ftp://hub.example.com", "https://user:pass@hub.example.com", "https://hub.example.com?a=1"] {
        let bad = run_cli_in(
            &rig.work,
            &rig.url,
            &rig.data,
            &[],
            &[],
            &["invite", "create", "--label", "Bad hub", "--hub", bad_hub, "--out", "-"],
        );
        assert!(!bad.status.success(), "bad --hub {bad_hub:?} must fail");
    }
    // Conflicting --hub + --no-hub and --json + --out - MUST fail BEFORE inserting into DB.
    let conflict1 = run_cli_in(
        &rig.work,
        &rig.url,
        &rig.data,
        &[],
        &[],
        &["invite", "create", "--label", "Conflict", "--hub", "https://hub.example.com", "--no-hub"],
    );
    assert!(!conflict1.status.success(), "--hub + --no-hub must fail");
    let conflict2 = run_cli_in(
        &rig.work,
        &rig.url,
        &rig.data,
        &[],
        &[],
        &["invite", "create", "--label", "Conflict2", "--json", "--out", "-"],
    );
    assert!(!conflict2.status.success(), "--json + --out - must fail");
    assert_eq!(
        list_invites(&rig.work, &rig.url, &rig.data).len(),
        1,
        "validation failures must not insert orphan DB invites"
    );

    // 4. --force overwrites existing file cleanly.
    let overwrite = run_cli_in(
        &rig.work,
        &rig.url,
        &rig.data,
        &[],
        &[],
        &["invite", "create", "--label", "Replaced", "--out", target.to_str().unwrap(), "--force"],
    );
    assert!(
        overwrite.status.success(),
        "--force overwrite failed: {}",
        String::from_utf8_lossy(&overwrite.stderr)
    );
    let doc2: Value = serde_json::from_str(&std::fs::read_to_string(&target).unwrap()).unwrap();
    assert_eq!(doc2["label"], json!("Replaced"));

    // 5. HUB_PUBLIC_ADVERTISE fallback (bare host:port normalized to http://) + --out - stdout.
    let piped = run_cli_in(
        &rig.work,
        &rig.url,
        &rig.data,
        &[("HUB_PUBLIC_ADVERTISE", "100.64.1.2:7378")],
        &[],
        &["invite", "create", "--label", "Piped", "--out", "-"],
    );
    assert!(
        piped.status.success(),
        "--out - failed: {}",
        String::from_utf8_lossy(&piped.stderr)
    );
    let piped_doc: Value = serde_json::from_slice(&piped.stdout).expect("--out - JSON on stdout");
    assert_eq!(piped_doc["format"], json!("orgtree-mailhub-invite"));
    assert_eq!(piped_doc["hubs"], json!(["http://100.64.1.2:7378"]));

    // 6. --no-hub suppresses HUB_PUBLIC_ADVERTISE.
    let no_hub = run_cli_in(
        &rig.work,
        &rig.url,
        &rig.data,
        &[("HUB_PUBLIC_ADVERTISE", "https://mailhub.example.com")],
        &[],
        &["invite", "create", "--label", "NoHub", "--no-hub", "--out", "-"],
    );
    assert!(no_hub.status.success());
    let no_hub_doc: Value = serde_json::from_slice(&no_hub.stdout).unwrap();
    assert!(no_hub_doc.get("hubs").is_none(), "--no-hub must omit hubs: {no_hub_doc}");

    // 7. --json stays backwards-compatible for scripts and creates NO .mailhub-invite file in cwd.
    let json_dir = rig.work.join("json-only");
    std::fs::create_dir_all(&json_dir).unwrap();
    let script_out = run_cli_in(
        &json_dir,
        &rig.url,
        &rig.data,
        &[("HUB_PUBLIC_ADVERTISE", "https://mailhub.example.com")],
        &[],
        &["invite", "create", "--label", "Script", "--json"],
    );
    assert!(script_out.status.success());
    let script_doc: Value = serde_json::from_slice(&script_out.stdout).expect("admin JSON");
    assert!(script_doc["id"].as_str().is_some_and(|s| s.starts_with("inv_")));
    assert!(script_doc["invite"].as_str().is_some_and(|s| s.starts_with("mhi1_")));
    assert!(script_doc.get("format").is_none(), "--json must stay raw admin output");
    let created_in_json_dir: Vec<_> = std::fs::read_dir(&json_dir).unwrap().collect();
    assert!(
        created_in_json_dir.is_empty(),
        "--json without --out must not write a file in cwd: {created_in_json_dir:?}"
    );
}
