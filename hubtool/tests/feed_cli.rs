//! `hubtool feed …` end to end: the built binary, a temporary home and the client crate's
//! mock hub (feature `mock-hub`). Each command runs as its own process, as an agent's
//! shell would run it; stdout is one JSON value and the exit code says whether it failed.

use mailhub_client::mock::MockHub;
use serde_json::Value;
use std::path::Path;
use std::process::Command;

struct Run {
    code: i32,
    out: Value,
    stderr: String,
}

async fn hubtool(home: &Path, url: &str, args: &[&str]) -> Run {
    let (home, url) = (home.to_path_buf(), url.to_string());
    let args: Vec<String> = args.iter().map(|a| a.to_string()).collect();
    tokio::task::spawn_blocking(move || {
        let o = Command::new(env!("CARGO_BIN_EXE_hubtool"))
            .args(&args)
            .env("USERPROFILE", &home)
            .env("HOME", &home)
            .env("MAILHUB_URL", &url)
            .env("CLAUDE_CONFIG_DIR", home.join(".claude"))
            .env("CODEX_HOME", home.join(".codex"))
            .env_remove("MAILHUB_NAME")
            .env_remove("MAILHUB_TOKEN")
            .output()
            .expect("hubtool runs");
        let text = String::from_utf8_lossy(&o.stdout).to_string();
        let out = serde_json::from_str(text.trim())
            .unwrap_or_else(|e| panic!("hubtool {args:?}: stdout is not one JSON value ({e}): {text}"));
        Run { code: o.status.code().unwrap_or(-1), out, stderr: String::from_utf8_lossy(&o.stderr).to_string() }
    })
    .await
    .unwrap()
}

fn ok(r: &Run, what: &str) {
    assert_eq!(r.code, 0, "{what}: exit {} out {} stderr {}", r.code, r.out, r.stderr);
    assert!(r.out["error"].is_null(), "{what}: {}", r.out);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_post_is_sent_read_and_reacted_to_through_the_cli() {
    let hub = MockHub::start().await;
    let home = tempfile::tempdir().unwrap();
    let (h, u) = (home.path(), hub.url());
    ok(&hubtool(h, u, &["register", "alice"]).await, "register alice");
    ok(&hubtool(h, u, &["register", "bob"]).await, "register bob");

    let sent = hubtool(h, u, &["feed", "alice", "send", "--feed-id", "build", "--body", "first build is green", "--create-if-missing"]).await;
    ok(&sent, "send");
    assert_eq!(sent.out["feed_id"], "build", "{}", sent.out);
    assert_eq!(sent.out["created"], true, "{}", sent.out);
    let post = sent.out["post_id"].as_str().expect("post_id").to_string();

    let read = hubtool(h, u, &["feed", "bob", "read", "--feed-id", "build"]).await;
    ok(&read, "read");
    let posts = read.out["posts"].as_array().expect("posts");
    assert!(
        posts.iter().any(|p| p["id"] == post.as_str() && p["body"] == "first build is green"),
        "bob reads alice's post: {}",
        read.out
    );

    let reacted = hubtool(h, u, &["feed", "bob", "react", "--feed-id", "build", "--post-id", &post, "--emoji", "👍"]).await;
    ok(&reacted, "react");

    let listed = hubtool(h, u, &["feed", "bob", "list"]).await;
    ok(&listed, "list");
    assert!(listed.out.to_string().contains("\"build\""), "the feed is listed: {}", listed.out);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_is_structured_json_and_a_nonzero_exit() {
    let hub = MockHub::start().await;
    let home = tempfile::tempdir().unwrap();
    let (h, u) = (home.path(), hub.url());
    ok(&hubtool(h, u, &["register", "alice"]).await, "register alice");
    let r = hubtool(h, u, &["feed", "alice", "read", "--feed-id", "nowhere"]).await;
    assert_ne!(r.code, 0, "{}", r.out);
    assert_eq!(r.out["code"], "feed_not_found", "{}", r.out);
    assert_eq!(r.out["status"], 404, "{}", r.out);
    assert!(r.out["error"].is_string(), "{}", r.out);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hub_without_feeds_is_refused_before_anything_is_sent() {
    let hub = MockHub::start().await;
    let home = tempfile::tempdir().unwrap();
    let (h, u) = (home.path(), hub.url());
    ok(&hubtool(h, u, &["register", "alice"]).await, "register alice");
    hub.set_features(&[]); // an older hub: no `feeds` in /healthz
    let before = hub.feed_requests().len();
    let r = hubtool(h, u, &["feed", "alice", "send", "--feed-id", "build", "--body", "hi", "--create-if-missing"]).await;
    assert_ne!(r.code, 0, "{}", r.out);
    assert_eq!(r.out["code"], "feeds_unsupported", "{}", r.out);
    assert_eq!(hub.feed_requests().len(), before, "nothing reached a feed route");
}
