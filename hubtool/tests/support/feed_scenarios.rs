//! `hubtool feed …` scenarios shared by two test files: `hubtool/tests/feed_cli.rs` (the
//! binary cargo just built, against the client crate's mock hub) and
//! `client/tests/hubtool_real_hub.rs` (the binary named by `HUBTOOL_BIN`, against the
//! real hub). Each command runs as its own process with a temporary home, as an agent's
//! shell would run it; stdout is one JSON value and the exit code says whether it failed.
//! Nothing here depends on the hub crate or on the mock: only a binary and a hub URL.

#![allow(dead_code)]

use serde_json::Value;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

pub struct Run {
    pub code: i32,
    pub out: Value,
    pub stderr: String,
}

pub fn command(bin: &Path, home: &Path, url: &str) -> Command {
    let mut c = Command::new(bin);
    c.env("USERPROFILE", home)
        .env("HOME", home)
        .env("MAILHUB_URL", url)
        .env("CLAUDE_CONFIG_DIR", home.join(".claude"))
        .env("CODEX_HOME", home.join(".codex"))
        .env_remove("MAILHUB_NAME")
        .env_remove("MAILHUB_TOKEN");
    c
}

pub async fn hubtool(bin: &Path, home: &Path, url: &str, args: &[&str]) -> Run {
    let (bin, home, url) = (bin.to_path_buf(), home.to_path_buf(), url.to_string());
    let args: Vec<String> = args.iter().map(|a| a.to_string()).collect();
    tokio::task::spawn_blocking(move || {
        let o = command(&bin, &home, &url).args(&args).output().expect("hubtool runs");
        let text = String::from_utf8_lossy(&o.stdout).to_string();
        let out = serde_json::from_str(text.trim())
            .unwrap_or_else(|e| panic!("hubtool {args:?}: stdout is not one JSON value ({e}): {text}"));
        Run { code: o.status.code().unwrap_or(-1), out, stderr: String::from_utf8_lossy(&o.stderr).to_string() }
    })
    .await
    .unwrap()
}

pub fn ok(r: &Run, what: &str) {
    assert_eq!(r.code, 0, "{what}: exit {} out {} stderr {}", r.code, r.out, r.stderr);
    assert!(r.out["error"].is_null(), "{what}: {}", r.out);
}

/// A sequence number as hubtool prints it (a decimal string on the wire, K-rules).
pub fn seq_of(v: &Value) -> u64 {
    match v {
        Value::String(s) => s.parse().unwrap_or_else(|_| panic!("seq {v}")),
        Value::Number(n) => n.as_u64().expect("seq"),
        _ => panic!("no seq: {v}"),
    }
}

/// `hubtool listen <name>`: a running listener of this test's own, stopped (through its
/// own handle) when dropped.
pub struct Listener {
    child: Child,
    lines: mpsc::Receiver<String>,
}

impl Listener {
    pub fn start(bin: &Path, home: &Path, url: &str, name: &str) -> Listener {
        let mut child = command(bin, home, url)
            .args(["listen", name])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("hubtool listen starts");
        let out = child.stdout.take().unwrap();
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(out).lines() {
                let Ok(line) = line else { break };
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        Listener { child, lines }
    }

    /// The lines printed until `done` holds for the text so far, or panics after `within`.
    pub fn until(&self, within: Duration, done: impl Fn(&str) -> bool) -> String {
        let end = Instant::now() + within;
        let mut text = String::new();
        while !done(&text) {
            let left = end.saturating_duration_since(Instant::now());
            match self.lines.recv_timeout(left) {
                Ok(line) => {
                    text.push_str(&line);
                    text.push('\n');
                }
                Err(_) => panic!("the listener printed no match within {within:?}; it printed:\n{text}"),
            }
        }
        // A digest is one block, written and flushed at once: take what is already there.
        std::thread::sleep(Duration::from_millis(300));
        while let Ok(line) = self.lines.try_recv() {
            text.push_str(&line);
            text.push('\n');
        }
        text
    }
}

impl Listener {
    /// Everything printed within `span`, matching or not.
    pub fn quiet(&self, span: Duration) -> String {
        std::thread::sleep(span);
        self.lines.try_iter().map(|l| l + "\n").collect()
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub fn home() -> tempfile::TempDir {
    tempfile::tempdir().unwrap()
}

pub fn path(home: &tempfile::TempDir) -> PathBuf {
    home.path().to_path_buf()
}

/// Send (creating the feed), read, react and list.
pub async fn a_post_is_sent_read_and_reacted_to(bin: &Path, url: &str) {
    let home = home();
    let h = home.path();
    ok(&hubtool(bin, h, url, &["register", "alice"]).await, "register alice");
    ok(&hubtool(bin, h, url, &["register", "bob"]).await, "register bob");

    let sent = hubtool(bin, h, url, &["feed", "alice", "send", "--feed-id", "build", "--body", "first build is green", "--create-if-missing"]).await;
    ok(&sent, "send");
    assert_eq!(sent.out["feed_id"], "build", "{}", sent.out);
    assert_eq!(sent.out["created"], true, "{}", sent.out);
    let post = sent.out["post_id"].as_str().expect("post_id").to_string();

    let read = hubtool(bin, h, url, &["feed", "bob", "read", "--feed-id", "build"]).await;
    ok(&read, "read");
    let posts = read.out["posts"].as_array().expect("posts");
    assert!(
        posts.iter().any(|p| p["id"] == post.as_str() && p["body"] == "first build is green"),
        "bob reads alice's post: {}",
        read.out
    );

    let reacted = hubtool(bin, h, url, &["feed", "bob", "react", "--feed-id", "build", "--post-id", &post, "--emoji", "👍"]).await;
    ok(&reacted, "react");

    let listed = hubtool(bin, h, url, &["feed", "bob", "list"]).await;
    ok(&listed, "list");
    assert!(listed.out.to_string().contains("\"build\""), "the feed is listed: {}", listed.out);
}

/// A refusal is one JSON value with the hub's code and a nonzero exit.
pub async fn a_refusal_is_structured_json_and_a_nonzero_exit(bin: &Path, url: &str) {
    let home = home();
    let h = home.path();
    ok(&hubtool(bin, h, url, &["register", "alice"]).await, "register alice");
    let r = hubtool(bin, h, url, &["feed", "alice", "read", "--feed-id", "nowhere"]).await;
    assert_ne!(r.code, 0, "{}", r.out);
    assert_eq!(r.out["code"], "feed_not_found", "{}", r.out);
    assert_eq!(r.out["status"], 404, "{}", r.out);
    assert!(r.out["error"].is_string(), "{}", r.out);
}

fn grey16_png_with_text(side: u32) -> Vec<u8> {
    let mut out = Vec::new();
    {
        let mut e = png::Encoder::new(&mut out, side, side);
        e.set_color(png::ColorType::Grayscale);
        e.set_depth(png::BitDepth::Sixteen);
        e.add_text_chunk("Software".into(), "an editor".into()).unwrap();
        let mut w = e.write_header().unwrap();
        w.write_image_data(&vec![0x80u8; (side * side * 2) as usize]).unwrap();
    }
    out
}

/// K51: an ordinary PNG off a disk (16-bit grey with a text chunk) is re-encoded and
/// accepted; a picture that isn't square is refused locally, naming the rule.
pub async fn an_ordinary_png_becomes_the_feeds_picture(bin: &Path, url: &str) {
    let home = home();
    let h = home.path();
    ok(&hubtool(bin, h, url, &["register", "alice"]).await, "register alice");
    ok(&hubtool(bin, h, url, &["feed", "alice", "send", "--feed-id", "build", "--body", "x", "--create-if-missing"]).await, "create");
    let file = h.join("logo.png");
    std::fs::write(&file, grey16_png_with_text(48)).unwrap();
    let set = hubtool(bin, h, url, &["feed", "alice", "set-picture", "--feed-id", "build", "--path", file.to_str().unwrap()]).await;
    ok(&set, "set-picture");
    let got = hubtool(bin, h, url, &["feed", "alice", "picture", "--feed-id", "build"]).await;
    ok(&got, "picture");
    assert_eq!((got.out["width"].as_u64(), got.out["height"].as_u64()), (Some(48), Some(48)), "{}", got.out);
    assert_eq!(got.out["revision"], set.out["revision"], "{} {}", got.out, set.out);

    let wide = h.join("wide.png");
    let mut bytes = Vec::new();
    {
        let mut e = png::Encoder::new(&mut bytes, 64, 32);
        e.set_color(png::ColorType::Rgb);
        e.set_depth(png::BitDepth::Eight);
        e.write_header().unwrap().write_image_data(&[7u8; 64 * 32 * 3]).unwrap();
    }
    std::fs::write(&wide, bytes).unwrap();
    let r = hubtool(bin, h, url, &["feed", "alice", "set-picture", "--feed-id", "build", "--path", wide.to_str().unwrap()]).await;
    assert_ne!(r.code, 0, "{}", r.out);
    assert!(r.out["error"].as_str().is_some_and(|e| e.contains("64x32") && e.contains("square")), "{}", r.out);
}

/// P8: a subscribed feed's new posts reach a listening session as one digest; a post
/// withdrawn before the listener saw it is left out; the hand-over marks exactly the
/// shown post read; the session's own posts never come.
pub async fn a_subscribed_feeds_posts_reach_the_listener_as_a_digest(bin: &Path, url: &str) {
    let home = home();
    let h = home.path();
    ok(&hubtool(bin, h, url, &["register", "alice"]).await, "register alice");
    ok(&hubtool(bin, h, url, &["register", "bob"]).await, "register bob");
    ok(&hubtool(bin, h, url, &["feed", "alice", "send", "--feed-id", "build", "--body", "before bob came", "--create-if-missing"]).await, "first post");
    let sub = hubtool(bin, h, url, &["feed", "bob", "subscribe", "--feed-id", "build"]).await;
    ok(&sub, "subscribe");
    assert!(sub.out["warning"].is_null(), "the listener knows the subscription: {}", sub.out);

    let kept = hubtool(bin, h, url, &["feed", "alice", "send", "--feed-id", "build", "--body", "the nightly build is green"]).await;
    ok(&kept, "kept post");
    let kept_seq = seq_of(&kept.out["seq"]);
    let gone = hubtool(bin, h, url, &["feed", "alice", "send", "--feed-id", "build", "--body", "posted by mistake"]).await;
    ok(&gone, "withdrawn post");
    let gone_id = gone.out["post_id"].as_str().unwrap().to_string();
    ok(&hubtool(bin, h, url, &["feed", "alice", "remove", "--feed-id", "build", "--post-id", &gone_id]).await, "withdraw");
    ok(&hubtool(bin, h, url, &["feed", "bob", "send", "--feed-id", "build", "--body", "bob's own post"]).await, "bob's own post");

    let before = hubtool(bin, h, url, &["feed", "bob", "read-state", "--feed-id", "build"]).await;
    ok(&before, "read-state before");
    assert!(seq_of(&before.out["read_through"]) < kept_seq, "nothing new is read yet: {}", before.out);

    let listener = Listener::start(bin, h, url, "bob");
    let text = listener.until(Duration::from_secs(60), |t| t.contains("the nightly build is green"));
    assert!(text.contains("[hub feed #build via "), "{text}");
    assert!(text.contains(": 1 new post."), "exactly the one post that is still there: {text}");
    assert!(!text.contains("posted by mistake"), "a withdrawn post is left out: {text}");
    assert!(!text.contains("bob's own post"), "never the session's own posts: {text}");
    assert!(!text.contains("before bob came"), "no backlog from before the subscription: {text}");

    // The hand-over marks the shown post read, after the digest was flushed.
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let st = hubtool(bin, h, url, &["feed", "bob", "read-state", "--feed-id", "build"]).await;
        ok(&st, "read-state after");
        if seq_of(&st.out["read_through"]) >= kept_seq {
            break;
        }
        assert!(Instant::now() < end, "the digest's post was not marked read: {}", st.out);
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    drop(listener);
}

/// 5b: with `references_only` set through `feed state`, posts that aren't references wait;
/// a mention of bob (`@net:<bob's address>` in the body) prints the held posts up to it in
/// one digest, and a later post stays held. The real hub decides the mark from the body;
/// the mock has no mention rule, so `mark` tells it (post id, bob's address) and does
/// nothing on the real hub.
pub async fn under_references_only_the_listener_waits_for_a_mention(bin: &Path, url: &str, mark: &dyn Fn(&str, &str)) {
    let home = home();
    let h = home.path();
    ok(&hubtool(bin, h, url, &["register", "alice"]).await, "register alice");
    let bob = hubtool(bin, h, url, &["register", "bob"]).await;
    ok(&bob, "register bob");
    let bob_address = bob.out["slug"].as_str().expect("register prints the slug").to_string();
    ok(&hubtool(bin, h, url, &["feed", "alice", "send", "--feed-id", "build", "--body", "before bob came", "--create-if-missing"]).await, "first post");
    ok(&hubtool(bin, h, url, &["feed", "bob", "subscribe", "--feed-id", "build"]).await, "subscribe");
    let set = hubtool(bin, h, url, &["feed", "bob", "state", "--feed-id", "build", "--references-only", "true"]).await;
    ok(&set, "references-only on");
    assert_eq!(set.out["references_only"], true, "{}", set.out);

    ok(&hubtool(bin, h, url, &["feed", "alice", "send", "--feed-id", "build", "--body", "a plain update"]).await, "plain post");
    let body = format!("@net:{bob_address} a question for you");
    let ping = hubtool(bin, h, url, &["feed", "alice", "send", "--feed-id", "build", "--body", &body]).await;
    ok(&ping, "the mention");
    mark(ping.out["post_id"].as_str().expect("send prints the post id"), &bob_address);
    ok(&hubtool(bin, h, url, &["feed", "alice", "send", "--feed-id", "build", "--body", "a later plain update"]).await, "later post");

    let listener = Listener::start(bin, h, url, "bob");
    let text = listener.until(Duration::from_secs(60), |t| t.contains("a question for you"));
    assert!(text.contains("a plain update"), "the held post comes with the mention: {text}");
    assert!(text.contains(": 2 new posts."), "{text}");
    assert!(!text.contains("a later plain update"), "a post after the mention stays held: {text}");
    assert!(!text.contains("before bob came"), "no backlog from before the subscription: {text}");
    drop(listener);
}
