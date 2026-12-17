//! The operator's feed commands, `orgtree-mailhub feed ...`
//! (clarification P2, user ruling "just keep remove, dont implement hide or
//! freeze"). Piece A3.
//!
//!     orgtree-mailhub feed list [--all] [--json]
//!     orgtree-mailhub feed posts FEED [--before SEQ] [--limit N] [--json]
//!     orgtree-mailhub feed remove FEED --reason TEXT [--json]
//!     orgtree-mailhub feed log [FEED] [--json]
//!
//! Built like `token` and `invite` (tokens.rs): command line only, never a
//! network admin API; every option and its value as two arguments; human
//! output by default, `--json` for scripts. The only write is `remove`: the
//! whole feed goes for good, its slug stays reserved, the reason goes on the
//! append-only record (`feed_admin_log`), never on the wire. It runs in this
//! process, not the server's: the change is in the database, and a
//! `pg_notify('mailhub_feeds', ...)` in the same transaction tells a running
//! hub, whose workers also sweep periodically. `list`, `posts` and `log`
//! change nothing.
//!
//! Also here: the warning when a secure hub finds itself open
//! (`watch_admission`, design section 8).

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Result};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};

use super::cleanup;
use crate::api::Hub;
use crate::config::Config;
use crate::db::{self, Db};
use crate::{clock, tokens};

const USAGE: &str = "usage: orgtree-mailhub feed <list [--all] [--json] | posts FEED [--before SEQ] [--limit N] [--json] | remove FEED --reason TEXT [--json] | log [FEED] [--json]>";

/// The channel a running hub listens on for feed changes made elsewhere.
pub const NOTIFY_CHANNEL: &str = "mailhub_feeds";

pub async fn cli(db: &Db, cfg: &Config, args: &[String]) -> Result<()> {
    let sub = args.first().map(String::as_str).unwrap_or("");
    let rest = if args.len() > 1 { &args[1..] } else { &[] };
    match sub {
        "list" => list(db, rest).await,
        "posts" => posts(db, rest).await,
        "remove" => remove(db, cfg, rest).await,
        "log" => log(db, rest).await,
        _ => bail!("{USAGE}"),
    }
}

/// The record's reason: 1 to 500 characters, one line, no control or bidi
/// override characters.
pub fn valid_reason(raw: &str) -> Result<String> {
    let r = raw.trim();
    let n = r.chars().count();
    if n == 0 || n > 500 {
        bail!("--reason must be 1 to 500 characters");
    }
    if r.chars().any(|c| c.is_control() || matches!(c, '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}' | '\u{200E}' | '\u{200F}' | '\u{061C}')) {
        bail!("--reason must be one line without control or bidi characters");
    }
    Ok(r.to_string())
}

struct Opts {
    json: bool,
    all: bool,
    reason: Option<String>,
    before: Option<i64>,
    limit: Option<i64>,
    positional: Vec<String>,
}

fn parse(args: &[String], allowed: &[&str], what: &str) -> Result<Opts> {
    let mut o = Opts { json: false, all: false, reason: None, before: None, limit: None, positional: Vec::new() };
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        if a.starts_with("--") && !allowed.contains(&a) {
            bail!("unknown option {a:?} for feed {what}\n{USAGE}");
        }
        let mut value = |name: &str| -> Result<String> {
            i += 1;
            args.get(i).cloned().ok_or_else(|| anyhow!("{name} requires a value"))
        };
        match a {
            "--json" => o.json = true,
            "--all" => o.all = true,
            "--reason" => o.reason = Some(value("--reason")?),
            "--before" => o.before = Some(value("--before")?.parse().map_err(|_| anyhow!("--before must be a post seq"))?),
            "--limit" => o.limit = Some(value("--limit")?.parse().map_err(|_| anyhow!("--limit must be a number"))?),
            p => o.positional.push(p.to_string()),
        }
        i += 1;
    }
    Ok(o)
}

fn one_feed(o: &Opts, what: &str) -> Result<String> {
    match o.positional.as_slice() {
        [f] if super::store::valid_slug(f) => Ok(f.clone()),
        [f] => bail!("{f:?} is not a feed id"),
        [] => bail!("name the feed\n{USAGE}"),
        _ => bail!("feed {what} takes one feed\n{USAGE}"),
    }
}

async fn list(db: &Db, args: &[String]) -> Result<()> {
    let o = parse(args, &["--all", "--json"], "list")?;
    if !o.positional.is_empty() {
        bail!("feed list takes no feed\n{USAGE}");
    }
    let c = db.get().await?;
    let rows = db::query(
        &c,
        "SELECT f.n, f.slug, f.state, f.name, f.head_seq, f.floor_seq, f.removed_total, f.created_at, f.last_post_at, f.state_at,
                (SELECT count(*) FROM feed_files x WHERE x.feed = f.slug AND x.post_seq IS NOT NULL)::bigint,
                (SELECT COALESCE(sum(x.bytes), 0) FROM feed_files x WHERE x.feed = f.slug AND x.post_seq IS NOT NULL)::bigint,
                (SELECT count(*) FROM feed_accounts a WHERE a.feed_n = f.n AND a.subscribed)::bigint
           FROM feeds f WHERE $1 OR f.state = 'live' ORDER BY f.slug",
        &[&o.all],
    )
    .await?;
    let mut items = Vec::with_capacity(rows.len());
    for r in &rows {
        let n: i64 = r.get(0);
        let live = cleanup::live_posts(&c, n, r.get(4), r.get(5), r.get(6)).await?;
        let state: String = r.get(2);
        items.push(json!({
            "feed": r.get::<_, String>(1),
            "state": if state == "retired" { "removed" } else { "live" },
            "name": r.get::<_, Option<String>>(3),
            "posts": live,
            "files": r.get::<_, i64>(10),
            "file_bytes": r.get::<_, i64>(11).to_string(),
            "subscribers": r.get::<_, i64>(12),
            "created_at": clock::iso(r.get(7)),
            "last_post_at": r.get::<_, Option<DateTime<Utc>>>(8).map(clock::iso),
            "removed_at": r.get::<_, Option<DateTime<Utc>>>(9).filter(|_| state == "retired").map(clock::iso),
        }));
    }
    if o.json {
        println!("{}", json!({ "feeds": items }));
    } else if items.is_empty() {
        println!("(no feeds)");
    } else {
        for it in &items {
            println!(
                "#{}  {}  posts={} files={} ({} bytes) subscribers={}{}",
                it["feed"].as_str().unwrap_or(""),
                it["state"].as_str().unwrap_or(""),
                it["posts"],
                it["files"],
                it["file_bytes"].as_str().unwrap_or("0"),
                it["subscribers"],
                it["name"].as_str().map(|n| format!("  \"{n}\"")).unwrap_or_default(),
            );
        }
    }
    Ok(())
}

async fn posts(db: &Db, args: &[String]) -> Result<()> {
    let o = parse(args, &["--before", "--limit", "--json"], "posts")?;
    let slug = one_feed(&o, "posts")?;
    let limit = o.limit.unwrap_or(20);
    if !(1..=100).contains(&limit) {
        bail!("--limit must be 1 to 100");
    }
    let c = db.get().await?;
    let Some(f) = db::query_opt(&c, "SELECT n, state FROM feeds WHERE slug = $1", &[&slug]).await? else { bail!("no feed #{slug}") };
    let n: i64 = f.get(0);
    if f.get::<_, String>(1) == "retired" {
        bail!("#{slug} was removed; nothing of it is left");
    }
    let before = o.before.unwrap_or(i64::MAX);
    let rows = db::query(
        &c,
        "SELECT p.id, p.seq, p.from_slug, p.at, p.removed_at, p.body, p.body_bytes,
                (SELECT count(*) FROM feed_files x WHERE x.feed = $3 AND x.post_seq = p.seq AND x.role = 'file')::bigint
           FROM feed_posts p WHERE p.feed_n = $1 AND p.seq < $2 ORDER BY p.seq DESC LIMIT $4",
        &[&n, &before, &slug, &limit],
    )
    .await?;
    let items: Vec<Value> = rows
        .iter()
        .map(|r| {
            let body: String = r.get(5);
            json!({
                "id": r.get::<_, String>(0),
                "seq": r.get::<_, i64>(1).to_string(),
                "from": r.get::<_, String>(2),
                "at": clock::iso(r.get(3)),
                "withdrawn": r.get::<_, Option<DateTime<Utc>>>(4).is_some(),
                "text": crate::wire::py_prefix(&body, 80),
                "bytes": r.get::<_, Option<i64>>(6).unwrap_or(body.len() as i64).to_string(),
                "files": r.get::<_, i64>(7),
            })
        })
        .collect();
    let next = rows.last().map(|r| r.get::<_, i64>(1)).filter(|_| rows.len() as i64 == limit);
    if o.json {
        println!("{}", json!({ "feed": slug, "posts": items, "before": next.map(|s| s.to_string()) }));
    } else if items.is_empty() {
        println!("(no posts)");
    } else {
        for it in &items {
            let text: String = it["text"].as_str().unwrap_or("").chars().map(|c| if c.is_control() { ' ' } else { c }).collect();
            println!(
                "{:>6}  {}  {}  {}  files={}  {}",
                it["seq"].as_str().unwrap_or(""),
                it["at"].as_str().unwrap_or(""),
                it["from"].as_str().unwrap_or(""),
                it["id"].as_str().unwrap_or(""),
                it["files"],
                if it["withdrawn"] == json!(true) { "(withdrawn)".to_string() } else { text },
            );
        }
        if let Some(s) = next {
            println!("(older: --before {s})");
        }
    }
    Ok(())
}

async fn remove(db: &Db, cfg: &Config, args: &[String]) -> Result<()> {
    let o = parse(args, &["--reason", "--json"], "remove")?;
    let slug = one_feed(&o, "remove")?;
    let reason = valid_reason(o.reason.as_deref().ok_or_else(|| anyhow!("--reason is required\n{USAGE}"))?)?;
    let now = clock::now();
    let mut c = db.get().await?;
    let tx = c.transaction().await?;
    let Some(f) = db::query_opt(&tx, "SELECT n, state FROM feeds WHERE slug = $1 FOR UPDATE", &[&slug]).await? else {
        bail!("no feed #{slug}");
    };
    let n: i64 = f.get(0);
    if f.get::<_, String>(1) == "retired" {
        bail!("#{slug} was already removed");
    }
    let subscribers: i64 = db::query_one(&tx, "SELECT count(*)::bigint FROM feed_accounts WHERE feed_n = $1 AND subscribed", &[&n]).await?.get(0);
    let gone = cleanup::retire(&tx, n, &slug, "remove", &reason, now).await?;
    db::execute(&tx, "SELECT pg_notify($1, $2)", &[&NOTIFY_CHANNEL, &n.to_string()]).await?;
    tx.commit().await?;
    // the bytes after the commit; a running hub's sweep never needs them again
    super::files::unlink(&cfg.blob_dir(), &gone.files).await;
    let out = json!({
        "feed": slug,
        "removed_at": clock::iso(now),
        "posts": gone.posts,
        "files": gone.files.len(),
        "subscribers": subscribers,
        "reason": reason,
    });
    if o.json {
        println!("{out}");
    } else {
        println!(
            "removed #{slug} at {} ({} posts, {} files, {} subscribers told); the id stays reserved",
            clock::iso(now),
            gone.posts,
            gone.files.len(),
            subscribers
        );
    }
    Ok(())
}

async fn log(db: &Db, args: &[String]) -> Result<()> {
    let o = parse(args, &["--json"], "log")?;
    let slug = match o.positional.as_slice() {
        [] => None,
        _ => Some(one_feed(&o, "log")?),
    };
    let c = db.get().await?;
    let rows = db::query(
        &c,
        "SELECT at, action, feed, post_id, reason FROM feed_admin_log WHERE $1::text IS NULL OR feed = $1 ORDER BY n DESC",
        &[&slug],
    )
    .await?;
    let items: Vec<Value> = rows
        .iter()
        .map(|r| {
            json!({
                "at": clock::iso(r.get(0)),
                "action": r.get::<_, String>(1),
                "feed": r.get::<_, String>(2),
                "post_id": r.get::<_, Option<String>>(3),
                "reason": r.get::<_, String>(4),
            })
        })
        .collect();
    if o.json {
        println!("{}", json!({ "log": items }));
    } else if items.is_empty() {
        println!("(nothing recorded)");
    } else {
        for it in &items {
            println!(
                "{}  {}  #{}  {}",
                it["at"].as_str().unwrap_or(""),
                it["action"].as_str().unwrap_or(""),
                it["feed"].as_str().unwrap_or(""),
                it["reason"].as_str().unwrap_or(""),
            );
        }
    }
    Ok(())
}

// ------------------------------------------------------------------ open admission

const LAST_SECURE_KEY: &str = "feeds_last_secure";

/// How often the hub looks at its admission (the token watch reconciles at
/// the same pace).
pub const ADMISSION_EVERY: Duration = Duration::from_secs(5);

/// Design section 8: when a secure hub is switched to open admission, its
/// feeds and their files become readable by anyone who can reach it. The
/// switch is a setting (`HUB_SECURE`, the runtime file's `secure`), so the
/// warning before it is in docs/OPERATIONS.md; this is the warning when it
/// happened: a WARN line and a JSON log line with what became readable,
/// whenever the hub finds itself open after it last ran secure (the last
/// state is kept in `hub_meta`, so a restart open counts too). Silent when
/// there are no feeds.
pub async fn check_admission(hub: &Hub) -> Result<()> {
    let state = tokens::effective_secure(&hub.cfg);
    if matches!(state, tokens::SecureState::Invalid) {
        return Ok(());
    }
    let secure = state.is_enabled();
    let c = hub.db.get().await?;
    let last: Option<bool> = db::query_opt(&c, "SELECT v FROM hub_meta WHERE k = $1", &[&LAST_SECURE_KEY]).await?.and_then(|r| r.get::<_, Value>(0).as_bool());
    if last == Some(secure) {
        return Ok(());
    }
    db::execute(&c, "INSERT INTO hub_meta (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = excluded.v", &[&LAST_SECURE_KEY, &json!(secure)]).await?;
    if secure || last != Some(true) {
        return Ok(());
    }
    let r = db::query_one(
        &c,
        "SELECT (SELECT count(*) FROM feeds WHERE state = 'live')::bigint,
                (SELECT count(*) FROM feed_files WHERE post_seq IS NOT NULL)::bigint",
        &[],
    )
    .await?;
    let (feeds, files): (i64, i64) = (r.get(0), r.get(1));
    if feeds == 0 {
        return Ok(());
    }
    tracing::warn!(feeds, files, "secure admission is off: every feed, its posts and its files are now readable by anyone who can reach this hub");
    crate::log::line(&json!({ "ts": clock::now_iso(), "warning": "open_admission", "feeds_readable": feeds, "feed_files_readable": files }));
    Ok(())
}

/// The admission watch, spawned with the server's workers.
pub async fn watch_admission(hub: Arc<Hub>) {
    loop {
        if let Err(e) = check_admission(&hub).await {
            tracing::debug!(error = %format!("{e:#}"), "feed admission check failed");
        }
        tokio::select! {
            _ = tokio::time::sleep(ADMISSION_EVERY) => {}
            _ = hub.shutdown.cancelled() => return,
        }
    }
}
