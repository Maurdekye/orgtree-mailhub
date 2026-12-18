//! Feeds (Mail hub 2.11.0 `feeds`): the CLI verb `feed` and the MCP tool `hub_feed`
//! share this one dispatcher (clarification K22). Every call goes through the
//! mail hub client crate's feed methods; nothing here speaks raw HTTP.
//!
//! A feed belongs to ONE hub: the hub comes from `hub`, from a `@feed:<hex>/<slug>`
//! mention (K18: a prefix of the hyphen-free hub id), or from an identity with a
//! single hub. Never merged, never looked up through the roster, never tried elsewhere.
use super::*;
use mailhub_client as mh;
use mailhub_client::{
    FeedBodyRequest, FeedDeliveryRequest, FeedDownloadRequest, FeedListRequest,
    FeedMarkReadRequest, FeedMode, FeedNameRequest, FeedPictureRequest, FeedPictureWrite,
    FeedReactionAction, FeedReactionRequest, FeedReadRequest, FeedReadStateRequest,
    FeedRemoveRequest, FeedResolveRequest, FeedSendRequest, FeedSink, FeedStateRequest,
    FeedSubscribeRequest, FeedSubscribersRequest, FeedUploadRequest, PollConfig, PushKind,
    PushRegistration, PushRemoval, StreamConfig, SyncConfig, UploadSource,
};
use sha2::{Digest, Sha256};

/// Actions of the MCP tool (and the CLI).
pub const ACTIONS: &[&str] = &[
    "list", "resolve", "set_name", "send", "read", "subscribers", "subscribe", "state",
    "delivery", "mark_read", "read_state", "remove", "react", "upload", "download", "body",
    "picture", "set_picture",
];
/// Actions only the CLI offers (an agent session has no device; K22).
pub const CLI_ONLY: &[&str] = &["sync", "poll", "push", "unpush"];

/// Largest long-post text returned inline (otherwise `out` is required).
const INLINE_BODY_MAX: u64 = 1024 * 1024;

pub const USAGE: &str = "feed <name> <action> [--hub <hub>] [--feed-id <slug|@feed:hex/slug>] [flags…]  actions: list resolve set-name send read subscribers subscribe state delivery mark-read read-state remove react upload download body picture set-picture sync poll push unpush";

const BOOL_FLAGS: &[&str] = &[
    "mine", "create-if-missing", "return-unread", "inspected", "remove", "clear",
    "all-notifications", "feeds-start", "unread",
];
const VALUE_FLAGS: &[&str] = &[
    "hub", "feed-id", "q", "limit", "cursor", "name", "body", "body-file", "reply-to", "mode",
    "listed", "references-only", "if-rev", "rev", "through", "after", "post-id", "emoji", "path", "mime", "file",
    "out", "op", "idempotency-key", "device-id", "feeds-cursor", "wait", "transport",
    "registration-file",
];
const NUMBER_FLAGS: &[&str] = &["limit", "wait"];

/// `feed <name> <action> …` → the `hub_feed` argument object (plus the CLI-only actions).
pub fn parse_cli(a: &[String]) -> std::result::Result<V, String> {
    let action = a.get(2).ok_or("missing action")?.replace('-', "_");
    if !ACTIONS.contains(&action.as_str()) && !CLI_ONLY.contains(&action.as_str()) {
        return Err(format!("unknown feed action '{}'", a[2]));
    }
    let mut out = json!({"action": action});
    let mut i = 3;
    while i < a.len() {
        let raw = a[i].strip_prefix("--").ok_or_else(|| format!("unexpected '{}'", a[i]))?;
        if raw == "unread=false" || raw == "unread=true" {
            out["unread_only"] = json!(raw == "unread=true");
            i += 1;
            continue;
        }
        let key = match raw {
            "feed-id" => "feed".to_string(),
            "unread" => "unread_only".to_string(),
            "file" if action == "download" => "file_id".to_string(),
            "file" => "files".to_string(),
            "id" => "ids".to_string(),
            other => other.replace('-', "_"),
        };
        if raw == "file" && action != "download" || raw == "id" {
            let v = a.get(i + 1).ok_or_else(|| format!("--{raw} needs a value"))?;
            if !out[&key].is_array() {
                out[&key] = json!([]);
            }
            out[&key].as_array_mut().unwrap().push(json!(v));
            i += 2;
            continue;
        }
        if !out[&key].is_null() {
            return Err(format!("--{raw} given twice"));
        }
        if BOOL_FLAGS.contains(&raw) {
            out[&key] = json!(true);
            i += 1;
        } else if VALUE_FLAGS.contains(&raw) {
            let v = a.get(i + 1).ok_or_else(|| format!("--{raw} needs a value"))?;
            out[&key] = if NUMBER_FLAGS.contains(&raw) {
                json!(v.parse::<u64>().map_err(|_| format!("--{raw} must be a whole number"))?)
            } else if raw == "listed" || raw == "references-only" {
                match v.as_str() {
                    "true" => json!(true),
                    "false" => json!(false),
                    _ => return Err(format!("--{raw} takes true or false")),
                }
            } else {
                json!(v)
            };
            i += 2;
        } else {
            return Err(format!("unknown flag --{raw}"));
        }
    }
    Ok(out)
}

/// Parse `@feed:<hex>/<slug>` (K18). `Ok(None)` for a plain slug.
pub fn mention(raw: &str) -> Result<Option<(String, String)>> {
    let Some(rest) = raw.strip_prefix("@feed:") else {
        return Ok(None);
    };
    let Some((hex, slug)) = rest.split_once('/') else {
        // `@feed:<slug>` alone: the slug, hub chosen as for a plain slug.
        ensure!(mh::valid_feed_id(rest), "'{rest}' is not a feed id");
        return Ok(Some((String::new(), rest.to_string())));
    };
    ensure!(
        (8..=32).contains(&hex.len()) && hex.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
        "'{raw}' is not a feed mention: the hub part is 8 to 32 lowercase hex digits of the hub's id"
    );
    ensure!(mh::valid_feed_id(slug), "'{slug}' is not a feed id");
    Ok(Some((hex.to_string(), slug.to_string())))
}

#[derive(Debug, PartialEq)]
pub enum Miss {
    NoHub,
    Ambiguous(Vec<String>),
}

/// K18: the mention's hub part is a PREFIX of the hyphen-free id of exactly one hub.
/// One hub saved under several URLs is still one hub: its first saved URL is used.
pub fn resolve_prefix(hex: &str, hubs: &[(String, String)]) -> std::result::Result<String, Miss> {
    let mut ids: Vec<String> = Vec::new();
    let mut hits: Vec<String> = Vec::new();
    for (h, id) in hubs {
        let id = id.replace('-', "").to_lowercase();
        if id.starts_with(hex) && !ids.contains(&id) {
            ids.push(id);
            hits.push(h.clone());
        }
    }
    match hits.len() {
        0 => Err(Miss::NoHub),
        1 => Ok(hits.into_iter().next().unwrap()),
        _ => Err(Miss::Ambiguous(hits)),
    }
}

fn num(a: &V, k: &str) -> Result<Option<u64>> {
    match &a[k] {
        V::Null => Ok(None),
        V::Number(n) => n.as_u64().map(Some).ok_or_else(|| anyhow::anyhow!("{k} must be a whole number")),
        V::String(x) if !x.is_empty() => x
            .trim()
            .parse::<u64>()
            .map(Some)
            .map_err(|_| anyhow::anyhow!("{k} must be a whole number")),
        V::String(_) => Ok(None),
        _ => bail!("{k} must be a whole number"),
    }
}
fn opt(a: &V, k: &str) -> Option<String> {
    a[k].as_str().map(str::trim).filter(|x| !x.is_empty()).map(str::to_string)
}
fn bool_of(a: &V, k: &str) -> Result<bool> {
    flag(&a[k]).ok_or_else(|| anyhow::anyhow!("{k} must be true or false"))
}
fn strings(a: &V, k: &str) -> Result<Vec<String>> {
    match &a[k] {
        V::Null => Ok(vec![]),
        V::Array(v) => v
            .iter()
            .map(|x| x.as_str().map(str::to_string).ok_or_else(|| anyhow::anyhow!("{k} holds strings")))
            .collect(),
        V::String(x) => Ok(vec![x.clone()]),
        _ => bail!("{k} must be a list of strings"),
    }
}
fn limit(a: &V) -> Result<Option<u32>> {
    num(a, "limit")?
        .map(|n| u32::try_from(n).map_err(|_| anyhow::anyhow!("limit is too large")))
        .transpose()
}

/// A failure in hubtool's own shape (K22): `{"error","code","status","reason","rev"}`.
pub fn failure(e: &mh::Error) -> V {
    match e {
        mh::Error::Refused(mh::Refusal::Feed(f)) => {
            let mut v = json!({"error": f.detail, "code": f.code, "status": f.status});
            if let Some(r) = &f.reason {
                v["reason"] = json!(r);
            }
            if let Some(r) = &f.rev {
                v["rev"] = json!(r);
            }
            if let Some(m) = f.max_bytes {
                v["max_message_bytes"] = json!(m);
            }
            v
        }
        mh::Error::HubToken(t) => json!({"error": t.detail, "code": t.code}),
        mh::Error::Unauthorized { detail } => json!({"error": detail, "code": "identity_required", "status": 401}),
        mh::Error::RateLimited { retry_after, detail } => {
            json!({"error": detail, "status": 429, "retry_after": retry_after.as_secs()})
        }
        mh::Error::UnsupportedFeature { feature: "feeds", hub_version } => json!({
            "error": format!("this hub ({}) has no feeds: they need mail hub 2.11.0 or later; nothing was sent", hub_version.as_deref().unwrap_or("unknown version")),
            "code": "feeds_unsupported",
        }),
        other => json!({"error": other.to_string()}),
    }
}

/// True when the request may have reached the hub without an answer coming back.
fn uncertain(e: &mh::Error) -> bool {
    // A timed-out upload (`Io(TimedOut)`) may have delivered every byte before its answer
    // was lost, so it keeps its key too.
    matches!(e, mh::Error::Transport(_) | mh::Error::Fetch(_) | mh::Error::Stream(_))
        || matches!(e, mh::Error::Io(io) if io.kind() == std::io::ErrorKind::TimedOut)
}

struct FileSink(fs::File);
impl FeedSink for FileSink {
    fn write(&mut self, chunk: &[u8]) -> io::Result<()> {
        self.0.write_all(chunk)
    }
}

fn hint_unread(name: &str, feed: &str, n: u64) -> String {
    format!(
        "{n} unread post{} in #{feed}: catch up with: hubtool feed {name} read --feed-id {feed} --unread (repeat until more_unread is 0)",
        if n == 1 { "" } else { "s" }
    )
}

impl App {
    /// Pick the hub and the feed slug for a call (K18 for mentions).
    async fn feed_target(&self, p: &Profile, a: &V, need_feed: bool) -> Result<(String, String)> {
        let given = opt(a, "hub").map(|h| norm(&h));
        if let Some(h) = &given {
            ensure!(
                p.hubs.contains(h),
                "'{h}' is not one of this identity's hubs ({}); join it first with: hubtool addhub {} {h}",
                p.hubs.join(", "),
                p.name
            );
        }
        let raw = opt(a, "feed").unwrap_or_default();
        if raw.is_empty() {
            ensure!(!need_feed, "feed is required: the feed's slug (build) or a mention (@feed:<hub>/build)");
        }
        let (hex, slug) = match mention(&raw)? {
            Some((hex, slug)) => (hex, slug),
            None => (String::new(), raw.clone()),
        };
        if need_feed {
            ensure!(mh::valid_feed_id(&slug), "'{slug}' is not a feed id: 1 to 64 lowercase letters and digits in groups joined by single hyphens, like build or shop-app");
        }
        if !hex.is_empty() {
            let pool: Vec<String> = match &given {
                Some(h) => vec![h.clone()],
                None => p.hubs.clone(),
            };
            let mut ids = vec![];
            for h in pool {
                let id = async {
                    let c = self.client(p, &h)?;
                    Ok::<_, anyhow::Error>(tokio::time::timeout(Duration::from_secs(10), c.capabilities()).await??.health.hub_id)
                }
                .await;
                if let Ok(Some(id)) = id {
                    ids.push((h, id));
                }
            }
            return match resolve_prefix(&hex, &ids) {
                Ok(h) => Ok((h, slug)),
                Err(Miss::NoHub) => bail!("'{raw}' is not on a hub you're connected to"),
                Err(Miss::Ambiguous(hs)) => bail!("'{raw}' matches more than one of your hubs ({}): pass hub", hs.join(", ")),
            };
        }
        let hub = match given {
            Some(h) => h,
            None if p.hubs.len() == 1 => p.hubs[0].clone(),
            None => bail!(
                "this identity is on several hubs ({}): say which one holds the feed with hub (a feed belongs to one hub)",
                p.hubs.join(", ")
            ),
        };
        Ok((hub, slug))
    }

    /// The retry key: the caller's, or a fresh one stored before sending (A1, K22).
    fn feed_key(&self, p: &Profile, h: &str, action: &str, a: &V, field: &str) -> Result<String> {
        if let Some(k) = opt(a, field) {
            ensure!(mh::valid_feed_op(&k), "{field} is 1 to 64 ASCII letters, digits, hyphens or underscores");
            return Ok(k);
        }
        let key = mh::new_feed_op();
        let mut canon = a.clone();
        if let Some(o) = canon.as_object_mut() {
            o.remove("op");
            o.remove("idempotency_key");
        }
        let digest = format!("{:x}", Sha256::digest(canon.to_string().as_bytes()));
        let week_ago = (chrono::Utc::now() - chrono::Duration::days(7))
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string();
        self.store.db.execute("DELETE FROM feed_ops WHERE created_at < ?", [week_ago])?;
        self.store.db.execute(
            "INSERT INTO feed_ops(name,hub,action,args_sha256,key,state,created_at) VALUES(?,?,?,?,?,'pending',?)",
            rusqlite::params![p.name, h, action, digest, key, now()],
        )?;
        Ok(key)
    }

    fn feed_key_done(&self, key: &str) {
        let _ = self.store.db.execute("UPDATE feed_ops SET state='done' WHERE key=?", [key]);
    }

    /// Finish a keyed call: store the outcome and shape a failure.
    fn keyed<T: serde::Serialize>(&self, key: &str, field: &str, r: mh::Result<T>) -> Result<V> {
        match r {
            Ok(v) => {
                self.feed_key_done(key);
                Ok(serde_json::to_value(v)?)
            }
            Err(e) if uncertain(&e) => {
                let mut v = failure(&e);
                v[field] = json!(key);
                v["retry"] = json!(format!(
                    "no answer came back, so the hub may have applied it: run the same command again with {}{key} (never with a new key)",
                    if field == "op" { "--op " } else { "--idempotency-key " }
                ));
                Ok(v)
            }
            Err(e) => {
                self.feed_key_done(key);
                Ok(failure(&e))
            }
        }
    }

    /// `hub_feed` and `hubtool feed`: one dispatcher. `cli` admits the CLI-only actions.
    pub async fn feed(&self, p: &Profile, a: &V, cli: bool) -> Result<V> {
        let action = s(a, "action").trim().replace('-', "_");
        if CLI_ONLY.contains(&action.as_str()) {
            ensure!(cli, "action={action} is offered on the command line only (hubtool feed <name> {action} …); an agent session gets mail with hub_read and hub_wait");
            return self.feed_cli_only(p, &action, a).await;
        }
        ensure!(
            ACTIONS.contains(&action.as_str()),
            "action must be one of: {}",
            ACTIONS.join(", ")
        );
        let (h, feed) = self.feed_target(p, a, action != "list").await?;
        let c = self.client(p, &h)?;
        let out = match action.as_str() {
            "list" => {
                let mut r = FeedListRequest::new().mine(bool_of(a, "mine")?);
                if let Some(q) = opt(a, "q") {
                    r = r.query(q);
                }
                if let Some(l) = limit(a)? {
                    r = r.limit(l);
                }
                if let Some(cur) = opt(a, "cursor") {
                    r = r.cursor(cur);
                }
                to(c.list_feeds(r).await)
            }
            "resolve" => to(c.resolve_feed(FeedResolveRequest::new(&feed)).await),
            "subscribers" => {
                let mut r = FeedSubscribersRequest::new(&feed);
                if let Some(l) = limit(a)? {
                    r = r.limit(l);
                }
                if let Some(cur) = opt(a, "cursor") {
                    r = r.cursor(cur);
                }
                to(c.feed_subscribers(r).await)
            }
            "set_name" => {
                let clear = bool_of(a, "clear")?;
                let name = opt(a, "name");
                ensure!(clear != name.is_some(), "set_name needs name, or clear=true to show the slug again (not both)");
                let key = self.feed_key(p, &h, &action, a, "op")?;
                let r = match name {
                    Some(n) => FeedNameRequest::set(&feed, n),
                    None => FeedNameRequest::clear(&feed),
                }
                .op(&key);
                self.keyed(&key, "op", c.set_feed_name(r).await)?
            }
            "send" => self.feed_send(p, &c, &h, &feed, a).await?,
            "read" => {
                let mut r = FeedReadRequest::new(&feed).unread_only(bool_of(a, "unread_only")?);
                if let Some(cur) = opt(a, "cursor") {
                    r = r.cursor(cur);
                }
                if let Some(l) = limit(a)? {
                    r = r.limit(l);
                }
                let key = self.feed_key(p, &h, &action, a, "idempotency_key")?;
                let mut out = self.keyed(&key, "idempotency_key", c.read_feed(r.idempotency_key(&key)).await)?;
                if out["error"].is_null() {
                    if let Some(n) = out["newer_unread"].as_u64().filter(|n| *n > 0) {
                        out["hint"] = json!(format!("{n} newer unread post{} in #{feed}: read them with: hubtool feed {} read --feed-id {feed} --unread", if n == 1 { "" } else { "s" }, p.name));
                    }
                }
                out
            }
            "subscribe" => {
                let mut r = FeedSubscribeRequest::new(&feed);
                if let Some(u) = flag(&a["unread_only"]).filter(|_| !a["unread_only"].is_null()) {
                    r = r.unread_only(u);
                }
                if let Some(l) = limit(a)? {
                    r = r.limit(l);
                }
                let key = self.feed_key(p, &h, &action, a, "idempotency_key")?;
                let mut out = self.keyed(&key, "idempotency_key", c.subscribe_feed(r.idempotency_key(&key)).await)?;
                if out["error"].is_null() {
                    // P8: the feed's new posts now arrive like mail (proposal 7.4).
                    if let Err(e) = self.feed_subscribed(p, &h, &feed).await {
                        out["warning"] = json!(format!("subscribed, but new posts won't arrive through hub_read/hub_wait/listen yet ({e}); they will after the next feed news, or fetch them with action=delivery"));
                    }
                }
                out
            }
            "state" => {
                // K28: if_rev is required. Without one, use the rev the hub shows now
                // (one resolve), so a plain `state --mode off` still works.
                let if_rev = match num(a, "if_rev")? {
                    Some(r) => r,
                    None => match c.resolve_feed(FeedResolveRequest::new(&feed)).await {
                        Ok(head) => head.feed.state.rev,
                        Err(e) => return Ok(failure(&e)),
                    },
                };
                let mut r = FeedStateRequest::new(&feed, if_rev);
                match opt(a, "mode").as_deref() {
                    None => {}
                    Some("off") => r = r.mode(FeedMode::Off),
                    Some(m) => bail!("mode is off (to unsubscribe), not '{m}'; subscribe with action=subscribe"),
                }
                if !a["listed"].is_null() {
                    r = r.listed(bool_of(a, "listed")?);
                }
                // 5b: "only mentions and replies notify me"; refused locally by the
                // crate on a hub without `feed_references`.
                if !a["references_only"].is_null() {
                    r = r.references_only(bool_of(a, "references_only")?);
                }
                let key = self.feed_key(p, &h, &action, a, "op")?;
                let out = self.keyed(&key, "op", c.set_feed_state(r.op(&key)).await)?;
                if out["error"].is_null() && s(&out, "mode") == "off" {
                    self.feed_unsubscribed(p, &h, &feed)?;
                } else if out["error"].is_null() {
                    self.feed_flag(p, &h, &feed, out["references_only"] == json!(true))?;
                }
                out
            }
            "delivery" => {
                let rev = num(a, "rev")?.ok_or_else(|| anyhow::anyhow!("rev is required: your subscription's state.rev from action=resolve"))?;
                let mut r = FeedDeliveryRequest::new(&feed, rev, opt(a, "cursor").unwrap_or_default());
                if let Some(l) = limit(a)? {
                    r = r.limit(l);
                }
                to(c.feed_delivery(r).await)
            }
            "mark_read" => {
                let mut r = FeedMarkReadRequest::ids(&feed, strings(a, "ids")?).inspected(bool_of(a, "inspected")?);
                r.through = num(a, "through")?;
                let key = self.feed_key(p, &h, &action, a, "op")?;
                self.keyed(&key, "op", c.mark_feed_read(r.op(&key)).await)?
            }
            "read_state" => {
                let mut r = FeedReadStateRequest::new(&feed);
                if let Some(x) = opt(a, "after") {
                    r = r.after(x);
                }
                if let Some(l) = limit(a)? {
                    r = r.limit(l);
                }
                to(c.feed_read_state(r).await)
            }
            "remove" => {
                let post = opt(a, "post_id").ok_or_else(|| anyhow::anyhow!("post_id is required"))?;
                let key = self.feed_key(p, &h, &action, a, "op")?;
                self.keyed(&key, "op", c.remove_feed_post(FeedRemoveRequest::new(&feed, post).op(&key)).await)?
            }
            "react" => {
                let post = opt(a, "post_id").ok_or_else(|| anyhow::anyhow!("post_id is required"))?;
                let emoji = opt(a, "emoji").ok_or_else(|| anyhow::anyhow!("emoji is required"))?;
                let act = if bool_of(a, "remove")? { FeedReactionAction::Remove } else { FeedReactionAction::Add };
                let key = self.feed_key(p, &h, &action, a, "op")?;
                self.keyed(&key, "op", c.react_feed(FeedReactionRequest::new(&feed, post, act, emoji).op(&key)).await)?
            }
            "upload" => {
                let path = PathBuf::from(opt(a, "path").ok_or_else(|| anyhow::anyhow!("path is required: the local file to stage"))?);
                ensure!(path.is_file(), "'{}' is not a file", path.display());
                let name = opt(a, "name").unwrap_or_else(|| path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| "file.bin".into()));
                let mut r = FeedUploadRequest::new(&feed, name).create_if_missing(bool_of(a, "create_if_missing")?);
                if let Some(m) = opt(a, "mime") {
                    r = r.mime(m);
                }
                let key = self.feed_key(p, &h, &action, a, "op")?;
                self.keyed(&key, "op", c.upload_feed_file(r.op(&key), UploadSource::File(path)).await)?
            }
            "download" => {
                let post = opt(a, "post_id").ok_or_else(|| anyhow::anyhow!("post_id is required"))?;
                let file = opt(a, "file_id").ok_or_else(|| anyhow::anyhow!("file_id is required: the id of the file on the post"))?;
                let out = PathBuf::from(opt(a, "out").ok_or_else(|| anyhow::anyhow!("out is required: where to save the file (never overwritten)"))?);
                self.save_stream(&c, &feed, &post, Some(&file), &out).await?
            }
            "body" => {
                let post = opt(a, "post_id").ok_or_else(|| anyhow::anyhow!("post_id is required"))?;
                match opt(a, "out") {
                    Some(out) => {
                        self.save_stream(&c, &feed, &post, None, &PathBuf::from(out)).await?
                    }
                    None => {
                        let mut buf = Vec::new();
                        match c.feed_body(FeedBodyRequest::new(&feed, &post), &mut buf).await {
                            Ok(d) => {
                                ensure!(d.size <= INLINE_BODY_MAX, "the text is {} bytes: save it with out", d.size);
                                ensure!(format!("{:x}", Sha256::digest(&buf)) == d.sha256, "the text does not match the hub's SHA-256");
                                json!({"post_id": post, "bytes": d.size.to_string(), "text": String::from_utf8_lossy(&buf)})
                            }
                            Err(e) => failure(&e),
                        }
                    }
                }
            }
            "picture" => match c.feed_picture(FeedPictureRequest::new(&feed)).await {
                Ok(pic) => {
                    let mut v = serde_json::to_value(&pic)?;
                    if let Some(out) = opt(a, "out") {
                        let data = pic.data.as_deref().ok_or_else(|| anyhow::anyhow!("#{feed} has no picture"))?;
                        let png = b64(data).ok_or_else(|| anyhow::anyhow!("the hub sent a picture that is not standard base64"))?;
                        ensure!(format!("{:x}", Sha256::digest(&png)) == pic.sha256.clone().unwrap_or_default(), "the picture does not match its SHA-256");
                        let mut f = fs::File::create_new(&out).map_err(|e| anyhow::anyhow!("cannot create '{out}': {e} (never overwritten)"))?;
                        f.write_all(&png)?;
                        v.as_object_mut().unwrap().remove("data");
                        v["saved"] = json!(out);
                    }
                    v
                }
                Err(e) => failure(&e),
            },
            "set_picture" => {
                let clear = bool_of(a, "clear")?;
                let path = opt(a, "path");
                ensure!(clear != path.is_some(), "set_picture needs path (a PNG), or clear=true (not both)");
                let key = self.feed_key(p, &h, &action, a, "op")?;
                let r = match path {
                    Some(path) => {
                        let png = normalize_picture(&fs::read(&path)?)?;
                        FeedPictureWrite::png(&feed, &png)
                    }
                    None => FeedPictureWrite::clear(&feed),
                };
                self.keyed(&key, "op", c.set_feed_picture(r.op(&key)).await)?
            }
            _ => unreachable!("checked against ACTIONS"),
        };
        Ok(p.tag(out, "hub", &h))
    }

    async fn feed_send(&self, p: &Profile, c: &HubClient, h: &str, feed: &str, a: &V) -> Result<V> {
        let body = opt(a, "body");
        let body_file = opt(a, "body_file");
        let files = strings(a, "files")?;
        ensure!(!(body.is_some() && body_file.is_some()), "give body or body_file, not both");
        ensure!(body.is_some() || body_file.is_some() || !files.is_empty(), "send needs body, body_file or files");
        ensure!(files.len() <= 10, "at most 10 files per post");
        let create = bool_of(a, "create_if_missing")?;
        let name = opt(a, "name");
        ensure!(name.is_none() || create, "name on send applies only with create_if_missing");
        let mut r = match &body {
            Some(b) => FeedSendRequest::new(feed, b.as_str()),
            None => FeedSendRequest::empty(feed),
        };
        if let Some(path) = body_file {
            let text = fs::read(&path)?;
            ensure!(std::str::from_utf8(&text).is_ok(), "'{path}' is not UTF-8 text");
            let ukey = self.feed_key(p, h, "upload", &json!({"path": path, "feed": feed, "for": "body"}), "op")?;
            let up = c
                .upload_feed_file(
                    FeedUploadRequest::new(feed, "body.txt").mime("text/plain; charset=utf-8").create_if_missing(create).op(&ukey),
                    UploadSource::Bytes(text.into()),
                )
                .await;
            match up {
                Ok(u) => {
                    self.feed_key_done(&ukey);
                    r = r.body_part(u.file.id);
                }
                Err(e) => return self.keyed::<V>(&ukey, "op", Err(e)),
            }
        }
        for f in files {
            r = r.file(f);
        }
        if let Some(rt) = opt(a, "reply_to") {
            r = r.reply_to(rt);
        }
        if create {
            r = r.create_if_missing(name);
        }
        r = r.return_unread(bool_of(a, "return_unread")?);
        let key = self.feed_key(p, h, "send", a, "op")?;
        let mut out = self.keyed(&key, "op", c.send_feed(r.op(&key)).await)?;
        if out["error"].is_null() {
            let left = out["more_unread"].as_u64().or_else(|| out["unread"].as_u64()).unwrap_or(0);
            if left > 0 {
                out["hint"] = json!(hint_unread(&p.name, feed, left));
            }
        }
        Ok(out)
    }

    /// Save a stream to `out` through `<out>.part`: resume from an existing part, check the
    /// full SHA-256, rename only when it matches. `out` itself is never overwritten.
    async fn save_stream(
        &self,
        c: &HubClient,
        feed: &str,
        post: &str,
        file: Option<&str>,
        out: &std::path::Path,
    ) -> Result<V> {
        ensure!(!out.exists(), "'{}' already exists (never overwritten)", out.display());
        let part = PathBuf::from(format!("{}.part", out.display()));
        let (part_file, offset) = match fs::OpenOptions::new().write(true).create_new(true).open(&part) {
            Ok(f) => (f, 0),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                let f = fs::OpenOptions::new().append(true).open(&part)?;
                let len = f.metadata()?.len();
                (f, len)
            }
            Err(e) => return Err(e.into()),
        };
        let mut sink = FileSink(part_file);
        let got = match file {
            Some(f) => {
                let mut r = FeedDownloadRequest::new(feed, post, f);
                if offset > 0 {
                    r = r.offset(offset);
                }
                c.download_feed_file(r, &mut sink).await
            }
            None => {
                let mut r = FeedBodyRequest::new(feed, post);
                if offset > 0 {
                    r = r.offset(offset);
                }
                c.feed_body(r, &mut sink).await
            }
        };
        let got = match got {
            Ok(d) => d,
            Err(e) => return Ok(failure(&e)),
        };
        sink.0.sync_all()?;
        drop(sink);
        let mut h = Sha256::new();
        let mut f = fs::File::open(&part)?;
        io::copy(&mut f, &mut h)?;
        let digest = format!("{:x}", h.finalize());
        if digest != got.sha256 || fs::metadata(&part)?.len() != got.size {
            let _ = fs::remove_file(&part);
            bail!("the saved bytes do not match the hub's size and SHA-256; the partial file was deleted, run the command again");
        }
        ensure!(!out.exists(), "'{}' appeared while downloading (never overwritten); the file is in {}", out.display(), part.display());
        fs::rename(&part, out)?;
        Ok(json!({"id": got.id, "bytes": got.size.to_string(), "sha256": got.sha256, "saved": out}))
    }

    async fn feed_cli_only(&self, p: &Profile, action: &str, a: &V) -> Result<V> {
        let (h, _) = self.feed_target(p, a, false).await?;
        match action {
            "sync" | "poll" => {
                let cursor = match (bool_of(a, "feeds_start")?, opt(a, "feeds_cursor")) {
                    (true, None) => String::new(),
                    (false, Some(c)) => c,
                    _ => bail!("give --feeds-start or --feeds-cursor <cursor> (one of them)"),
                };
                let wait = num(a, "wait")?.unwrap_or(0).min(55);
                let transport = opt(a, "transport").unwrap_or_else(|| "http".into());
                ensure!(transport == "http" || transport == "stream", "--transport is http or stream");
                let c = HubClient::builder(&h)?
                    .auth(Auth::Shared(p.id.clone()))
                    .request_timeout(Duration::from_secs(60))
                    .stream_config(StreamConfig::default().force_http_long_poll(transport == "http"))
                    .build()?;
                c.set_access_token(self.store.token(&p.name, &h)?);
                let caps = match c.capabilities().await {
                    Ok(x) => x,
                    Err(e) => return Ok(failure(&e)),
                };
                if !caps.feeds {
                    return Ok(failure(&mh::Error::UnsupportedFeature { feature: "feeds", hub_version: caps.version().map(str::to_string) }));
                }
                ensure!(transport == "http" || caps.stream, "this hub has no stream transport (--transport stream is unsupported here)");
                let (out, kind) = if action == "sync" {
                    let device = opt(a, "device_id").ok_or_else(|| anyhow::anyhow!("--device-id is required"))?;
                    let mut sess = c.sync_stream(SyncConfig::new(device).wait_secs(wait).threads(false).feeds_cursor(Some(cursor)));
                    match sess.next_batch().await {
                        Ok(b) => (json!({"feeds": b.feeds, "cursor": sess.feeds_cursor()}), sess.transport_status().transport),
                        Err(e) => return Ok(failure(&e)),
                    }
                } else {
                    let mut cursors = std::collections::BTreeMap::new();
                    cursors.insert(p.id.slug().to_string(), cursor);
                    let mut sess = c.poll_stream(PollConfig::new().wait_secs(wait).threads(false).feeds_cursors(Some(cursors)));
                    match sess.next_batch().await {
                        Ok(b) => (json!({"feeds": b.feeds}), sess.transport_status().transport),
                        Err(e) => return Ok(failure(&e)),
                    }
                };
                c.close_stream().await;
                ensure!(
                    transport == "http" || kind == mh::TransportKind::Stream,
                    "the stream transport was not available just now (the answer came over HTTP)"
                );
                Ok(out)
            }
            "push" => {
                let path = opt(a, "registration_file").ok_or_else(|| anyhow::anyhow!("--registration-file is required"))?;
                let raw: V = serde_json::from_slice(&fs::read(&path)?).map_err(|_| anyhow::anyhow!("'{path}' is not a JSON registration"))?;
                let field = |k: &str| -> Result<String> { raw[k].as_str().map(str::to_string).ok_or_else(|| anyhow::anyhow!("the registration file has no string field '{k}'")) };
                let mut r = match raw["kind"].as_str() {
                    None | Some("unifiedpush") => PushRegistration::unifiedpush(field("device_id")?, field("endpoint")?, field("p256dh")?, field("auth")?),
                    Some("webpush") => PushRegistration::webpush(field("device_id")?, field("endpoint")?, field("p256dh")?, field("auth")?, field("vapid")?, field("navigate")?),
                    Some(_) => bail!("kind in the registration file is unifiedpush or webpush"),
                };
                if raw["kind"].as_str() == Some("unifiedpush") {
                    r.kind = Some(PushKind::UnifiedPush);
                }
                for k in ["preview", "threads", "reactions", "cancel_send"] {
                    let v = match &raw[k] {
                        V::Null => None,
                        V::Bool(b) => Some(*b),
                        _ => bail!("{k} in the registration file is true or false"),
                    };
                    match k {
                        "preview" => r.preview = v,
                        "threads" => r.threads = v,
                        "reactions" => r.reactions = v,
                        _ => r.cancel_send = v,
                    }
                }
                r.feeds = match &raw["feeds"] {
                    V::Null => false,
                    V::Bool(b) => *b,
                    _ => bail!("feeds in the registration file is true or false"),
                };
                let c = self.client(p, &h)?;
                Ok(to(c.register_push(r).await))
            }
            "unpush" => {
                ensure!(
                    bool_of(a, "all_notifications")?,
                    "unpush removes this device's WHOLE push registration, ordinary notifications included; confirm with --all-notifications (to stop one feed, unsubscribe: feed <name> state --feed-id <id> --mode off)"
                );
                let device = opt(a, "device_id").ok_or_else(|| anyhow::anyhow!("--device-id is required"))?;
                let c = self.client(p, &h)?;
                Ok(to(c.unregister_push(PushRemoval::new(device)).await))
            }
            _ => unreachable!(),
        }
    }
}

/// Standard base64 (with padding) to bytes; `None` when malformed.
fn b64(text: &str) -> Option<Vec<u8>> {
    let val = |c: u8| -> Option<u32> {
        Some(match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        } as u32)
    };
    let bytes = text.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for (i, chunk) in bytes.chunks(4).enumerate() {
        let last = i == bytes.len() / 4 - 1;
        let pad = chunk.iter().rev().take_while(|&&c| c == b'=').count();
        if pad > 2 || (pad > 0 && !last) {
            return None;
        }
        let mut n = 0u32;
        for &c in &chunk[..4 - pad] {
            n = (n << 6) | val(c)?;
        }
        n <<= 6 * pad as u32;
        let got = [(n >> 16) as u8, (n >> 8) as u8, n as u8];
        out.extend_from_slice(&got[..3 - pad]);
    }
    Some(out)
}

fn to<T: serde::Serialize>(r: mh::Result<T>) -> V {
    match r {
        Ok(v) => serde_json::to_value(v).unwrap_or_else(|e| json!({"error": e.to_string()})),
        Err(e) => failure(&e),
    }
}

/// The largest side of a feed picture, and its largest size once re-encoded (the hub's
/// picture validator, K51).
const PICTURE_SIDE: u32 = 512;
const PICTURE_BYTES: usize = 262_144;

/// K51: re-encode a PNG to what the hub's picture validator accepts: the same pixels as
/// 8-bit RGB or RGBA, with the IHDR, IDAT and IEND chunks only. A palette, grey levels,
/// 16-bit depth, transparency and any other chunk (text, gamma, colour profile,
/// resolution) are fine on input. Refused here, naming the rule: not a PNG, not square,
/// larger than 512 on a side, or over 262,144 bytes afterwards. It never crops or scales.
/// An animated PNG keeps its still image (the one viewers without animation show).
fn normalize_picture(input: &[u8]) -> Result<Vec<u8>> {
    let mut decoder = png::Decoder::new(std::io::Cursor::new(input));
    decoder.set_transformations(png::Transformations::normalize_to_color8());
    let mut reader = decoder.read_info().map_err(|e| anyhow::anyhow!("the picture is not a PNG the tool can read: {e}"))?;
    let (w, h) = (reader.info().width, reader.info().height);
    ensure!(w == h, "the picture is {w}x{h}: a feed picture must be square (crop it first)");
    ensure!(w <= PICTURE_SIDE, "the picture is {w}x{h}: at most {PICTURE_SIDE}x{PICTURE_SIDE} (scale it first)");
    let mut pixels = vec![0u8; reader.output_buffer_size()];
    let frame = reader.next_frame(&mut pixels).map_err(|e| anyhow::anyhow!("the picture could not be decoded: {e}"))?;
    pixels.truncate(frame.buffer_size());
    let (color, pixels) = match frame.color_type {
        png::ColorType::Rgb | png::ColorType::Rgba => (frame.color_type, pixels),
        png::ColorType::Grayscale => (png::ColorType::Rgb, pixels.iter().flat_map(|&g| [g, g, g]).collect()),
        png::ColorType::GrayscaleAlpha => {
            (png::ColorType::Rgba, pixels.chunks_exact(2).flat_map(|p| [p[0], p[0], p[0], p[1]]).collect())
        }
        png::ColorType::Indexed => anyhow::bail!("the picture's palette could not be expanded"),
    };
    ensure!(frame.bit_depth == png::BitDepth::Eight, "the picture could not be reduced to 8 bits per channel");
    let mut out = Vec::new();
    {
        let mut enc = png::Encoder::new(&mut out, w, h);
        enc.set_color(color);
        enc.set_depth(png::BitDepth::Eight);
        enc.set_compression(png::Compression::Best);
        let mut writer = enc.write_header()?;
        writer.write_image_data(&pixels)?;
        writer.finish()?;
    }
    ensure!(
        out.len() <= PICTURE_BYTES,
        "the picture is {} bytes as the hub stores it: at most {PICTURE_BYTES} (use fewer colours or a smaller size)",
        out.len()
    );
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunks(png: &[u8]) -> Vec<String> {
        let mut at = 8;
        let mut out = Vec::new();
        while at + 12 <= png.len() {
            let len = u32::from_be_bytes(png[at..at + 4].try_into().unwrap()) as usize;
            out.push(String::from_utf8_lossy(&png[at + 4..at + 8]).into_owned());
            at += 12 + len;
        }
        out
    }

    fn decode(png: &[u8]) -> (png::ColorType, png::BitDepth, u32, u32, Vec<u8>) {
        let mut r = png::Decoder::new(std::io::Cursor::new(png)).read_info().unwrap();
        let mut px = vec![0u8; r.output_buffer_size()];
        let f = r.next_frame(&mut px).unwrap();
        px.truncate(f.buffer_size());
        (f.color_type, f.bit_depth, f.width, f.height, px)
    }

    fn encode(w: u32, h: u32, color: png::ColorType, depth: png::BitDepth, data: &[u8], extra: impl FnOnce(&mut png::Encoder<&mut Vec<u8>>)) -> Vec<u8> {
        let mut out = Vec::new();
        {
            let mut e = png::Encoder::new(&mut out, w, h);
            e.set_color(color);
            e.set_depth(depth);
            extra(&mut e);
            let mut wr = e.write_header().unwrap();
            wr.write_image_data(data).unwrap();
        }
        out
    }

    #[test]
    fn k51_set_picture_re_encodes_an_ordinary_png_to_the_hubs_form() {
        // RGBA 8-bit with a text chunk and a gamma chunk: the same pixels, three chunks only.
        let px: Vec<u8> = (0..4 * 4 * 4).map(|i| (i * 7 % 251) as u8).collect();
        let src = encode(4, 4, png::ColorType::Rgba, png::BitDepth::Eight, &px, |e| {
            e.add_text_chunk("Software".into(), "an editor".into()).unwrap();
            e.set_source_gamma(png::ScaledFloat::new(0.45455));
        });
        assert!(chunks(&src).iter().any(|c| c != "IHDR" && c != "IDAT" && c != "IEND"), "the input carries other chunks");
        let out = normalize_picture(&src).unwrap();
        assert!(chunks(&out).iter().all(|c| c == "IHDR" || c == "IDAT" || c == "IEND"), "{:?}", chunks(&out));
        assert_eq!(chunks(&out).last().map(String::as_str), Some("IEND"));
        assert_eq!(decode(&out), (png::ColorType::Rgba, png::BitDepth::Eight, 4, 4, px));

        // Grey levels become RGB with the same values.
        let grey = [0u8, 50, 100, 200];
        let out = normalize_picture(&encode(2, 2, png::ColorType::Grayscale, png::BitDepth::Eight, &grey, |_| {})).unwrap();
        assert_eq!(decode(&out), (png::ColorType::Rgb, png::BitDepth::Eight, 2, 2, grey.iter().flat_map(|&g| [g, g, g]).collect()));

        // Grey with alpha becomes RGBA.
        let ga = [10u8, 255, 20, 128, 30, 0, 40, 64];
        let out = normalize_picture(&encode(2, 2, png::ColorType::GrayscaleAlpha, png::BitDepth::Eight, &ga, |_| {})).unwrap();
        assert_eq!(decode(&out).0, png::ColorType::Rgba);
        assert_eq!(decode(&out).4, vec![10, 10, 10, 255, 20, 20, 20, 128, 30, 30, 30, 0, 40, 40, 40, 64]);

        // A palette becomes RGB with the palette's colours.
        let src = encode(2, 2, png::ColorType::Indexed, png::BitDepth::Eight, &[0, 1, 1, 0], |e| {
            e.set_palette(vec![255, 0, 0, 0, 0, 255]);
        });
        let out = normalize_picture(&src).unwrap();
        assert_eq!(decode(&out), (png::ColorType::Rgb, png::BitDepth::Eight, 2, 2, vec![255, 0, 0, 0, 0, 255, 0, 0, 255, 255, 0, 0]));

        // 16 bits per channel become 8 (the high byte).
        let deep: Vec<u8> = [0x1234u16, 0xff00, 0x0080, 0xabcd].iter().flat_map(|v| v.to_be_bytes()).collect();
        let out = normalize_picture(&encode(2, 2, png::ColorType::Grayscale, png::BitDepth::Sixteen, &deep, |_| {})).unwrap();
        assert_eq!(decode(&out).1, png::BitDepth::Eight);
        assert_eq!(decode(&out).4, vec![0x12, 0x12, 0x12, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0xab, 0xab, 0xab]);
    }

    #[test]
    fn k51_set_picture_refuses_locally_naming_the_rule_and_never_crops_or_scales() {
        let wide = encode(4, 2, png::ColorType::Rgb, png::BitDepth::Eight, &[9u8; 4 * 2 * 3], |_| {});
        let e = normalize_picture(&wide).unwrap_err().to_string();
        assert!(e.contains("4x2") && e.contains("square"), "{e}");
        let big = encode(513, 513, png::ColorType::Rgb, png::BitDepth::Eight, &vec![9u8; 513 * 513 * 3], |_| {});
        let e = normalize_picture(&big).unwrap_err().to_string();
        assert!(e.contains("513x513") && e.contains("512x512"), "{e}");
        let e = normalize_picture(b"GIF89a not a png").unwrap_err().to_string();
        assert!(e.contains("not a PNG"), "{e}");
        // Noise does not compress: 512 by 512 RGBA stays near 1 MiB.
        let mut x = 0x2545_f491u32;
        let noise: Vec<u8> = (0..512 * 512 * 4)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                (x >> 24) as u8
            })
            .collect();
        let e = normalize_picture(&encode(512, 512, png::ColorType::Rgba, png::BitDepth::Eight, &noise, |_| {})).unwrap_err().to_string();
        assert!(e.contains("262144"), "{e}");
    }

    fn args(s: &str) -> Vec<String> {
        s.split_whitespace().map(str::to_string).collect()
    }

    #[test]
    fn cli_flags_map_to_tool_fields() {
        let v = parse_cli(&args("feed demo send --hub h --feed-id build --body Ready --reply-to p8 --file a1 --file a2 --return-unread --op m2")).unwrap();
        assert_eq!(v, json!({"action":"send","hub":"h","feed":"build","body":"Ready","reply_to":"p8","files":["a1","a2"],"return_unread":true,"op":"m2"}));
        let v = parse_cli(&args("feed demo subscribe --feed-id build --unread=false --limit 32")).unwrap();
        assert_eq!(v, json!({"action":"subscribe","feed":"build","unread_only":false,"limit":32}));
        let v = parse_cli(&args("feed demo mark-read --feed-id build --id p9 --id p10 --inspected")).unwrap();
        assert_eq!(v, json!({"action":"mark_read","feed":"build","ids":["p9","p10"],"inspected":true}));
        let v = parse_cli(&args("feed demo download --feed-id build --post-id p9 --file a1 --out x.pdf")).unwrap();
        assert_eq!(v["file_id"], json!("a1"));
        let v = parse_cli(&args("feed demo state --feed-id build --listed false --mode off --if-rev 5")).unwrap();
        assert_eq!(v, json!({"action":"state","feed":"build","listed":false,"mode":"off","if_rev":"5"}));
        assert!(parse_cli(&args("feed demo state --listed maybe")).is_err());
        // 5b addendum section 4
        let v = parse_cli(&args("feed demo state --feed-id build --if-rev 5 --op s7 --references-only true")).unwrap();
        assert_eq!(v, json!({"action":"state","feed":"build","if_rev":"5","op":"s7","references_only":true}));
        assert_eq!(parse_cli(&args("feed demo state --references-only false")).unwrap()["references_only"], json!(false));
        assert!(parse_cli(&args("feed demo state --references-only yes")).is_err());
        assert!(parse_cli(&args("feed demo frobnicate")).is_err());
        assert!(parse_cli(&args("feed demo read --limit x")).is_err());
        assert!(parse_cli(&args("feed demo read --bogus 1")).is_err());
        assert!(parse_cli(&args("feed demo read --cursor a --cursor b")).is_err());
    }

    /// The shared K18 fixture, pinned byte for byte (feeds-design/mention-fixture.json).
    #[test]
    fn mention_fixture_parse_and_resolve() {
        let fx: V = serde_json::from_str(include_str!("../tests/feed-mention-fixture.json")).unwrap();
        let mut n = 0;
        for (text, want) in fx["parse"].as_object().unwrap() {
            if !text.starts_with("@feed:") {
                continue;
            }
            let got = mention(text).ok().flatten();
            match want {
                V::Null => assert!(got.is_none(), "{text} must not parse"),
                w => {
                    let (hex, slug) = got.unwrap_or_else(|| panic!("{text} must parse"));
                    assert_eq!(slug, s(w, "id"), "{text}");
                    assert_eq!(hex, w["hub"].as_str().unwrap_or(""), "{text}");
                }
            }
            n += 1;
        }
        assert!(n >= 20, "only {n} parse rows checked");
        let ids = fx["_hubs"].as_object().unwrap();
        let mut m = 0;
        for row in fx["resolve"].as_array().unwrap() {
            if !row["via"].is_null() || !row["feeds"].is_null() {
                continue; // the bare form's rules are not hubtool's (it asks for hub)
            }
            let Some(Some((hex, _))) = mention(s(row, "mention")).ok() else { continue };
            if hex.is_empty() {
                continue;
            }
            let hubs: Vec<(String, String)> = row["hubs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| (h.as_str().unwrap().to_string(), ids[h.as_str().unwrap()].as_str().unwrap().to_string()))
                .collect();
            let got = resolve_prefix(&hex, &hubs);
            match row["result"]["error"].as_str() {
                None => assert_eq!(got, Ok(s(&row["result"], "hub").to_string()), "{row}"),
                Some("no_hub") => assert_eq!(got, Err(Miss::NoHub), "{row}"),
                Some("ambiguous") => assert!(matches!(got, Err(Miss::Ambiguous(_))), "{row}"),
                Some(other) => panic!("unexpected {other} in {row}"),
            }
            m += 1;
        }
        assert!(m >= 6, "only {m} resolve rows checked");
    }

    #[test]
    fn base64_decodes_standard_padding() {
        assert_eq!(b64("iVBORw==").unwrap(), b"\x89PNG");
        assert_eq!(b64("aGk=").unwrap(), b"hi");
        assert_eq!(b64("aGkh").unwrap(), b"hi!");
        assert_eq!(b64("").unwrap(), b"");
        assert!(b64("aGk").is_none() && b64("a=Gk").is_none() && b64("aG-k").is_none());
    }

    #[test]
    fn mentions_follow_k18() {
        assert_eq!(mention("build").unwrap(), None);
        assert_eq!(mention("@feed:6f1c2c8e/build").unwrap(), Some(("6f1c2c8e".into(), "build".into())));
        assert_eq!(mention("@feed:build").unwrap(), Some((String::new(), "build".into())));
        for bad in ["@feed:6f1c2c8/build", "@feed:6F1C2C8E/build", "@feed:6f1c-2c8e/build", "@feed:hub.example/build", "@feed:6f1c2c8e/Build"] {
            assert!(mention(bad).is_err(), "{bad}");
        }
    }
}
