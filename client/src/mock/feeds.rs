//! Feeds in the mock hub (Mail hub 2.11.0 `feeds`, feeds-client-contract.md A3 to A6).
//!
//! A small in-memory model with the contract's shapes and counting rules, for downstream
//! tests without a hub. Simplifications, all documented here:
//! - no blocks, lockdown, byte cutoff, retention or access generations;
//! - a retried `read`/`subscribe` replays the stored answer without refreshing its counts;
//! - `state` news and the account's `rev` also move when nothing changed (on subscribe,
//!   state, mark_read and a non-empty read), and `return_unread` marks posts without a
//!   `state` hint; a consumer must tolerate extra hints anyway;
//! - read marks are kept per post and never fold across withdrawn posts (K13);
//! - input checks the hub makes and the mock doesn't: the `Idempotency-Key` format, a
//!   string `limit` or a non-string `cursor`, query booleans other than `true`/`false`
//!   (K8), `"body": ""` without a file, NUL in a body, bidi characters in a name, an
//!   arbitrary string as an emoji, a wrong-typed `feeds` on sync and poll;
//! - opaque values have readable forms (`p<seq>` post ids, `B<seq>`/`U<seq>` read
//!   cursors, `M<n>` change cursors, `N<n>` news cursors, `L<slug>` list cursors, `f<n>`
//!   file ids).
//!
//! 5b (`feed_references`): `reference` comes from a test (`MockHub::mark_feed_reference`),
//! never from a mention rule of the mock's own; `references_only` follows addendum section 4
//! (never moves `rev`, cleared at unsubscribe and at a new subscription, `true` only when
//! the account ends up subscribed, the `state` hint only on a change). The mock sends no
//! pushes, so the flag changes nothing else here.
//!
//! As the hub: retry keys are scoped by owner and key (another route is 409
//! `operation`); the change log keeps one entry per slot; news drops the dirty hints of
//! an ended subscription; a wrong method is 405 `method_not_allowed` with `Allow`.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use axum::body::Body;
use bytes::Bytes;
use http::{header, HeaderMap, HeaderValue, Method, Response, StatusCode};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::rt;

/// A text longer than this many bytes is cut in pages (clarification P1).
const LONG_BODY_BYTES: usize = 64 * 1024;
/// ... to this many characters, with `body_bytes` beside it.
const LONG_BODY_CUT_CHARS: usize = 20_000;

/// The mock hub's stable id, sent on `/healthz` and required on every `/api/feeds` call.
pub const MOCK_HUB_ID: &str = "6f1c2c8e-0000-4000-8000-00000000feed";

#[derive(Clone)]
struct Post {
    seq: u64,
    from: String,
    author_ref: String,
    at: String,
    body: Option<String>,
    reply_to: Option<String>,
    files: Vec<String>,
    /// emoji -> actors in insertion order
    reactions: Vec<(String, Vec<String>)>,
    removed: bool,
    /// 5b: the readers (slugs) this post is a reference for, as a test says
    /// (`MockHub::mark_feed_reference`); the mock has no mention rule of its own.
    references: BTreeSet<String>,
}

#[derive(Clone)]
struct StoredFile {
    id: String,
    owner: String,
    feed_id: String,
    name: String,
    mime: String,
    data: Vec<u8>,
    sha256: String,
    bound: bool,
}

#[derive(Clone)]
struct Picture {
    revision: String,
    by: String,
    at: String,
    data: Option<Vec<u8>>,
}

#[derive(Default)]
struct Board {
    name: Option<String>,
    name_at: Option<String>,
    name_by: Option<String>,
    picture: Option<Picture>,
    posts: Vec<Post>,
    /// The coalesced change log, as the hub's `feed_changes`: one entry per slot (a post
    /// and its withdrawal share one, a post's reactions, the name, the picture), moved to
    /// the end with a fresh seq on every change. Entries are (seq, slot, change); the
    /// change cursor `M<n>` means "after seq n".
    changes: Vec<(u64, String, Value)>,
    change_seq: u64,
}

#[derive(Clone, Default)]
struct Account {
    subscribed: bool,
    listed: bool,
    rev: u64,
    read: BTreeSet<u64>,
    read_rev: u64,
    last_inspected_at: Option<String>,
    last_seen_post: Option<String>,
    start: Option<u64>,
    /// Change position of the subscription boundary.
    change_start: u64,
    /// `rev` at which the current subscription began (clarification K4).
    sub_rev: u64,
    /// 5b: "only mentions and replies notify me"; false while off.
    references_only: bool,
}

/// One recorded `/api/feeds` or `/api/push` request, for asserting wire shapes in tests.
#[derive(Clone, Debug)]
pub struct FeedRequestRecord {
    pub method: String,
    pub path: String,
    /// Query pairs (GET/DELETE/upload) or the JSON body (POST).
    pub params: Value,
    pub idempotency_key: Option<String>,
}

pub(crate) struct FeedsState {
    pub(crate) hub_id: String,
    pub(crate) hub_slug: Option<String>,
    pub(crate) former_slugs: Vec<String>,
    pub(crate) max_feed_history: Option<u32>,
    boards: BTreeMap<String, Board>,
    accounts: HashMap<(String, String), Account>,
    files: HashMap<String, StoredFile>,
    next_file: u64,
    next_pic: u64,
    /// (owner, op) -> (route, arguments, answer)
    receipts: HashMap<(String, String), (String, Value, Value)>,
    news: BTreeMap<String, Vec<Value>>,
    pub(crate) requests: Vec<FeedRequestRecord>,
    pub(crate) pushes: Vec<Value>,
    /// The next news answer for a non-empty cursor is `reset` (A6).
    pub(crate) news_reset_once: bool,
}

impl Default for FeedsState {
    fn default() -> Self {
        Self {
            hub_id: MOCK_HUB_ID.to_string(),
            hub_slug: None,
            former_slugs: Vec::new(),
            max_feed_history: Some(256),
            boards: BTreeMap::new(),
            accounts: HashMap::new(),
            files: HashMap::new(),
            next_file: 0,
            next_pic: 0,
            receipts: HashMap::new(),
            news: BTreeMap::new(),
            requests: Vec::new(),
            pushes: Vec::new(),
            news_reset_once: false,
        }
    }
}

fn now_str() -> String {
    let ms = rt::unix_ms() as i64;
    chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms)
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .unwrap_or_else(|| "1970-01-01T00:00:00.000Z".into())
}

fn author_ref(slug: &str) -> String {
    format!("r{}", &hex::encode(Sha256::digest(format!("owner:{slug}")))[..12])
}

fn resp(status: StatusCode, body: Value) -> Response<Body> {
    let mut r = Response::new(Body::from(body.to_string()));
    *r.status_mut() = status;
    r.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    r
}

/// The methods each feed route answers.
fn allowed_methods(path: &str) -> Option<&'static str> {
    Some(match path {
        "/api/feeds" | "/api/feeds/resolve" | "/api/feeds/subscribers" | "/api/feeds/read_state"
        | "/api/feeds/body" => "GET",
        "/api/feeds/picture" => "GET, POST",
        "/api/feeds/name" | "/api/feeds/send" | "/api/feeds/read" | "/api/feeds/subscribe"
        | "/api/feeds/state" | "/api/feeds/delivery" | "/api/feeds/mark_read" | "/api/feeds/remove"
        | "/api/feeds/reactions" | "/api/feeds/files" => "POST",
        p if p.starts_with("/api/feeds/files/") => "GET",
        _ => return None,
    })
}

type Refusal = (StatusCode, Value);

fn err(status: StatusCode, code: &str, detail: &str) -> Refusal {
    (status, json!({"code": code, "detail": detail}))
}

fn not_found(detail: &str) -> Refusal {
    err(StatusCode::NOT_FOUND, "feed_not_found", detail)
}

fn invalid(detail: &str) -> Refusal {
    err(StatusCode::UNPROCESSABLE_ENTITY, "feed_invalid", detail)
}

fn conflict(reason: &str, detail: &str) -> Refusal {
    (
        StatusCode::CONFLICT,
        json!({"code": "feed_conflict", "reason": reason, "detail": detail}),
    )
}

fn s<'a>(p: &'a Map<String, Value>, k: &str) -> Option<&'a str> {
    p.get(k).and_then(Value::as_str)
}

fn b(p: &Map<String, Value>, k: &str) -> bool {
    match p.get(k) {
        Some(Value::Bool(v)) => *v,
        Some(Value::String(v)) => v == "true",
        _ => false,
    }
}

fn u(p: &Map<String, Value>, k: &str) -> Result<Option<u64>, Refusal> {
    match p.get(k) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => n.as_u64().map(Some).ok_or_else(|| invalid(&format!("{k} must be a whole number"))),
        Some(Value::String(v)) => v
            .parse::<u64>()
            .map(Some)
            .map_err(|_| invalid(&format!("{k} must be a whole number"))),
        _ => Err(invalid(&format!("{k} must be a whole number"))),
    }
}

fn dec(p: &Map<String, Value>, k: &str) -> Result<Option<u64>, Refusal> {
    match p.get(k) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(v)) => v
            .parse::<u64>()
            .map(Some)
            .map_err(|_| invalid(&format!("{k} must be a decimal string"))),
        _ => Err(invalid(&format!("{k} must be a decimal string"))),
    }
}

impl FeedsState {
    fn account(&mut self, slug: &str, feed: &str) -> &mut Account {
        self.accounts
            .entry((slug.to_string(), feed.to_string()))
            .or_default()
    }

    fn account_view(&self, slug: &str, feed: &str) -> Account {
        self.accounts
            .get(&(slug.to_string(), feed.to_string()))
            .cloned()
            .unwrap_or_default()
    }

    fn head(&self, feed: &str) -> u64 {
        self.boards.get(feed).map(|b| b.posts.len() as u64).unwrap_or(0)
    }

    fn feed_json(&self, slug: &str, feed: &str) -> Value {
        let board = self.boards.get(feed);
        let a = self.account_view(slug, feed);
        let mut state = json!({
            "mode": if a.subscribed { "subscribe" } else { "off" },
            "listed": a.listed,
            "rev": a.rev.to_string(),
            "read_rev": a.read_rev.to_string(),
            "last_inspected_at": a.last_inspected_at,
            "last_seen_post": a.last_seen_post,
        });
        if a.subscribed {
            state["start"] = json!(a.start.unwrap_or(0).to_string());
            state["references_only"] = json!(a.references_only);
        }
        json!({
            "id": feed,
            "name": board.and_then(|b| b.name.clone()),
            "name_at": board.and_then(|b| b.name_at.clone()),
            "name_by": board.and_then(|b| b.name_by.clone()),
            "picture_at": board.and_then(|b| b.picture.as_ref().map(|p| p.at.clone())),
            "state": state,
        })
    }

    /// A post as `reader` sees it (`None`: the stored change-log form, rendered again per
    /// reader at delivery).
    fn post_json(&self, feed: &str, p: &Post, read_before: Option<bool>, actors: bool, reader: Option<&str>) -> Value {
        let files: Vec<Value> = p
            .files
            .iter()
            .filter_map(|id| self.files.get(id))
            .map(|f| {
                json!({"id": f.id, "name": f.name, "bytes": f.data.len().to_string(), "mime": f.mime, "sha256": f.sha256})
            })
            .collect();
        let reactions: Vec<Value> = p
            .reactions
            .iter()
            .filter(|(_, who)| !who.is_empty())
            .map(|(e, who)| {
                let mut r = json!({"emoji": e, "count": who.len()});
                if actors {
                    r["actors"] = json!(who);
                }
                r
            })
            .collect();
        let (body, body_bytes) = match &p.body {
            Some(t) if t.len() > LONG_BODY_BYTES => (
                Some(t.chars().take(LONG_BODY_CUT_CHARS).collect::<String>()),
                Some(t.len().to_string()),
            ),
            other => (other.clone(), None),
        };
        let mut v = json!({
            "id": format!("p{}", p.seq),
            "feed_id": feed,
            "seq": p.seq.to_string(),
            "from": p.from,
            "author_ref": p.author_ref,
            "at": p.at,
            "body": body,
            "reply_to": p.reply_to,
            "files": files,
            "reactions": reactions,
        });
        if let Some(n) = body_bytes {
            v["body_bytes"] = json!(n);
        }
        if let Some(r) = read_before {
            v["read"] = json!(r);
        }
        if reader.is_some_and(|r| r != p.from && p.references.contains(r)) {
            v["reference"] = json!(true);
        }
        v
    }

    fn is_unread(&self, slug: &str, feed: &str, p: &Post) -> bool {
        !p.removed
            && p.from != slug
            && !self
                .accounts
                .get(&(slug.to_string(), feed.to_string()))
                .is_some_and(|a| a.read.contains(&p.seq))
    }

    fn visible(&self, feed: &str) -> Vec<Post> {
        self.boards
            .get(feed)
            .map(|b| b.posts.iter().filter(|p| !p.removed).cloned().collect())
            .unwrap_or_default()
    }

    fn log_change(&mut self, feed: &str, change: Value, kind: &str) {
        if let Some(b) = self.boards.get_mut(feed) {
            let slot = match change["type"].as_str() {
                Some("post") | Some("removed") => format!("post:{}", change["post"]["id"].as_str().unwrap_or("")),
                Some("reactions") => format!("reactions:{}", change["post_id"].as_str().unwrap_or("")),
                Some(t) => t.to_string(),
                None => String::new(),
            };
            b.changes.retain(|(_, s, _)| *s != slot);
            b.change_seq += 1;
            b.changes.push((b.change_seq, slot, change));
        }
        let subs: Vec<String> = self
            .accounts
            .iter()
            .filter(|((_, f), a)| f == feed && a.subscribed)
            .map(|((s, _), _)| s.clone())
            .collect();
        for s in subs {
            self.news
                .entry(s)
                .or_default()
                .push(json!({"feed_id": feed, "type": kind}));
        }
    }

    /// Contract A6: changes queued from an ended subscription are dropped. The entries
    /// stay as placeholders so that news cursors (`N<n>`, positions) keep their meaning.
    fn drop_dirty_news(&mut self, slug: &str, feed: &str) {
        for c in self.news.get_mut(slug).into_iter().flatten() {
            if c["feed_id"] == feed && c["type"] == "dirty" {
                *c = Value::Null;
            }
        }
    }

    fn state_news(&mut self, slug: &str, feed: &str) {
        self.news
            .entry(slug.to_string())
            .or_default()
            .push(json!({"feed_id": feed, "type": "state"}));
    }

    /// The A3 page selection, counts and marks. `boundary` is exclusive (posts below it).
    #[allow(clippy::too_many_arguments)]
    fn page(
        &mut self,
        slug: &str,
        feed: &str,
        boundary: u64,
        positioned: bool,
        unread_only: bool,
        limit: usize,
        allow_unread_cursor: bool,
    ) -> Value {
        let visible = self.visible(feed);
        let chosen: Vec<Post> = {
            let mut c: Vec<Post> = visible
                .iter()
                .filter(|p| p.seq < boundary && (!unread_only || self.is_unread(slug, feed, p)))
                .rev()
                .take(limit)
                .cloned()
                .collect();
            c.reverse();
            c
        };
        let (more, more_unread, lo, hi) = if chosen.is_empty() {
            (0, 0, boundary, boundary.saturating_sub(1))
        } else {
            let lo = chosen[0].seq;
            let hi = chosen[chosen.len() - 1].seq;
            let older: Vec<&Post> = visible.iter().filter(|p| p.seq < lo).collect();
            let more = older.len() as u64;
            let more_unread = older.iter().filter(|p| self.is_unread(slug, feed, p)).count() as u64;
            (more, more_unread, lo, hi)
        };
        let newer_list: Vec<&Post> = visible.iter().filter(|p| p.seq > hi).collect();
        let newer = newer_list.len() as u64;
        let newer_unread = newer_list.iter().filter(|p| self.is_unread(slug, feed, p)).count() as u64;
        let unread_cursor = if allow_unread_cursor && !unread_only && more_unread > 0 {
            let nearest = visible.iter().rfind(|p| p.seq < lo);
            match nearest {
                Some(p) if !self.is_unread(slug, feed, p) => visible
                    .iter()
                    .rfind(|p| p.seq < lo && self.is_unread(slug, feed, p))
                    .map(|p| format!("U{}", p.seq)),
                _ => None,
            }
        } else {
            None
        };
        let posts: Vec<Value> = chosen
            .iter()
            .map(|p| self.post_json(feed, p, Some(!self.is_unread(slug, feed, p)), true, Some(slug)))
            .collect();
        // Mark exactly the returned posts.
        if !chosen.is_empty() {
            let a = self.account(slug, feed);
            for p in &chosen {
                a.read.insert(p.seq);
            }
            a.read_rev += 1;
            self.state_news(slug, feed);
        }
        let mut out = json!({"posts": posts, "more": more, "more_unread": more_unread});
        if positioned {
            out["newer"] = json!(newer);
            out["newer_unread"] = json!(newer_unread);
        }
        if more > 0 || (unread_only && more_unread > 0) {
            out["before_cursor"] = json!(format!("B{lo}"));
        }
        if let Some(c) = unread_cursor {
            out["unread_cursor"] = json!(c);
        }
        out
    }

    fn replay(&self, slug: &str, endpoint: &str, op: &str, args: &Value) -> Option<Result<Value, Refusal>> {
        // Scoped by owner and key, as the hub's `feed_ops`: the same key on another
        // route is a different operation, refused like different arguments.
        let (stored_route, stored_args, answer) = self.receipts.get(&(slug.to_string(), op.to_string()))?;
        if stored_route != endpoint || stored_args != args {
            return Some(Err(conflict("operation", "this operation id was used with different arguments")));
        }
        let mut a = answer.clone();
        if a.get("duplicate").is_some() {
            a["duplicate"] = json!(true);
        }
        Some(Ok(a))
    }

    /// 5b: see `MockHub::mark_feed_reference`.
    pub(crate) fn mark_reference(&mut self, feed: &str, post_id: &str, slug: &str) -> bool {
        let Some(seq) = post_id.strip_prefix('p').and_then(|n| n.parse::<u64>().ok()) else {
            return false;
        };
        let Some(post) = self.boards.get_mut(feed).and_then(|b| b.posts.iter_mut().find(|p| p.seq == seq)) else {
            return false;
        };
        post.references.insert(slug.to_string());
        true
    }

    fn keep(&mut self, slug: &str, endpoint: &str, op: &str, args: Value, answer: &Value) {
        self.receipts.insert(
            (slug.to_string(), op.to_string()),
            (endpoint.to_string(), args, answer.clone()),
        );
    }
}

fn caller(slugs: &[String], asked: Option<&str>) -> Result<String, Refusal> {
    if slugs.is_empty() {
        return Err((
            StatusCode::UNAUTHORIZED,
            json!({"code": "identity_required", "detail": "no valid org credentials"}),
        ));
    }
    match asked {
        Some(a) if slugs.iter().any(|s| s == a) => Ok(a.to_string()),
        Some(_) => Err((
            StatusCode::UNAUTHORIZED,
            json!({"code": "identity_required", "detail": "slug is not among the proved identities"}),
        )),
        None if slugs.len() == 1 => Ok(slugs[0].clone()),
        None => Err(invalid("several identities are proved: select one with slug")),
    }
}

fn op_of(p: &Map<String, Value>) -> Result<String, Refusal> {
    let op = s(p, "op").ok_or_else(|| invalid("op is required"))?;
    if op.is_empty() || op.len() > 64 || !op.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_') {
        return Err(invalid("invalid op"));
    }
    Ok(op.to_string())
}

fn args_without_op(p: &Map<String, Value>) -> Value {
    let mut c = p.clone();
    c.remove("op");
    Value::Object(c)
}

/// Dispatch one `/api/feeds*` or `/api/push` request.
#[allow(clippy::too_many_arguments)]
pub(crate) fn handle(
    st: &mut FeedsState,
    feeds_on: bool,
    slugs: &[String],
    method: &Method,
    path: &str,
    query: &str,
    headers: &HeaderMap,
    body: &Bytes,
) -> Response<Body> {
    let qs: Map<String, Value> = form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .map(|(k, v)| (k, Value::String(v)))
        .collect();
    let is_json_post = *method == Method::POST && path != "/api/feeds/files";
    let params: Map<String, Value> = if is_json_post {
        match serde_json::from_slice::<Value>(body) {
            Ok(Value::Object(o)) => o,
            _ => {
                return resp(
                    StatusCode::BAD_REQUEST,
                    json!({"code": "feed_malformed", "detail": "the request body must be a JSON object"}),
                )
            }
        }
    } else {
        qs
    };
    let idem = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    st.requests.push(FeedRequestRecord {
        method: method.to_string(),
        path: path.to_string(),
        params: Value::Object(params.clone()),
        idempotency_key: idem.clone(),
    });

    if path == "/api/push" {
        return match push(st, slugs, method, &params) {
            Ok(v) => resp(StatusCode::OK, v),
            Err((c, v)) => resp(c, v),
        };
    }
    if !feeds_on {
        return resp(StatusCode::NOT_FOUND, json!({"detail": "not found"}));
    }
    // A known route with a wrong method: 405 with `Allow`, before any other check, as the
    // hub's router.
    if let Some(allow) = allowed_methods(path) {
        let ok = allow.split(", ").any(|m| m == method.as_str() || (m == "GET" && *method == Method::HEAD));
        if !ok {
            let mut r = resp(
                StatusCode::METHOD_NOT_ALLOWED,
                json!({"code": "method_not_allowed", "detail": format!("use {allow}")}),
            );
            r.headers_mut().insert(header::ALLOW, HeaderValue::from_static(allow));
            return r;
        }
    }
    let out = (|| -> Result<Response<Body>, Refusal> {
        let me = caller(slugs, s(&params, "slug"))?;
        match s(&params, "hub_id") {
            None => return Err(invalid("hub_id is required")),
            Some(h) if h != st.hub_id => return Err(conflict("hub", "this is a different hub")),
            _ => {}
        }
        let mut p = params.clone();
        p.remove("hub_id");
        p.remove("slug");
        if path == "/api/feeds/body" {
            return body_download(st, &p, headers);
        }
        if let Some(id) = path.strip_prefix("/api/feeds/files/") {
            return download(st, &me, id, &p, headers);
        }
        let v = match (method.clone(), path) {
            (Method::GET, "/api/feeds") => list(st, &me, &p)?,
            (Method::GET, "/api/feeds/resolve") => resolve(st, &me, &p)?,
            (Method::POST, "/api/feeds/name") => set_name(st, &me, &p)?,
            (Method::POST, "/api/feeds/send") => send(st, &me, &p)?,
            (Method::POST, "/api/feeds/read") => read(st, &me, &p, idem.as_deref())?,
            (Method::GET, "/api/feeds/subscribers") => subscribers(st, &p)?,
            (Method::POST, "/api/feeds/subscribe") => subscribe(st, &me, &p, idem.as_deref())?,
            (Method::POST, "/api/feeds/state") => set_state(st, &me, &p)?,
            (Method::POST, "/api/feeds/delivery") => delivery(st, &me, &p)?,
            (Method::POST, "/api/feeds/mark_read") => mark_read(st, &me, &p)?,
            (Method::GET, "/api/feeds/read_state") => read_state(st, &me, &p)?,
            (Method::POST, "/api/feeds/remove") => remove(st, &me, &p)?,
            (Method::POST, "/api/feeds/reactions") => react(st, &me, &p)?,
            (Method::POST, "/api/feeds/files") => upload(st, &me, &p, body)?,
            (Method::GET, "/api/feeds/picture") => picture(st, &p)?,
            (Method::POST, "/api/feeds/picture") => set_picture(st, &me, &p)?,
            _ => return Err(err(StatusCode::NOT_FOUND, "feed_not_found", "no such feed route")),
        };
        Ok(resp(StatusCode::OK, v))
    })();
    match out {
        Ok(r) => r,
        Err((c, v)) => resp(c, v),
    }
}

fn feed_of(st: &FeedsState, p: &Map<String, Value>) -> Result<String, Refusal> {
    let id = s(p, "feed_id").ok_or_else(|| invalid("feed_id is required"))?;
    if !crate::types::valid_feed_id(id) {
        return Err(invalid("invalid feed_id"));
    }
    if !st.boards.contains_key(id) {
        return Err(not_found("no such feed"));
    }
    Ok(id.to_string())
}

fn limit_of(st: &FeedsState, p: &Map<String, Value>, default: u64, min: u64) -> Result<usize, Refusal> {
    let max = st.max_feed_history.unwrap_or(256) as u64;
    let l = u(p, "limit")?.unwrap_or(default.min(max));
    if l < min || l > max {
        return Err(invalid("limit out of range"));
    }
    Ok(l as usize)
}

fn list(st: &FeedsState, me: &str, p: &Map<String, Value>) -> Result<Value, Refusal> {
    let q = s(p, "q").map(str::to_lowercase);
    let mine = b(p, "mine");
    let limit = u(p, "limit")?.unwrap_or(50);
    if limit == 0 || limit > 100 {
        return Err(invalid("limit out of range"));
    }
    let after = match s(p, "cursor") {
        Some(c) => Some(c.strip_prefix('L').ok_or_else(|| invalid("malformed cursor"))?.to_string()),
        None => None,
    };
    let mut items = Vec::new();
    let mut next = None;
    for (id, board) in &st.boards {
        if after.as_deref().is_some_and(|a| id.as_str() <= a) {
            continue;
        }
        if let Some(q) = &q {
            let named = board.name.as_deref().is_some_and(|n| n.to_lowercase().starts_with(q.as_str()));
            if !id.starts_with(q.as_str()) && !named {
                continue;
            }
        }
        if mine {
            let a = st.account_view(me, id);
            if !(a.listed || a.subscribed) {
                continue;
            }
        }
        if items.len() as u64 == limit {
            next = items.last().and_then(|v: &Value| v["id"].as_str()).map(|s| format!("L{s}"));
            break;
        }
        items.push(st.feed_json(me, id));
    }
    Ok(json!({"items": items, "next": next}))
}

fn resolve(st: &FeedsState, me: &str, p: &Map<String, Value>) -> Result<Value, Refusal> {
    let feed = feed_of(st, p)?;
    let changes = st.boards[&feed].change_seq;
    Ok(json!({
        "feed": st.feed_json(me, &feed),
        "head": st.head(&feed).to_string(),
        "changes": format!("M{changes}"),
        "now": now_str(),
    }))
}

fn set_name(st: &mut FeedsState, me: &str, p: &Map<String, Value>) -> Result<Value, Refusal> {
    let op = op_of(p)?;
    let args = args_without_op(p);
    if let Some(r) = st.replay(me, "name", &op, &args) {
        return r;
    }
    let feed = feed_of(st, p)?;
    let name = match p.get("name") {
        Some(Value::Null) => None,
        Some(Value::String(n)) => {
            let t = n.trim();
            if t.is_empty() || t.chars().count() > 48 || t.chars().any(char::is_control) {
                return Err(invalid("invalid display name"));
            }
            Some(t.to_string())
        }
        _ => return Err(invalid("name must be a string or null")),
    };
    let at = now_str();
    let board = st.boards.get_mut(&feed).expect("checked");
    board.name = name.clone();
    board.name_at = Some(at.clone());
    board.name_by = Some(me.to_string());
    st.log_change(&feed, json!({"type": "name", "at": at}), "dirty");
    let out = json!({"feed_id": feed, "name": name, "by": me, "at": at, "duplicate": false});
    st.keep(me, "name", &op, args, &out);
    Ok(out)
}

fn send(st: &mut FeedsState, me: &str, p: &Map<String, Value>) -> Result<Value, Refusal> {
    let op = op_of(p)?;
    let args = args_without_op(p);
    if let Some(r) = st.replay(me, "send", &op, &args) {
        return r;
    }
    let feed = s(p, "feed_id").ok_or_else(|| invalid("feed_id is required"))?.to_string();
    if !crate::types::valid_feed_id(&feed) {
        return Err(invalid("invalid feed_id"));
    }
    let create = b(p, "create_if_missing");
    let exists = st.boards.contains_key(&feed);
    if !exists && !create {
        return Err(not_found("no such feed"));
    }
    let body = match (s(p, "body"), s(p, "body_part")) {
        (Some(_), Some(_)) => return Err(invalid("body and body_part are exclusive")),
        (Some(t), None) => Some(t.to_string()),
        (None, Some(part)) => {
            let f = st.files.get(part).filter(|f| f.owner == me && f.feed_id == feed && !f.bound);
            let f = f.ok_or_else(|| conflict("upload", "body_part is not a staged upload for this feed"))?;
            Some(String::from_utf8(f.data.clone()).map_err(|_| invalid("body_part is not UTF-8"))?)
        }
        (None, None) => None,
    };
    let files: Vec<String> = match p.get("files") {
        None => Vec::new(),
        Some(Value::Array(a)) => a.iter().filter_map(Value::as_str).map(str::to_string).collect(),
        _ => return Err(invalid("files must be an array")),
    };
    if body.is_none() && files.is_empty() {
        return Err(invalid("a post needs a body or a file"));
    }
    if files.len() > 10 {
        return Err(invalid("at most 10 files"));
    }
    for f in &files {
        let ok = st.files.get(f).is_some_and(|x| x.owner == me && x.feed_id == feed && !x.bound);
        if !ok {
            return Err(conflict("upload", "a file is not a staged upload for this feed"));
        }
    }
    let reply_to = s(p, "reply_to").map(str::to_string);
    if let Some(r) = &reply_to {
        let seq = r.strip_prefix('p').and_then(|n| n.parse::<u64>().ok());
        let ok = exists
            && seq.is_some_and(|n| st.visible(&feed).iter().any(|x| x.seq == n));
        if !ok {
            return Err(not_found("the parent post is not visible"));
        }
    }
    let return_unread = match p.get("return_unread") {
        None => false,
        Some(Value::Bool(v)) => *v,
        _ => return Err(invalid("return_unread must be a boolean")),
    };
    if !exists {
        let mut board = Board::default();
        if let Some(n) = s(p, "name") {
            board.name = Some(n.to_string());
            board.name_at = Some(now_str());
            board.name_by = Some(me.to_string());
        }
        st.boards.insert(feed.clone(), board);
    }
    if let Some(part) = s(p, "body_part") {
        if let Some(f) = st.files.get_mut(part) {
            f.bound = true;
        }
    }
    for f in &files {
        if let Some(x) = st.files.get_mut(f) {
            x.bound = true;
        }
    }
    let subscribed = st.account_view(me, &feed).subscribed;
    let seq = st.head(&feed) + 1;
    let at = now_str();
    let post = Post {
        seq,
        from: me.to_string(),
        author_ref: author_ref(me),
        at: at.clone(),
        body,
        reply_to,
        files,
        reactions: Vec::new(),
        removed: false,
        references: BTreeSet::new(),
    };
    st.boards.get_mut(&feed).expect("exists").posts.push(post.clone());
    let pj = st.post_json(&feed, &post, None, false, None);
    st.log_change(&feed, json!({"type": "post", "post": pj}), "dirty");
    let mut out = json!({
        "feed_id": feed, "post_id": format!("p{seq}"), "seq": seq.to_string(),
        "at": at, "created": !exists, "duplicate": false,
    });
    if !subscribed {
        let unread: Vec<Post> = st
            .visible(&feed)
            .into_iter()
            .filter(|x| x.seq < seq && st.is_unread(me, &feed, x))
            .collect();
        if return_unread {
            let cap = st.max_feed_history.unwrap_or(256) as usize;
            let skip = unread.len().saturating_sub(cap);
            let chosen = &unread[skip..];
            let posts: Vec<Value> = chosen.iter().map(|x| st.post_json(&feed, x, Some(false), true, Some(me))).collect();
            let more = match chosen.first() {
                Some(first) => st.visible(&feed).iter().filter(|x| x.seq < first.seq).count(),
                None => 0,
            };
            if !chosen.is_empty() {
                let a = st.account(me, &feed);
                for x in chosen {
                    a.read.insert(x.seq);
                }
                a.read_rev += 1;
            }
            out["posts"] = json!(posts);
            out["more_unread"] = json!(skip);
            out["more"] = json!(more);
        } else {
            out["unread"] = json!(unread.len());
        }
    }
    st.keep(me, "send", &op, args, &out);
    Ok(out)
}

fn cursor_boundary(st: &FeedsState, feed: &str, c: &str) -> Result<u64, Refusal> {
    let bad = || invalid("malformed cursor");
    let (kind, n) = c.split_at(1.min(c.len()));
    let n: u64 = n.parse().map_err(|_| bad())?;
    let boundary = match kind {
        "B" => n,
        "U" => n + 1,
        _ => return Err(bad()),
    };
    if boundary > st.head(feed) + 1 {
        return Err(bad());
    }
    Ok(boundary)
}

fn read(st: &mut FeedsState, me: &str, p: &Map<String, Value>, idem: Option<&str>) -> Result<Value, Refusal> {
    idem.ok_or_else(|| invalid("Idempotency-Key is required"))?;
    for k in p.keys() {
        if !matches!(k.as_str(), "feed_id" | "cursor" | "unread_only" | "limit") {
            return Err(invalid(&format!("unexpected key {k}")));
        }
    }
    let args = Value::Object(p.clone());
    if let Some(key) = idem {
        if let Some(r) = st.replay(me, "read", key, &args) {
            return r;
        }
    }
    let feed = feed_of(st, p)?;
    let unread_only = match p.get("unread_only") {
        None => false,
        Some(Value::Bool(v)) => *v,
        _ => return Err(invalid("unread_only must be a boolean")),
    };
    let limit = limit_of(st, p, 32, 1)?;
    let (boundary, positioned) = match s(p, "cursor") {
        Some(c) => (cursor_boundary(st, &feed, c)?, true),
        None => (st.head(&feed) + 1, false),
    };
    let out = st.page(me, &feed, boundary, positioned, unread_only, limit, true);
    if let Some(key) = idem {
        st.keep(me, "read", key, args, &out);
    }
    Ok(out)
}

fn subscribers(st: &FeedsState, p: &Map<String, Value>) -> Result<Value, Refusal> {
    let feed = feed_of(st, p)?;
    let limit = u(p, "limit")?.unwrap_or(50);
    if limit == 0 || limit > 100 {
        return Err(invalid("limit out of range"));
    }
    let mut subs: Vec<String> = st
        .accounts
        .iter()
        .filter(|((_, f), a)| *f == feed && a.subscribed)
        .map(|((s, _), _)| s.clone())
        .collect();
    subs.sort();
    let count = subs.len();
    let start = match s(p, "cursor") {
        Some(c) => c.strip_prefix('F').and_then(|n| n.parse::<usize>().ok()).ok_or_else(|| invalid("malformed cursor"))?,
        None => 0,
    };
    let page: Vec<Value> = subs
        .iter()
        .skip(start)
        .take(limit as usize)
        .map(|s| json!({"from": s, "author_ref": author_ref(s)}))
        .collect();
    let end = start + page.len();
    let next = if end < count { Some(format!("F{end}")) } else { None };
    Ok(json!({"items": page, "count": count, "next": next}))
}

fn subscribe(st: &mut FeedsState, me: &str, p: &Map<String, Value>, idem: Option<&str>) -> Result<Value, Refusal> {
    idem.ok_or_else(|| invalid("Idempotency-Key is required"))?;
    for k in p.keys() {
        if !matches!(k.as_str(), "feed_id" | "unread_only" | "limit") {
            return Err(invalid(&format!("unexpected key {k}")));
        }
    }
    let args = Value::Object(p.clone());
    if let Some(key) = idem {
        if let Some(r) = st.replay(me, "subscribe", key, &args) {
            return r;
        }
    }
    let feed = feed_of(st, p)?;
    let unread_only = match p.get("unread_only") {
        None => true,
        Some(Value::Bool(v)) => *v,
        _ => return Err(invalid("unread_only must be a boolean")),
    };
    let limit = limit_of(st, p, 32, 0)?;
    let head = st.head(&feed);
    let changes = st.boards[&feed].change_seq;
    {
        let a = st.account(me, &feed);
        if !a.subscribed {
            a.subscribed = true;
            a.rev += 1;
            a.sub_rev = a.rev;
            a.start = Some(head);
            a.change_start = changes;
            // 5b: a new subscription always starts with every post
            a.references_only = false;
        }
        a.listed = true;
    }
    st.state_news(me, &feed);
    let out = if limit == 0 {
        let visible = st.visible(&feed);
        let more = visible.len() as u64;
        let more_unread = visible.iter().filter(|x| st.is_unread(me, &feed, x)).count() as u64;
        let mut o = json!({"posts": [], "more": more, "more_unread": more_unread});
        if more > 0 || (unread_only && more_unread > 0) {
            o["before_cursor"] = json!(format!("B{}", head + 1));
        }
        o
    } else {
        st.page(me, &feed, head + 1, false, unread_only, limit, false)
    };
    if let Some(key) = idem {
        st.keep(me, "subscribe", key, args, &out);
    }
    Ok(out)
}

fn set_state(st: &mut FeedsState, me: &str, p: &Map<String, Value>) -> Result<Value, Refusal> {
    let op = op_of(p)?;
    let args = args_without_op(p);
    if let Some(r) = st.replay(me, "state", &op, &args) {
        return r;
    }
    let feed = feed_of(st, p)?;
    let mode = s(p, "mode");
    if mode.is_some_and(|m| m != "off") {
        return Err(invalid("subscribe with /api/feeds/subscribe"));
    }
    let listed = match p.get("listed") {
        None => None,
        Some(Value::Bool(v)) => Some(*v),
        _ => return Err(invalid("listed must be a boolean")),
    };
    // 5b addendum section 4
    let references_only = match p.get("references_only") {
        None => None,
        Some(Value::Bool(v)) => Some(*v),
        _ => return Err(invalid("references_only must be a boolean")),
    };
    if mode.is_none() && listed.is_none() && references_only.is_none() {
        return Err(invalid("mode, listed or references_only is required"));
    }
    let Some(if_rev) = dec(p, "if_rev")? else {
        return Err(invalid("if_rev is required (K28)"));
    };
    let a = st.account(me, &feed);
    if if_rev != a.rev {
        return Err((
            StatusCode::CONFLICT,
            json!({"code": "feed_conflict", "reason": "revision", "rev": a.rev.to_string(), "detail": "stale revision"}),
        ));
    }
    if listed == Some(false) && mode != Some("off") && a.subscribed {
        return Err(invalid("listed false only for an account that ends up off (K28)"));
    }
    let ends_subscribed = a.subscribed && mode != Some("off");
    if references_only == Some(true) && !ends_subscribed {
        return Err(invalid("references_only true only for an account that ends up subscribed"));
    }
    let ended = mode == Some("off") && a.subscribed;
    // K49: a call that leaves the subscription and the listing as they were keeps `rev`
    // and sends no `state` hint.
    let changed = ended || listed.is_some_and(|l| l != a.listed);
    // 5b: the flag never moves `rev`; a change of it alone still sends the hint. Ending
    // the subscription clears it; `false` while off changes nothing.
    let new_flag = if ends_subscribed { references_only.unwrap_or(a.references_only) } else { false };
    let flag_changed = new_flag != a.references_only;
    if mode == Some("off") {
        a.subscribed = false;
        a.start = None;
    }
    if let Some(l) = listed {
        a.listed = l;
    }
    a.references_only = new_flag;
    if changed {
        a.rev += 1;
    }
    let out = json!({
        "feed_id": feed,
        "mode": if a.subscribed { "subscribe" } else { "off" },
        "listed": a.listed,
        "rev": a.rev.to_string(),
        "references_only": a.references_only,
        "duplicate": false,
    });
    if ended {
        st.drop_dirty_news(me, &feed);
    }
    if changed || flag_changed {
        st.state_news(me, &feed);
    }
    st.keep(me, "state", &op, args, &out);
    Ok(out)
}

fn delivery(st: &mut FeedsState, me: &str, p: &Map<String, Value>) -> Result<Value, Refusal> {
    let feed = feed_of(st, p)?;
    let a = st.account_view(me, &feed);
    let rev = dec(p, "rev")?.ok_or_else(|| invalid("rev is required"))?;
    if !a.subscribed || rev < a.sub_rev || rev > a.rev {
        return Err((
            StatusCode::CONFLICT,
            json!({"code": "feed_conflict", "reason": "revision", "rev": a.rev.to_string(), "detail": "stale subscription"}),
        ));
    }
    let limit = u(p, "limit")?.unwrap_or(50);
    if limit == 0 || limit > 100 {
        return Err(invalid("limit out of range"));
    }
    let from = match s(p, "cursor") {
        Some("") => a.change_start,
        Some(c) => c
            .strip_prefix('M')
            .and_then(|n| n.parse::<u64>().ok())
            .ok_or_else(|| invalid("malformed cursor"))?,
        None => return Err(invalid("cursor is required")),
    };
    let board = &st.boards[&feed];
    let pending: Vec<&(u64, String, Value)> = board.changes.iter().filter(|(q, _, _)| *q > from).collect();
    let page = &pending[..pending.len().min(limit as usize)];
    let more = pending.len() > page.len();
    let end = if more { page.last().map(|(q, _, _)| *q).unwrap_or(from) } else { board.change_seq.max(from) };
    let mut changes: Vec<Value> = page.iter().map(|(_, _, c)| c.clone()).collect();
    for c in &mut changes {
        if c["type"] == "reactions" {
            let id = c["post_id"].as_str().map(str::to_string);
            if let Ok(i) = post_index(st, &feed, id.as_deref()) {
                let post = st.boards[&feed].posts[i].clone();
                c["reactions"] = st.post_json(&feed, &post, None, true, None)["reactions"].clone();
            }
        }
        if c["type"] == "post" {
            if let Some(seq) = c["post"]["seq"].as_str().and_then(|n| n.parse::<u64>().ok()) {
                if let Some(post) = st.boards[&feed].posts.iter().find(|x| x.seq == seq).cloned() {
                    let read = !st.is_unread(me, &feed, &post);
                    c["post"] = st.post_json(&feed, &post, Some(read), true, Some(me));
                }
            }
        }
    }
    Ok(json!({
        "changes": changes,
        "cursor": format!("M{end}"),
        "more": more,
        "reset": false,
        "truncated": false,
    }))
}

fn mark_read(st: &mut FeedsState, me: &str, p: &Map<String, Value>) -> Result<Value, Refusal> {
    let op = op_of(p)?;
    let args = args_without_op(p);
    if let Some(r) = st.replay(me, "mark_read", &op, &args) {
        return r;
    }
    let feed = feed_of(st, p)?;
    // K46: an id the caller can't see (withdrawn, expired, hidden, or no post of this
    // feed) is skipped; ids alone that mark nothing are 404 (checked below).
    let mut ids_given = false;
    let ids: Vec<u64> = match p.get("ids") {
        None => Vec::new(),
        Some(Value::Array(a)) => {
            if a.is_empty() || a.len() > 100 {
                return Err(invalid("ids takes 1 to 100 ids"));
            }
            ids_given = true;
            let mut out = Vec::new();
            for v in a {
                let n = v
                    .as_str()
                    .and_then(|s| s.strip_prefix('p'))
                    .and_then(|n| n.parse::<u64>().ok())
                    .filter(|n| st.visible(&feed).iter().any(|x| x.seq == *n));
                out.extend(n);
            }
            out
        }
        _ => return Err(invalid("ids must be an array")),
    };
    let through = dec(p, "through")?;
    if through.is_some_and(|t| t > st.head(&feed)) {
        return Err(invalid("through is beyond the head"));
    }
    let inspected = b(p, "inspected");
    if ids.is_empty() && through.is_none() && !inspected {
        if ids_given {
            return Err(not_found("none of these posts is visible"));
        }
        return Err(invalid("nothing to mark"));
    }
    let visible: Vec<u64> = st.visible(&feed).iter().map(|x| x.seq).collect();
    let a = st.account(me, &feed);
    let mut marked: Vec<u64> = ids.clone();
    if let Some(t) = through {
        marked.extend(visible.iter().copied().filter(|n| *n <= t));
    }
    for n in &marked {
        a.read.insert(*n);
    }
    a.read_rev += 1;
    if inspected {
        a.last_inspected_at = Some(now_str());
        let prev = a
            .last_seen_post
            .as_deref()
            .and_then(|x| x.strip_prefix('p'))
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or(0);
        let top = marked.iter().copied().max().unwrap_or(0).max(prev);
        if top > 0 {
            a.last_seen_post = Some(format!("p{top}"));
        }
    }
    let out = json!({
        "feed_id": feed,
        "read_rev": a.read_rev.to_string(),
        "last_inspected_at": a.last_inspected_at,
        "last_seen_post": a.last_seen_post,
        "duplicate": false,
    });
    st.state_news(me, &feed);
    st.keep(me, "mark_read", &op, args, &out);
    Ok(out)
}

fn read_state(st: &FeedsState, me: &str, p: &Map<String, Value>) -> Result<Value, Refusal> {
    let feed = feed_of(st, p)?;
    let limit = u(p, "limit")?.unwrap_or(50);
    if limit == 0 || limit > 100 {
        return Err(invalid("limit out of range"));
    }
    let a = st.account_view(me, &feed);
    let mut through = 0u64;
    while a.read.contains(&(through + 1)) {
        through += 1;
    }
    let mut runs: Vec<(u64, u64)> = Vec::new();
    for n in a.read.iter().copied().filter(|n| *n > through) {
        match runs.last_mut() {
            Some(r) if r.1 + 1 == n => r.1 = n,
            _ => runs.push((n, n)),
        }
    }
    let after = match s(p, "after") {
        None => 0,
        Some(c) => {
            let (rev, end) = c
                .strip_prefix('R')
                .and_then(|x| x.split_once('-'))
                .and_then(|(r, e)| Some((r.parse::<u64>().ok()?, e.parse::<u64>().ok()?)))
                .ok_or_else(|| invalid("malformed cursor"))?;
            if rev != a.read_rev {
                return Err((
                    StatusCode::CONFLICT,
                    json!({"code": "feed_conflict", "reason": "revision", "rev": a.read_rev.to_string(), "detail": "the read marks changed between pages"}),
                ));
            }
            end
        }
    };
    let page: Vec<(u64, u64)> = runs.iter().copied().filter(|r| r.0 > after).take(limit as usize).collect();
    let next = match page.last() {
        Some(last) if runs.iter().any(|r| r.0 > last.1) => Some(format!("R{}-{}", a.read_rev, last.1)),
        _ => None,
    };
    let runs: Vec<Value> = page.iter().map(|(f, l)| json!([f.to_string(), l.to_string()])).collect();
    Ok(json!({"read_rev": a.read_rev.to_string(), "read_through": through.to_string(), "runs": runs, "next": next}))
}

fn post_index(st: &FeedsState, feed: &str, post_id: Option<&str>) -> Result<usize, Refusal> {
    let seq = post_id
        .and_then(|x| x.strip_prefix('p'))
        .and_then(|n| n.parse::<u64>().ok())
        .ok_or_else(|| not_found("no such post"))?;
    let board = &st.boards[feed];
    board
        .posts
        .iter()
        .position(|x| x.seq == seq && !x.removed)
        .ok_or_else(|| not_found("no such post"))
}

fn remove(st: &mut FeedsState, me: &str, p: &Map<String, Value>) -> Result<Value, Refusal> {
    let op = op_of(p)?;
    let args = args_without_op(p);
    if let Some(r) = st.replay(me, "remove", &op, &args) {
        return r;
    }
    let feed = feed_of(st, p)?;
    let i = post_index(st, &feed, s(p, "post_id"))?;
    let board = st.boards.get_mut(&feed).expect("checked");
    if board.posts[i].from != me {
        return Err(not_found("no such post of yours"));
    }
    board.posts[i].removed = true;
    let seq = board.posts[i].seq;
    st.log_change(
        &feed,
        json!({"type": "removed", "post": {"id": format!("p{seq}"), "feed_id": feed, "seq": seq.to_string(), "removed": true}}),
        "dirty",
    );
    let out = json!({"feed_id": feed, "post_id": format!("p{seq}"), "removed": true, "duplicate": false});
    st.keep(me, "remove", &op, args, &out);
    Ok(out)
}

fn react(st: &mut FeedsState, me: &str, p: &Map<String, Value>) -> Result<Value, Refusal> {
    let op = op_of(p)?;
    let args = args_without_op(p);
    if let Some(r) = st.replay(me, "react", &op, &args) {
        return r;
    }
    let feed = feed_of(st, p)?;
    let i = post_index(st, &feed, s(p, "post_id"))?;
    let emoji = s(p, "emoji").filter(|e| !e.is_empty()).ok_or_else(|| invalid("invalid emoji"))?.to_string();
    let add = match s(p, "action") {
        Some("add") => true,
        Some("remove") => false,
        _ => return Err(invalid("action must be add or remove")),
    };
    let board = st.boards.get_mut(&feed).expect("checked");
    let post = &mut board.posts[i];
    let pos = post.reactions.iter().position(|(e, _)| *e == emoji);
    let changed = match (add, pos) {
        (true, Some(k)) => {
            let who = &mut post.reactions[k].1;
            if who.iter().any(|w| w == me) {
                false
            } else {
                who.push(me.to_string());
                true
            }
        }
        (true, None) => {
            post.reactions.push((emoji.clone(), vec![me.to_string()]));
            true
        }
        (false, Some(k)) => {
            let who = &mut post.reactions[k].1;
            let before = who.len();
            who.retain(|w| w != me);
            who.len() != before
        }
        (false, None) => false,
    };
    let seq = post.seq;
    let post = post.clone();
    if changed {
        st.log_change(&feed, json!({"type": "reactions", "post_id": format!("p{seq}")}), "dirty");
    }
    let pj = st.post_json(&feed, &post, None, false, None);
    let out = json!({"post_id": format!("p{seq}"), "changed": changed, "reactions": pj["reactions"], "duplicate": false});
    st.keep(me, "react", &op, args, &out);
    Ok(out)
}

fn upload(st: &mut FeedsState, me: &str, p: &Map<String, Value>, body: &Bytes) -> Result<Value, Refusal> {
    let op = op_of(p)?;
    let args = args_without_op(p);
    if let Some(r) = st.replay(me, "upload", &op, &args) {
        return r;
    }
    let feed = s(p, "feed_id").ok_or_else(|| invalid("feed_id is required"))?.to_string();
    if !crate::types::valid_feed_id(&feed) {
        return Err(invalid("invalid feed_id"));
    }
    if !st.boards.contains_key(&feed) && !b(p, "create_if_missing") {
        return Err(not_found("no such feed"));
    }
    let name = s(p, "name").filter(|n| !n.is_empty()).ok_or_else(|| invalid("name is required"))?;
    let bytes = dec(p, "bytes")?.ok_or_else(|| invalid("bytes is required"))?;
    let sha = s(p, "sha256").ok_or_else(|| invalid("sha256 is required"))?;
    if bytes != body.len() as u64 {
        return Err(invalid("the body length differs from bytes"));
    }
    if hex::encode(Sha256::digest(body)) != sha {
        return Err(invalid("the body digest differs from sha256"));
    }
    st.next_file += 1;
    let id = format!("f{}", st.next_file);
    let mime = s(p, "mime").unwrap_or("application/octet-stream").to_string();
    st.files.insert(
        id.clone(),
        StoredFile {
            id: id.clone(),
            owner: me.to_string(),
            feed_id: feed,
            name: name.to_string(),
            mime: mime.clone(),
            data: body.to_vec(),
            sha256: sha.to_string(),
            bound: false,
        },
    );
    let out = json!({
        "file": {"id": id, "name": name, "bytes": bytes.to_string(), "mime": mime, "sha256": sha},
        "expires_at": "2099-01-01T00:00:00.000Z",
        "duplicate": false,
    });
    st.keep(me, "upload", &op, args, &out);
    Ok(out)
}

fn download(
    st: &mut FeedsState,
    _me: &str,
    id: &str,
    p: &Map<String, Value>,
    headers: &HeaderMap,
) -> Result<Response<Body>, Refusal> {
    let feed = feed_of(st, p)?;
    let i = post_index(st, &feed, s(p, "post_id"))?;
    if !st.boards[&feed].posts[i].files.iter().any(|f| f == id) {
        return Err(not_found("no such file on this post"));
    }
    let f = st.files.get(id).ok_or_else(|| not_found("no such file"))?;
    ranged(&f.data, &f.sha256, headers, "application/octet-stream")
}

fn body_download(st: &FeedsState, p: &Map<String, Value>, headers: &HeaderMap) -> Result<Response<Body>, Refusal> {
    let feed = feed_of(st, p)?;
    let i = post_index(st, &feed, s(p, "post_id"))?;
    let text = st.boards[&feed].posts[i].body.clone().unwrap_or_default().into_bytes();
    let sha = hex::encode(Sha256::digest(&text));
    ranged(&text, &sha, headers, "text/plain; charset=utf-8")
}

fn ranged(data: &[u8], sha256: &str, headers: &HeaderMap, mime: &'static str) -> Result<Response<Body>, Refusal> {
    let total = data.len() as u64;
    let start = match headers.get("range").and_then(|v| v.to_str().ok()) {
        None => None,
        Some(r) => {
            let n = r
                .strip_prefix("bytes=")
                .and_then(|x| x.strip_suffix('-'))
                .and_then(|x| x.parse::<u64>().ok());
            match n {
                Some(n) if n < total => Some(n),
                _ => return Err(err(StatusCode::RANGE_NOT_SATISFIABLE, "feed_range", "invalid range")),
            }
        }
    };
    let from = start.unwrap_or(0) as usize;
    let mut r = Response::new(Body::from(data[from..].to_vec()));
    *r.status_mut() = if start.is_some() { StatusCode::PARTIAL_CONTENT } else { StatusCode::OK };
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
    h.insert("x-content-type-options", HeaderValue::from_static("nosniff"));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    h.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_static("attachment"),
    );
    h.insert("x-feed-file-size", HeaderValue::from_str(&total.to_string()).expect("ascii"));
    h.insert("x-feed-file-sha256", HeaderValue::from_str(sha256).expect("ascii"));
    if let Some(n) = start {
        h.insert(
            header::CONTENT_RANGE,
            HeaderValue::from_str(&format!("bytes {n}-{}/{total}", total - 1)).expect("ascii"),
        );
    }
    Ok(r)
}

fn picture_json(pic: Option<&Picture>) -> Value {
    use base64::Engine as _;
    match pic {
        None => json!({"revision": null, "by": null, "at": null, "sha256": null, "width": 0, "height": 0, "bytes": "0", "data": null}),
        Some(p) => match &p.data {
            None => json!({"revision": p.revision, "by": p.by, "at": p.at, "sha256": null, "width": 0, "height": 0, "bytes": "0", "data": null}),
            Some(d) => {
                let (w, h) = png_size(d);
                json!({
                    "revision": p.revision, "by": p.by, "at": p.at,
                    "sha256": hex::encode(Sha256::digest(d)),
                    "width": w, "height": h, "bytes": d.len().to_string(),
                    "data": base64::engine::general_purpose::STANDARD.encode(d),
                })
            }
        },
    }
}

fn png_size(d: &[u8]) -> (u32, u32) {
    if d.len() >= 24 && &d[..8] == b"\x89PNG\r\n\x1a\n" {
        let w = u32::from_be_bytes([d[16], d[17], d[18], d[19]]);
        let h = u32::from_be_bytes([d[20], d[21], d[22], d[23]]);
        (w, h)
    } else {
        (0, 0)
    }
}

fn picture(st: &FeedsState, p: &Map<String, Value>) -> Result<Value, Refusal> {
    let feed = feed_of(st, p)?;
    Ok(picture_json(st.boards[&feed].picture.as_ref()))
}

fn set_picture(st: &mut FeedsState, me: &str, p: &Map<String, Value>) -> Result<Value, Refusal> {
    use base64::Engine as _;
    let op = op_of(p)?;
    let args = args_without_op(p);
    if let Some(r) = st.replay(me, "picture", &op, &args) {
        return r;
    }
    let feed = feed_of(st, p)?;
    let data = match p.get("data") {
        Some(Value::Null) => None,
        Some(Value::String(d)) => {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(d)
                .map_err(|_| invalid("data must be standard base64"))?;
            if bytes.len() > 262_144 {
                return Err(err(StatusCode::PAYLOAD_TOO_LARGE, "feed_too_large", "picture too large"));
            }
            // K51: what the hub's picture validator accepts, by the crate's own exact check
            // (square, at most 512 on a side, 8-bit RGB or RGBA, IHDR/IDAT/IEND only).
            let probe = format!("{:020}-{}", 1, "0".repeat(32));
            crate::types::profile::PictureRecord::from_png(probe, &bytes)
                .map_err(|_| invalid("invalid picture; use a bounded static normalized PNG"))?;
            Some(bytes)
        }
        _ => return Err(invalid("data must be a string or null")),
    };
    st.next_pic += 1;
    let revision = format!("{:020}-{}", st.next_pic, &hex::encode(Sha256::digest(format!("{feed}{}", st.next_pic)))[..32]);
    let at = now_str();
    st.boards.get_mut(&feed).expect("checked").picture = Some(Picture {
        revision: revision.clone(),
        by: me.to_string(),
        at: at.clone(),
        data,
    });
    st.log_change(&feed, json!({"type": "picture", "revision": revision, "at": at}), "dirty");
    let out = json!({"feed_id": feed, "revision": revision, "at": at, "by": me, "duplicate": false});
    st.keep(me, "picture", &op, args, &out);
    Ok(out)
}

fn push(st: &mut FeedsState, slugs: &[String], method: &Method, p: &Map<String, Value>) -> Result<Value, Refusal> {
    let _me = caller(slugs, s(p, "slug"))?;
    if s(p, "device_id").is_none_or(str::is_empty) {
        return Err((StatusCode::UNPROCESSABLE_ENTITY, json!({"detail": "device_id is required (1-64 printable ASCII characters)"})));
    }
    if *method == Method::DELETE {
        return Ok(json!({"registered": false}));
    }
    st.pushes.push(Value::Object(p.clone()));
    Ok(json!({"registered": true}))
}

/// Feed news for one identity since `cursor` (`""` = personal-state snapshot).
pub(crate) fn news(st: &mut FeedsState, slug: &str, cursor: &str) -> Result<Value, Refusal> {
    let log_len = st.news.get(slug).map(Vec::len).unwrap_or(0);
    if cursor.is_empty() {
        let mut changes: Vec<Value> = st
            .accounts
            .iter()
            .filter(|((s, _), a)| s == slug && (a.listed || a.subscribed))
            .map(|((_, f), _)| json!({"feed_id": f, "type": "state"}))
            .collect();
        changes.sort_by(|a, b| a["feed_id"].as_str().cmp(&b["feed_id"].as_str()));
        return Ok(json!({"cursor": format!("N{log_len}"), "changes": changes, "more": false, "reset": false}));
    }
    if std::mem::take(&mut st.news_reset_once) {
        // A6: a stale cursor; the hints of the lost stretch are not repeated.
        return Ok(json!({"cursor": format!("N{log_len}"), "changes": [], "more": false, "reset": true}));
    }
    let from: usize = cursor
        .strip_prefix('N')
        .and_then(|n| n.parse().ok())
        .filter(|n| *n <= log_len)
        .ok_or_else(|| (StatusCode::UNPROCESSABLE_ENTITY, json!({"detail": "invalid feeds cursor"})))?;
    let changes: Vec<Value> = st
        .news
        .get(slug)
        .map(|l| l[from..].iter().filter(|c| !c.is_null()).cloned().collect())
        .unwrap_or_default();
    Ok(json!({"cursor": format!("N{log_len}"), "changes": changes, "more": false, "reset": false}))
}
