//! `POST /api/feeds/delivery`: a subscriber's changes since its cursor
//! (contract A4 "Delivery"; clarifications K4, K5, P4, P5). Piece A2.
//!
//! Request: the selector, required `feed_id`, `rev` and `cursor` (`""`
//! starts at the subscription boundary), optional `limit` (1 to 100, 50 by
//! default). Answer: `{"changes": [...], "cursor", "more", "reset",
//! "truncated"}`. It marks nothing read and writes nothing.
//!
//! A cursor belongs to one subscription (its epoch, K4): a cursor or a
//! `rev` from an earlier subscription is 409, and so is a caller that is not
//! subscribed. The `rev` of a subscription stays the same while it lasts (a
//! `listed` write while subscribed changes nothing), so the current `rev` is
//! the only one accepted.
//!
//! Two cursor forms (opaque to clients):
//! - `M`: live, after change seq `c` of the feed's coalesced change log;
//! - `R`: rebuilding (K5): the empty cursor on a subscription whose log was
//!   compacted past its start replays the retained posts above the boundary
//!   up to the head `t` it captured, page by page, then continues live after
//!   the change head `h` captured at the same moment, so a post committed
//!   during the rebuild comes exactly once (live).
//!
//! `reset: true` only when a live cursor of the current subscription points
//! below the compacted part of the log: start again with `""` at once. The
//! reset page says `more: true` (K40), so a loop that follows `more` goes on.
//!
//! VIEW MODE (`view: true`, feature `feed_view`; feed-view-addendum.md V3):
//! the live pages for any reader of the feed, subscribed or not, from a
//! required live cursor (`resolve`'s `changes` or the last view page's), with
//! no `rev` and no rebuild: a cursor below the log's floor answers
//! `reset: true, more: false, cursor: ""`. The cursor is checked as above
//! (another account's, feed's or subscription epoch's is 409 `scope`). A page
//! that ends with `more: false` carries the cursor `sync`'s `feeds_view`
//! compares with, also when every change on it was filtered out for the
//! reader (`live_page` moves its cursor over them), so a fetched cursor is
//! quiet. Without `view` the call is unchanged.

use std::collections::HashMap;
use std::sync::Arc;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine as _};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::api::{ok, ApiResult, Hub, Req};
use crate::clock;
use crate::db;
use crate::feeds::admission::{self, Account};
use crate::feeds::error::{Conflict, FeedError};
use crate::feeds::limits::{LIST_DEFAULT, LIST_MAX, PAGE_BYTES};
use crate::feeds::posts::{self, PostRow};
use crate::feeds::store::{self, FeedRow};
use crate::feeds::visibility::View;
use crate::feeds::{marks, reactions};

const FIELDS: &[&str] = &["feed_id", "rev", "cursor", "limit", "view"];

// ------------------------------------------------------------- cursors

/// The account and hub an A2 continuation belongs to, as a short token
/// (never the fingerprint itself).
fn owner(hub_id: &str, me: &Account) -> String {
    let mut h = Sha256::new();
    h.update(b"orgtree-feed-a2-owner-v1\0");
    h.update(hub_id.as_bytes());
    h.update(b"\0");
    h.update(me.slug.as_bytes());
    h.update(b"\0");
    h.update(me.fp.as_bytes());
    hex::encode(&h.finalize()[..8])
}

pub(crate) fn encode(kind: char, hub_id: &str, me: &Account, mut v: Map<String, Value>) -> String {
    v.insert("v".into(), json!(1));
    v.insert("o".into(), json!(owner(hub_id, me)));
    format!("{kind}{}", B64.encode(serde_json::to_vec(&Value::Object(v)).unwrap_or_default()))
}

/// The fields of an A2 continuation of one of `kinds`: 422 when it does not
/// decode, 409 `scope` when it is another account's or hub's.
pub(crate) fn decode(raw: &str, kinds: &[char], hub_id: &str, me: &Account) -> Result<(char, Map<String, Value>), FeedError> {
    let bad = || FeedError::invalid("malformed cursor");
    let mut chars = raw.chars();
    let kind = chars.next().ok_or_else(bad)?;
    if !kinds.contains(&kind) || raw.len() > 1024 {
        return Err(bad());
    }
    let bytes = B64.decode(chars.as_str()).map_err(|_| bad())?;
    let m = match serde_json::from_slice::<Value>(&bytes) {
        Ok(Value::Object(m)) if m.get("v") == Some(&json!(1)) => m,
        _ => return Err(bad()),
    };
    if m.get("o").and_then(Value::as_str) != Some(owner(hub_id, me).as_str()) {
        return Err(scope());
    }
    Ok((kind, m))
}

pub(crate) fn scope() -> FeedError {
    FeedError::conflict(Conflict::Scope, "the cursor belongs to another account, feed, subscription or view: start again without it")
}

/// Where a delivery cursor stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pos {
    /// after change seq `c`
    Live { c: i64 },
    /// rebuilding: after post seq `p`, up to head `t`, then live after `h`
    Rebuild { p: i64, t: i64, h: i64 },
}

/// The live delivery cursor after change `c` of `feed` for subscription
/// `epoch` (also `resolve`'s `changes`).
pub fn live_cursor(hub_id: &str, me: &Account, feed: &str, epoch: i64, c: i64) -> String {
    let mut m = Map::new();
    m.insert("f".into(), json!(feed));
    m.insert("e".into(), json!(epoch));
    m.insert("c".into(), json!(c));
    encode('M', hub_id, me, m)
}

fn render(hub_id: &str, me: &Account, feed: &str, epoch: i64, pos: Pos) -> String {
    match pos {
        Pos::Live { c } => live_cursor(hub_id, me, feed, epoch, c),
        Pos::Rebuild { p, t, h } => {
            let mut m = Map::new();
            m.insert("f".into(), json!(feed));
            m.insert("e".into(), json!(epoch));
            m.insert("p".into(), json!(p));
            m.insert("t".into(), json!(t));
            m.insert("h".into(), json!(h));
            encode('R', hub_id, me, m)
        }
    }
}

/// The change seq a live cursor stands after, when it is `me`'s for `feed`
/// and subscription `epoch` (`sync`'s `feeds_view` check); None for anything
/// else (a `scope` entry).
pub(crate) fn live_position(raw: &str, hub_id: &str, me: &Account, feed: &str, epoch: i64) -> Option<i64> {
    match parse(raw, hub_id, me, feed, epoch) {
        Ok(Pos::Live { c }) => Some(c),
        _ => None,
    }
}

fn parse(raw: &str, hub_id: &str, me: &Account, feed: &str, epoch: i64) -> Result<Pos, FeedError> {
    let (kind, m) = decode(raw, &['M', 'R'], hub_id, me)?;
    let num = |k: &str| m.get(k).and_then(Value::as_i64).filter(|n| *n >= 0).ok_or_else(|| FeedError::invalid("malformed cursor"));
    let f = m.get("f").and_then(Value::as_str).ok_or_else(|| FeedError::invalid("malformed cursor"))?;
    let e = num("e")?;
    let pos = if kind == 'M' { Pos::Live { c: num("c")? } } else { Pos::Rebuild { p: num("p")?, t: num("t")?, h: num("h")? } };
    // K4: a cursor of another feed or of an earlier subscription
    if f != feed || e != epoch {
        return Err(scope());
    }
    Ok(pos)
}

// ------------------------------------------------------------- route

/// A view call (`view: true`) goes to `view_delivery`, which is never traced
/// (who views a feed stays unknown, feed_view V4); every other call to
/// `plain`, traced as delivery always was.
pub async fn delivery(hub: &Arc<Hub>, req: &mut Req) -> ApiResult {
    let (me, body) = admission::admit_post(hub, req).await?;
    if body.get("view") == Some(&Value::Bool(true)) {
        return view_delivery(hub, me, &body).await;
    }
    plain(hub, me, body).await
}

/// The unknown keys and the feed id, as delivery checks them.
fn feed_of(body: &Map<String, Value>) -> Result<String, FeedError> {
    if let Some(k) = body.keys().find(|k| !FIELDS.contains(&k.as_str())) {
        return Err(FeedError::invalid(format!("delivery takes only feed_id, rev, cursor and limit, not {k}")));
    }
    match body.get("feed_id") {
        Some(Value::String(s)) if store::valid_slug(s) => Ok(s.clone()),
        _ => Err(FeedError::invalid(store::SLUG_RULE)),
    }
}

#[tracing::instrument(name = "delivery", level = "debug", skip_all, ret(level = "debug"), err(level = "debug", Debug))]
async fn plain(hub: &Arc<Hub>, me: Account, body: Map<String, Value>) -> ApiResult {
    let slug = feed_of(&body)?;
    match body.get("view") {
        None | Some(Value::Bool(false)) => {}
        Some(_) => return Err(FeedError::invalid("view must be a boolean").into()),
    }
    let rev = match body.get("rev") {
        Some(Value::String(r)) if !r.is_empty() && r.len() <= 18 && r.bytes().all(|b| b.is_ascii_digit()) => r.parse::<i64>().map_err(|_| FeedError::invalid("rev must be a decimal string"))?,
        _ => return Err(FeedError::invalid("rev is required (a decimal string, the subscription's Feed.state.rev)").into()),
    };
    let raw = match body.get("cursor") {
        Some(Value::String(c)) => c.clone(),
        _ => return Err(FeedError::invalid("cursor is required (a string; \"\" starts at the subscription boundary)").into()),
    };
    page_limit(&body)?;
    let view = View::of(hub, &me.slug);
    let c = hub.db.get().await?;
    let (feed, state) = store::live_with_state(&c, &slug, &me).await?;
    // K4: only the current subscription, by its rev and its cursor's epoch
    if !state.subscribed {
        return Err(FeedError::conflict(Conflict::Revision, "not subscribed to this feed: subscribe first").with("rev", json!(state.rev.to_string())).into());
    }
    if rev != state.rev {
        return Err(FeedError::conflict(Conflict::Revision, "rev is not the current subscription's").with("rev", json!(state.rev.to_string())).into());
    }
    let start_change: i64 = db::query_one(&c, "SELECT start_change FROM feed_accounts WHERE feed_n = $1 AND slug = $2 AND owner_fp = $3", &[&feed.n, &me.slug, &me.fp])
        .await?
        .get::<_, Option<i64>>(0)
        .unwrap_or(feed.change_seq);
    let start_seq = state.start_seq.unwrap_or(feed.head);
    let pos = if raw.is_empty() {
        if feed.changes_floor > start_change {
            // compacted past the start: rebuild from the retained posts
            Pos::Rebuild { p: start_seq, t: feed.head, h: feed.change_seq }
        } else {
            Pos::Live { c: start_change }
        }
    } else {
        parse(&raw, &hub.hub_id, &me, &feed.slug, state.sub_epoch)?
    };
    let limit = page_limit(&body)?;
    let answer = match pos {
        Pos::Live { c: after } if after < feed.changes_floor => {
            json!({ "changes": [], "cursor": "", "more": true, "reset": true, "truncated": false })
        }
        Pos::Live { c: after } => live_page(&c, hub, &me, &feed, &view, &state, after, limit, None).await?,
        Pos::Rebuild { p, t, h } => rebuild_page(&c, hub, &me, &feed, &view, &state, start_seq, p, t, h, limit).await?,
    };
    drop(c);
    admission::seen(hub, &me).await?;
    ok(answer)
}

/// `limit`: 1 to 100, 50 by default.
fn page_limit(body: &Map<String, Value>) -> Result<i64, FeedError> {
    match body.get("limit") {
        None | Some(Value::Null) => Ok(LIST_DEFAULT),
        Some(Value::Number(n)) if !n.is_f64() => match n.as_i64() {
            Some(l) if (1..=LIST_MAX).contains(&l) => Ok(l),
            _ => Err(FeedError::invalid(format!("limit must be a whole number from 1 to {LIST_MAX}"))),
        },
        Some(_) => Err(FeedError::invalid(format!("limit must be a whole number from 1 to {LIST_MAX}"))),
    }
}

/// `view: true` (V3): the live pages for any reader, from a required live
/// cursor; marks nothing and writes nothing, as delivery. Never traced: no
/// span, return or error of it may name a feed next to its caller (V4).
async fn view_delivery(hub: &Arc<Hub>, me: Account, body: &Map<String, Value>) -> ApiResult {
    let slug = feed_of(body)?;
    if body.get("rev").is_some() {
        return Err(FeedError::invalid("rev is not taken with view").into());
    }
    let raw = match body.get("cursor") {
        Some(Value::String(c)) if !c.is_empty() => c.clone(),
        _ => return Err(FeedError::invalid("cursor is required with view (the change cursor from resolve or the last view page)").into()),
    };
    let limit = page_limit(body)?;
    let view = View::of(hub, &me.slug);
    let c = hub.db.get().await?;
    let (feed, state) = store::live_with_state(&c, &slug, &me).await?;
    let after = match parse(&raw, &hub.hub_id, &me, &feed.slug, state.sub_epoch)? {
        Pos::Live { c } => c,
        // a rebuilding cursor belongs to a subscriber's delivery, never a view
        Pos::Rebuild { .. } => return Err(scope().into()),
    };
    let answer = if after < feed.changes_floor {
        json!({ "changes": [], "cursor": "", "more": false, "reset": true, "truncated": false })
    } else {
        // a last page ends at the feed's position as read before its rows
        // (changes commit in seq order under the head lock, and an expired
        // post's change rows never come back under their seq), so a fetched
        // cursor is quiet also when the rows above the reader's cursor
        // expired (post expiry moves neither change_seq nor changes_floor)
        live_page(&c, hub, &me, &feed, &view, &state, after, limit, Some(feed.change_seq)).await?
    };
    drop(c);
    admission::seen(hub, &me).await?;
    ok(answer)
}

/// Encoded size of one change, for the 256 KiB bound.
fn size(v: &Value) -> usize {
    serde_json::to_vec(v).map(|b| b.len()).unwrap_or(0) + 1
}

/// The posts `seqs` of `feed` still live, rendered for `view` with `read` as
/// it is now (P5), by seq.
async fn posts_now(c: &impl deadpool_postgres::GenericClient, me: &Account, feed: &FeedRow, view: &View, read_through: i64, seqs: &[i64]) -> Result<HashMap<i64, Value>, tokio_postgres::Error> {
    if seqs.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = db::query(
        c,
        &format!("SELECT {} FROM feed_posts p WHERE p.feed_n = $1 AND p.seq = ANY($2) AND p.removed_at IS NULL ORDER BY p.seq", posts::COLS),
        &[&feed.n, &seqs],
    )
    .await?;
    let rows: Vec<PostRow> = rows.iter().map(PostRow::read).filter(|p| view.sees(&p.from)).collect();
    let keyed: Vec<(i64, &str, &str)> = rows.iter().map(|p| (p.seq, p.from.as_str(), p.from_fp.as_str())).collect();
    let flags = marks::flags(c, feed.n, me, read_through, &keyed).await?;
    let rendered = posts::render(c, feed.n, &feed.slug, &rows, view, me, &flags).await?;
    Ok(rows.iter().map(|p| p.seq).zip(rendered).collect())
}

#[allow(clippy::too_many_arguments)]
async fn live_page(
    c: &impl deadpool_postgres::GenericClient,
    hub: &Hub,
    me: &Account,
    feed: &FeedRow,
    view: &View,
    state: &store::AccountState,
    after: i64,
    limit: i64,
    // view mode: the feed's position, where a page that ends the log ends
    position: Option<i64>,
) -> Result<Value, tokio_postgres::Error> {
    let rows = db::query(
        c,
        "SELECT g.seq, g.slot, g.post_seq, g.post_id, g.removed, g.author_slug, g.at, pic.revision
           FROM feed_changes g LEFT JOIN feed_pictures pic ON pic.feed_n = g.feed_n AND g.slot = 'picture'
          WHERE g.feed_n = $1 AND g.seq > $2 ORDER BY g.seq LIMIT $3",
        &[&feed.n, &after, &(limit + 1)],
    )
    .await?;
    let more_rows = rows.len() as i64 > limit;
    let rows = &rows[..rows.len().min(limit as usize)];
    let visible = |r: &tokio_postgres::Row| match r.get::<_, String>(1).as_str() {
        "post" | "reactions" => r.get::<_, Option<String>>(5).is_none_or(|a| view.sees(&a)),
        _ => true,
    };
    let post_seqs: Vec<i64> = rows.iter().filter(|r| visible(r) && r.get::<_, String>(1) == "post" && !r.get::<_, bool>(4)).map(|r| r.get(2)).collect();
    let rx_seqs: Vec<i64> = rows.iter().filter(|r| visible(r) && r.get::<_, String>(1) == "reactions").map(|r| r.get(2)).collect();
    let mut rendered = posts_now(c, me, feed, view, state.read_through, &post_seqs).await?;
    let mut rx = reactions::for_posts(c, feed.n, &rx_seqs, view).await?;
    // a reactions slot whose post is gone (withdrawn or expired) says nothing
    let rx_live: Vec<i64> = if rx_seqs.is_empty() {
        Vec::new()
    } else {
        db::query(c, "SELECT seq FROM feed_posts WHERE feed_n = $1 AND seq = ANY($2) AND removed_at IS NULL", &[&feed.n, &rx_seqs])
            .await?
            .iter()
            .map(|r| r.get(0))
            .collect()
    };
    let mut changes = Vec::new();
    let mut used = 0usize;
    let mut cursor = after;
    let mut truncated = false;
    for r in rows {
        let seq: i64 = r.get(0);
        let slot: String = r.get(1);
        let post_seq: i64 = r.get(2);
        let item = if !visible(r) {
            None
        } else {
            match slot.as_str() {
                "post" if r.get::<_, bool>(4) => Some(json!({ "type": "removed", "post": {
                    "id": r.get::<_, String>(3), "feed_id": feed.slug, "seq": post_seq.to_string(), "removed": true } })),
                "post" => rendered.remove(&post_seq).map(|p| json!({ "type": "post", "post": p })),
                "reactions" if rx_live.contains(&post_seq) => Some(json!({
                    "type": "reactions", "post_id": r.get::<_, String>(3), "reactions": rx.remove(&post_seq).unwrap_or_default() })),
                "reactions" => None,
                "name" => Some(json!({ "type": "name", "at": clock::iso(r.get(6)) })),
                // K29: the same for every reader; the picture route masks the
                // record of a filtered setter
                "picture" => Some(json!({ "type": "picture", "revision": r.get::<_, Option<String>>(7), "at": clock::iso(r.get(6)) })),
                _ => None,
            }
        };
        if let Some(item) = item {
            let n = size(&item);
            if !changes.is_empty() && used + n > PAGE_BYTES {
                truncated = true;
                break;
            }
            used += n;
            changes.push(item);
        }
        cursor = seq;
    }
    let more = more_rows || truncated;
    if let (false, Some(p)) = (more, position) {
        cursor = cursor.max(p);
    }
    Ok(json!({
        "changes": changes,
        "cursor": render(&hub.hub_id, me, &feed.slug, state.sub_epoch, Pos::Live { c: cursor }),
        "more": more,
        "reset": false,
        "truncated": truncated,
    }))
}

#[allow(clippy::too_many_arguments)]
async fn rebuild_page(
    c: &impl deadpool_postgres::GenericClient,
    hub: &Hub,
    me: &Account,
    feed: &FeedRow,
    view: &View,
    state: &store::AccountState,
    start_seq: i64,
    p: i64,
    t: i64,
    h: i64,
    limit: i64,
) -> Result<Value, tokio_postgres::Error> {
    let mut changes = Vec::new();
    let mut used = 0usize;
    // the first page carries the feed's current name and picture
    if p == start_seq {
        if let Some(at) = feed.name_at {
            let item = json!({ "type": "name", "at": clock::iso(at) });
            used += size(&item);
            changes.push(item);
        }
        // K29: the real revision for every reader, as in the live change
        if let Some(pic) = db::query_opt(c, "SELECT revision, at FROM feed_pictures WHERE feed_n = $1", &[&feed.n]).await? {
            let item = json!({ "type": "picture", "revision": pic.get::<_, String>(0), "at": clock::iso(pic.get(1)) });
            used += size(&item);
            changes.push(item);
        }
    }
    let rows = db::query(
        c,
        &format!(
            "SELECT p.seq FROM feed_posts p WHERE p.feed_n = $1 AND p.seq > $2 AND p.seq <= $3 AND p.removed_at IS NULL AND {}
              ORDER BY p.seq LIMIT $4",
            View::sql("p.from_slug", 5, 6, 7)
        ),
        &[&feed.n, &p, &t, &(limit + 1), &me.slug, view.hidden(), &view.allow()],
    )
    .await?;
    let seqs: Vec<i64> = rows.iter().map(|r| r.get(0)).collect();
    let more_posts = seqs.len() as i64 > limit;
    let seqs = &seqs[..seqs.len().min(limit as usize)];
    let mut rendered = posts_now(c, me, feed, view, state.read_through, seqs).await?;
    let mut at = p;
    let mut truncated = false;
    for s in seqs {
        if let Some(post) = rendered.remove(s) {
            let item = json!({ "type": "post", "post": post });
            let n = size(&item);
            if !changes.is_empty() && used + n > PAGE_BYTES {
                truncated = true;
                break;
            }
            used += n;
            changes.push(item);
        }
        at = *s;
    }
    let done = !more_posts && !truncated;
    let (pos, more) = if done {
        // the rebuild is complete: live from the change head it captured
        // (anything committed meanwhile is after it)
        (Pos::Live { c: h }, feed.change_seq > h)
    } else {
        (Pos::Rebuild { p: at, t, h }, true)
    };
    Ok(json!({
        "changes": changes,
        "cursor": render(&hub.hub_id, me, &feed.slug, state.sub_epoch, pos),
        "more": more,
        "reset": false,
        "truncated": truncated,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delivery_cursors_round_trip_and_bind_to_the_subscription() {
        let me = Account { slug: "a".into(), fp: "f".into() };
        let other = Account { slug: "a".into(), fp: "g".into() };
        for pos in [Pos::Live { c: 0 }, Pos::Live { c: 17 }, Pos::Rebuild { p: 4, t: 9, h: 30 }] {
            let raw = render("h", &me, "build", 2, pos);
            assert_eq!(parse(&raw, "h", &me, "build", 2).unwrap(), pos);
            assert_eq!(parse(&raw, "h", &me, "build", 3).unwrap_err().status.as_u16(), 409, "an earlier subscription");
            assert_eq!(parse(&raw, "h", &me, "other", 2).unwrap_err().status.as_u16(), 409);
            assert_eq!(parse(&raw, "h", &other, "build", 2).unwrap_err().status.as_u16(), 409, "another owner");
            assert_eq!(parse(&raw, "h2", &me, "build", 2).unwrap_err().status.as_u16(), 409);
        }
        for bad in ["", "M", "Mzz", "X1", "not-a-cursor"] {
            assert_eq!(parse(bad, "h", &me, "build", 2).unwrap_err().status.as_u16(), 422, "{bad}");
        }
    }
}
