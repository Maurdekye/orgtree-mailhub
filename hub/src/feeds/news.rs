//! Each account's feed news, behind the sync and poll hints (contract A6;
//! `feed_news`, `mailbox_heads.feed_seq`). Piece A2.
//!
//! One entry per (address, feed, kind), moved to the end of the address's
//! own counter (`mailbox_heads.feed_seq`) when it is written again, as
//! `thread_log` is for threads. Every writer calls `log` (or `log_state`,
//! `retire`) LAST in its transaction: it takes the addresses' `mailbox_heads`
//! rows in address order and holds them until commit, so entries commit in
//! the order of their numbers. After the commit the writer wakes the parked
//! syncs and polls of those addresses (`wake`).
//!
//! - `dirty`   visible content or metadata changed (subscribers only)
//! - `refresh` visibility changed (subscribers only)
//! - `gone`    a subscribed feed was retired
//! - `state`   the account's own subscription, listing or read record changed
//!
//! A reader asks with a cursor (`feeds` on sync, a map of them on poll):
//! - `""` starts with a snapshot of the account's personal state: one `state`
//!   per row it has (listed or subscribed or with read marks), page by page
//!   (`S<head>.<slug>`), then continues live from the head it captured
//!   before the snapshot (`N<head>`), so nothing committed meanwhile is lost;
//! - `N<seq>` continues live after `seq`;
//! - a cursor above the head (this hub never wrote it, or the address
//!   changed owner) answers `reset` with a replacement live cursor captured
//!   before the client rebuilds.
//!
//! `dirty` and `refresh` reach only a current subscription: they are dropped
//! on unsubscribe (`drop_content`), and the read checks the subscription
//! again (an entry of a row that is no longer subscribed is passed over).

use deadpool_postgres::GenericClient;
use http::StatusCode;
use serde_json::{json, Value};

use crate::api::{refuse, ApiResult, Hub};
use crate::db;

/// News entries one sync or poll answer carries at most per address.
pub const NEWS_BATCH: usize = 500;

/// What changed for an account in one feed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Kind {
    Dirty,
    Refresh,
    Gone,
    State,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Dirty => "dirty",
            Kind::Refresh => "refresh",
            Kind::Gone => "gone",
            Kind::State => "state",
        }
    }
}

/// One entry to write: the address, the owner it is written for, the feed
/// and the kind.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Entry {
    pub slug: String,
    pub fp: String,
    pub feed_n: i64,
    pub kind: Kind,
}

/// A position in an address's feed news.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cursor {
    /// `""`: snapshot the personal state first
    Start,
    /// inside the snapshot: the head captured before it and the last feed
    /// slug given
    Snapshot { head: i64, after: String },
    /// live, after this entry
    Live(i64),
}

impl Cursor {
    pub fn render(&self) -> String {
        match self {
            Cursor::Start => String::new(),
            Cursor::Snapshot { head, after } => format!("S{head}.{after}"),
            Cursor::Live(s) => format!("N{s}"),
        }
    }
}

fn digits(s: &str) -> Option<i64> {
    if s.is_empty() || s.len() > 18 || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

fn parse_str(s: &str) -> Option<Cursor> {
    if s.is_empty() {
        return Some(Cursor::Start);
    }
    if let Some(rest) = s.strip_prefix('N') {
        return digits(rest).map(Cursor::Live);
    }
    let rest = s.strip_prefix('S')?;
    let (head, after) = rest.split_once('.')?;
    let head = digits(head)?;
    if after.is_empty() || after.len() > 64 || !after.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-') {
        return None;
    }
    Some(Cursor::Snapshot { head, after: after.to_string() })
}

/// A feed news cursor as sync and poll send it (a string; `""` starts with
/// the snapshot). Anything else is 422.
pub fn parse_cursor(v: &Value) -> ApiResult<Cursor> {
    match v {
        Value::String(s) => match parse_str(s) {
            Some(c) => Ok(c),
            None => refuse(StatusCode::UNPROCESSABLE_ENTITY, "feeds is not a feed news cursor from this hub"),
        },
        _ => refuse(StatusCode::UNPROCESSABLE_ENTITY, "feeds must be a feed news cursor (a string, \"\" to start)"),
    }
}

/// Feed news for one address after its cursor (`feeds` in sync and poll).
#[derive(Debug)]
pub struct News {
    pub cursor: Cursor,
    pub changes: Vec<Value>,
    pub more: bool,
    pub reset: bool,
    /// the reader sent the empty cursor: answered at once, like a first sync
    pub boot: bool,
}

impl News {
    pub fn any(&self) -> bool {
        self.boot || !self.changes.is_empty() || self.more || self.reset
    }

    pub fn json(&self) -> Value {
        json!({
            "cursor": self.cursor.render(),
            "changes": self.changes,
            "more": self.more,
            "reset": self.reset,
        })
    }

    /// An answer that read nothing (a heartbeat answer from memory): the
    /// cursor it was sent.
    pub fn unchanged(cursor: &Cursor) -> Value {
        json!({ "cursor": cursor.render(), "changes": [], "more": false, "reset": false })
    }
}

/// The address's current `feed_seq` (0 if never written).
pub async fn head(c: &impl GenericClient, slug: &str) -> Result<i64, tokio_postgres::Error> {
    Ok(db::query_one(c, "SELECT COALESCE((SELECT feed_seq FROM mailbox_heads WHERE slug = $1), 0)", &[&slug]).await?.get(0))
}

/// Write these entries, LAST in the transaction: each address's
/// `mailbox_heads` row is taken in address order and its entries are moved
/// to the end of its counter. Duplicates are written once.
pub async fn log(tx: &impl GenericClient, mut entries: Vec<Entry>) -> Result<(), tokio_postgres::Error> {
    entries.sort();
    entries.dedup_by(|a, b| a.slug == b.slug && a.feed_n == b.feed_n && a.kind == b.kind);
    let mut rest = entries.as_slice();
    while let Some(first) = rest.first() {
        let slug = first.slug.clone();
        let k = rest.iter().take_while(|e| e.slug == slug).count();
        let ns: Vec<i64> = rest[..k].iter().map(|e| e.feed_n).collect();
        let kinds: Vec<&str> = rest[..k].iter().map(|e| e.kind.as_str()).collect();
        let fps: Vec<&str> = rest[..k].iter().map(|e| e.fp.as_str()).collect();
        db::execute(
            tx,
            "WITH head AS (
                INSERT INTO mailbox_heads (slug, seq, thread_seq, reaction_seq, feed_seq) VALUES ($1, 0, 0, 0, $5)
                ON CONFLICT (slug) DO UPDATE SET feed_seq = mailbox_heads.feed_seq + EXCLUDED.feed_seq
                RETURNING feed_seq)
             INSERT INTO feed_news (slug, seq, feed_n, kind, owner_fp)
             SELECT $1, (SELECT feed_seq FROM head) - $5 + u.ord, u.n, u.kind, u.fp
               FROM unnest($2::bigint[], $3::text[], $4::text[]) WITH ORDINALITY AS u(n, kind, fp, ord)
             ON CONFLICT (slug, feed_n, kind) DO UPDATE SET seq = EXCLUDED.seq, owner_fp = EXCLUDED.owner_fp",
            &[&slug, &ns, &kinds, &fps, &(k as i64)],
        )
        .await?;
        rest = &rest[k..];
    }
    Ok(())
}

/// The account's own state in `feed_n` changed (subscription, listing or
/// read record): its private `state` hint. Called LAST in the writing
/// transaction (it takes the address's `mailbox_heads` row); the caller
/// wakes the address after commit (`wake`).
pub async fn log_state(tx: &impl GenericClient, slug: &str, fp: &str, feed_n: i64) -> Result<(), tokio_postgres::Error> {
    log(tx, vec![Entry { slug: slug.to_string(), fp: fp.to_string(), feed_n, kind: Kind::State }]).await
}

/// Unsubscribing (inside its transaction, before `log_state`): the content
/// hints already queued for the old subscription go.
pub async fn drop_content(tx: &impl GenericClient, slug: &str, feed_n: i64) -> Result<(), tokio_postgres::Error> {
    db::execute(tx, "DELETE FROM feed_news WHERE slug = $1 AND feed_n = $2 AND kind IN ('dirty', 'refresh')", &[&slug, &feed_n]).await?;
    Ok(())
}

/// Retiring feed `feed_n` (operator remove or cleanup; piece A3), called
/// LAST under the feed head lock: deletes every account row of the feed
/// (read ranges and push marks go with them), writes `gone` for each
/// subscribed account and `state` for every other one, drops their queued
/// content hints, and returns the addresses to wake after commit.
pub async fn retire(tx: &impl GenericClient, feed_n: i64) -> Result<Vec<String>, tokio_postgres::Error> {
    let rows = db::query(tx, "DELETE FROM feed_accounts WHERE feed_n = $1 RETURNING slug, owner_fp, subscribed", &[&feed_n]).await?;
    db::execute(tx, "DELETE FROM feed_news WHERE feed_n = $1 AND kind IN ('dirty', 'refresh')", &[&feed_n]).await?;
    let mut entries = Vec::with_capacity(rows.len());
    let mut slugs = Vec::with_capacity(rows.len());
    for r in rows {
        let slug: String = r.get(0);
        let subscribed: bool = r.get(2);
        let kind = if subscribed { Kind::Gone } else { Kind::State };
        entries.push(Entry { slug: slug.clone(), fp: r.get(1), feed_n, kind });
        slugs.push(slug);
    }
    log(tx, entries).await?;
    slugs.sort();
    slugs.dedup();
    Ok(slugs)
}

/// What these addresses see changed (a block either way, a lockdown):
/// `refresh` for each feed they subscribe to, LAST in the transaction that
/// changed it. Returns the addresses to wake after commit.
pub async fn refresh(tx: &impl GenericClient, slugs: &[&str]) -> Result<Vec<String>, tokio_postgres::Error> {
    let rows = db::query(tx, "SELECT slug, owner_fp, feed_n FROM feed_accounts WHERE slug = ANY($1) AND subscribed", &[&slugs]).await?;
    let mut woken: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
    let entries = rows.iter().map(|r| Entry { slug: r.get(0), fp: r.get(1), feed_n: r.get(2), kind: Kind::Refresh }).collect();
    log(tx, entries).await?;
    woken.sort();
    woken.dedup();
    Ok(woken)
}

/// Registering `slug` under the owner `fp` (inside the registering
/// transaction, from `feeds::owner_changed`): a previous owner's feed news
/// goes with its feed state.
pub async fn owner_changed(tx: &impl GenericClient, slug: &str, fp: &str) -> Result<(), tokio_postgres::Error> {
    db::execute(tx, "DELETE FROM feed_news WHERE slug = $1 AND owner_fp IS DISTINCT FROM $2", &[&slug, &fp]).await?;
    Ok(())
}

/// After the commit of a transaction that wrote news: wake those addresses'
/// parked syncs and polls (each checks its own cursor again).
pub fn wake<'a>(hub: &Hub, slugs: impl IntoIterator<Item = &'a str>) {
    hub.presence.wake(slugs);
}

/// The news of `(slug, fp)` after `cursor`, at most `NEWS_BATCH` entries.
pub async fn news(c: &impl GenericClient, slug: &str, fp: &str, cursor: &Cursor) -> Result<News, tokio_postgres::Error> {
    match cursor {
        Cursor::Start => {
            // captured before the snapshot: an entry committed meanwhile is
            // numbered above it
            let h = head(c, slug).await?;
            snapshot(c, slug, fp, h, "", true).await
        }
        Cursor::Snapshot { head, after } => snapshot(c, slug, fp, *head, after, false).await,
        Cursor::Live(after) => live(c, slug, fp, *after).await,
    }
}

async fn snapshot(c: &impl GenericClient, slug: &str, fp: &str, head: i64, after: &str, boot: bool) -> Result<News, tokio_postgres::Error> {
    let rows = db::query(
        c,
        &format!(
            "SELECT f.slug FROM feed_accounts a JOIN feeds f ON f.n = a.feed_n
              WHERE a.slug = $1 AND a.owner_fp = $2 AND f.slug > $3
              ORDER BY f.slug LIMIT {}",
            NEWS_BATCH + 1
        ),
        &[&slug, &fp, &after],
    )
    .await?;
    let more = rows.len() > NEWS_BATCH;
    let page = &rows[..rows.len().min(NEWS_BATCH)];
    let changes: Vec<Value> = page.iter().map(|r| json!({ "feed_id": r.get::<_, String>(0), "type": "state" })).collect();
    let cursor = match (more, page.last()) {
        (true, Some(last)) => Cursor::Snapshot { head, after: last.get(0) },
        _ => Cursor::Live(head),
    };
    Ok(News { cursor, changes, more, reset: false, boot })
}

async fn live(c: &impl GenericClient, slug: &str, fp: &str, after: i64) -> Result<News, tokio_postgres::Error> {
    let h = head(c, slug).await?;
    if after > h {
        return Ok(News { cursor: Cursor::Live(h), changes: Vec::new(), more: false, reset: true, boot: false });
    }
    let rows = db::query(
        c,
        &format!(
            "SELECT n.seq, f.slug, n.kind,
                    n.kind IN ('gone', 'state') OR COALESCE(a.subscribed, false)
               FROM feed_news n
               JOIN feeds f ON f.n = n.feed_n
               LEFT JOIN feed_accounts a ON a.feed_n = n.feed_n AND a.slug = n.slug AND a.owner_fp = n.owner_fp
              WHERE n.slug = $1 AND n.seq > $2 AND n.owner_fp = $3
              ORDER BY n.seq LIMIT {}",
            NEWS_BATCH + 1
        ),
        &[&slug, &after, &fp],
    )
    .await?;
    let more = rows.len() > NEWS_BATCH;
    let page = &rows[..rows.len().min(NEWS_BATCH)];
    let mut cursor = after;
    let mut changes = Vec::with_capacity(page.len());
    for r in page {
        cursor = r.get(0);
        if r.get::<_, bool>(3) {
            changes.push(json!({ "feed_id": r.get::<_, String>(1), "type": r.get::<_, String>(2) }));
        }
    }
    Ok(News { cursor: Cursor::Live(cursor), changes, more, reset: false, boot: false })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursors_round_trip_and_refuse_strangers() {
        for c in [Cursor::Start, Cursor::Live(0), Cursor::Live(42), Cursor::Snapshot { head: 7, after: "build-2".into() }] {
            assert_eq!(parse_str(&c.render()), Some(c));
        }
        for bad in ["x", "N", "N-1", "Nabc", "S1", "S1.", "Sx.build", "S1.Build", "S1.a b", "N1234567890123456789"] {
            assert_eq!(parse_str(bad), None, "{bad}");
        }
        assert!(parse_cursor(&json!(7)).is_err());
        assert!(parse_cursor(&json!(null)).is_err());
    }
}
