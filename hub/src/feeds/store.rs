//! Feed lookup and creation, and the `Feed` object (contract A2): one row
//! per slug ever used. A lookup never creates anything; only a confirmed
//! first post creates (`create_or_lock`), and a retired slug is never
//! created again.

use chrono::{DateTime, Utc};
use deadpool_postgres::GenericClient;
use serde_json::{json, Value};

use super::admission::Account;
use super::error::FeedError;
use super::visibility::View;
use crate::clock;
use crate::db;
use crate::restored::{BASE_SQL, FEED_BASE_SQL};

/// A feed id: 1 to 64 lowercase letters and digits in groups joined by
/// single hyphens (the thread rule).
pub fn valid_slug(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && b.len() <= 64
        && b[0] != b'-'
        && b[b.len() - 1] != b'-'
        && !s.contains("--")
        && b.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
}

pub const SLUG_RULE: &str = "feed_id must be 1 to 64 characters: lowercase letters and digits in groups joined by single hyphens";

/// A display name (contract A3 "Name"): trimmed, one line, 1 to 48 Unicode
/// scalar values, no control or bidi override characters. The trimmed form,
/// or the reason it is refused.
pub fn valid_name(raw: &str) -> Result<String, String> {
    if raw.chars().any(crate::kinds::is_forbidden_char) {
        return Err("name must be one line without control or bidi characters".into());
    }
    let t = raw.trim();
    let n = t.chars().count();
    if n == 0 || n > 48 {
        return Err("name must be 1 to 48 characters".into());
    }
    Ok(t.to_string())
}

/// What the routes need of a feed's row.
#[derive(Clone, Debug)]
pub struct FeedRow {
    pub n: i64,
    pub slug: String,
    pub retired: bool,
    pub name: Option<String>,
    pub name_at: Option<DateTime<Utc>>,
    pub name_by: Option<String>,
    pub head: i64,
    pub floor: i64,
    pub removed_total: i64,
    pub change_seq: i64,
    pub last_post_at: Option<DateTime<Utc>>,
    pub picture_at: Option<DateTime<Utc>>,
    pub changes_floor: i64,
}

impl FeedRow {
    pub fn bounds(&self) -> super::counts::Bounds {
        super::counts::Bounds { head: self.head, floor: self.floor, removed_total: self.removed_total }
    }
}

/// The columns `FeedRow::read` takes, from `feeds f LEFT JOIN feed_pictures pic`.
pub const COLS: &str = "f.n, f.slug, f.state, f.name, f.name_at, f.name_by, f.head_seq, f.floor_seq, f.removed_total, f.change_seq, f.last_post_at, pic.at, f.changes_floor";
pub const FROM: &str = "feeds f LEFT JOIN feed_pictures pic ON pic.feed_n = f.n";
const NCOLS: usize = 13;

impl FeedRow {
    pub fn read(r: &tokio_postgres::Row) -> FeedRow {
        FeedRow {
            n: r.get(0),
            slug: r.get(1),
            retired: r.get::<_, String>(2) == "retired",
            name: r.get(3),
            name_at: r.get(4),
            name_by: r.get(5),
            head: r.get(6),
            floor: r.get(7),
            removed_total: r.get(8),
            change_seq: r.get(9),
            last_post_at: r.get(10),
            picture_at: r.get(11),
            changes_floor: r.get(12),
        }
    }
}

/// The feed `slug`, retired or not; with `lock` its row is taken FOR UPDATE
/// (the feed head lock).
pub async fn find(c: &impl GenericClient, slug: &str, lock: bool) -> Result<Option<FeedRow>, tokio_postgres::Error> {
    let lock = if lock { " FOR UPDATE OF f" } else { "" };
    let row = db::query_opt(c, &format!("SELECT {COLS} FROM {FROM} WHERE f.slug = $1{lock}"), &[&slug]).await?;
    Ok(row.as_ref().map(FeedRow::read))
}

/// The live feed `slug`: 404 when there is none, 410 when it was retired.
pub async fn live(c: &impl GenericClient, slug: &str, lock: bool) -> Result<FeedRow, FeedError> {
    match find(c, slug, lock).await.map_err(internal)? {
        None => Err(FeedError::not_found(format!("no feed {slug} on this hub"))),
        Some(f) if f.retired => Err(FeedError::gone(format!("the feed {slug} was removed; its id stays reserved"))),
        Some(f) => Ok(f),
    }
}

/// A confirmed first post's feed: the live feed `slug`, created now if it is
/// missing (with `name` as its initial display name, set by `by`), its row
/// locked. Two first posts at once both get the one feed: the second's
/// insert waits for the first's commit and then finds it. `true` when this
/// call created it. A retired slug is 410, never recreated.
pub async fn create_or_lock(tx: &impl GenericClient, slug: &str, name: Option<&str>, by: &Account, now: DateTime<Utc>) -> Result<(FeedRow, bool), FeedError> {
    let name_at = name.map(|_| now);
    let name_by = name.map(|_| by.slug.as_str());
    let name_by_fp = name.map(|_| by.fp.as_str());
    let inserted = db::execute(
        tx,
        &format!("INSERT INTO feeds (slug, created_at, name, name_at, name_by, name_by_fp, empty_since, head_seq, floor_seq, change_seq, changes_floor, fanned_through)
         SELECT $1::text, $2::timestamptz, $3::text, $4::timestamptz, $5::text, $6::text, $2::timestamptz, f.n, f.n, b.n, b.n, b.n FROM (SELECT {FEED_BASE_SQL} AS n) f, (SELECT {BASE_SQL} AS n) b
         ON CONFLICT (slug) DO NOTHING"),
        &[&slug, &now, &name, &name_at, &name_by, &name_by_fp],
    )
    .await
    .map_err(internal)?;
    let feed = live(tx, slug, true).await?;
    Ok((feed, inserted == 1))
}

/// The caller's own state in one feed (`Feed.state`); a first visit when it
/// has no row.
#[derive(Clone, Debug, Default)]
pub struct AccountState {
    pub subscribed: bool,
    pub listed: bool,
    pub rev: i64,
    pub start_seq: Option<i64>,
    pub read_through: i64,
    pub read_rev: i64,
    pub last_inspected_at: Option<DateTime<Utc>>,
    pub last_seen_post: Option<String>,
    pub sub_epoch: i64,
    /// only references push (5b); never true while off
    pub references_only: bool,
}

/// The `feed_accounts a` columns `AccountState::read` takes (joined with
/// `feed_posts ls` for the last seen post's id), after `COLS`.
pub const STATE_COLS: &str = "a.subscribed, a.listed, a.rev, a.start_seq, a.read_through, a.read_rev, a.last_inspected_at, ls.id, a.sub_epoch, a.references_only";
pub fn state_join(me: usize, fp: usize) -> String {
    format!(
        "LEFT JOIN feed_accounts a ON a.feed_n = f.n AND a.slug = ${me} AND a.owner_fp = ${fp}
         LEFT JOIN feed_posts ls ON ls.feed_n = f.n AND ls.seq = a.last_seen_seq AND ls.removed_at IS NULL"
    )
}

impl AccountState {
    /// From the row after `COLS`; all NULL is a first visit.
    pub fn read(r: &tokio_postgres::Row) -> AccountState {
        let i = NCOLS;
        match r.get::<_, Option<bool>>(i) {
            None => AccountState::default(),
            Some(subscribed) => AccountState {
                subscribed,
                listed: r.get(i + 1),
                rev: r.get(i + 2),
                start_seq: r.get(i + 3),
                read_through: r.get(i + 4),
                read_rev: r.get(i + 5),
                last_inspected_at: r.get(i + 6),
                last_seen_post: r.get(i + 7),
                sub_epoch: r.get(i + 8),
                references_only: r.get(i + 9),
            },
        }
    }

    pub fn json(&self) -> Value {
        let mut s = json!({
            "mode": if self.subscribed { "subscribe" } else { "off" },
            "listed": self.listed,
            "rev": self.rev.to_string(),
            "read_rev": self.read_rev.to_string(),
            "last_inspected_at": self.last_inspected_at.map(clock::iso),
            "last_seen_post": self.last_seen_post,
        });
        if let (true, Some(start)) = (self.subscribed, self.start_seq) {
            s["start"] = json!(start.to_string());
        }
        // 5b: shown while subscribed, left out while off
        if self.subscribed {
            s["references_only"] = json!(self.references_only);
        }
        s
    }
}

/// The live feed `slug` with the caller's state, in one statement (one
/// snapshot): 404 / 410 as `live`.
pub async fn live_with_state(c: &impl GenericClient, slug: &str, me: &Account) -> Result<(FeedRow, AccountState), FeedError> {
    let row = db::query_opt(
        c,
        &format!("SELECT {COLS}, {STATE_COLS} FROM {FROM} {} WHERE f.slug = $1", state_join(2, 3)),
        &[&slug, &me.slug, &me.fp],
    )
    .await
    .map_err(internal)?;
    let Some(row) = row else { return Err(FeedError::not_found(format!("no feed {slug} on this hub"))) };
    let feed = FeedRow::read(&row);
    if feed.retired {
        return Err(FeedError::gone(format!("the feed {slug} was removed; its id stays reserved")));
    }
    Ok((feed, AccountState::read(&row)))
}

/// The caller's state in feed `feed_n` as its row holds it now (inside a
/// transaction that holds the head lock or the account row: as of it).
pub async fn account_state(c: &impl GenericClient, feed_n: i64, me: &Account) -> Result<AccountState, tokio_postgres::Error> {
    let row = db::query_opt(
        c,
        &format!("SELECT {COLS}, {STATE_COLS} FROM {FROM} {} WHERE f.n = $1", state_join(2, 3)),
        &[&feed_n, &me.slug, &me.fp],
    )
    .await?;
    Ok(row.as_ref().map(AccountState::read).unwrap_or_default())
}

/// The `Feed` object as `view` sees it. A display name set by someone the
/// reader filters is masked like the picture (clarification K15): `name`
/// and `name_by` null, `name_at` kept so caches still invalidate.
pub fn feed_json(f: &FeedRow, state: &AccountState, view: &View) -> Value {
    let shown = f.name_by.as_deref().is_none_or(|by| view.sees(by));
    json!({
        "id": f.slug,
        "name": if shown { f.name.clone() } else { None },
        "name_at": f.name_at.map(clock::iso),
        "name_by": if shown { f.name_by.clone() } else { None },
        "picture_at": f.picture_at.map(clock::iso),
        "state": state.json(),
    })
}

pub fn internal(e: tokio_postgres::Error) -> FeedError {
    tracing::error!(error = %e, "feed database error");
    FeedError::new(http::StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slugs_follow_the_thread_rule() {
        for ok in ["a", "build", "shop-app", "a1-b2-c3", &"a".repeat(64)] {
            assert!(valid_slug(ok), "{ok}");
        }
        for bad in ["", "-a", "a-", "a--b", "A", "a_b", "a.b", "é", &"a".repeat(65)] {
            assert!(!valid_slug(bad), "{bad}");
        }
    }

    #[test]
    fn names_are_trimmed_single_line_and_short() {
        assert_eq!(valid_name("  Build updates ").unwrap(), "Build updates");
        assert!(valid_name("").is_err() && valid_name("   ").is_err());
        assert!(valid_name("a\nb").is_err() && valid_name("a\u{202E}b").is_err());
        assert!(valid_name(&"é".repeat(48)).is_ok() && valid_name(&"é".repeat(49)).is_err());
    }
}
