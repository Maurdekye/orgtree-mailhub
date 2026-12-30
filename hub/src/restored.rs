//! A hub whose database was set back to a backup (v2.14.0, `HUB_RESTORED`).
//!
//! Apps keep positions in what the hub counts: a device's place in its mail, the news of threads
//! and feeds, the number of a feed's newest post. After a restore those can be ahead of the hub.
//! Left alone, the hub counts up to them a second time: a device that comes back late misses what
//! was numbered meanwhile, and one that comes back early is told to start over and drops the
//! messages the hub no longer has.
//!
//! So the first start after a restore moves every such counter past anything it can have given
//! out before, once per restore (`HUB_RESTORED` is that restore's own id). Devices then go on
//! from where they are: they keep what they have and get all that is new. The new values come
//! from the clock, so two restores of one backup do not count over each other either.
//!
//! Threads are the exception. What the hub says of them (open, closed, there at all) has to be
//! what the app believes, or its mail in them is refused. Their positions from before a restore
//! start over (`threads::news`), and their entries are written again behind the new start.
//!
//! `orgtree-mailhub restored ID` does the same without starting the hub or upgrading the
//! database, for a host that goes back to an older hub. So `move_on` has to work on every schema
//! from `OLDEST` on: use nothing in it that a later migration added without checking for it.

use anyhow::{bail, Context, Result};
use deadpool_postgres::GenericClient;
use serde_json::{json, Value};

use crate::config::Config;
use crate::db::{self, Db};
use crate::feeds::counts;

const KEY: &str = "restored";
/// The oldest schema `move_on` works on.
const OLDEST: i64 = 37;
/// How far past a counter's present value it moves at least, should the clock be behind.
const PAST: i64 = 1 << 20;
/// Where the seconds of feed post numbers start (2023-11-14): 64 numbers a second stay within
/// the removal tree's capacity for five centuries.
const FEED_EPOCH: i64 = 1_700_000_000;

/// The start of the counters after the last restore, in SQL; 0 on a hub never restored.
pub const BASE_SQL: &str = "COALESCE((SELECT (v->>'base')::bigint FROM hub_meta WHERE k = 'restored'), 0)";
/// The same for the post numbers of a feed.
pub const FEED_BASE_SQL: &str = "COALESCE((SELECT (v->>'feed_base')::bigint FROM hub_meta WHERE k = 'restored'), 0)";

/// `HUB_RESTORED`, checked: any text of 1 to 128 visible ASCII characters.
pub fn parse(v: &str) -> Result<Option<String>> {
    let v = v.trim();
    if v.len() > 128 || !v.bytes().all(|b| b.is_ascii_graphic()) {
        bail!("HUB_RESTORED must be the restore's own id: at most 128 characters without spaces");
    }
    Ok((!v.is_empty()).then(|| v.to_string()))
}

/// Before the hub serves: true when this start is the first one after the restore `HUB_RESTORED`.
pub async fn run(cfg: &Config, db: &Db) -> Result<bool> {
    let Some(id) = cfg.restored.as_deref() else { return Ok(false) };
    let mut c = db.get().await?;
    let tx = c.transaction().await?;
    once(tx, id).await
}

/// `orgtree-mailhub restored ID`: the same for a hub that stays as old as its database is.
pub async fn alone(cfg: &Config, db: &Db, id: &str) -> Result<bool> {
    let Some(id) = parse(id)? else { bail!("name the restore: any id not used for this database before") };
    let _claim = Db::claim_instance(cfg).await?;
    let mut c = db.get().await?;
    let tx = c.transaction().await?;
    let there: bool = db::query_one(&tx, "SELECT to_regclass('hub_meta') IS NOT NULL", &[]).await?.get(0);
    if !there {
        bail!("this database holds no mail hub");
    }
    let r = db::query_one(
        &tx,
        "SELECT COALESCE((SELECT (v #>> '{}')::bigint FROM hub_meta WHERE k = 'schema_version'), 0),
                EXISTS (SELECT 1 FROM hub_meta WHERE k = $1)",
        &[&crate::slug::KEY],
    )
    .await?;
    let (schema, by_2_14): (i64, bool) = (r.get(0), r.get(1));
    if schema > db::latest_schema() {
        bail!("the database schema is version {schema}, newer than this hub understands ({}); use a newer hub", db::latest_schema());
    }
    // A hub before 2.14.0 can't go on from moved counters: it stops showing the older posts of a
    // feed, and starts an address or feed that comes back at 1. It has schema 37 as well, but only
    // from 2.14.0 on does a hub keep its short name.
    if schema < OLDEST || !by_2_14 {
        bail!("this database is from a hub older than 2.14.0, which can't go on from a restore");
    }
    once(tx, &id).await
}

async fn once(tx: deadpool_postgres::Transaction<'_>, id: &str) -> Result<bool> {
    let done = db::query_opt(&tx, "SELECT v FROM hub_meta WHERE k = $1", &[&KEY]).await?.map(|r| r.get::<_, Value>(0));
    if done.is_some_and(|v| v["id"] == id) {
        return Ok(false);
    }
    let now = crate::clock::now();
    move_on(&tx, id, now.timestamp_millis()).await.context("could not move the counters on after a restore")?;
    tx.commit().await?;
    tracing::info!(restore = id, "after a restore: every counter was moved past what the hub gave out before");
    Ok(true)
}

async fn move_on(tx: &impl GenericClient, id: &str, now_ms: i64) -> Result<()> {
    let top: i64 = db::query_one(
        tx,
        "SELECT GREATEST((SELECT last_value FROM roster_seq),
                (SELECT max(GREATEST(seq, thread_seq, reaction_seq, feed_seq)) FROM mailbox_heads),
                (SELECT max(change_seq) FROM feeds))",
        &[],
    )
    .await?
    .get(0);
    let base = (now_ms * 1000).max(top + PAST);
    let feed_top: i64 = db::query_one(tx, "SELECT COALESCE(max(head_seq), 0) FROM feeds", &[]).await?.get(0);
    let feed_base = ((now_ms / 1000 - FEED_EPOCH) * 64).max(feed_top + PAST);
    if feed_base >= counts::CAPACITY {
        bail!("this machine's clock is wrong (it says {})", crate::clock::now_iso());
    }
    db::execute(
        tx,
        "INSERT INTO hub_meta (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = excluded.v",
        &[&KEY, &json!({ "id": id, "at": crate::clock::now_iso(), "base": base, "feed_base": feed_base })],
    )
    .await?;
    db::query_one(tx, "SELECT setval('roster_seq', $1, true)", &[&base]).await?;

    // threads: every entry again, behind the new start, with a revision no app has seen
    db::execute(tx, "UPDATE threads SET rev = rev + $1", &[&now_ms]).await?;
    db::execute(
        tx,
        "UPDATE thread_log l SET seq = $1::bigint + r.k
           FROM (SELECT slug, seq, row_number() OVER (PARTITION BY slug ORDER BY seq) AS k FROM thread_log) r
          WHERE l.slug = r.slug AND l.seq = r.seq",
        &[&base],
    )
    .await?;
    // feeds: a `state` hint for each account, so its devices ask how it stands there now
    db::execute(
        tx,
        "INSERT INTO feed_news (slug, seq, feed_n, kind, owner_fp)
         SELECT a.slug, $1::bigint + row_number() OVER (PARTITION BY a.slug ORDER BY a.feed_n), a.feed_n, 'state', a.owner_fp
           FROM feed_accounts a JOIN feeds f ON f.n = a.feed_n WHERE f.state = 'live'
         ON CONFLICT (slug, feed_n, kind) DO UPDATE SET seq = EXCLUDED.seq, owner_fp = EXCLUDED.owner_fp",
        &[&base],
    )
    .await?;
    db::execute(tx, "UPDATE feed_accounts SET read_rev = read_rev + $1", &[&now_ms]).await?;
    db::execute(
        tx,
        "INSERT INTO mailbox_heads (slug, seq, thread_seq, reaction_seq, feed_seq)
         SELECT s.slug, $1::bigint, $1 + (SELECT count(*) FROM thread_log l WHERE l.slug = s.slug),
                $1::bigint, $1 + (SELECT count(*) FROM feed_news n WHERE n.slug = s.slug AND n.seq > $1)
           FROM (SELECT slug FROM identities UNION SELECT slug FROM mailbox_heads) s
         ON CONFLICT (slug) DO UPDATE SET seq = EXCLUDED.seq, thread_seq = EXCLUDED.thread_seq,
                reaction_seq = EXCLUDED.reaction_seq, feed_seq = EXCLUDED.feed_seq",
        &[&base],
    )
    .await?;
    db::execute(
        tx,
        "UPDATE feeds SET change_seq = $1::bigint, fanned_through = CASE WHEN fanned_through = change_seq THEN $1::bigint ELSE fanned_through END",
        &[&base],
    )
    .await?;
    // post numbers: the counts of a feed expect them without gaps, so the ones left out count as
    // withdrawn posts, at the last of them; a feed that keeps no post starts behind them
    for r in db::query(tx, "SELECT n, head_seq, floor_seq FROM feeds WHERE state = 'live'", &[]).await? {
        let (n, head, floor): (i64, i64, i64) = (r.get(0), r.get(1), r.get(2));
        if head == floor {
            db::execute(tx, "UPDATE feeds SET head_seq = $2, floor_seq = $2 WHERE n = $1", &[&n, &feed_base]).await?;
        } else {
            counts::add_removals(tx, n, feed_base, feed_base - head).await?;
            db::execute(tx, "UPDATE feeds SET head_seq = $2 WHERE n = $1", &[&n, &feed_base]).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_restore_id() {
        assert_eq!(parse("").unwrap(), None);
        assert_eq!(parse(" 6f1c2c8e-0000 ").unwrap().as_deref(), Some("6f1c2c8e-0000"));
        for bad in ["two words", "é", &"x".repeat(129)] {
            assert!(parse(bad).is_err(), "{bad}");
        }
    }
}
