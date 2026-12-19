//! The viewing room's rules on `sync` (feature `feed_view`; the feeds
//! design's feed-view-addendum.md V2): `feeds_view` names up to 8 feeds a
//! client has open, each with the live change cursor it holds, and the
//! answer says which of them has something to say. Who views is kept only
//! in memory (`viewers`); nothing here is stored or logged.
//!
//! The check is by position: each named feed's change position
//! (`feeds.change_seq`) against the cursor sent, at every check of a parked
//! request, so a request sent after a gap is answered at once and a missed
//! wake only delays. A cursor that can't be used is that feed's `scope`
//! entry, never an error of the request (the request carries mail).

use deadpool_postgres::GenericClient;
use serde_json::{json, Value};

use super::admission::Account;
use super::store;
use crate::db;

/// Feeds one request may name.
pub const MAX_FEEDS: usize = 8;

/// The feeds a request names, each with the cursor it holds, in its order.
#[derive(Clone, Debug, Default)]
pub struct Named(Vec<(String, String)>);

impl Named {
    fn slugs(&self) -> Vec<&str> {
        self.0.iter().map(|(f, _)| f.as_str()).collect()
    }
}

/// `feeds_view` of a sync body: absent, `null` or `{}` name nothing (and
/// the request behaves as before `feed_view`); anything a client gets wrong
/// is `Err` with the 422's detail.
pub fn parse(v: Option<&Value>) -> Result<Option<Named>, &'static str> {
    let m = match v {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Object(m)) => m,
        Some(_) => return Err("feeds_view must be an object of feed ids to change cursors"),
    };
    if m.len() > MAX_FEEDS {
        return Err("feeds_view names at most 8 feeds");
    }
    let mut named = Vec::with_capacity(m.len());
    for (k, v) in m {
        if !store::valid_slug(k) {
            return Err("a feeds_view key must be a feed id");
        }
        match v {
            Value::String(c) => named.push((k.clone(), c.clone())),
            _ => return Err("a feeds_view cursor must be a string"),
        }
    }
    Ok((!named.is_empty()).then_some(Named(named)))
}

/// The internal keys of the named feeds that exist (live or retired), for
/// the request's `viewers::Watch`.
pub async fn keys(c: &impl GenericClient, named: &Named) -> Result<Vec<i64>, tokio_postgres::Error> {
    let slugs = named.slugs();
    Ok(db::query(c, "SELECT n FROM feeds WHERE slug = ANY($1)", &[&slugs]).await?.iter().map(|r| r.get(0)).collect())
}

/// What each named feed has to say now, in the request's order: `dirty`
/// (its position is past the cursor's), `gone` (removed by the operator),
/// `missing` (no such feed) or `scope` (the cursor doesn't decode, isn't
/// `me`'s for this feed and subscription epoch, or is past the position).
/// Empty when none has anything. ONE statement for all the named feeds.
pub async fn check(c: &impl GenericClient, hub_id: &str, me: &Account, named: &Named) -> Result<Vec<Value>, tokio_postgres::Error> {
    let slugs = named.slugs();
    let rows = db::query(
        c,
        "SELECT f.slug, f.state = 'retired', f.change_seq, COALESCE(a.sub_epoch, 0)
           FROM feeds f LEFT JOIN feed_accounts a ON a.feed_n = f.n AND a.slug = $2 AND a.owner_fp = $3
          WHERE f.slug = ANY($1)",
        &[&slugs, &me.slug, &me.fp],
    )
    .await?;
    let mut out = Vec::new();
    for (feed, cursor) in &named.0 {
        let kind = match rows.iter().find(|r| r.get::<_, String>(0) == *feed) {
            None => Some("missing"),
            Some(r) if r.get::<_, bool>(1) => Some("gone"),
            Some(r) => {
                let (position, epoch): (i64, i64) = (r.get(2), r.get(3));
                match crate::api::feeds::delivery::live_position(cursor, hub_id, me, feed, epoch) {
                    Some(at) if at < position => Some("dirty"),
                    Some(at) if at == position => None,
                    _ => Some("scope"),
                }
            }
        };
        if let Some(kind) = kind {
            out.push(json!({ "feed_id": feed, "type": kind }));
        }
    }
    Ok(out)
}
