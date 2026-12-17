//! The feed limits: the one history cap, `max_feed_history` (contract A1,
//! A8), and the bounds every page keeps (A7). Feeds have no limits of their
//! own beyond these and the hub's existing ones (user ruling: "no limits").

use serde_json::Value;

use crate::config::Config;

/// The startup default of `HUB_MAX_FEED_HISTORY` (decided, A8).
pub const DEFAULT_MAX_FEED_HISTORY: u32 = 256;

/// A read's posts when no `limit` is given: 32, or the cap when lower (A8).
pub const DEFAULT_READ_LIMIT: u32 = 32;

/// The 256 KiB target for one page's encoded items (A7): a page ends before
/// the next whole item would pass it; a first item alone above it comes
/// whole on its own page.
pub const PAGE_BYTES: usize = 256 * 1024;

/// Other paged lists (list, subscribers): 50 by default, 100 at most (A7).
pub const LIST_DEFAULT: i64 = 50;
pub const LIST_MAX: i64 = 100;

/// How many post rows one page may look at before it stops with a
/// continuation, so a page of a reader whose blocks hide a long run still
/// costs bounded work (A7 "Bound scan work even for filtered pages"). Not a
/// limit on anything a caller sees: the page ends early and continues.
pub const SCAN_BUDGET: i64 = 4096;

/// Why the cap could not be read: answered 503 rather than silently
/// changing it (A1).
#[derive(Debug)]
pub struct InvalidCap;

/// The effective cap: the runtime file's `max_feed_history` when the file
/// and the key are there, the startup value otherwise. Read once per
/// request that uses it. A malformed file or value is `InvalidCap`.
pub fn max_feed_history(cfg: &Config) -> Result<u32, InvalidCap> {
    let Some(path) = &cfg.runtime_config_file else { return Ok(cfg.max_feed_history) };
    let text = match std::fs::read(path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(cfg.max_feed_history),
        Err(_) => return Err(InvalidCap),
    };
    let v: Value = serde_json::from_slice(&text).map_err(|_| InvalidCap)?;
    let Value::Object(obj) = &v else { return Err(InvalidCap) };
    match obj.get("max_feed_history") {
        None => Ok(cfg.max_feed_history),
        Some(Value::Number(n)) if !n.is_f64() => match n.as_u64() {
            Some(l) if l > 0 && l <= u32::MAX as u64 => Ok(l as u32),
            _ => Err(InvalidCap),
        },
        _ => Err(InvalidCap),
    }
}

/// The default `limit` of read and subscribe under cap `max`.
pub fn default_limit(max: u32) -> u32 {
    DEFAULT_READ_LIMIT.min(max)
}
