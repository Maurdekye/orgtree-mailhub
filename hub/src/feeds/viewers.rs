//! Who has a feed open: the parked `sync` requests that name a feed in
//! `feeds_view` (the viewing room, feature `feed_view`; the feeds design's
//! feed-view-addendum.md V2 and V4). MEMORY ONLY: nothing about viewers is
//! stored, logged with a feed's name, counted in an API answer or shown on
//! the operator's page.

use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

/// The parked requests that name each feed (by its internal key, which never
/// leaves the process).
#[derive(Default)]
pub struct Viewers {
    inner: Mutex<HashMap<i64, HashMap<u64, Arc<Notify>>>>,
    next: AtomicU64,
}

impl Viewers {
    /// How many (request, feed) entries exist now. For the tests that prove an
    /// entry never outlives its request; never in an answer or a log.
    pub fn entries(&self) -> usize {
        let _ = &self.next;
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).values().map(HashMap::len).sum()
    }
}
