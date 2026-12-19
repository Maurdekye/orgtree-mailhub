//! Who has a feed open: the parked `sync` requests that name a feed in
//! `feeds_view` (the viewing room, feature `feed_view`; the feeds design's
//! feed-view-addendum.md V2 and V4). MEMORY ONLY: nothing about viewers is
//! stored, logged with a feed's name, counted in an API answer or shown on
//! the operator's page.
//!
//! An entry is a `Watch`, owned by the request's own future: it is made when
//! the request parks and removed by its `Drop`, so every ending (answered,
//! replaced on the stream, the connection closed, refused, shutdown) takes it
//! with it.
//!
//! The wake (`changed`) only wakes: the request then compares each named
//! feed's change position with its cursor (`api::sync`), so a wake for more
//! feeds than needed is harmless and a missed one only delays, by at most the
//! request's `wait`. Each entry's `Notify` keeps one permit, so a change
//! between the request's check and its wait is not lost.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

use crate::api::Hub;

/// The parked requests that name each feed (by its internal key, which never
/// leaves the process).
#[derive(Default)]
pub struct Viewers {
    inner: Mutex<HashMap<i64, HashMap<u64, Arc<Notify>>>>,
    next: AtomicU64,
}

/// One request's entries: under each feed it names, woken through `notify`.
pub struct Watch {
    viewers: Arc<Viewers>,
    id: u64,
    feeds: Vec<i64>,
    pub notify: Arc<Notify>,
}

impl Viewers {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<i64, HashMap<u64, Arc<Notify>>>> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Enter one request under the feeds `ns` (it names them and they
    /// exist); the entries last as long as the returned `Watch`.
    pub fn watch(self: &Arc<Self>, ns: &[i64]) -> Watch {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let notify = Arc::new(Notify::new());
        let mut feeds = ns.to_vec();
        feeds.sort_unstable();
        feeds.dedup();
        let mut map = self.lock();
        for n in &feeds {
            map.entry(*n).or_default().insert(id, notify.clone());
        }
        Watch { viewers: self.clone(), id, feeds, notify }
    }

    /// Wake every request that names the feed `n`.
    pub fn wake(&self, n: i64) {
        if let Some(m) = self.lock().get(&n) {
            m.values().for_each(|w| w.notify_one());
        }
    }

    /// Wake every request that names any feed (a change whose feed is not
    /// known here).
    pub fn wake_all(&self) {
        self.lock().values().flat_map(HashMap::values).for_each(|w| w.notify_one());
    }

    /// How many (request, feed) entries exist now. For the tests that prove an
    /// entry never outlives its request; never in an answer or a log.
    pub fn entries(&self) -> usize {
        self.lock().values().map(HashMap::len).sum()
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        let mut map = self.viewers.lock();
        for n in &self.feeds {
            if let Some(m) = map.get_mut(n) {
                m.remove(&self.id);
                if m.is_empty() {
                    map.remove(n);
                }
            }
        }
    }
}

/// After the commit of a change to the feed `n`: wake the requests viewing
/// it and the fan-out worker (every path that records a feed change calls
/// this instead of `hub.feed_fanout.notify_one()` alone).
pub fn changed(hub: &Hub, n: i64) {
    hub.feed_viewers.wake(n);
    hub.feed_fanout.notify_one();
}
