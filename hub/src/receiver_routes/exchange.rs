//! Live receiver evidence belongs to one Hub. A registration has independent
//! lifetime and is read back only with the current device, owner and token.
use super::*;
use crate::{
    api::pictures::owner_token,
    clock, db,
    tokens::{self, TokenGuard},
    Hub,
};
use serde_json::Map;
use std::{
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Mutex, MutexGuard, OnceLock,
    },
    time::Instant,
};
use tokio::sync::watch;

include!("storage.rs");
// Installations need generation fences for up to a day, even for suspend-only
// traffic. Keep at most 128 keys per owner plus one overflow marker.
// Successful legacy receives need only the ordinary 90 s window.
const MAX_KEYS: usize = 128;
/// How long before a caller's rows end a waiting request may already be
/// answered: time for the answer to travel and for the next request.
const EARLY: u64 = 5_000;
/// How many devices without a row are remembered one by one. Beyond it the hub
/// stops saying how long it has listened, until it restarts.
const UNSTORED_MAX: usize = 1024;
/// A device this process heard from and has no row in route_devices for: after
/// its lease nothing names it to senders. As long as there is one, the hub
/// doesn't say how long it has listened (`listening_ms`), and senders give its
/// devices the time to come back as after a restart.
#[derive(Default)]
struct Unstored {
    /// (address, device): since when
    keys: BTreeMap<(String, String), u64>,
    full: bool,
}
/// The device part of an address with more live sessions than the table
/// holds: no device ID has a NUL.
const OVERFLOW: &str = "\0overflow";
/// `,"listening_ms":` and the longest number
const LISTENING_BYTES: usize = 40;

impl Hub {
    /// Call once every listener serves, after the stored devices were read.
    #[doc(hidden)]
    pub fn listening(&self) {
        self.routes.serve();
    }
    /// Move the clock of the device leases forward (feature `test-clock`,
    /// tests only): what 90 seconds do to a lease, without waiting for them.
    #[cfg(feature = "test-clock")]
    pub fn advance_routes(&self, by: std::time::Duration) {
        self.routes.skew.fetch_add(by.as_millis() as u64, Ordering::AcqRel);
    }
}
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Slot {
    Nonce([u8; 32]),
    Legacy([u8; 32]),
    Overflow,
}
type Key = (String, Slot);
type Park = std::sync::Arc<()>;
struct Entry {
    // Each admitted legacy receive holds a clone until its own completion
    // or drop. No per-request list, and no last-writer-wins shared handle.
    parked: Park,
    slug: String,
    lease: Lease,
    last: u64,
    live: Option<Live>,
    /// When its row in route_devices was last written, and for which device.
    kept: Option<(u64, String)>,
}
impl Entry {
    fn ttl(&self, now: u64) -> u64 {
        if Park::strong_count(&self.parked) > 1 {
            LIVE
        } else {
            self.lease.ttl(now)
        }
    }
    fn retain(&self, slot: &Slot, now: u64) -> bool {
        self.ttl(now) > 0 || matches!(slot, Slot::Nonce(_)) && now.saturating_sub(self.last) < DAY
    }
    fn clear(&mut self) {
        self.live = None;
        self.kept = None;
        self.lease.latest = None;
        self.lease.until = 0;
        self.parked = Park::default();
    }
    fn release(&mut self, park: &Park, now: u64, success: bool) {
        if Park::ptr_eq(park, &self.parked) {
            if success {
                self.lease.until = now.saturating_add(LIVE);
            } else if Park::strong_count(park) == 2 {
                // Another successful call sharing credentials could still
                // be active. A disconnect cannot shorten its independent TTL.
                self.lease.until = self.lease.until.max(now.saturating_add(DISCONNECT));
            }
        }
    }
}
struct Live {
    nonce: Option<Nonce>,
    device: Option<String>,
    token: Option<String>,
    safe: bool,
}

pub(crate) struct Table {
    start: Instant,
    /// tests only (feature `test-clock`): time that passed without waiting
    skew: AtomicU64,
    /// when every listener began to serve, on this clock
    serving: OnceLock<u64>,
    unstored: Mutex<Unstored>,
    entries: Mutex<BTreeMap<Key, Entry>>,
    changed: watch::Sender<()>,
    turn: AtomicUsize,
    secret: [u8; 32],
}
impl Default for Table {
    fn default() -> Self {
        let mut secret = [0; 32];
        getrandom::getrandom(&mut secret).expect("receiver cursor entropy");
        Self {
            secret,
            start: Instant::now(),
            skew: AtomicU64::new(0),
            serving: OnceLock::new(),
            unstored: Default::default(),
            entries: Default::default(),
            changed: watch::channel(()).0,
            turn: AtomicUsize::new(0),
        }
    }
}
impl Table {
    fn now(&self) -> u64 {
        (self.start.elapsed().as_millis() as u64).saturating_add(self.skew.load(Ordering::Acquire))
    }
    /// Every listener serves from now on: devices can be heard.
    pub(crate) fn serve(&self) {
        let _ = self.serving.set(self.now());
    }
    /// `listening_ms`: how long this process has been taking receives from
    /// devices, by a clock that never jumps. None before the listeners serve,
    /// and while a device is known that could not be stored: its absence from
    /// the lists would then say nothing.
    fn listening(&self) -> Option<u64> {
        let (now, start) = (self.now(), *self.serving.get()?);
        let mut u = self.unstored.lock().unwrap_or_else(|p| p.into_inner());
        // after 30 days a stored device isn't named either
        u.keys.retain(|_, at| now.saturating_sub(*at) < 30 * DAY);
        (!u.full && u.keys.is_empty()).then(|| now.saturating_sub(start))
    }
    /// Whether this device's row could be written. Not part of an `Entry`:
    /// those go with their lease.
    fn stored(&self, slug: &str, device: &str, ok: bool) {
        let mut u = self.unstored.lock().unwrap_or_else(|p| p.into_inner());
        if ok {
            if !u.keys.is_empty() {
                u.keys.remove(&(slug.to_owned(), device.to_owned()));
            }
        } else {
            // the 30 days count from its last receive, as for a stored device
            let key = (slug.to_owned(), device.to_owned());
            if u.keys.len() < UNSTORED_MAX || u.keys.contains_key(&key) {
                let now = self.now();
                u.keys.insert(key, now);
            } else {
                u.full = true;
            }
        }
    }
    fn lock(&self) -> MutexGuard<'_, BTreeMap<Key, Entry>> {
        self.entries.lock().unwrap_or_else(|p| p.into_inner())
    }
    pub(crate) fn signal(&self) {
        if cfg!(mh_routes) {
            self.changed.send_replace(());
        }
    }
    pub(crate) fn revoke(&self, slug: &str, device: &str) {
        if !cfg!(mh_routes) {
            return;
        }
        let mut entries = self.lock();
        for entry in entries.values_mut().filter(|e| e.slug == slug) {
            if entry.live.as_ref().and_then(|v| v.device.as_deref()) == Some(device) {
                entry.clear();
            }
        }
        self.signal();
    }
    pub(crate) fn offline(&self, slugs: &[String]) {
        if !cfg!(mh_routes) || slugs.is_empty() {
            return;
        }
        let mut m = self.lock();
        for entry in m.values_mut().filter(|v| slugs.contains(&v.slug)) {
            entry.clear();
        }
        self.signal()
    }
    pub(crate) fn prune(&self) {
        let now = self.now();
        self.lock().retain(|(_, slot), v| {
            if v.ttl(now) == 0 {
                v.live = None
            }
            v.retain(slot, now)
        });
    }
}

fn valid_request(v: &Value) -> bool {
    let Some(o) = v.as_object() else { return false };
    if o.get("want").is_some_and(|v| !v.is_boolean()) {
        return false;
    }
    let want = o.get("want") == Some(&Value::Bool(true));
    if !want {
        return !["rev", "next", "epoch"].iter().any(|k| o.contains_key(*k));
    }
    if !o.get("epoch").is_some_and(Value::is_u64) {
        return false;
    }
    match (o.get("rev"), o.get("next")) {
        (None, None) => true,
        (Some(Value::String(r)), None) => !r.is_empty() && r.len() <= 64,
        (None, Some(Value::String(n))) => n.len() == 48 && URL_SAFE_NO_PAD.decode(n).is_ok(),
        _ => false,
    }
}
struct Session {
    park: Option<Park>,
    slug: String,
    fp: String,
    owner: String,
    device: Option<String>,
    token: Option<String>,
    requests: Vec<(&'static str, Value)>,
    ad: Option<Advertisement>,
    safe: bool,
    key: Key,
    handle: Option<Handle>,
    bad: bool,
}
pub(crate) struct Exchange<'a> {
    hub: &'a Hub,
    sessions: Vec<Session>,
    poll: bool,
    watch: watch::Receiver<()>,
    complete: bool,
    wake_ms: Option<u64>,
    /// When the request got here, on the table's clock.
    asked: u64,
    /// When rows end that came in several pages, whose revision doesn't say.
    paged: BTreeMap<(String, &'static str), u64>,
}

impl<'a> Exchange<'a> {
    pub(crate) fn new(hub: &'a Hub, poll: bool) -> Self {
        Self {
            hub,
            sessions: Vec::new(),
            poll,
            watch: hub.routes.changed.subscribe(),
            complete: false,
            wake_ms: None,
            asked: hub.routes.now(),
            paged: BTreeMap::new(),
        }
    }
    /// Only after the caller and device are authenticated. No fields are
    /// selected by a slug supplied solely in the optional request.
    pub(crate) fn add(
        &mut self,
        slug: &str,
        fp: &str,
        device: Option<&str>,
        guard: Option<&TokenGuard>,
        body: &Map<String, Value>,
    ) {
        if !self.hub.routes_on() || self.sessions.iter().any(|s| s.slug == slug) {
            return;
        }
        let field = |name: &str| {
            body.get(name)
                .and_then(|v| if self.poll { v.get(slug) } else { Some(v) })
        };
        let safe = field("receiver_dedup_v1") == Some(&Value::Bool(true));
        let section = field("routes");
        let requests = ["routes", "push_dedup"]
            .into_iter()
            .filter_map(|name| {
                field(name)
                    .filter(|v| v.get("want") == Some(&Value::Bool(true)))
                    .map(|v| (name, v.clone()))
            })
            .collect();
        let parsed = section
            .map(|r| Advertisement::parse(r, safe))
            .unwrap_or(Ok(None));
        let malformed_map = self.poll
            && ["routes", "push_dedup", "receiver_dedup_v1"]
                .iter()
                .any(|name| body.get(*name).is_some_and(|v| !v.is_object()));
        let mut bad = parsed.is_err()
            || malformed_map
            || field("receiver_dedup_v1").is_some_and(|v| !v.is_boolean())
            || [section, field("push_dedup")]
                .into_iter()
                .flatten()
                .any(|r| !valid_request(r));
        let ad = if bad { None } else { parsed.ok().flatten() };
        let safe = safe && !bad;
        let owner = owner_token(slug, fp);
        let token = guard.and_then(TokenGuard::route_id).map(str::to_owned);
        let legacy = || {
            let mut h = Sha256::new();
            frame(
                |b| h.update(b),
                &[
                    b"legacy",
                    device.unwrap_or_default().as_bytes(),
                    token.as_deref().unwrap_or_default().as_bytes(),
                    &[safe as u8],
                ],
            );
            h.finalize().into()
        };
        let mut key = (
            owner.clone(),
            ad.as_ref()
                .map(|a| Slot::Nonce(a.nonce.key()))
                .unwrap_or_else(|| Slot::Legacy(legacy())),
        );
        let table = &self.hub.routes;
        let now = table.now();
        let mut entries = table.lock();
        if !entries.contains_key(&key) {
            let range = || (owner.clone(), Slot::Nonce([0; 32]))..(owner.clone(), Slot::Overflow);
            if entries.range(range()).count() >= MAX_KEYS {
                let cold: Vec<_> = entries
                    .range(range())
                    .filter(|(k, e)| !e.retain(&k.1, now))
                    .map(|(k, _)| k.clone())
                    .collect();
                if cold.is_empty() {
                    key.1 = Slot::Overflow;
                    bad = true;
                    // it gets no row, so nothing names it once its lease is over
                    table.stored(slug, OVERFLOW, false);
                } else {
                    for k in cold {
                        entries.remove(&k);
                    }
                }
            }
        }
        let entry = entries.entry(key.clone()).or_insert_with(|| Entry {
            parked: Park::default(),
            slug: slug.into(),
            lease: Lease::default(),
            last: now,
            live: None,
            kept: None,
        });
        entry.last = now;
        let mut park = None;
        let handle = match &ad {
            _ if !matches!(key.1, Slot::Nonce(_)) => {
                let new = entry.ttl(now) == 0 || entry.live.is_none();
                entry.live = Some(Live {
                    nonce: None,
                    // Overflow summarizes many credentials. Revoking one
                    // device must not clear the other sessions' warning.
                    device: device
                        .filter(|_| key.1 != Slot::Overflow)
                        .map(str::to_owned),
                    token: token.clone().filter(|_| key.1 != Slot::Overflow),
                    safe,
                });
                park = Some(entry.parked.clone());
                if new {
                    table.signal()
                }
                None
            }
            Some(a) if a.suspend => {
                if entry.lease.suspend(a.generation) {
                    entry.live = None;
                    table.signal()
                } else {
                    bad = true
                }
                None
            }
            Some(a) => entry.lease.begin(a.generation),
            None => unreachable!("nonce key requires advertisement"),
        };
        if park.is_none() && handle.is_none() && !ad.as_ref().is_some_and(|a| a.suspend) {
            bad = true
        }
        self.sessions.push(Session {
            park,
            slug: slug.into(),
            fp: fp.into(),
            owner,
            device: device.map(str::to_owned),
            token,
            requests,
            ad,
            safe,
            key,
            handle,
            bad,
        })
    }
    pub(crate) fn wait(&self, wait: f64) -> f64 {
        if self
            .sessions
            .iter()
            .any(|s| s.ad.as_ref().is_some_and(|a| a.suspend))
        {
            return 0.;
        }
        if self
            .sessions
            .iter()
            .any(|s| !s.requests.is_empty() || s.ad.is_some() || s.safe)
        {
            wait.min(25.)
        } else {
            wait
        }
    }
    pub(crate) async fn changed(&mut self) {
        if let Some(ms) = self.wake_ms {
            tokio::select! {_ = self.watch.changed()=>{}, _ = tokio::time::sleep(std::time::Duration::from_millis(ms))=>{}}
        } else {
            std::future::pending().await
        }
    }
    // A private wake is a reason to recheck, not proof that this viewer
    // may learn a change. Never answer solely for hidden activity.
    pub(crate) async fn news(&mut self) -> bool {
        if self.sessions.iter().all(|s| s.requests.is_empty()) {
            return false;
        }
        self.watch.borrow_and_update();
        let Ok(view) = self.view().await else {
            return true;
        };
        let now = self.hub.routes.now();
        let mut wake = LIVE;
        for s in &self.sessions {
            for (section, req) in &s.requests {
                let Some(rev) = req.get("rev").and_then(Value::as_str) else {
                    return true;
                };
                if rev.len() > 64 || req.get("next").is_some() {
                    return true;
                }
                let Ok(snapshot) = view.snapshot(self.hub, s, req, section) else {
                    return true;
                };
                let (rev, due) = Snapshot::told(rev);
                if snapshot.rev != rev {
                    return true;
                }
                wake = wake.min(snapshot.ttl);
                // The same content, but the caller's own rows are about to
                // end: answer as soon as the hub has something that lasts
                // longer. If it has nothing better yet, saying the same again
                // helps nobody and would make the caller ask in a tight loop.
                let left = due
                    .unwrap_or_else(|| *self.paged.entry((s.slug.clone(), *section)).or_insert(now + snapshot.ttl))
                    .saturating_sub(now);
                if left > EARLY {
                    wake = wake.min(left - EARLY);
                } else if snapshot.ttl > left + 1_000 {
                    return true;
                } else {
                    wake = wake.min(1_000);
                }
            }
        }
        self.wake_ms = Some(wake.max(1));
        false
    }

    /// After an ordinary successful response. Extension failures must not
    /// consume an otherwise deliverable mail response.
    pub(crate) async fn finish(&mut self, out: &mut Value) {
        if self.sessions.is_empty() {
            return;
        }
        let table = &self.hub.routes;
        for s in &mut self.sessions {
            if !s.bad && authorized(self.hub, s.token.as_deref()) {
                // Ok without a row is a device that was signed out or removed: it isn't
                // named while open either.
                let kept = s.keep(self.hub).await;
                table.stored(&s.slug, s.device.as_deref().unwrap_or_default(), kept.is_ok());
                if let Err(e) = kept {
                    tracing::warn!(error = %format!("{e:#}"), "could not keep a device for senders");
                }
            }
            if let Some(park) = s.park.take() {
                let mut entries = table.lock();
                if let Some(e) = entries.get_mut(&s.key) {
                    e.release(&park, table.now(), authorized(self.hub, s.token.as_deref()));
                }
                drop(park);
                continue;
            }
            if s.bad || !authorized(self.hub, s.token.as_deref()) {
                s.bad = true;
                continue;
            }
            if let (false, Some(device), Some(ad)) = (self.poll, &s.device, &s.ad) {
                if !s.persist(self.hub, device, ad).await.unwrap_or(false) {
                    s.bad = true;
                    continue;
                }
            }
            let Some(handle) = &s.handle else { continue };
            let now = table.now();
            let mut all = table.lock();
            let Some(e) = all.get_mut(&s.key) else {
                continue;
            };
            let new = e.lease.ttl(now) == 0 || e.live.is_none();
            if e.lease.finish(handle, now) {
                e.live = Some(Live {
                    device: s.device.clone(),
                    nonce: s.ad.as_ref().map(|a| Nonce(a.nonce.0)),
                    token: s.token.clone(),
                    safe: s.safe,
                });
                if new {
                    table.signal()
                }
            } else {
                s.bad = true
            }
        }
        self.complete = true;
        let mut asks: Vec<_> = self
            .sessions
            .iter()
            .flat_map(|s| {
                s.requests
                    .iter()
                    .map(move |(section, req)| (s, *section, req))
            })
            .collect();
        if asks.is_empty() {
            return;
        }
        // Read before the lists: a device whose row is written in between is then
        // missing from a list that carries no time, never from one that does.
        let listening = table.listening();
        let Ok(view) = self.view().await else { return };
        let n = asks.len();
        asks.rotate_left(table.turn.fetch_add(1, Ordering::Relaxed) % n);
        // Include both section names and wrappers in the shared limit.
        let mut remaining = 64 * 1024 - 64;
        let mut pages = Map::new();
        for (i, (s, section, req)) in asks.into_iter().enumerate() {
            let overhead = if self.poll {
                serde_json::to_vec(&s.slug).unwrap().len() + 2
            } else {
                0
            };
            let budget = (remaining / (n - i))
                .max(10 * 1024)
                .min(remaining)
                .saturating_sub(overhead);
            // Said per answer and never part of `rev` or of `news()`: a growing
            // time is no news. Its bytes come out of the page's budget.
            let listening = listening.filter(|_| section == "routes");
            let room = if listening.is_some() { LISTENING_BYTES } else { 0 };
            let budget = budget.saturating_sub(room);
            if budget < 128 {
                continue;
            }
            let mut page = if s.bad && section == "routes" {
                json!({"error":"invalid_route"})
            } else {
                match view.snapshot(self.hub, s, req, section) {
                    Ok(snapshot) => snapshot.since(self.asked, table.now()).page(req, budget),
                    Err(error) => error,
                }
            };
            if let (Some(ms), None) = (listening, page.get("error")) {
                page["listening_ms"] = json!(ms);
            }
            let bytes = serde_json::to_vec(&page).unwrap().len() + overhead;
            if bytes > remaining {
                continue;
            }
            if self.poll {
                let wrapped = pages
                    .entry(section)
                    .or_insert_with(|| Value::Object(Map::new()));
                wrapped[&s.slug] = page;
            } else {
                pages.insert(section.to_string(), page);
            }
            remaining -= bytes;
        }
        for (name, value) in pages {
            out[&name] = value;
        }
    }
}
impl Drop for Exchange<'_> {
    fn drop(&mut self) {
        if self.complete || self.sessions.is_empty() {
            return;
        }
        let table = &self.hub.routes;
        let mut m = table.lock();
        for s in &mut self.sessions {
            if let Some(park) = s.park.take() {
                if let Some(e) = m.get_mut(&s.key) {
                    e.release(&park, table.now(), false);
                }
                drop(park);
                table.signal();
            }
            if let (Some(h), Some(e)) = (&s.handle, m.get_mut(&s.key)) {
                if e.lease.disconnect(h, table.now()) {
                    table.signal()
                }
            }
        }
    }
}
fn authorized(h: &Hub, token: Option<&str>) -> bool {
    match tokens::effective_secure(&h.cfg) {
        tokens::SecureState::Disabled { .. } => true,
        tokens::SecureState::Enabled { .. } => {
            token.is_some_and(|id| h.tokens.is_active_member_id(id))
        }
        tokens::SecureState::Invalid => false,
    }
}
