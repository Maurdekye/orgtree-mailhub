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
        atomic::{AtomicUsize, Ordering},
        Mutex, MutexGuard,
    },
    time::Instant,
};
use tokio::sync::watch;

include!("storage.rs");
type Key = (String, [u8; 32]);
struct Entry {
    slug: String,
    lease: Lease,
    last: u64,
    live: Option<Live>,
}
struct Live {
    nonce: Option<Nonce>,
    device: Option<String>,
    token: Option<String>,
    safe: bool,
}

pub(crate) struct Table {
    start: Instant,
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
            entries: Default::default(),
            changed: watch::channel(()).0,
            turn: AtomicUsize::new(0),
        }
    }
}
impl Table {
    fn now(&self) -> u64 {
        self.start.elapsed().as_millis() as u64
    }
    fn lock(&self) -> MutexGuard<'_, BTreeMap<Key, Entry>> {
        self.entries.lock().unwrap_or_else(|p| p.into_inner())
    }
    pub(crate) fn signal(&self) {
        if cfg!(feature = "route-test") {
            self.changed.send_replace(());
        }
    }
    pub(crate) fn revoke(&self, slug: &str, device: &str) {
        if !cfg!(feature = "route-test") {
            return;
        }
        let mut entries = self.lock();
        for entry in entries.values_mut().filter(|e| e.slug == slug) {
            if entry.live.as_ref().and_then(|v| v.device.as_deref()) == Some(device) {
                entry.live = None;
                entry.lease.until = 0;
                entry.lease.latest = None;
            }
        }
        self.signal();
    }
    pub(crate) fn offline(&self, slugs: &[String]) {
        if !cfg!(feature = "route-test") || slugs.is_empty() {
            return;
        }
        let mut m = self.lock();
        for entry in m.values_mut().filter(|v| slugs.contains(&v.slug)) {
            entry.live = None;
            entry.lease.latest = None;
            entry.lease.until = 0;
        }
        self.signal()
    }
    pub(crate) fn prune(&self) {
        let now = self.now();
        self.lock().retain(|_, v| {
            if v.lease.ttl(now) == 0 {
                v.live = None
            }
            now.saturating_sub(v.last) < DAY
        });
    }
}

struct Session {
    slug: String,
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
        if !cfg!(feature = "route-test") || self.sessions.iter().any(|s| s.slug == slug) {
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
        let mut bad = parsed.is_err();
        let ad = parsed.ok().flatten();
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
        let key = (
            owner.clone(),
            ad.as_ref().map(|a| a.nonce.key()).unwrap_or_else(legacy),
        );
        let table = &self.hub.routes;
        let now = table.now();
        let mut entries = table.lock();
        let entry = entries.entry(key.clone()).or_insert_with(|| Entry {
            slug: slug.into(),
            lease: Lease::default(),
            last: now,
            live: None,
        });
        entry.last = now;
        let handle = match &ad {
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
            None => entry.lease.begin(1),
        };
        if handle.is_none() && !ad.as_ref().is_some_and(|a| a.suspend) {
            bad = true
        }
        self.sessions.push(Session {
            slug: slug.into(),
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
                if snapshot.rev != rev {
                    return true;
                }
                wake = wake.min(snapshot.ttl);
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
            if budget < 128 {
                continue;
            }
            let page = if s.bad && section == "routes" {
                json!({"error":"invalid_route"})
            } else {
                match view.snapshot(self.hub, s, req, section) {
                    Ok(snapshot) => snapshot.page(req, budget),
                    Err(error) => error,
                }
            };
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
        for s in &self.sessions {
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
