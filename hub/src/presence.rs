//! Presence and long-poll wake-ups, per address, in memory (as in v1).
//!
//! v1 kept two process-local dicts — parked polls per slug, and the
//! monotonic time of each slug's last authenticated call — plus one global
//! change counter that every parked poll re-checked twice a second. Here each
//! address has its own slot in a lock-free map: a parked count, the last-seen
//! instant, and a `Notify` that wakes only that address's parked polls when
//! mail or a receipt arrives for it. v2's syncs (G1) park the same way, with
//! a second `Notify` per address for what only its own devices care about,
//! and one more for roster changes. A third per address wakes its parked
//! syncs when a typing heartbeat comes for it (`crate::typing`, 2026-10-13).
//!
//! v2.0.2: a parked poll or sync that ends because its client hung up (the
//! process stopped or was killed, so the connection closed) leaves the
//! address online only for `HANG_UP_GRACE`, not v1's whole window, and
//! `presence_loop` wakes parked syncs when the set online changes.
//!
//! v2.3.0: busy. An address online can be busy instead: it said so (`POST
//! /api/presence`: Orgtree's org when none of its org-inbox holders can start
//! a turn), or it is a person none of whose devices has been in use (`POST
//! /api/devices/active`) for `BUSY_AFTER`. Busy is a part of online, so a
//! client that knows nothing of it still sees the address online.
//!
//! v2.3.0 also: Do not disturb. An address can say it does not want to be
//! disturbed (`POST /api/presence {dnd}`: Orgtree's org while its outside
//! mail is set to Do not disturb). DND is a part of busy, so a client that
//! knows busy but not DND sees the address busy, and it ends as busy does
//! when the address is seen offline: offline wins over DND (user 2026-10-31
//! 09:03Z, "Offline for both").
//!
//! v2.3.0 also: a person's status. A person chooses Automatic, Online, Busy
//! or Do not disturb (`POST /api/status`: Hubchat's picker); the hub keeps it
//! in `identities.status` until they choose again (the slot's `status`, read
//! back at start by `seed_presence`). It shows only while they are online,
//! as all of this does (user 2026-10-31 09:03Z, "Offline for both"): Online
//! holds without a device in use, Busy and Do not disturb are as if said,
//! and Automatic is the rules above.
//!
//! Invisible (schema 12; user 2026-10-31 14:13Z, people only): a person
//! connected but shown offline. Everything others are told (`online`,
//! `busy`, `dnd`, the sets) is `Slot::shown_at`, which is false for them;
//! their own calls still keep them online underneath (`online_at`: their
//! parked syncs, the hour's rule, declared flags), so it changes nothing for
//! their own devices but the word `invisible` in their own answers.
//!
//! v2.6.0: active (Orgtree docket hubchat-last-seen-time-for-orgs-people-and-indep,
//! user 2026-11-24). An address online can be active now: a person while one
//! of their devices is in use, an org while it says so (`POST /api/presence
//! {active}`: one of the agents in charge of its org mailbox is mid-turn).
//! Shown as online is (never an Invisible person), and an org's say ends
//! when it is seen offline, as busy does. When it was last active is kept in
//! the database (`identities.active_at`), not here.
//!
//! v2.8.0 (`client_kinds`): full presence symmetry across all client kinds
//! (behavior-based idle-busy, chosen status, active now, active_at), retired
//! per-thread `thread_status`, and added per-thread `active` (`thread_active`,
//! live in memory) + `active_at` (in `threads.lo_active_at` / `hi_active_at`)
//! strictly for per-thread "active now" / "last seen" status.

#[cfg(all(feature = "test-clock", not(debug_assertions)))]
compile_error!("test-clock moves the presence clock and must not be used in a release build");

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::Notify;

/// seconds since the last authenticated call during which a client counts as
/// online (v1 PRESENCE_WINDOW)
pub const PRESENCE_WINDOW: Duration = Duration::from_secs(90);

/// how long an address stays online after a parked call ended because its
/// client hung up, with no call since: long enough for a poller to restart
/// or retry, short enough that a stopped client shows as gone (v2.0.2)
pub const HANG_UP_GRACE: Duration = Duration::from_secs(10);

/// how long after `POST /api/offline` a closing parked poll or sync's drop
/// skips `HANG_UP_GRACE` (handles the arrival-order race between the offline
/// call and the dropped socket's TCP FIN; cleared immediately on reconnect).
pub const OFFLINE_GRACE_SUPPRESS: Duration = Duration::from_secs(2);

/// how long an address that uses `/api/devices/active` may go without one of
/// its devices in use before it shows busy instead of online (user 2026-10-30
/// 23:06Z, "say an hour"; v2.8.0 `client_kinds`: behavior-based for any kind
/// that reports device activity). The one place it lives.
pub const BUSY_AFTER: Duration = Duration::from_secs(60 * 60);

/// An address's own choice of how it shows (`POST /api/status`, v2.3.0; all
/// kinds since v2.8.0 `client_kinds`): Automatic (the hub's rules: online,
/// busy an hour after its last device in use if it reports device activity),
/// or Online, Busy or Do not disturb whatever those say, or Invisible (offline
/// to everyone else; schema 12). Kept in `identities.status`; shown only while
/// online.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Auto,
    Online,
    Busy,
    Dnd,
    Invisible,
}

impl Status {
    /// Its word on the wire and in `identities.status`.
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Auto => "auto",
            Status::Online => "online",
            Status::Busy => "busy",
            Status::Dnd => "dnd",
            Status::Invisible => "invisible",
        }
    }

    pub fn parse(s: &str) -> Option<Status> {
        Some(match s {
            "auto" => Status::Auto,
            "online" => Status::Online,
            "busy" => Status::Busy,
            "dnd" => Status::Dnd,
            "invisible" => Status::Invisible,
            _ => return None,
        })
    }

    fn from_u8(n: u8) -> Status {
        match n {
            1 => Status::Online,
            2 => Status::Busy,
            3 => Status::Dnd,
            4 => Status::Invisible,
            _ => Status::Auto,
        }
    }
}

/// The presence clock: milliseconds since this run's start, plus one (0 is
/// "never"). The feature `test-clock` lets a test move it forward.
#[derive(Clone)]
struct Clock {
    epoch: Instant,
    skew: Arc<AtomicU64>,
}

impl Clock {
    fn now_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64 + 1 + self.skew.load(Ordering::Acquire)
    }
}

/// A live per-thread activity entry bound to an exact hub thread row (`n`) and
/// both current owner fingerprints so address turnover or thread replacement
/// can never disclose a former owner's thread names or touch a newer thread.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct LiveThread {
    pub n: i64,
    pub with: String,
    pub thread: String,
    pub reporter_fp: String,
    pub peer_fp: String,
}

pub struct Slot {
    parked: AtomicI64,
    /// milliseconds since `Presence::epoch`, plus one; 0 = never seen
    seen: AtomicU64,
    /// the same clock: when its last parked call ended with the client gone
    /// (and none was left parked); 0 = never
    hung_up: AtomicU64,
    /// the same clock: until when a graceful `POST /api/offline` suppresses
    /// `HANG_UP_GRACE` on an in-flight parked drop; 0 = inactive (cleared on
    /// any subsequent `mark_seen` or `park`)
    offline_until: AtomicU64,
    /// the address's parked polls and syncs
    notify: Notify,
    /// its parked syncs only: what only its own devices care about (a
    /// message one of them sent, a receipt one of them wrote)
    sync: Notify,
    /// its parked syncs only: a typing heartbeat came for it (`typing`)
    typing: Notify,
    /// it said it is busy (`POST /api/presence`); ends when it is seen
    /// offline
    declared_busy: AtomicBool,
    /// it said it does not want to be disturbed (`POST /api/presence`);
    /// ends when it is seen offline
    declared_dnd: AtomicBool,
    /// it said it is active now (`POST /api/presence {active}`, v2.6.0);
    /// ends when it is seen offline
    declared_active: AtomicBool,
    /// its chosen status (`Status as u8`; `POST /api/status`), kept until it
    /// chooses again: going offline does not end it
    status: AtomicU8,
    /// until when each of its devices is in use, on the presence clock in
    /// signed milliseconds: in the future while one is (its lease), the
    /// moment it stopped after that (from the database at start, before
    /// this run began). Empty if this address has never used
    /// `/api/devices/active` (so it does not auto-busy after `BUSY_AFTER`).
    fronts: Mutex<HashMap<String, i64>>,
    /// threads this address currently declares active via
    /// `POST /api/presence {thread_active}` (v2.8.0), bound to exact thread ID
    /// and owner fingerprints; cleared when seen offline or thread removed
    declared_thread_active: Mutex<HashSet<LiveThread>>,
    /// per-device active foreground thread and its lease end on the presence
    /// clock (`POST /api/devices/active {active: true, thread}`), bound to
    /// exact thread ID and owner fingerprints
    device_thread_fronts: Mutex<HashMap<String, (LiveThread, i64)>>,
    /// set when `Presence::forget` removes this slot (unregister or prune) so
    /// parked calls never serve a memory-only answer after address departure
    retired: AtomicBool,
}

impl Slot {
    fn new() -> Self {
        Slot {
            parked: AtomicI64::new(0),
            seen: AtomicU64::new(0),
            hung_up: AtomicU64::new(0),
            offline_until: AtomicU64::new(0),
            notify: Notify::new(),
            sync: Notify::new(),
            typing: Notify::new(),
            declared_busy: AtomicBool::new(false),
            declared_dnd: AtomicBool::new(false),
            declared_active: AtomicBool::new(false),
            status: AtomicU8::new(Status::Auto as u8),
            fronts: Mutex::new(HashMap::new()),
            declared_thread_active: Mutex::new(HashSet::new()),
            device_thread_fronts: Mutex::new(HashMap::new()),
            retired: AtomicBool::new(false),
        }
    }

    pub fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire)
    }
}

pub struct Presence {
    slots: papaya::HashMap<String, Arc<Slot>>,
    clock: Clock,
    /// every parked sync: the roster changed (a join, an edit, a leave)
    roster: Notify,
    /// every parked sync: the set of addresses online changed (v2.0.2)
    online: Notify,
    /// wakes `presence_loop` immediately after a graceful offline signal
    /// instead of waiting for its 1 s timer tick
    check_presence: Arc<Notify>,
    /// every waiting link take: a payload was left
    link: Notify,
    /// addresses seen offline while they said they were active (v2.6.0):
    /// they were last active then; the presence loop takes them
    /// (`take_gone_active`) and keeps that time
    gone_active: Mutex<Vec<String>>,
    /// `(reporter, thread)` entries seen offline while `reporter`
    /// declared them active (v2.8.0): `presence_loop` stamps their `active_at`
    gone_thread_active: Mutex<Vec<(String, LiveThread)>>,
    /// One-shot contact-level active entries snapshotted at a visible -> Invisible
    /// transition in `POST /api/status`: stamped once on the next `presence_loop`
    /// tick (avoiding an exact-millisecond tie with `status_since`), then held
    /// frozen while Invisible even across later disconnects.
    became_invisible_active: Mutex<Vec<String>>,
    /// One-shot per-thread active entries snapshotted at a visible -> Invisible
    /// transition in `POST /api/status`, stamped once on the next `presence_loop` tick.
    became_invisible_threads: Mutex<Vec<(String, LiveThread)>>,
    /// roster rows marked changed with no wake of their own (v2.6.0: a last
    /// active time moved): counted, so a parked sync of a device in use
    /// answers for it (`soft_roster_changed`) and a phone in a pocket is not
    /// woken
    soft_roster: AtomicU64,
}

impl Default for Presence {
    fn default() -> Self {
        Presence {
            slots: papaya::HashMap::new(),
            clock: Clock { epoch: Instant::now(), skew: Arc::new(AtomicU64::new(0)) },
            roster: Notify::new(),
            online: Notify::new(),
            check_presence: Arc::new(Notify::new()),
            link: Notify::new(),
            gone_active: Mutex::new(Vec::new()),
            gone_thread_active: Mutex::new(Vec::new()),
            became_invisible_active: Mutex::new(Vec::new()),
            became_invisible_threads: Mutex::new(Vec::new()),
            soft_roster: AtomicU64::new(0),
        }
    }
}

/// Holds an address's poll as parked; dropping it un-parks. `finish` it when
/// the call answers; dropped unfinished, the client hung up (the server
/// dropped the call with its connection), and the address is held online
/// only for `HANG_UP_GRACE` from then on.
pub struct Parked {
    slots: Vec<Arc<Slot>>,
    clock: Clock,
    check_presence: Arc<Notify>,
    finished: bool,
}

impl Parked {
    /// The call answered (or refused): an ordinary end, not a hang-up.
    pub fn finish(mut self) {
        self.finished = true;
    }
}

impl Drop for Parked {
    fn drop(&mut self) {
        let now = self.clock.now_ms();
        let mut wake_presence = false;
        for s in &self.slots {
            // never below zero, as v1's max(0, n - 1)
            let before = s.parked.fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| Some((n - 1).max(0))).unwrap_or(0);
            if !self.finished && before <= 1 {
                let until = s.offline_until.load(Ordering::Acquire);
                if until != 0 && now <= until {
                    s.hung_up.store(0, Ordering::Release);
                    wake_presence = true;
                } else {
                    s.hung_up.store(now, Ordering::Release);
                }
            }
        }
        if wake_presence {
            self.check_presence.notify_one();
        }
    }
}

impl Presence {
    fn slot(&self, slug: &str) -> Arc<Slot> {
        let map = self.slots.pin();
        if let Some(s) = map.get(slug) {
            return s.clone();
        }
        map.get_or_insert_with(slug.to_string(), || Arc::new(Slot::new())).clone()
    }

    fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    /// Move the presence clock forward (feature `test-clock`, tests only):
    /// what an hour does to presence, without waiting an hour.
    #[cfg(feature = "test-clock")]
    pub fn advance(&self, by: Duration) {
        self.clock.skew.fetch_add(by.as_millis() as u64, Ordering::AcqRel);
    }

    pub fn mark_seen(&self, slugs: &[String]) {
        let now = self.now_ms();
        for s in slugs {
            let slot = self.slot(s);
            slot.offline_until.store(0, Ordering::Release);
            slot.seen.store(now, Ordering::Release);
        }
    }

    /// Graceful offline signal (`POST /api/offline`): clears the presence
    /// window and hang-up grace on existing slots and suppresses `HANG_UP_GRACE`
    /// briefly for an already-closing parked socket whose FIN arrives after
    /// this call. Addresses with another parked call (`parked > 0`) stay online.
    pub fn mark_offline(&self, slugs: &[String]) {
        let now = self.now_ms();
        let until = now.saturating_add(OFFLINE_GRACE_SUPPRESS.as_millis() as u64);
        let map = self.slots.pin();
        let mut touched = false;
        for s in slugs {
            if let Some(slot) = map.get(s) {
                slot.offline_until.store(until, Ordering::Release);
                slot.hung_up.store(0, Ordering::Release);
                slot.seen.store(0, Ordering::Release);
                touched = true;
            }
        }
        if touched {
            self.check_presence.notify_one();
        }
    }

    /// Immediate wake-up handle for `presence_loop` after a graceful offline.
    pub fn check_presence(&self) -> tokio::sync::futures::Notified<'_> {
        self.check_presence.notified()
    }

    /// Online as everyone else is told (`Slot::shown_at`: an Invisible
    /// person is not).
    pub fn online(&self, slug: &str) -> bool {
        let map = self.slots.pin();
        map.get(slug).is_some_and(|s| s.shown_at(self.now_ms()))
    }

    /// Online, and busy (v2.3.0; `Slot::busy_if_online`).
    pub fn busy(&self, slug: &str) -> bool {
        let map = self.slots.pin();
        map.get(slug).is_some_and(|s| s.busy_at(self.now_ms()))
    }

    /// The address says it is busy, or no longer (`POST /api/presence`).
    pub fn declare_busy(&self, slug: &str, busy: bool) {
        self.slot(slug).declared_busy.store(busy, Ordering::Release);
    }

    /// Online, and Do not disturb (v2.3.0; `Slot::dnd_at`).
    pub fn dnd(&self, slug: &str) -> bool {
        let map = self.slots.pin();
        map.get(slug).is_some_and(|s| s.dnd_at(self.now_ms()))
    }

    /// The address says it does not want to be disturbed, or no longer
    /// (`POST /api/presence`).
    pub fn declare_dnd(&self, slug: &str, dnd: bool) {
        self.slot(slug).declared_dnd.store(dnd, Ordering::Release);
    }

    /// Online, and active now (v2.6.0; `Slot::active_if_online`).
    pub fn active(&self, slug: &str) -> bool {
        let map = self.slots.pin();
        map.get(slug).is_some_and(|s| {
            let now = self.now_ms();
            s.shown_at(now) && s.active_if_online(now)
        })
    }

    /// The address says it is active now, or no longer (`POST /api/presence
    /// {active}`, v2.6.0).
    pub fn declare_active(&self, slug: &str, active: bool) {
        self.slot(slug).declared_active.store(active, Ordering::Release);
    }

    /// Snapshot of what `slug` is currently shown-active on (`(contact_active,
    /// live_threads)`) at this moment. Returns `(false, [])` when `slug` is
    /// offline or already Invisible. Used when transitioning into Invisible so
    /// `active_at` is stamped once at the exact transition time and frozen
    /// while Invisible.
    pub fn shown_active_snapshot(&self, slug: &str) -> (bool, Vec<LiveThread>) {
        let now = self.now_ms();
        let map = self.slots.pin();
        let Some(slot) = map.get(slug) else { return (false, Vec::new()) };
        if !slot.shown_at(now) {
            return (false, Vec::new());
        }
        let contact = slot.device_active_at(now) || slot.declared_active.load(Ordering::Acquire);
        let mut threads: Vec<LiveThread> = slot
            .declared_thread_active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect();
        for (lt, until) in slot.device_thread_fronts.lock().unwrap_or_else(|e| e.into_inner()).values() {
            if *until > now as i64 {
                threads.push(lt.clone());
            }
        }
        threads.sort_unstable();
        threads.dedup();
        (contact, threads)
    }

    /// Replace the set of threads this address declares active
    /// (`POST /api/presence {thread_active}`, v2.8.0). Returns true if the set
    /// changed.
    pub fn declare_thread_active(&self, slug: &str, active: HashSet<LiveThread>) -> bool {
        self.declare_thread_active_preserving_stale(slug, active, &HashSet::new())
    }

    /// Replace the set of threads this address declares active while preserving
    /// any existing live thread whose `(with, thread)` appeared in the report
    /// with a stale `thread_ref` (so a delayed report for an older generation
    /// cannot clear an active lease on the replacement thread).
    pub fn declare_thread_active_preserving_stale(
        &self,
        slug: &str,
        mut active: HashSet<LiveThread>,
        preserve_pairs: &HashSet<(String, String)>,
    ) -> bool {
        let slot = self.slot(slug);
        let mut guard = slot.declared_thread_active.lock().unwrap_or_else(|e| e.into_inner());
        if !preserve_pairs.is_empty() {
            for existing in guard.iter() {
                if preserve_pairs.contains(&(existing.with.clone(), existing.thread.clone())) {
                    active.insert(existing.clone());
                }
            }
        }
        if *guard == active {
            false
        } else {
            *guard = active;
            true
        }
    }

    /// Update the foreground thread lease for `device` of `slug`
    /// (`POST /api/devices/active`, v2.8.0). Returns `(prev_active_thread, changed)`
    /// where `prev_active_thread` is the thread this device had an unexpired
    /// lease on immediately before this call (if any).
    pub fn set_device_thread(
        &self,
        slug: &str,
        device: &str,
        thread: Option<LiveThread>,
        from_now_ms: i64,
    ) -> (Option<LiveThread>, bool) {
        let now = self.now_ms() as i64;
        let slot = self.slot(slug);
        let mut guard = slot.device_thread_fronts.lock().unwrap_or_else(|e| e.into_inner());
        let prev_live = guard
            .get(device)
            .and_then(|(lt, until)| (*until > now).then(|| lt.clone()));
        let next_live = match thread {
            Some(lt) if from_now_ms > 0 => {
                let until = now.saturating_add(from_now_ms);
                guard.insert(device.to_string(), (lt.clone(), until));
                Some(lt)
            }
            _ => {
                guard.remove(device);
                None
            }
        };
        let changed = prev_live != next_live;
        (prev_live, changed)
    }

    /// Whether `reporter` is currently shown-active on exact thread `thread_n`
    /// owned by `(reporter_fp, peer_fp)`. Does not check lockdown; callers
    /// apply lockdown masking.
    pub fn is_thread_active_n(&self, reporter: &str, thread_n: i64, reporter_fp: &str, peer_fp: &str) -> bool {
        let now = self.now_ms();
        let map = self.slots.pin();
        let Some(slot) = map.get(reporter) else { return false };
        if !slot.shown_at(now) {
            return false;
        }
        let matches = |lt: &LiveThread| lt.n == thread_n && lt.reporter_fp == reporter_fp && lt.peer_fp == peer_fp;
        if slot
            .declared_thread_active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .any(matches)
        {
            return true;
        }
        let active = slot
            .device_thread_fronts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .any(|(lt, until)| *until > now as i64 && matches(lt));
        active
    }

    /// Every peer currently shown-active on a thread with `(viewer, viewer_fp)`
    /// (v2.8.0), keyed by peer address -> sorted, deduplicated `(thread_n, name)`.
    /// Excludes `viewer` itself and any peer whose lockdown is closed to `viewer`.
    pub fn thread_active_entries_for(
        &self,
        viewer: &str,
        viewer_fp: &str,
        lockdown: &crate::lockdown::Lockdowns,
    ) -> BTreeMap<String, Vec<(i64, String)>> {
        let now = self.now_ms();
        let mut out: BTreeMap<String, Vec<(i64, String)>> = BTreeMap::new();
        let viewer_slice = [viewer.to_string()];
        for (reporter, slot) in self.slots.pin().iter() {
            if reporter == viewer || !slot.shown_at(now) {
                continue;
            }
            if lockdown.closed_to(reporter, &viewer_slice) {
                continue;
            }
            let mut items: Vec<(i64, String)> = Vec::new();
            for lt in slot.declared_thread_active.lock().unwrap_or_else(|e| e.into_inner()).iter() {
                if lt.with == viewer && lt.peer_fp == viewer_fp {
                    items.push((lt.n, lt.thread.clone()));
                }
            }
            for (lt, until) in slot.device_thread_fronts.lock().unwrap_or_else(|e| e.into_inner()).values() {
                if *until > now as i64 && lt.with == viewer && lt.peer_fp == viewer_fp {
                    items.push((lt.n, lt.thread.clone()));
                }
            }
            if !items.is_empty() {
                items.sort_unstable();
                items.dedup();
                out.insert(reporter.clone(), items);
            }
        }
        out
    }

    /// Name-only projection of [`thread_active_entries_for`] for in-memory
    /// sync fingerprints and typing-only answers.
    pub fn thread_active_for(
        &self,
        viewer: &str,
        viewer_fp: &str,
        lockdown: &crate::lockdown::Lockdowns,
    ) -> BTreeMap<String, Vec<String>> {
        self.thread_active_entries_for(viewer, viewer_fp, lockdown)
            .into_iter()
            .map(|(peer, items)| {
                let mut names: Vec<String> = items.into_iter().map(|(_, name)| name).collect();
                names.sort_unstable();
                names.dedup();
                (peer, names)
            })
            .collect()
    }

    /// Purge all live per-thread reports for removed thread IDs `ns`.
    pub fn forget_threads(&self, ns: &[i64]) {
        if ns.is_empty() {
            return;
        }
        let mut changed = false;
        for (_, slot) in self.slots.pin().iter() {
            let mut decl = slot.declared_thread_active.lock().unwrap_or_else(|e| e.into_inner());
            let before = decl.len();
            decl.retain(|lt| !ns.contains(&lt.n));
            changed |= decl.len() != before;
            drop(decl);
            let mut dev = slot.device_thread_fronts.lock().unwrap_or_else(|e| e.into_inner());
            let before = dev.len();
            dev.retain(|_, (lt, _)| !ns.contains(&lt.n));
            changed |= dev.len() != before;
        }
        self.gone_thread_active.lock().unwrap_or_else(|e| e.into_inner()).retain(|(_, lt)| !ns.contains(&lt.n));
        self.became_invisible_threads.lock().unwrap_or_else(|e| e.into_inner()).retain(|(_, lt)| !ns.contains(&lt.n));
        if changed {
            self.online_changed();
        }
    }

    /// `slug` is now held by owner `new_fp`: drop any live thread activity
    /// across every slot that belonged to a different owner of `slug`.
    pub fn forget_other_owner(&self, slug: &str, new_fp: &str) {
        let mut changed = false;
        let stale = |reporter: &str, lt: &LiveThread| {
            (reporter == slug && lt.reporter_fp != new_fp) || (lt.with == slug && lt.peer_fp != new_fp)
        };
        for (reporter, slot) in self.slots.pin().iter() {
            let mut decl = slot.declared_thread_active.lock().unwrap_or_else(|e| e.into_inner());
            let before = decl.len();
            decl.retain(|lt| !stale(reporter, lt));
            changed |= decl.len() != before;
            drop(decl);
            let mut dev = slot.device_thread_fronts.lock().unwrap_or_else(|e| e.into_inner());
            let before = dev.len();
            dev.retain(|_, (lt, _)| !stale(reporter, lt));
            changed |= dev.len() != before;
        }
        self.gone_thread_active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(reporter, lt)| !stale(reporter, lt));
        self.became_invisible_threads
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(reporter, lt)| !stale(reporter, lt));
        if changed {
            self.online_changed();
        }
    }

    /// The `(reporter, thread)` entries seen offline while `reporter`
    /// declared them active, since the last call (v2.8.0).
    pub fn take_gone_thread_active(&self) -> Vec<(String, LiveThread)> {
        std::mem::take(&mut *self.gone_thread_active.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// Record the one-shot snapshot of contact/thread activity held when `slug`
    /// transitioned from a visible status into Invisible. Drained once by
    /// `presence_loop` on its next tick so `active_at` matches normal offline
    /// timing (no exact tie with `status_since`) and stays frozen afterward.
    pub fn note_invisible_transition(&self, slug: &str, contact_active: bool, threads: Vec<LiveThread>) {
        if contact_active {
            self.became_invisible_active.lock().unwrap_or_else(|e| e.into_inner()).push(slug.to_string());
        }
        if !threads.is_empty() {
            let mut guard = self.became_invisible_threads.lock().unwrap_or_else(|e| e.into_inner());
            for lt in threads {
                guard.push((slug.to_string(), lt));
            }
        }
    }

    pub fn take_invisible_active(&self) -> Vec<String> {
        std::mem::take(&mut *self.became_invisible_active.lock().unwrap_or_else(|e| e.into_inner()))
    }

    pub fn take_invisible_threads(&self) -> Vec<(String, LiveThread)> {
        std::mem::take(&mut *self.became_invisible_threads.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// The address's chosen status (`POST /api/status`, and at start from
    /// `identities.status`).
    pub fn set_status(&self, slug: &str, status: Status) {
        self.slot(slug).status.store(status as u8, Ordering::Release);
    }

    /// The status the address chose: Automatic for one that never did.
    pub fn status(&self, slug: &str) -> Status {
        let map = self.slots.pin();
        map.get(slug).map_or(Status::Auto, |s| s.chosen())
    }

    /// The address's `device` is in use until `from_now_ms` from now:
    /// `ACTIVE_FOR` for a `true` from `POST /api/devices/active`, 0 for a
    /// `false` (the moment it stopped), and at start its stored
    /// `active_until` (in the past for a device no longer in use).
    pub fn in_use_until(&self, slug: &str, device: &str, from_now_ms: i64) {
        let at = (self.now_ms() as i64).saturating_add(from_now_ms);
        let slot = self.slot(slug);
        slot.fronts.lock().unwrap_or_else(|e| e.into_inner()).insert(device.to_string(), at);
    }

    /// Test synchronization point for overlapping authenticated receives.
    #[cfg(feature = "route-test")]
    pub fn fixture_parked(&self, slug: &str) -> i64 {
        self.slot(slug).parked.load(Ordering::Acquire)
    }

    /// Park a poll for these addresses (one count per pair presented, as v1).
    pub fn park(&self, slugs: &[String]) -> Parked {
        let slots: Vec<Arc<Slot>> = slugs.iter().map(|s| self.slot(s)).collect();
        for s in &slots {
            s.offline_until.store(0, Ordering::Release);
            s.parked.fetch_add(1, Ordering::AcqRel);
        }
        Parked { slots, clock: self.clock.clone(), check_presence: self.check_presence.clone(), finished: false }
    }

    /// The wake-up handles for these addresses: call `listen` on each BEFORE
    /// checking the database, so a write landing in between is not missed.
    pub fn slots_for(&self, slugs: &[String]) -> Vec<Arc<Slot>> {
        let mut seen = std::collections::HashSet::new();
        slugs.iter().filter(|s| seen.insert(s.as_str())).map(|s| self.slot(s)).collect()
    }

    /// Mail or a receipt changed for these addresses: wake their parked
    /// polls and syncs.
    pub fn wake<'a>(&self, slugs: impl IntoIterator<Item = &'a str>) {
        let map = self.slots.pin();
        for s in slugs {
            if let Some(slot) = map.get(s) {
                slot.notify.notify_waiters();
                slot.sync.notify_waiters();
            }
        }
    }

    /// Something only these addresses' own devices see changed (a message
    /// they sent, a receipt they wrote): wake their parked syncs, not their
    /// polls, which carry neither.
    pub fn wake_sync<'a>(&self, slugs: impl IntoIterator<Item = &'a str>) {
        let map = self.slots.pin();
        for s in slugs {
            if let Some(slot) = map.get(s) {
                slot.sync.notify_waiters();
            }
        }
    }

    /// A typing heartbeat came for these addresses (`crate::typing`): wake
    /// their parked syncs (only a device in use that asked answers for it).
    pub fn typing_changed<'a>(&self, slugs: impl IntoIterator<Item = &'a str>) {
        let map = self.slots.pin();
        for s in slugs {
            if let Some(slot) = map.get(s) {
                slot.typing.notify_waiters();
            }
        }
    }

    /// The roster changed: wake every parked sync.
    pub fn roster_changed(&self) {
        self.roster.notify_waiters();
    }

    /// A roster row was marked changed with no wake of its own (v2.6.0: an
    /// org's or an agent session's last active time moved): a parked sync of
    /// a device in use answers for it, as for a change in the sets; the rest
    /// get it with their next answer.
    pub fn soft_roster_changed(&self) {
        self.soft_roster.fetch_add(1, Ordering::AcqRel);
        self.online.notify_waiters();
    }

    /// How many soft roster changes there have been (`soft_roster_changed`).
    pub fn soft_roster(&self) -> u64 {
        self.soft_roster.load(Ordering::Acquire)
    }

    /// The set online changed: wake every parked sync (only a device in use
    /// answers for it).
    pub fn online_changed(&self) {
        self.online.notify_waiters();
    }

    /// A link payload was left: every waiting take checks its own code.
    pub fn link_left(&self) {
        self.link.notify_waiters();
    }

    /// A link take's wake-up, enabled at once: call it BEFORE the check.
    pub fn link_waiter(&self) -> std::pin::Pin<Box<tokio::sync::futures::Notified<'_>>> {
        let mut w = Box::pin(self.link.notified());
        w.as_mut().enable();
        w
    }

    /// Wake every parked poll and sync (shutdown).
    pub fn wake_all(&self) {
        for (_, slot) in self.slots.pin().iter() {
            slot.notify.notify_waiters();
            slot.sync.notify_waiters();
        }
        self.roster.notify_waiters();
        self.online.notify_waiters();
        self.link.notify_waiters();
    }

    /// An address left (unregister or roster prune): forget its presence.
    pub fn forget(&self, slug: &str) {
        let map = self.slots.pin();
        if let Some(slot) = map.remove(slug) {
            slot.retired.store(true, Ordering::Release);
            slot.notify.notify_waiters();
            slot.sync.notify_waiters();
        }
    }

    /// Every address online now, sorted.
    pub fn online_now(&self) -> Vec<String> {
        self.now_sets().online
    }

    /// Every address online now, and those of them that are busy, that are
    /// on Do not disturb (v2.3.0) and that are active now (v2.6.0), all
    /// sorted, from one reading of the clock:
    /// as everyone is told them, so an Invisible person is in none.
    /// An address seen offline here stops being busy, DND and active by its own say:
    /// one that comes back says them again. A person's chosen status stays,
    /// and shows again when they are back.
    pub fn now_sets(&self) -> Sets {
        self.now_sets_with_sources().sets
    }

    /// Like [`now_sets`], also returning source breakdowns for contact-level
    /// and per-thread active tracking, all from one reading of the clock. Used
    /// by `presence_loop` to update `active_at` behaviorally without inspecting
    /// `identities.kind`.
    pub fn now_sets_with_sources(&self) -> PresenceSnapshot {
        let now = self.now_ms();
        let (mut on, mut busy, mut dnd, mut active) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let mut device_active = Vec::new();
        let (mut thread_active, mut dev_thread_active) = (Vec::new(), Vec::new());
        for (k, s) in self.slots.pin().iter() {
            if s.online_at(now) {
                if !s.shown_at(now) {
                    continue;
                }
                on.push(k.clone());
                if s.busy_if_online(now) {
                    busy.push(k.clone());
                }
                if s.dnd_if_online() {
                    dnd.push(k.clone());
                }
                let dev = s.device_active_at(now);
                let decl = s.declared_active.load(Ordering::Acquire);
                if dev {
                    device_active.push(k.clone());
                }
                if dev || decl {
                    active.push(k.clone());
                }
                for lt in s.declared_thread_active.lock().unwrap_or_else(|e| e.into_inner()).iter() {
                    thread_active.push((k.clone(), lt.clone()));
                }
                for (lt, until) in s.device_thread_fronts.lock().unwrap_or_else(|e| e.into_inner()).values() {
                    if *until > now as i64 {
                        dev_thread_active.push((k.clone(), lt.clone()));
                        thread_active.push((k.clone(), lt.clone()));
                    }
                }
            } else {
                // Invisible hides online/offline transitions too: still clear
                // declared state on disconnect, but never push into gone_* so
                // disconnect time is never stamped into active_at.
                let visible = s.chosen() != Status::Invisible;
                if s.declared_busy.load(Ordering::Acquire) {
                    s.declared_busy.store(false, Ordering::Release);
                }
                if s.declared_dnd.load(Ordering::Acquire) {
                    s.declared_dnd.store(false, Ordering::Release);
                }
                if s.declared_active.swap(false, Ordering::AcqRel) && visible {
                    self.gone_active.lock().unwrap_or_else(|e| e.into_inner()).push(k.clone());
                }
                let mut decl_threads = s.declared_thread_active.lock().unwrap_or_else(|e| e.into_inner());
                if !decl_threads.is_empty() {
                    let mut gone = self.gone_thread_active.lock().unwrap_or_else(|e| e.into_inner());
                    for lt in decl_threads.drain() {
                        if visible {
                            gone.push((k.clone(), lt));
                        }
                    }
                }
                drop(decl_threads);
                let mut dev_threads = s.device_thread_fronts.lock().unwrap_or_else(|e| e.into_inner());
                if !dev_threads.is_empty() {
                    let mut gone = self.gone_thread_active.lock().unwrap_or_else(|e| e.into_inner());
                    for (_, (lt, until)) in dev_threads.drain() {
                        if visible && until > now as i64 {
                            gone.push((k.clone(), lt));
                        }
                    }
                }
            }
        }
        on.sort_unstable();
        busy.sort_unstable();
        dnd.sort_unstable();
        active.sort_unstable();
        device_active.sort_unstable();
        thread_active.sort_unstable();
        thread_active.dedup();
        dev_thread_active.sort_unstable();
        dev_thread_active.dedup();
        PresenceSnapshot {
            sets: Sets { online: on, busy, dnd, active },
            device_active,
            thread_active,
            dev_thread_active,
        }
    }

    /// The addresses seen offline while they said they were active, since
    /// the last call (v2.6.0; `now_sets` notes them, whoever called it).
    pub fn take_gone_active(&self) -> Vec<String> {
        std::mem::take(&mut *self.gone_active.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// A sync's wake-ups: its address's syncs, the roster, the set online
    /// and typing heartbeats for it. Enabled at once, so call it BEFORE
    /// checking the database.
    pub fn sync_listener<'a>(&'a self, slot: &'a Slot) -> SyncListener<'a> {
        let mut mine = Box::pin(slot.sync.notified());
        mine.as_mut().enable();
        let mut roster = Box::pin(self.roster.notified());
        roster.as_mut().enable();
        SyncListener {
            mine,
            roster,
            online: enabled(&self.online),
            online_notify: &self.online,
            typing: enabled(&slot.typing),
            typing_notify: &slot.typing,
        }
    }

    /// The wake-up handle of one address.
    pub fn slot_of(&self, slug: &str) -> Arc<Slot> {
        self.slot(slug)
    }
}

impl Slot {
    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }

    /// A parked poll or sync, or an authenticated call within the window —
    /// except that a client that hung up on a parked call, with no call
    /// since, counts only for the grace after it hung up.
    fn online_at(&self, now_ms: u64) -> bool {
        if self.parked.load(Ordering::Acquire) > 0 {
            return true;
        }
        let seen = self.seen.load(Ordering::Acquire);
        let hung_up = self.hung_up.load(Ordering::Acquire);
        if hung_up != 0 && hung_up >= seen {
            return now_ms.saturating_sub(hung_up) < HANG_UP_GRACE.as_millis() as u64;
        }
        seen != 0 && now_ms.saturating_sub(seen) < PRESENCE_WINDOW.as_millis() as u64
    }

    /// Online as everyone else is told: online, and not a person who chose
    /// Invisible (schema 12).
    fn shown_at(&self, now_ms: u64) -> bool {
        self.online_at(now_ms) && self.chosen() != Status::Invisible
    }

    /// Online and busy (v2.3.0), as shown.
    fn busy_at(&self, now_ms: u64) -> bool {
        self.shown_at(now_ms) && self.busy_if_online(now_ms)
    }

    /// Online and Do not disturb (v2.3.0), as shown: offline wins over DND.
    fn dnd_at(&self, now_ms: u64) -> bool {
        self.shown_at(now_ms) && self.dnd_if_online()
    }

    /// Do not disturb, if online: it said so, or a person chose it.
    fn dnd_if_online(&self) -> bool {
        self.declared_dnd.load(Ordering::Acquire) || self.chosen() == Status::Dnd
    }

    /// Whether any device of this address holds an active lease past `now_ms`.
    fn device_active_at(&self, now_ms: u64) -> bool {
        self.fronts.lock().unwrap_or_else(|e| e.into_inner()).values().any(|&until| until > now_ms as i64)
    }

    /// Active now, if online (v2.6.0; symmetric across all kinds since v2.8.0):
    /// declared active via `POST /api/presence {active}` or a device lease in
    /// use via `POST /api/devices/active`.
    fn active_if_online(&self, now_ms: u64) -> bool {
        self.declared_active.load(Ordering::Acquire) || self.device_active_at(now_ms)
    }

    /// The status this address chose (`POST /api/status`), for any kind.
    fn chosen(&self) -> Status {
        Status::from_u8(self.status.load(Ordering::Acquire))
    }

    /// Busy, if online: it said so, or said Do not disturb (a part of busy),
    /// or chose Busy or Do not disturb; else, unless it chose Online, if it
    /// uses device leases (`/api/devices/active`) and none has been in use for
    /// `BUSY_AFTER`. Clients that never report device activity do not
    /// auto-busy.
    fn busy_if_online(&self, now_ms: u64) -> bool {
        if self.declared_busy.load(Ordering::Acquire) || self.declared_dnd.load(Ordering::Acquire) {
            return true;
        }
        match self.chosen() {
            Status::Busy | Status::Dnd => return true,
            Status::Online => return false,
            // never shown (`shown_at`); the hour's rule, as on Automatic
            Status::Auto | Status::Invisible => {}
        }
        let Some(last) = self.fronts.lock().unwrap_or_else(|e| e.into_inner()).values().copied().max() else {
            return false;
        };
        (now_ms as i64).saturating_sub(last) >= BUSY_AFTER.as_millis() as i64
    }
}

fn enabled(n: &Notify) -> std::pin::Pin<Box<tokio::sync::futures::Notified<'_>>> {
    let mut w = Box::pin(n.notified());
    w.as_mut().enable();
    w
}

/// The sets everyone is told, from one reading of the clock
/// (`Presence::now_sets`), each sorted.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Sets {
    pub online: Vec<String>,
    /// of them, busy (v2.3.0)
    pub busy: Vec<String>,
    /// of them, Do not disturb (v2.3.0; all in `busy` too)
    pub dnd: Vec<String>,
    /// of them, active now (v2.6.0)
    pub active: Vec<String>,
}

/// One clock reading of all presence sets and their active sources (used by
/// `sync::presence_loop`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PresenceSnapshot {
    pub sets: Sets,
    pub device_active: Vec<String>,
    pub thread_active: Vec<(String, LiveThread)>,
    pub dev_thread_active: Vec<(String, LiveThread)>,
}

pub struct SyncListener<'a> {
    mine: std::pin::Pin<Box<tokio::sync::futures::Notified<'a>>>,
    roster: std::pin::Pin<Box<tokio::sync::futures::Notified<'a>>>,
    online: std::pin::Pin<Box<tokio::sync::futures::Notified<'a>>>,
    online_notify: &'a Notify,
    typing: std::pin::Pin<Box<tokio::sync::futures::Notified<'a>>>,
    typing_notify: &'a Notify,
}

/// What woke a parked sync.
#[derive(Debug, PartialEq, Eq)]
pub enum Woke {
    /// its mail, its devices' doings or the roster: check the database
    Changed,
    /// only the set online: no database check needed
    Online,
    /// only a typing heartbeat for the address: no database check needed
    Typing,
}

impl SyncListener<'_> {
    /// Wait for a wake-up. A presence wake re-arms itself before it
    /// returns, so the caller may check and wait again without missing the
    /// next one; after `Changed`, make a new listener.
    pub async fn wait(&mut self) -> Woke {
        tokio::select! {
            _ = &mut self.mine => Woke::Changed,
            _ = &mut self.roster => Woke::Changed,
            _ = &mut self.online => {
                self.online = enabled(self.online_notify);
                Woke::Online
            }
            _ = &mut self.typing => {
                self.typing = enabled(self.typing_notify);
                Woke::Typing
            }
        }
    }
}

/// Wait until any of `slots` is woken. Each `Notified` is enabled before the
/// caller's database check, so a wake between the check and this wait
/// still counts.
pub struct Listener<'a> {
    futs: Vec<std::pin::Pin<Box<tokio::sync::futures::Notified<'a>>>>,
}

impl<'a> Listener<'a> {
    pub fn new(slots: &'a [Arc<Slot>]) -> Listener<'a> {
        let mut futs: Vec<_> = slots.iter().map(|s| Box::pin(s.notified())).collect();
        for f in futs.iter_mut() {
            f.as_mut().enable();
        }
        Listener { futs }
    }

    pub async fn wait(self) {
        if self.futs.is_empty() {
            return std::future::pending().await;
        }
        futures::future::select_all(self.futs).await;
    }
}
