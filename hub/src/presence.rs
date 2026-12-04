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
//! v2.7.0: who is listening on a thread (feature `threads`,
//! docs/v2-additions.md "Who is listening"; Orgtree docket
//! implement-threads-mail-hub-2-7-0-hubchat-1-6-0-o, user 2026-12-03). An
//! org or an agent session says, with its presence report, whether an agent
//! is there to take a new message in its threads and whether the agent that
//! handles each is in a turn now: a default and overrides per thread
//! (`ThreadStatus`). Kept here, in memory only, on the presence clock: it is
//! dropped when the address is seen offline and it lapses when the address
//! has not said it again for two of its five-minute refreshes
//! (`THREAD_STATUS_LAPSE`), so a viewer is never shown a stale one.

#[cfg(all(feature = "test-clock", not(debug_assertions)))]
compile_error!("test-clock moves the presence clock and must not be used in a release build");

use std::collections::HashMap;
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

/// how long a person may go without one of their devices in use (Hubchat in
/// front) before they show busy instead of online (user 2026-10-30 23:06Z,
/// "say an hour"; Orgtree docket
/// org-presence-busy-orange-when-no-org-inbox-holde). The one place it lives.
pub const BUSY_AFTER: Duration = Duration::from_secs(60 * 60);

/// how often an address that reports its threads' status says it again (and
/// on every change): the clients' side
pub const THREAD_STATUS_REFRESH: Duration = Duration::from_secs(5 * 60);
/// a report this old has lapsed: two missed refreshes, ten minutes, with no
/// grace on top (user 2026-12-03, approved plan section 2.4; review
/// 2026-12-04, finding 7). The one place it lives.
pub const THREAD_STATUS_LAPSE: Duration = Duration::from_secs(2 * 5 * 60);
/// overrides one report may carry
pub const THREAD_STATUS_MAX: usize = 2000;

/// What an address says of its threads (v2.7.0): for each, whether an agent
/// is listening and whether the one that handles it is in a turn now. A
/// default for all of them, and overrides by `(the other address, the
/// thread's name)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThreadStatus {
    pub default: (bool, bool),
    pub threads: HashMap<(String, String), (bool, bool)>,
}

struct Reported {
    status: ThreadStatus,
    /// when it was said, on the presence clock
    at: u64,
}

/// A person's own choice of how they show (`POST /api/status`, v2.3.0):
/// Automatic (the hub's rules: online, busy an hour after their last device
/// in use), or Online, Busy or Do not disturb whatever those say, or
/// Invisible (offline to everyone else; schema 12). Kept in
/// `identities.status`; shown only while they are online.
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

pub struct Slot {
    parked: AtomicI64,
    /// milliseconds since `Presence::epoch`, plus one; 0 = never seen
    seen: AtomicU64,
    /// the same clock: when its last parked call ended with the client gone
    /// (and none was left parked); 0 = never
    hung_up: AtomicU64,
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
    /// a person (`identities.kind`): busy for want of a device in use
    person: AtomicBool,
    /// a person's chosen status (`Status as u8`; `POST /api/status`), kept
    /// until they choose again: going offline does not end it
    status: AtomicU8,
    /// until when each of its devices is in use, on the presence clock in
    /// signed milliseconds: in the future while one is (its lease), the
    /// moment it stopped after that (from the database at start, before
    /// this run began). The latest of them is when the person was last in
    /// front; with none, they count from `born`.
    fronts: Mutex<HashMap<String, i64>>,
    /// when this run first saw the address (the presence clock)
    born: u64,
    /// what it says of its threads (v2.7.0), until it is seen offline or the
    /// report lapses
    thread_status: Mutex<Option<Reported>>,
    /// whether `thread_status` holds one (read without the lock)
    has_thread_status: AtomicBool,
}

impl Slot {
    fn new(born: u64) -> Self {
        Slot {
            parked: AtomicI64::new(0),
            seen: AtomicU64::new(0),
            hung_up: AtomicU64::new(0),
            notify: Notify::new(),
            sync: Notify::new(),
            typing: Notify::new(),
            declared_busy: AtomicBool::new(false),
            declared_dnd: AtomicBool::new(false),
            declared_active: AtomicBool::new(false),
            person: AtomicBool::new(false),
            status: AtomicU8::new(Status::Auto as u8),
            fronts: Mutex::new(HashMap::new()),
            born,
            thread_status: Mutex::new(None),
            has_thread_status: AtomicBool::new(false),
        }
    }
}

pub struct Presence {
    slots: papaya::HashMap<String, Arc<Slot>>,
    clock: Clock,
    /// every parked sync: the roster changed (a join, an edit, a leave)
    roster: Notify,
    /// every parked sync: the set of addresses online changed (v2.0.2)
    online: Notify,
    /// every waiting link take: a payload was left
    link: Notify,
    /// addresses seen offline while they said they were active (v2.6.0):
    /// they were last active then; the presence loop takes them
    /// (`take_gone_active`) and keeps that time
    gone_active: Mutex<Vec<String>>,
    /// roster rows marked changed with no wake of their own (v2.6.0: a last
    /// active time moved): counted, so a parked sync of a device in use
    /// answers for it (`soft_roster_changed`) and a phone in a pocket is not
    /// woken
    soft_roster: AtomicU64,
    /// counts the changes in what addresses say of their threads (v2.7.0):
    /// the presence loop wakes the parked syncs when it moved, and a device
    /// in use answers if what IT is told changed (it is in its print)
    thread_status_seq: AtomicU64,
}

impl Default for Presence {
    fn default() -> Self {
        Presence {
            slots: papaya::HashMap::new(),
            clock: Clock { epoch: Instant::now(), skew: Arc::new(AtomicU64::new(0)) },
            roster: Notify::new(),
            online: Notify::new(),
            link: Notify::new(),
            gone_active: Mutex::new(Vec::new()),
            soft_roster: AtomicU64::new(0),
            thread_status_seq: AtomicU64::new(0),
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
        for s in &self.slots {
            // never below zero, as v1's max(0, n - 1)
            let before = s.parked.fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| Some((n - 1).max(0))).unwrap_or(0);
            if !self.finished && before <= 1 {
                s.hung_up.store(now, Ordering::Release);
            }
        }
    }
}

impl Presence {
    fn slot(&self, slug: &str) -> Arc<Slot> {
        let map = self.slots.pin();
        if let Some(s) = map.get(slug) {
            return s.clone();
        }
        let born = self.now_ms();
        map.get_or_insert_with(slug.to_string(), || Arc::new(Slot::new(born))).clone()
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
            self.slot(s).seen.store(now, Ordering::Release);
        }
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

    /// The address says what its threads' status is (`POST /api/presence
    /// {thread_status}`, v2.7.0), or withdraws it (`None`). Counted as a
    /// change only when what anyone could be told differs from what stood.
    pub fn set_thread_status(&self, slug: &str, status: Option<ThreadStatus>) {
        let slot = self.slot(slug);
        let now = self.now_ms();
        let mut held = slot.thread_status.lock().unwrap_or_else(|e| e.into_inner());
        let stood = held.as_ref().filter(|r| !lapsed(r.at, now)).map(|r| &r.status);
        let changed = stood != status.as_ref();
        *held = status.map(|status| Reported { status, at: now });
        slot.has_thread_status.store(held.is_some(), Ordering::Release);
        drop(held);
        if changed {
            self.thread_status_seq.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// What `viewer` is told of `reporter`'s side of their open thread
    /// `thread` (v2.7.0): none for a person, and for an address nobody
    /// holds; `(false, false)` for an org or an agent session that is
    /// offline; what it says (the thread's override, else its default) while
    /// it is online and its report has not lapsed; none when it is online
    /// and says nothing (an older Orgtree) or its report lapsed.
    pub fn thread_status(&self, reporter: &str, viewer: &str, thread: &str) -> Option<(bool, bool)> {
        let map = self.slots.pin();
        // every registered address has a slot (`seed_presence` at start,
        // `register` since): none means nobody holds the address now
        let slot = map.get(reporter)?;
        if slot.person.load(Ordering::Acquire) {
            return None;
        }
        let now = self.now_ms();
        if !slot.shown_at(now) {
            return Some((false, false));
        }
        if !slot.has_thread_status.load(Ordering::Acquire) {
            return None;
        }
        let held = slot.thread_status.lock().unwrap_or_else(|e| e.into_inner());
        let r = held.as_ref().filter(|r| !lapsed(r.at, now))?;
        // one lookup key per call: the reports are small
        Some(r.status.threads.get(&(viewer.to_string(), thread.to_string())).copied().unwrap_or(r.status.default))
    }

    /// How many times what addresses say of their threads has changed
    /// (v2.7.0).
    pub fn thread_status_seq(&self) -> u64 {
        self.thread_status_seq.load(Ordering::Acquire)
    }

    /// Drop the reports that lapsed (the presence loop, every second), so a
    /// viewer's parked sync hears that the status is gone. An address seen
    /// offline loses its report in `now_sets`.
    pub fn lapse_thread_status(&self) {
        let now = self.now_ms();
        let mut dropped = false;
        for (_, s) in self.slots.pin().iter() {
            if !s.has_thread_status.load(Ordering::Acquire) {
                continue;
            }
            let mut held = s.thread_status.lock().unwrap_or_else(|e| e.into_inner());
            if held.as_ref().is_some_and(|r| lapsed(r.at, now)) {
                *held = None;
                s.has_thread_status.store(false, Ordering::Release);
                dropped = true;
            }
        }
        if dropped {
            self.thread_status_seq.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Whether the address is a person (`identities.kind`): only a person is
    /// busy for want of a device in use.
    pub fn set_person(&self, slug: &str, person: bool) {
        self.slot(slug).person.store(person, Ordering::Release);
    }

    /// A person's chosen status (`POST /api/status`, and at start from
    /// `identities.status`).
    pub fn set_status(&self, slug: &str, status: Status) {
        self.slot(slug).status.store(status as u8, Ordering::Release);
    }

    /// The status the address chose: Automatic for one that never did, and
    /// for anyone but a person.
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

    /// Park a poll for these addresses (one count per pair presented, as v1).
    pub fn park(&self, slugs: &[String]) -> Parked {
        let slots: Vec<Arc<Slot>> = slugs.iter().map(|s| self.slot(s)).collect();
        for s in &slots {
            s.parked.fetch_add(1, Ordering::AcqRel);
        }
        Parked { slots, clock: self.clock.clone(), finished: false }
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
        let now = self.now_ms();
        let (mut on, mut busy, mut dnd, mut active) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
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
                if s.active_if_online(now) {
                    active.push(k.clone());
                }
            } else {
                if s.declared_busy.load(Ordering::Acquire) {
                    s.declared_busy.store(false, Ordering::Release);
                }
                if s.declared_dnd.load(Ordering::Acquire) {
                    s.declared_dnd.store(false, Ordering::Release);
                }
                if s.declared_active.swap(false, Ordering::AcqRel) {
                    self.gone_active.lock().unwrap_or_else(|e| e.into_inner()).push(k.clone());
                }
                // v2.7.0: nor does what it said of its threads outlive it
                // (the lock first, as every writer of the two takes them:
                // a report coming in meanwhile is whole, before or after)
                if s.has_thread_status.load(Ordering::Acquire) {
                    let mut said = s.thread_status.lock().unwrap_or_else(|e| e.into_inner());
                    if s.has_thread_status.swap(false, Ordering::AcqRel) {
                        *said = None;
                        self.thread_status_seq.fetch_add(1, Ordering::AcqRel);
                    }
                }
            }
        }
        on.sort_unstable();
        busy.sort_unstable();
        dnd.sort_unstable();
        active.sort_unstable();
        Sets { online: on, busy, dnd, active }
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

    /// Active now, if online (v2.6.0): a person one of whose devices is in
    /// use (its lease runs past now), or an address that said so.
    fn active_if_online(&self, now_ms: u64) -> bool {
        if self.declared_active.load(Ordering::Acquire) {
            return true;
        }
        self.person.load(Ordering::Acquire)
            && self.fronts.lock().unwrap_or_else(|e| e.into_inner()).values().any(|&until| until > now_ms as i64)
    }

    /// The status it chose, if a person; anyone else is on Automatic.
    fn chosen(&self) -> Status {
        if !self.person.load(Ordering::Acquire) {
            return Status::Auto;
        }
        Status::from_u8(self.status.load(Ordering::Acquire))
    }

    /// Busy, if online: it said so, or said Do not disturb (a part of busy),
    /// or a person chose Busy or Do not disturb; else, unless they chose
    /// Online, a person none of whose devices has been in use for
    /// `BUSY_AFTER` (none seen: since this run first saw the address, so a
    /// restart or a new address starts online).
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
        if !self.person.load(Ordering::Acquire) {
            return false;
        }
        let last = self.fronts.lock().unwrap_or_else(|e| e.into_inner()).values().copied().max();
        let since = last.unwrap_or(self.born as i64);
        (now_ms as i64).saturating_sub(since) >= BUSY_AFTER.as_millis() as i64
    }
}

/// Has a thread status said at `at` lapsed by `now` (the presence clock)?
fn lapsed(at: u64, now: u64) -> bool {
    now.saturating_sub(at) > THREAD_STATUS_LAPSE.as_millis() as u64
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
