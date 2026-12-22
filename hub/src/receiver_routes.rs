//! Direct-routing v1 evidence. No dependency on the public online dot.
//! Callers own the authorization, persistence and clock boundaries. In
//! particular, a nonce must never reach a log, a roster or an ordinary message.
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, Mac};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
const DAY: u64 = 86_400_000;
const LIVE: u64 = 90_000;
const DISCONNECT: u64 = 10_000;
const SKEW: u64 = 900_000;

pub(crate) struct Nonce([u8; 16]);

impl Nonce {
    fn decode(v: &Value) -> Option<Self> {
        let text = v.as_str()?;
        if text.len() != 22 {
            return None;
        }
        Some(Self(URL_SAFE_NO_PAD.decode(text).ok()?.try_into().ok()?))
    }

    /// Index by this key inside the authenticated hub and owner partition.
    pub(crate) fn key(&self) -> [u8; 32] {
        Sha256::digest(self.0).into()
    }
}

pub(crate) struct Advertisement {
    pub(crate) nonce: Nonce,
    pub(crate) generation: u64,
    pub(crate) suspend: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Error {
    Invalid,
    Overflow,
}
impl Advertisement {
    /// Reject an invalid optional section independently of ordinary mail.
    pub(crate) fn parse(routes: &Value, receiver_dedup: bool) -> Result<Option<Self>, Error> {
        let obj = routes.as_object().ok_or(Error::Invalid)?;
        if !["advertise", "generation", "suspend"]
            .iter()
            .any(|k| obj.contains_key(*k))
        {
            return Ok(None);
        }
        if !receiver_dedup {
            return Err(Error::Invalid);
        }
        let nonce = Nonce::decode(&routes["advertise"]).ok_or(Error::Invalid)?;
        let generation = routes["generation"]
            .as_str()
            .filter(|s| {
                s.len() <= 20 && !s.starts_with('0') && s.bytes().all(|b| b.is_ascii_digit())
            })
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or(Error::Invalid)?;
        let suspend = match obj.get("suspend") {
            None => false,
            Some(Value::Bool(v)) => *v,
            _ => return Err(Error::Invalid),
        };
        Ok(Some(Self {
            nonce,
            generation,
            suspend,
        }))
    }
}

/// One per (hub, current owner, nonce hash). Calls under the same lock.
/// Times in this type are monotonic ms since hub start. Keep the generation
/// floor on suspension. Expiring live evidence need not erase that floor.
/// A handle includes an allocation identity to fence late closes across
/// eviction and recreation of the same key.
#[derive(Default)]
pub(crate) struct Lease {
    generation: u64,
    suspended: bool,
    until: u64,
    latest: Option<Handle>,
    finished: bool,
}

#[derive(Clone)]
pub(crate) struct Handle(std::sync::Arc<()>);
impl Lease {
    pub(crate) fn begin(&mut self, generation: u64) -> Option<Handle> {
        if generation == 0
            || generation < self.generation
            || (generation == self.generation && self.suspended)
        {
            return None;
        }
        self.generation = generation;
        self.suspended = false;
        self.finished = false;
        let h = Handle(std::sync::Arc::new(()));
        self.latest = Some(h.clone());
        Some(h)
    }
    fn matches(&self, h: &Handle) -> bool {
        self.latest
            .as_ref()
            .is_some_and(|latest| std::sync::Arc::ptr_eq(&latest.0, &h.0))
    }
    /// Call once on a successful authenticated receive after rechecking the
    /// identity. A failed request must never produce a lease.
    pub(crate) fn finish(&mut self, h: &Handle, now: u64) -> bool {
        if self.finished || !self.matches(h) {
            return false;
        }
        self.finished = true;
        self.until = now.saturating_add(LIVE);
        true
    }
    pub(crate) fn disconnect(&mut self, h: &Handle, now: u64) -> bool {
        if !self.matches(h) {
            return false;
        }
        self.latest = None;
        self.until = self.until.min(now.saturating_add(DISCONNECT));
        true
    }
    /// The explicit authenticated suspend request is itself the newest
    /// request. Apply at admission, never from an earlier request's drop.
    pub(crate) fn suspend(&mut self, generation: u64) -> bool {
        if generation == 0 || generation < self.generation {
            return false;
        }
        self.generation = generation;
        self.suspended = true;
        self.latest = None;
        self.until = 0;
        true
    }
    pub(crate) fn ttl(&self, now: u64) -> u64 {
        self.until.saturating_sub(now).min(LIVE)
    }
}

/// One authorization-checked registration for this exact owner, installation
/// and hub. Rebuild this input from durable state after a restart. Never use
/// the provider's acceptance time or registration time as last_sync_ms.
#[derive(Clone, Copy)]
pub(crate) struct Push {
    pub(crate) last_sync_ms: Option<u64>,
    pub(crate) valid_until_ms: Option<u64>,
    /// False on lost authorization, removal, provider failure or unresolved
    /// validity. A transient failure needs new authenticated confirmation.
    pub(crate) confirmed: bool,
}
impl Push {
    pub(crate) fn ttl(&self, now: u64) -> u64 {
        if !self.confirmed {
            return 0;
        }
        let Some(age) = self.last_sync_ms.and_then(|t| now.checked_sub(t)) else {
            return 0;
        };
        DAY.saturating_sub(age)
            .min(self.valid_until_ms.unwrap_or(u64::MAX).saturating_sub(now))
            .min(LIVE)
    }
}

pub(crate) enum Visibility {
    Denied,
    Invisible,
    Visible,
}
pub(crate) enum Evidence<'a> {
    Device(&'a Nonce, u64),
    Legacy { safe: bool, ttl: u64 },
}
pub(crate) struct Scope<'a> {
    owner: &'a str,
    viewer: &'a str,
    epoch: u64,
}

fn frame(mut update: impl FnMut(&[u8]), parts: &[&[u8]]) {
    for part in parts {
        update(&(part.len() as u32).to_be_bytes());
        update(part);
    }
}
impl<'a> Scope<'a> {
    /// Public picture owner tokens only. Day skew is allowed at either
    /// edge of the hub's current UTC day, and only for the adjacent day.
    pub(crate) fn new(owner: &'a str, viewer: &'a str, epoch: u64, now_ms: u64) -> Option<Self> {
        for id in [owner, viewer] {
            if id.len() != 64
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
            {
                return None;
            }
        }
        let (day, offset) = (now_ms / DAY, now_ms % DAY);
        let valid = epoch == day
            || (offset <= SKEW && day.checked_sub(1) == Some(epoch))
            || (DAY - offset <= SKEW && epoch == day + 1);
        valid.then_some(Self {
            owner,
            viewer,
            epoch,
        })
    }
    fn alias(&self, n: &Nonce) -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(&n.0).expect("HMAC accepts 16-byte keys");
        frame(
            |v| mac.update(v),
            &[
                b"mailhub/routes/v1",
                self.owner.as_bytes(),
                self.viewer.as_bytes(),
                self.epoch.to_string().as_bytes(),
            ],
        );
        URL_SAFE_NO_PAD.encode(&mac.finalize().into_bytes()[..16])
    }
    /// An already authorized browser registration, independent of activity.
    pub(crate) fn browser_group(&self, key: &[u8]) -> Option<String> {
        if key.len() != 65 || key[0] != 4 {
            return None;
        }
        p256::PublicKey::from_sec1_bytes(key).ok()?;
        let mut sha = Sha256::new();
        frame(
            |v| sha.update(v),
            &[
                b"mailhub/webpush/v1",
                self.owner.as_bytes(),
                self.viewer.as_bytes(),
                self.epoch.to_string().as_bytes(),
                key,
            ],
        );
        Some(URL_SAFE_NO_PAD.encode(&sha.finalize()[..16]))
    }
    /// Ephemeral pseudorandom handle. This hub's process secret and 90 s
    /// monotonic window allow stateless comparison against a still-authorized
    /// registration. A restart discards every handle. Never reuse as an alias.
    fn selector(
        &self,
        secret: &[u8; 32],
        hub: &str,
        group: &str,
        registration: &str,
        now: u64,
    ) -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(secret).unwrap();
        frame(
            |b| mac.update(b),
            &[
                b"mailhub/selector/v1",
                hub.as_bytes(),
                self.viewer.as_bytes(),
                self.owner.as_bytes(),
                group.as_bytes(),
                registration.as_bytes(),
                &(now / LIVE).to_be_bytes(),
            ],
        );
        URL_SAFE_NO_PAD.encode(&mac.finalize().into_bytes()[..16])
    }
    /// Pick the strongest independent proof per installation. A peer row is
    /// valid only until its first possible change. On overflow the entire
    /// section must be discarded, never truncate and claim complete coverage.
    pub(crate) fn row(
        &self,
        address: &str,
        visibility: Visibility,
        entries: &[Evidence<'_>],
    ) -> Result<Option<Value>, Error> {
        let entries = match visibility {
            Visibility::Denied => return Ok(None),
            Visibility::Invisible => &[][..],
            Visibility::Visible => entries,
        };
        let mut devices = BTreeMap::<String, u64>::new();
        let mut legacy = false;
        let mut safe = true;
        let mut ttl = LIVE;
        for e in entries {
            match e {
                Evidence::Device(n, t) if *t > 0 => {
                    let slot = devices.entry(self.alias(n)).or_default();
                    *slot = (*slot).max((*t).min(LIVE));
                    if devices.len() > 100 {
                        return Err(Error::Overflow);
                    }
                }
                Evidence::Legacy {
                    safe: dedup,
                    ttl: t,
                } if *t > 0 => {
                    legacy = true;
                    safe &= *dedup;
                    ttl = ttl.min(*t);
                }
                _ => {}
            }
        }
        let devices: Vec<_> = devices
            .into_iter()
            .map(|(alias, t)| {
                ttl = ttl.min(t);
                json!({"alias":alias,"ttl_ms":t})
            })
            .collect();
        Ok(Some(
            json!({"address":address,"owner":self.owner,"devices":devices,"legacy_present":legacy,"all_duplicate_safe":safe,"ttl_ms":ttl}),
        ))
    }
}

#[cfg(all(feature = "route-test", not(debug_assertions)))]
compile_error!("route-test is for isolated receiver fixtures only");
mod exchange;
mod pages;
pub(crate) use exchange::{adopt, forget_old, Exchange, Table};

#[cfg(test)]
mod tests;
