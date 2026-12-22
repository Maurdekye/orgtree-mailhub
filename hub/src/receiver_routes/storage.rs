// Private, unlogged data loaded only for authenticated observation requests.
// A hub registry holds no live lease across restart. Push revalidation
// includes current ownership, device and both token checks.
use super::pages::Snapshot;
use deadpool_postgres::GenericClient;
use std::collections::BTreeSet;

impl Session {
    async fn persist(&self, h: &Hub, device: &str, ad: &Advertisement) -> anyhow::Result<bool> {
        let mut c = h.db.get().await?;
        let tx = c.transaction().await?;
        let row = db::query_opt(
            &tx,
            "SELECT p.route_nonce,p.route_generation,p.route_suspended,p.admitted_by_token_id,
           p.route_owner,i.fingerprint FROM device_push p
           JOIN devices d USING (slug,device_id) JOIN identities i USING(slug)
           WHERE p.slug=$1 AND p.device_id=$2 AND d.revoked_at IS NULL FOR UPDATE OF p",
            &[&self.slug, &device],
        )
        .await?;
        let Some(row) = row else { return Ok(true) };
        if !authorized(h, row.get(3)) || owner_token(&self.slug, row.get(5)) != self.owner {
            return Ok(false);
        }
        if row.get::<_, Option<&str>>(4) == Some(self.owner.as_str())
            && row.get::<_, Option<&[u8]>>(0) == Some(ad.nonce.0.as_slice())
        {
            let generation = row
                .get::<_, Option<&str>>(1)
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            if generation > ad.generation
                || (generation == ad.generation && row.get::<_, Option<bool>>(2) == Some(true))
            {
                return Ok(false);
            }
        }
        let latest = h
            .routes
            .lock()
            .get(&self.key)
            .is_some_and(|entry| match &self.handle {
                Some(handle) => entry.lease.matches(handle),
                None => entry.lease.suspended && entry.lease.generation == ad.generation,
            });
        if !latest || !authorized(h, self.token.as_deref()) {
            return Ok(false);
        }
        db::execute(&tx,"UPDATE device_push SET route_nonce=$3,route_owner=$4,route_generation=$5,route_suspended=$6,
                 route_synced_at=$7,route_token=$8 WHERE slug=$1 AND device_id=$2",
                 &[&self.slug,&device,&&ad.nonce.0[..],&self.owner,&ad.generation.to_string(),&ad.suspend,&clock::now(),&self.token]).await?;
        tx.commit().await?;
        Ok(true)
    }
}
#[derive(Default)]
struct Peer {
    overflow: bool,
    owner: String,
    active: BTreeSet<String>,
    receivers: Vec<(Nonce, u64)>,
    browsers: BTreeMap<String, Vec<u8>>,
    legacy: Vec<(bool, u64)>,
}
struct View(BTreeMap<String, Peer>);
impl Exchange<'_> {
    async fn view(&self) -> anyhow::Result<View> {
        let mut view = View(BTreeMap::new());
        let c = self.hub.db.get().await?;
        view.read(&c, self.hub).await?;
        Ok(view)
    }
}
impl View {
    async fn read(&mut self, c: &impl GenericClient, h: &Hub) -> anyhow::Result<()> {
        let rows = db::query(
            c,
            "SELECT i.slug,i.fingerprint,d.device_id,p.route_owner,p.route_nonce,
               p.route_synced_at,p.admitted_by_token_id,p.route_token,
               CASE WHEN p.kind='webpush' THEN p.p256dh END,p.registration
           FROM identities i LEFT JOIN devices d ON d.slug=i.slug AND d.revoked_at IS NULL
           LEFT JOIN device_push p ON p.slug=d.slug AND p.device_id=d.device_id",
            &[],
        )
        .await?;
        let wall = clock::now().timestamp_millis() as u64;
        for row in rows {
            let slug: &str = row.get(0);
            let peer = self.0.entry(slug.to_owned()).or_insert_with(|| Peer {
                owner: owner_token(slug, row.get(1)),
                ..Peer::default()
            });
            let Some(id) = row.get::<_, Option<String>>(2) else {
                continue;
            };
            peer.active.insert(id);
            if let Some(key) = row.get::<_, Option<Vec<u8>>>(8) {
                if authorized(h, row.get(6)) {
                    peer.browsers.insert(row.get(9), key);
                }
            }
            let Some(nonce) = row.get::<_, Option<&[u8]>>(4) else {
                continue;
            };
            if row.get::<_, Option<&str>>(3) != Some(peer.owner.as_str())
                || !authorized(h, row.get(6))
                || !authorized(h, row.get(7))
            {
                continue;
            }
            let Some(stamp) = row.get::<_, Option<chrono::DateTime<chrono::Utc>>>(5) else {
                continue;
            };
            let ttl = Push {
                last_sync_ms: stamp.timestamp_millis().try_into().ok(),
                valid_until_ms: None,
                confirmed: true,
            }
            .ttl(wall);
            if ttl > 0 {
                peer.receivers.push((Nonce(nonce.try_into()?), ttl))
            }
        }
        let now = h.routes.now();
        for ((owner, slot), entry) in h.routes.lock().iter() {
            let Some(peer) = self.0.get_mut(&entry.slug) else {
                continue;
            };
            let Some(live) = &entry.live else { continue };
            let ttl = entry.ttl(now);
            if matches!(slot, Slot::Overflow) {
                // Applies to all excess sessions, independent of the last
                // token or device. Filter before exposing the error below.
                peer.overflow |= ttl > 0 && peer.owner == *owner;
                continue;
            }
            if ttl == 0
                || peer.owner != *owner
                || !authorized(h, live.token.as_deref())
                || live
                    .device
                    .as_ref()
                    .is_some_and(|d| !peer.active.contains(d))
            {
                continue;
            }
            match &live.nonce {
                Some(n) => peer.receivers.push((Nonce(n.0), ttl)),
                None => peer.legacy.push((live.safe, ttl)),
            }
        }
        Ok(())
    }
    fn snapshot(
        &self,
        h: &Hub,
        s: &Session,
        req: &Value,
        section: &str,
    ) -> Result<Snapshot, Value> {
        let Some(me) = self.0.get(&s.slug).filter(|me| me.owner == s.owner) else {
            return Err(json!({"error":"reset"}));
        };
        if s.device.as_ref().is_some_and(|d| !me.active.contains(d))
            || !authorized(h, s.token.as_deref())
        {
            return Err(json!({"error":"reset"}));
        }
        let now = clock::now().timestamp_millis() as u64;
        let epoch = req["epoch"]
            .as_u64()
            .ok_or_else(|| json!({"error":"invalid_route"}))?;
        let mut rows = Vec::new();
        // Selectors of this window stay good for all of the next (`targets`),
        // so a row lives its full time whenever it is handed out.
        let slot = h.routes.now();
        for (slug, peer) in &self.0 {
            let scope = Scope::new(&peer.owner, &s.owner, epoch, now)
                .ok_or_else(|| json!({"error":"epoch_skew","now":now}))?;
            let visibility = if slug != &s.slug
                && (h.blocks.stops(slug, &s.slug)
                    || h.blocks.stops(&s.slug, slug)
                    || h.lockdown.stops(slug, &s.slug)
                    || h.lockdown.stops(&s.slug, slug))
            {
                Visibility::Denied
            } else if slug != &s.slug
                && matches!(h.presence.status(slug), crate::presence::Status::Invisible)
            {
                Visibility::Invisible
            } else {
                Visibility::Visible
            };
            if section == "push_dedup" {
                if matches!(visibility, Visibility::Denied) {
                    continue;
                }
                let mut entries = BTreeMap::new();
                for (registration, key) in &peer.browsers {
                    let Some(group) = scope.browser_group(key) else {
                        continue;
                    };
                    let selector =
                        scope.selector(&h.routes.secret, &h.hub_id, &group, registration, slot);
                    entries.entry(group).or_insert(selector);
                    if entries.len() > 100 {
                        return Err(json!({"error":"overflow"}));
                    }
                }
                let entries: Vec<_> = entries
                    .into_iter()
                    .map(|(group, selector)| json!({"group":group,"selector":selector}))
                    .collect();
                rows.push(json!({"address":slug,"owner":peer.owner,"entries":entries,"ttl_ms":LIVE}));
                continue;
            }
            if peer.overflow && matches!(visibility, Visibility::Visible) {
                return Err(json!({"error":"overflow"}));
            }
            let entries: Vec<_> = peer
                .receivers
                .iter()
                .map(|(n, t)| Evidence::Device(n, *t))
                .chain(peer.legacy.iter().map(|(safe, t)| Evidence::Legacy {
                    safe: *safe,
                    ttl: *t,
                }))
                .collect();
            if let Some(row) = scope
                .row(slug, visibility, &entries)
                .map_err(|_| json!({"error":"overflow"}))?
            {
                rows.push(row)
            }
        }
        Ok(Snapshot::for_section(
            h.routes.secret,
            &h.hub_id,
            &s.owner,
            epoch,
            rows,
            section,
        ))
    }
}

#[cfg(mh_copies)]
impl Table {
    /// Called only for fresh messages under both owner locks. Invalid or
    /// expired handles confer no assignment. Never persist the handles.
    pub(crate) async fn targets(
        &self,
        h: &Hub,
        tx: &impl GenericClient,
        viewer: (&str, &str),
        peer: (&str, &str),
        selectors: &Value,
    ) -> Result<Value, tokio_postgres::Error> {
        let rows = db::query(
            tx,
            "SELECT p.slug,p.registration,p.p256dh,p.admitted_by_token_id
             FROM device_push p JOIN devices d USING(slug,device_id)
             WHERE (p.slug=$1 OR p.slug=$2) AND p.kind='webpush' AND d.revoked_at IS NULL
             ORDER BY p.slug,p.device_id FOR UPDATE OF p",
            &[&viewer.0, &peer.0],
        )
        .await?;
        let now = clock::now().timestamp_millis() as u64;
        let window = self.now();
        let day = now / DAY;
        let mut assignments = json!({});
        for (role, (slug, owner)) in [("to", peer), ("from", viewer)] {
            let requested: BTreeSet<_> = selectors[role]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(Value::as_str)
                .filter(|v| v.len() == 22)
                .collect();
            let mut matches = BTreeSet::new();
            for r in &rows {
                if r.get::<_, &str>(0) != slug || !authorized(h, r.get(3)) {
                    continue;
                }
                let Some(key) = r.get::<_, Option<&[u8]>>(2) else {
                    continue;
                };
                let registration: &str = r.get(1);
                for epoch in day.saturating_sub(1)..=day + 1 {
                    let Some(scope) = Scope::new(owner, viewer.1, epoch, now) else {
                        continue;
                    };
                    let Some(group) = scope.browser_group(key) else {
                        continue;
                    };
                    for at in [Some(window), window.checked_sub(LIVE)].into_iter().flatten() {
                        let handle = scope.selector(&self.secret, &h.hub_id, &group, registration, at);
                        if requested.contains(handle.as_str()) {
                            matches.insert(registration);
                        }
                    }
                }
            }
            assignments[role] = json!(matches);
        }
        Ok(assignments)
    }
}
