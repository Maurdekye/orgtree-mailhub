//! A revision covers ordered, viewer-filtered content, excluding decreasing
//! TTL values. Cursors are 36 bytes of binary encoded as 48 ASCII characters.
//! An invalidated continuation cannot silently splice two snapshots.
use super::*;

pub(super) struct Snapshot {
    pub rev: String,
    pub ttl: u64,
    epoch: u64,
    rows: Vec<Value>,
    key: [u8; 32],
}
impl Snapshot {
    pub fn new(key: [u8; 32], hub: &str, viewer: &str, epoch: u64, rows: Vec<Value>) -> Self {
        Self::for_section(key, hub, viewer, epoch, rows, "routes")
    }
    pub fn for_section(
        key: [u8; 32],
        hub: &str,
        viewer: &str,
        epoch: u64,
        rows: Vec<Value>,
        section: &str,
    ) -> Self {
        let mut hash = Hmac::<Sha256>::new_from_slice(&key).unwrap();
        frame(
            |b| hash.update(b),
            &[
                section.as_bytes(),
                hub.as_bytes(),
                viewer.as_bytes(),
                &epoch.to_be_bytes(),
            ],
        );
        let mut ttl = LIVE;
        for row in &rows {
            ttl = ttl.min(row["ttl_ms"].as_u64().unwrap_or(0));
            let mut v = row.clone();
            v.as_object_mut().unwrap().remove("ttl_ms");
            for d in v
                .get_mut("devices")
                .and_then(Value::as_array_mut)
                .into_iter()
                .flatten()
            {
                d.as_object_mut().unwrap().remove("ttl_ms");
            }
            frame(|b| hash.update(b), &[&serde_json::to_vec(&v).unwrap()]);
        }
        let rev = URL_SAFE_NO_PAD.encode(hash.finalize().into_bytes());
        Self {
            rev,
            ttl,
            epoch,
            rows,
            key,
        }
    }
    fn cursor(&self, offset: usize) -> String {
        let mut out = [0; 36];
        out[..4].copy_from_slice(&(offset as u32).to_be_bytes());
        let mut hash = Hmac::<Sha256>::new_from_slice(&self.key).unwrap();
        frame(
            |b| hash.update(b),
            &[b"routes/next", self.rev.as_bytes(), &out[..4]],
        );
        out[4..].copy_from_slice(&hash.finalize().into_bytes());
        URL_SAFE_NO_PAD.encode(out)
    }
    pub fn page(&self, req: &Value, budget: usize) -> Value {
        let bad = || json!({"error":"reset"});
        let start = match (req.get("next"), req.get("rev")) {
            (None, None) => 0,
            (None, Some(Value::String(r))) if r.len() <= 64 => 0,
            (Some(Value::String(s)), None) if s.len() == 48 => {
                let Ok(bytes) = URL_SAFE_NO_PAD.decode(s) else {
                    return bad();
                };
                let offset = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
                if offset == 0 || offset >= self.rows.len() || self.cursor(offset) != *s {
                    return bad();
                }
                offset
            }
            _ => return bad(),
        };
        // Reset pages also work for renewals, with every TTL recomputed.
        let mut page =
            json!({"epoch":self.epoch,"rev":self.rev,"reset":true,"next":null,"peers":[]});
        let mut bytes = serde_json::to_vec(&page).unwrap().len();
        for (i, row) in self.rows.iter().enumerate().skip(start) {
            let cost = serde_json::to_vec(row).unwrap().len() + usize::from(i != start);
            let reserve = if i + 1 < self.rows.len() { 46 } else { 0 };
            if bytes + cost + reserve > budget {
                if i == start {
                    return json!({"error":"overflow"});
                }
                page["next"] = json!(self.cursor(i));
                break;
            }
            page["peers"].as_array_mut().unwrap().push(row.clone());
            bytes += cost;
        }
        page
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_cursors_and_no_splicing() {
        let rows:Vec<_>=(0..500).map(|n|json!({"address":format!("addr{n}"),"owner":format!("{n:064x}"),"devices":[],"ttl_ms":4000,"legacy_present":false,"all_duplicate_safe":true})).collect();
        let snapshot = Snapshot::new([1; 32], "h", "v", 5, rows.clone());
        let mut req = json!({});
        let mut result = vec![];
        loop {
            let page = snapshot.page(&req, 2048);
            assert!(serde_json::to_vec(&page).unwrap().len() <= 2048);
            result.extend(page["peers"].as_array().unwrap().clone());
            let Some(next) = page["next"].as_str() else {
                break;
            };
            assert_eq!(next.len(), 48);
            req = json!({"next":next})
        }
        assert_eq!(result, rows);
        for (key, hub, viewer, epoch) in [
            ([1; 32], "h", "v", 6),
            ([1; 32], "x", "v", 5),
            ([1; 32], "h", "w", 5),
            ([2; 32], "h", "v", 5),
        ] {
            assert_eq!(
                Snapshot::new(key, hub, viewer, epoch, rows.clone()).page(&req, 2048)["error"],
                "reset"
            );
        }
        let push = Snapshot::for_section([1; 32], "h", "v", 5, rows.clone(), "push_dedup");
        assert_ne!(push.rev, snapshot.rev);
        assert_eq!(push.page(&req, 2048)["error"], "reset");
        let mut changed = rows.clone();
        changed[0]["ttl_ms"] = json!(90);
        assert_eq!(
            Snapshot::new([1; 32], "h", "v", 5, changed.clone()).rev,
            snapshot.rev
        );
        changed.pop();
        assert_eq!(
            Snapshot::new([1; 32], "h", "v", 5, changed).page(&req, 2048)["error"],
            "reset"
        );
        assert_eq!(
            snapshot.page(&json!({"next":"A".repeat(48)}), 2048)["error"],
            "reset"
        );
        assert_eq!(snapshot.page(&json!({}), 123)["error"], "overflow");
    }
}
