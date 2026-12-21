//! One message sent to several hubs (docs/multi-hub-v1.md): show it once, acknowledge it on
//! every hub. Also what this installation tells its hubs so that senders can count on that.

use super::*;
use rusqlite::{params, Connection, OptionalExtension};
use sha2::{Digest, Sha256};
use std::num::NonZeroU64;

/// How many shown copies one name remembers. A copy can come days later, when a hub that
/// was away returns.
const KEEP: i64 = 5000;

fn hash(v: &V) -> String {
    format!("{:x}", Sha256::digest(v.to_string()))
}

fn hex64(v: &V) -> bool {
    v.as_str().is_some_and(|h| {
        h.len() == 64 && h.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

/// What makes two envelopes from different hubs the same message: the declared content hash
/// (it binds both owners, the conversation and the content) and everything shown of it. A
/// hub with a false hash can therefore only hide a text identical to one already shown.
/// `None`: ordinary mail, which has no identity across hubs.
fn key(m: &V) -> Option<String> {
    let digest = &m["content_digest"];
    let conversation = match s(m, "thread") {
        "" => "main".to_string(),
        t => format!("thread:{t}"),
    };
    let accepted = list(&m["route_facts"], "facts").iter().any(|f| {
        f["id"] == m["id"]
            && f["content_digest"] == *digest
            && hex64(&f["from_owner"])
            && hex64(&f["to_owner"])
    });
    if !hex64(digest) || !accepted || s(m, "conversation") != conversation || s(m, "id").is_empty() {
        return None;
    }
    let files: Vec<_> = list(m, "attachments")
        .iter()
        .map(|f| json!([f["name"], f["bytes"]]))
        .collect();
    Some(hash(&json!([
        m["id"], digest, m["from"], m["to"], conversation, m["sent_at"], m["kind"], m["body"],
        m["body_bytes"], files
    ])))
}

/// Whether this name was already shown the message through another hub.
pub fn shown(db: &Connection, n: &str, m: &V) -> Result<bool> {
    let Some(k) = key(m) else { return Ok(false) };
    Ok(db
        .prepare_cached("SELECT 1 FROM shown_copies WHERE name=? AND key=?")?
        .exists(params![n, k])?)
}

/// Remember what was just shown. Call in the transaction that marks it seen.
pub fn record(db: &Connection, n: &str, m: &V) -> Result<()> {
    if let Some(k) = key(m) {
        db.execute(
            "INSERT OR IGNORE INTO shown_copies(name,key,seq) VALUES(?1,?2,COALESCE((SELECT MAX(seq)+1 FROM shown_copies WHERE name=?1),0))",
            params![n, k],
        )?;
        db.execute(
            "DELETE FROM shown_copies WHERE name=?1 AND seq<=(SELECT MAX(seq) FROM shown_copies WHERE name=?1)-?2",
            params![n, KEEP],
        )?;
    }
    Ok(())
}

/// This installation as a device of `slug` (one random value for all its hubs), with a new,
/// higher generation. Keyed by the address: a new identity gets a new value.
pub fn lease(db: &Connection, slug: &str) -> Result<V> {
    let fresh = Sha256::digest(Secret::generate().expose_secret());
    let row: Option<(Vec<u8>, i64)> = db
        .query_row(
            "INSERT INTO route_installation(slug,nonce,generation) VALUES(?1,?2,1)
             ON CONFLICT(slug) DO UPDATE SET generation=generation+1 RETURNING nonce,generation",
            params![slug, &fresh[..16]],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (nonce, generation) = row.unwrap_or_default();
    let (Ok(nonce), Some(generation)) = (
        <[u8; 16]>::try_from(nonce),
        u64::try_from(generation).ok().and_then(NonZeroU64::new),
    ) else {
        bail!("the local routing record of {slug} is damaged")
    };
    Ok(mailhub_client::route_exchange::advertisement(&nonce, generation))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn db() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(include_str!("schema.sql")).unwrap();
        db
    }

    fn copy(body: &str) -> V {
        let h = "a".repeat(64);
        json!({"id":"m1","from":"alice","to":"bob","body":body,"sent_at":"t","received_at":"on this hub",
            "conversation":"main","content_digest":h,"attachments":[{"id":"local","name":"f","bytes":1}],
            "route_facts":{"facts":[{"id":"m1","content_digest":h,"from_owner":h,"to_owner":h}]}})
    }

    #[test]
    fn a_copy_is_known_by_its_content_not_by_its_hub() {
        let db = db();
        let first = copy("hi");
        assert!(!shown(&db, "bob", &first).unwrap());
        record(&db, "bob", &first).unwrap();
        let mut second = copy("hi");
        second["received_at"] = json!("on that hub");
        second["attachments"][0]["id"] = json!("elsewhere");
        assert!(shown(&db, "bob", &second).unwrap());
        assert!(!shown(&db, "carol", &second).unwrap(), "each name has its own mail");
        assert!(!shown(&db, "bob", &copy("other")).unwrap(), "a false hash hides nothing");
        let mut moved = copy("hi");
        moved["thread"] = json!("review");
        assert!(!shown(&db, "bob", &moved).unwrap(), "the conversation must agree");
        let mut plain = copy("hi");
        plain.as_object_mut().unwrap().remove("route_facts");
        record(&db, "carol", &plain).unwrap();
        assert!(!shown(&db, "carol", &plain).unwrap(), "ordinary mail is never matched");
    }

    #[test]
    fn a_lease_keeps_its_device_and_raises_its_generation() {
        let db = db();
        let (a, b, c) = (lease(&db, "x").unwrap(), lease(&db, "x").unwrap(), lease(&db, "y").unwrap());
        assert_eq!(a["advertise"], b["advertise"]);
        assert_ne!(a["advertise"], c["advertise"]);
        assert_eq!((s(&a, "generation"), s(&b, "generation")), ("1", "2"));
    }
}
