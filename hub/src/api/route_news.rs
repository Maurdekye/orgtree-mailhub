//! A private metadata journal. Pointers never grant message access. Read
//! today's visible receipt in one snapshot, verifying its local signature
//! still identifies the same acceptance. Never take or acknowledge mail.
#[cfg(mh_copies)]
use super::copies::conflict;
use super::{pictures::owner_token, refuse, ApiError, ApiResult, Hub};
use crate::db;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use deadpool_postgres::GenericClient;
use hmac::{Hmac, Mac};
use http::StatusCode;
use serde_json::{json, Value};
use sha2::Sha256;
use std::sync::OnceLock;

/// Changes kept per account. A message whose plan stays open for a stand-in hub
/// takes two, so a busy address away for some hours needs thousands.
const RETAIN: i64 = 16384;
const REPLY_BYTES: usize = 1024 * 1024;

// Acquire heads in owner order, after ordinary mailbox changes. No other
// lock on a message or a mailbox may be taken after this call.
#[cfg(mh_copies)]
pub(super) async fn append(
    tx: &impl GenericClient,
    hub: &Hub,
    id: &str,
    facts: &Value,
) -> ApiResult<()> {
    let bad = || conflict("copy_conflict");
    let f = facts["facts"]
        .as_array()
        .and_then(|fs| fs.iter().find(|f| f["hub_id"] == hub.hub_id))
        .ok_or_else(bad)?;
    let signature = f["signature"].as_str().ok_or_else(bad)?;
    let mut owners = vec![
        f["from_owner"].as_str().ok_or_else(bad)?,
        f["to_owner"].as_str().ok_or_else(bad)?,
    ];
    owners.sort_unstable();
    owners.dedup();
    for owner in owners {
        let seq: i64 = db::query_one(
            tx,
            "INSERT INTO route_update_heads(owner,seq) VALUES ($1,1)
             ON CONFLICT(owner) DO UPDATE SET seq=route_update_heads.seq+1 RETURNING seq",
            &[&owner],
        )
        .await?
        .get(0);
        db::execute(
            tx,
            "INSERT INTO route_update_log(owner,seq,id,signature) VALUES($1,$2,$3,$4)",
            &[&owner, &seq, &id, &signature],
        )
        .await?;
        if seq > RETAIN {
            db::execute(
                tx,
                "DELETE FROM route_update_log WHERE owner=$1 AND seq<=$2",
                &[&owner, &(seq - RETAIN)],
            )
            .await?;
        }
    }
    Ok(())
}

type Tag = Hmac<Sha256>;

// Only the viewer's own journal position is encoded. Restart is a reset,
// as is switching between a signed device and a shared poll credential.
fn scope(hub: &Hub, owner: &str, device: Option<&str>, poll: bool) -> ApiResult<Tag> {
    static KEY: OnceLock<Option<[u8; 32]>> = OnceLock::new();
    let key = KEY
        .get_or_init(|| {
            let mut bytes = [0; 32];
            getrandom::getrandom(&mut bytes).ok()?;
            Some(bytes)
        })
        .as_ref()
        .ok_or_else(|| ApiError::Internal(anyhow::anyhow!("route cursor unavailable")))?;
    let mut tag = Tag::new_from_slice(key).expect("fixed length HMAC key");
    tag.update(
        json!(["route-news/v1", hub.hub_id, owner, device, poll])
            .to_string()
            .as_bytes(),
    );
    Ok(tag)
}

fn resume(mut tag: Tag, raw: &Value) -> Option<i64> {
    let bytes = B64.decode(raw.as_str().filter(|s| s.len() == 54)?).ok()?;
    let seq: [u8; 8] = bytes.get(..8)?.try_into().ok()?;
    tag.update(&seq);
    tag.verify_slice(&bytes[8..]).ok()?;
    Some(i64::from_be_bytes(seq)).filter(|n| *n >= 0)
}

struct Viewer {
    slug: String,
    fp: String,
    owner: String,
    device: Option<String>,
    tag: Tag,
    after: Option<i64>,
}

impl Viewer {
    fn new(
        hub: &Hub,
        slug: &str,
        fp: &str,
        device: Option<&str>,
        poll: bool,
        raw: &Value,
    ) -> ApiResult<Self> {
        let owner = owner_token(slug, fp);
        let tag = scope(hub, &owner, device, poll)?;
        let after = resume(tag.clone(), raw);
        Ok(Self {
            slug: slug.to_string(),
            fp: fp.to_string(),
            owner,
            device: device.map(str::to_owned),
            tag,
            after,
        })
    }
    fn answer(&self, seq: i64, reset: bool, more: bool, changes: Vec<Value>) -> Value {
        let mut tag = self.tag.clone();
        let pos = seq.to_be_bytes();
        tag.update(&pos);
        let cursor = B64.encode([pos.as_slice(), &tag.finalize().into_bytes()[..]].concat());
        json!({"cursor":cursor,"reset":reset,"more":more,"changes":changes})
    }

    async fn page(
        &self,
        tx: &impl GenericClient,
        hub: &Hub,
        budget: i64,
    ) -> ApiResult<Option<Value>> {
        let Some(row) = db::query_opt(
            tx,
            "SELECT COALESCE((SELECT seq FROM route_update_heads WHERE owner=$1),0)
             FROM identities WHERE slug=$2 AND fingerprint=$3
             AND NOT EXISTS (SELECT 1 FROM devices WHERE slug=$2 AND device_id=$4 AND revoked_at IS NOT NULL)",
            &[&self.owner, &self.slug, &self.fp, &self.device],
        ).await? else {
            return Ok(None)
        };
        let head: i64 = row.get(0);
        let reset = || Some(self.answer(head, true, false, vec![]));
        let Some(after) = self.after.filter(|&n| n <= head && n >= head - RETAIN) else {
            return Ok(reset());
        };
        let mut at = after;
        let mut changes = vec![];
        if after < head {
            // Limit pointed rows before joining. Use a window over lengths
            // to keep a repeated large manifest out of the response buffer.
            // If even one manifest cannot fit, recover via the single-ID GET.
            let rows = db::query(
                tx,
                "WITH batch AS (
                    SELECT seq,id,signature FROM route_update_log
                    WHERE owner=$1 AND seq>$2 ORDER BY seq LIMIT 64
                ), visible AS (
                    SELECT b.*,
                      CASE WHEN m.from_slug=$3 AND m.sender_deleted_at IS NULL
                             OR m.to_slug=$3 AND m.recipient_deleted_at IS NULL
                           THEN m.copy_envelope->'route_facts'
                           WHEN cm.from_slug=$3 THEN cm.route_facts END AS facts,
                      COALESCE(m.from_slug,cm.from_slug)=$3 AS sent
                    FROM batch b LEFT JOIN messages m ON m.id=b.id
                         LEFT JOIN cancelled_messages cm ON cm.id=b.id
                ), sized AS (
                    SELECT *,sum(200+coalesce(octet_length(facts::text),0)) OVER (ORDER BY seq) AS bytes
                    FROM visible
                )
                SELECT seq,id,signature,facts,sent FROM sized WHERE bytes<=$4 ORDER BY seq",
                &[&self.owner, &after, &self.slug, &budget],
            ).await?;
            for row in rows {
                let seq: i64 = row.get(0);
                if seq != at + 1 {
                    return Ok(reset());
                }
                at = seq;
                let Some(facts) = row.get::<_, Option<Value>>(3) else {
                    continue;
                };
                let id: &str = row.get(1);
                let signature: &str = row.get(2);
                let role = if row.get::<_, bool>(4) {
                    "from_owner"
                } else {
                    "to_owner"
                };
                if super::retention::local(&facts, hub, id).is_some_and(|f| {
                    f["signature"] == signature && f[role] == self.owner && f["id"] == id
                }) {
                    changes.push(json!({"id":id,"route_facts":facts}));
                }
            }
            if at == after {
                return Ok(reset());
            }
        }
        Ok(Some(self.answer(at, false, at < head, changes)))
    }
}

pub(super) struct Request {
    poll: bool,
    viewers: Vec<Viewer>,
}

impl Request {
    pub(super) fn sync(
        hub: &Hub,
        slug: &str,
        fp: &str,
        device: &str,
        raw: Option<&Value>,
    ) -> ApiResult<Self> {
        let mut viewers = vec![];
        match raw {
            None | Some(Value::Null) => {}
            Some(v @ Value::String(_)) => {
                viewers.push(Viewer::new(hub, slug, fp, Some(device), false, v)?)
            }
            Some(_) => {
                return refuse(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "route_updates must be a cursor string",
                )
            }
        }
        Ok(Self {
            poll: false,
            viewers,
        })
    }
    #[cfg(mh_copies)]
    pub(super) fn poll(
        hub: &Hub,
        callers: &[crate::auth::Caller],
        raw: Option<&Value>,
    ) -> ApiResult<Self> {
        let mut viewers = vec![];
        if let Some(input) = raw {
            let Some(map) = input.as_object() else {
                return refuse(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "route_updates must be an address map",
                );
            };
            for (slug, v) in map {
                let Some(caller) = callers.iter().find(|c| &c.slug == slug) else {
                    return refuse(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "route_updates requires authenticated addresses",
                    );
                };
                viewers.push(Viewer::new(
                    hub,
                    slug,
                    &caller.fingerprint,
                    caller.device.as_deref(),
                    true,
                    v,
                )?)
            }
        }
        Ok(Self {
            poll: true,
            viewers,
        })
    }

    pub(super) async fn ready(&self, hub: &Hub) -> ApiResult<bool> {
        if self.viewers.is_empty() {
            return Ok(false);
        }
        if self.viewers.iter().any(|v| v.after.is_none()) {
            return Ok(true);
        }
        let owners: Vec<&str> = self.viewers.iter().map(|v| v.owner.as_str()).collect();
        let positions: Vec<i64> = self.viewers.iter().filter_map(|v| v.after).collect();
        let c = hub.db.get().await?;
        Ok(db::query_opt(
            &c,
            "SELECT 1 FROM unnest($1::text[], $2::bigint[]) AS w(owner,pos)
             LEFT JOIN route_update_heads h USING(owner) WHERE COALESCE(h.seq,0)<>w.pos LIMIT 1",
            &[&owners, &positions],
        )
        .await?
        .is_some())
    }

    pub(super) async fn finish(&self, hub: &Hub, out: &mut Value) -> ApiResult<()> {
        if self.viewers.is_empty() {
            return Ok(());
        }
        let mut c = hub.db.get().await?;
        let tx = c
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        let mut pages = json!({});
        let budget = (REPLY_BYTES / self.viewers.len()) as i64;
        for v in &self.viewers {
            if let Some(page) = v.page(&tx, hub, budget).await? {
                if self.poll {
                    pages[&v.slug] = page
                } else {
                    pages = page
                }
            } else if !self.poll {
                return refuse(
                    StatusCode::UNAUTHORIZED,
                    "route viewer no longer authorized",
                );
            }
        }
        tx.commit().await?;
        out["route_updates"] = pages;
        Ok(())
    }
}
