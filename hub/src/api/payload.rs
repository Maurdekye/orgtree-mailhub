//! Resolve each hub-local handle once, before locking the recipient.
//! The signed list preserves order and repetitions, unlike the lock set.
use super::{copies::invalid, files::token, ApiResult, Hub};
use crate::{auth::Caller, db};
use orgtree_mailhub_routing::wire::FileDigest;
use serde_json::{json, Value};
use std::collections::BTreeMap;

struct Staged {
    name: String,
    bytes: i64,
    digest: String,
}
pub(super) struct Payload<'a> {
    order: Vec<&'a str>,
    unique: BTreeMap<&'a str, Staged>,
    pub(super) body_hash: String,
}
impl<'a> Payload<'a> {
    pub(super) async fn inspect(
        h: &Hub,
        sender: &Caller,
        mid: &str,
        part: Option<&'a str>,
        inline: &str,
        ids: Option<&'a Value>,
    ) -> ApiResult<Self> {
        let order = match ids {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(list)) if list.len() <= super::mail::MAX_FILES_PER_MESSAGE => list
                .iter()
                .map(|v| v.as_str().ok_or_else(invalid))
                .collect::<ApiResult<Vec<_>>>()?,
            _ => return Err(invalid()),
        };
        if part.is_some_and(|p| order.contains(&p) || !inline.is_empty()) {
            return Err(invalid());
        }
        let mut unique = BTreeMap::new();
        let proof = token(sender);
        for id in order.iter().copied().chain(part) {
            if unique.contains_key(id) {
                continue;
            }
            if id.len() != 32
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            {
                return Err(invalid());
            }
            let row = {
                let c = h.db.get().await?;
                db::query_opt(
                    &c,
                    "SELECT name,bytes,verified_sha256 FROM attachments
                    WHERE id=$1 AND owner_slug=$2 AND upload_owner=$3 AND NOT name_tainted
                      AND (message_id IS NULL OR message_id='' OR message_id=$4)",
                    &[&id, &sender.slug, &proof, &mid],
                )
                .await?
                .ok_or_else(invalid)?
            };
            let bytes: i64 = row.get(1);
            let path = h.cfg.blob_dir().join(id);
            let meta = tokio::fs::metadata(&path).await.map_err(|_| invalid())?;
            if !meta.is_file() || Some(meta.len()) != u64::try_from(bytes).ok() {
                return Err(invalid());
            }
            // read again only if the file could have changed since its last check
            let digest = h.checked.sha256(id, &path).await?.ok_or_else(invalid)?;
            if row.get::<_, Option<String>>(2).is_some_and(|v| v != digest) {
                return Err(invalid());
            }
            unique.insert(
                id,
                Staged {
                    name: row.get(0),
                    bytes,
                    digest,
                },
            );
        }
        let body_hash = match part {
            Some(id) => unique[id].digest.clone(),
            None => orgtree_mailhub_routing::wire::sha256(inline.as_bytes()),
        };
        Ok(Self {
            order,
            unique,
            body_hash,
        })
    }

    pub(super) fn files(&self) -> Vec<FileDigest<'_>> {
        self.order
            .iter()
            .map(|id| {
                let f = &self.unique[id];
                FileDigest {
                    name: &f.name,
                    bytes: f.bytes as u64,
                    sha256: &f.digest,
                }
            })
            .collect()
    }

    // Message first, then each unique handle in ID order. A concurrent
    // identical POST may already have committed between inspection and lock.
    pub(super) fn check_locked(
        &self,
        rows: &[tokio_postgres::Row],
        sender: &Caller,
        retry: Option<&str>,
    ) -> ApiResult<()> {
        if rows.len() != self.unique.len() {
            return Err(invalid());
        }
        let proof = token(sender);
        for r in rows {
            let id: &str = r.get("id");
            let f = self.unique.get(id).ok_or_else(invalid)?;
            let bound: Option<&str> = r.get("message_id");
            if r.get::<_, &str>("owner_slug") != sender.slug
                || r.get::<_, Option<&str>>("upload_owner") != Some(proof.as_str())
                || r.get::<_, bool>("name_tainted")
                || r.get::<_, &str>("name") != f.name
                || r.get::<_, i64>("bytes") != f.bytes
                || r.get::<_, Option<&str>>("verified_sha256")
                    .is_some_and(|v| v != f.digest)
                || bound.is_some_and(|v| !v.is_empty() && Some(v) != retry)
            {
                return Err(invalid());
            }
        }
        Ok(())
    }

    pub(super) async fn publish(
        &self,
        tx: &impl deadpool_postgres::GenericClient,
    ) -> ApiResult<()> {
        for (id, stage) in &self.unique {
            db::execute(
                tx,
                "UPDATE attachments SET verified_sha256=$2 WHERE id=$1 AND verified_sha256 IS NULL",
                &[id, &stage.digest],
            )
            .await?;
        }
        Ok(())
    }

    pub(super) fn project(&self, env: &mut Value) {
        if !self.order.is_empty() {
            env["attachments"] = Value::Array(
                self.order
                    .iter()
                    .map(|id| {
                        let f = &self.unique[id];
                        json!({"id":id,"name":f.name,"bytes":f.bytes,"sha256":f.digest})
                    })
                    .collect(),
            );
        }
    }
}
