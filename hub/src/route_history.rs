//! Only migration and the signing lifecycle have access to private state.
use crate::db;
use anyhow::{ensure, Result};
use deadpool_postgres::GenericClient;
use ed25519_dalek::SigningKey;

fn decode(seed: &[u8]) -> Result<SigningKey> {
    Ok(SigningKey::from_bytes(seed.try_into()?))
}

async fn first(tx: &impl GenericClient, id: &str, key: &SigningKey) -> Result<()> {
    let public = key.verifying_key();
    db::execute(
        tx,
        "INSERT INTO route_public_keys (hub_id,version,public_key,is_current)
               VALUES ($1,'1',$2,true)",
        &[&id, &public.as_bytes().as_slice()],
    )
    .await?;
    Ok(())
}

/// Only a never-initialized database may mint a signer. Appending this
/// marker to the same transaction protects even an installation with no
/// remaining mail. Before the marker existed the receipts are evidence too.
/// A different UUID in a partial restore does not establish a fresh database.
async fn require_unused(tx: &impl GenericClient) -> Result<()> {
    let used: bool = db::query_one(
        tx,
        "SELECT EXISTS(SELECT 1 FROM hub_meta WHERE k='route_signer_initialized')
            OR EXISTS(SELECT 1 FROM route_signing)
            OR EXISTS(SELECT 1 FROM route_public_keys)
            OR EXISTS(SELECT 1 FROM messages WHERE copy_envelope IS NOT NULL)
            OR EXISTS(SELECT 1 FROM cancelled_messages WHERE route_facts IS NOT NULL)",
        &[],
    )
    .await?
    .get(0);
    ensure!(
        !used,
        "missing route signing state, restore the original signer and history"
    );
    Ok(())
}

/// Bind one database to the UUID and original public key, independently
/// of the key tables. A later endorsed rotation keeps the same root.
async fn bind_root(tx: &impl GenericClient, id: &str, root: &[u8]) -> Result<()> {
    let marker =
        serde_json::json!({"hub_id":id,"root":orgtree_mailhub_routing::wire::sha256(root)});
    db::execute(
        tx,
        "INSERT INTO hub_meta(k,v) VALUES('route_signer_initialized',$1)
        ON CONFLICT (k) DO NOTHING",
        &[&marker],
    )
    .await?;
    ensure!(
        db::query_opt(
            tx,
            "SELECT 1 FROM hub_meta WHERE k='route_signer_initialized'
        AND v=$1 FOR SHARE",
            &[&marker]
        )
        .await?
        .is_some(),
        "route signing identity mismatch"
    );
    Ok(())
}

/// Run inside migration 33, before committing the version. Only the original
/// version-1 signer existed in older schemas. Never generate a missing seed.
pub(crate) async fn backfill(tx: &impl GenericClient) -> Result<()> {
    let Some(row) =
        db::query_opt(tx, "SELECT hub_id, seed FROM route_signing FOR UPDATE", &[]).await?
    else {
        return require_unused(tx).await;
    };
    let id: &str = row.try_get(0)?;
    ensure!(
        uuid::Uuid::parse_str(id)?.to_string() == id,
        "invalid signing identity"
    );
    db::query_one(
        tx,
        "SELECT 1 FROM hub_meta WHERE k='hub_id' AND v=to_jsonb($1::text) FOR UPDATE",
        &[&id],
    )
    .await?;
    let key = decode(row.try_get(1)?)?;
    if db::query_opt(tx, "SELECT 1 FROM route_public_keys LIMIT 1", &[])
        .await?
        .is_none()
    {
        // An existing marker means the old version alone cannot prove that
        // historical public entries were never present.
        ensure!(
            db::query_opt(
                tx,
                "SELECT 1 FROM hub_meta WHERE k='route_signer_initialized'",
                &[]
            )
            .await?
            .is_none(),
            "missing retained route history"
        );
        first(tx, id, &key).await?;
    }
    // A schema replay over an intact store never rewinds history.
    let (stored, keys) = public::snapshot(tx).await?;
    ensure!(
        stored == id
            && keys
                .last()
                .is_some_and(|entry| entry.key == key.verifying_key()),
        "signing history mismatch"
    );
    bind_root(tx, id, keys[0].key.as_bytes()).await
}

pub(crate) mod public {
    use super::*;
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
    use ed25519_dalek::{Signature, VerifyingKey};
    use orgtree_mailhub_routing::wire::canonical;
    use serde_json::{json, Value};

    pub(crate) struct Entry {
        pub version: String,
        pub key: VerifyingKey,
        #[cfg_attr(not(feature = "receiver-read"), allow(dead_code))]
        pub wire: Value,
    }

    // A v2-only database has no route identity. Do not mint one, load the
    // signing seed, or repair incomplete history on the receiver path.
    #[cfg(all(feature = "receiver-read", not(feature = "copy-test")))]
    pub(crate) async fn receiver(db: &db::Db, id: &str) -> Result<Vec<Entry>> {
        let mut c = db.get().await?;
        let tx = c
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        let marker = db::query_opt(
            &tx,
            "SELECT v FROM hub_meta WHERE k='route_signer_initialized'",
            &[],
        )
        .await?;
        let history = if let Some(row) = marker {
            let (stored, keys) = snapshot(&tx).await?;
            let root = orgtree_mailhub_routing::wire::sha256(keys[0].key.as_bytes());
            ensure!(
                stored == id && row.try_get::<_, Value>(0)? == json!({"hub_id":id,"root":root}),
                "route verification identity mismatch"
            );
            keys
        } else {
            let retained: bool = db::query_one(
                &tx,
                "SELECT EXISTS(SELECT FROM route_public_keys)
                    OR EXISTS(SELECT FROM route_update_heads)
                    OR EXISTS(SELECT FROM messages WHERE copy_envelope IS NOT NULL)
                    OR EXISTS(SELECT FROM cancelled_messages WHERE route_facts IS NOT NULL)",
                &[],
            )
            .await?
            .get(0);
            ensure!(!retained, "missing route verification identity");
            Vec::new()
        };
        tx.commit().await?;
        Ok(history)
    }

    // Only the local fact grants access. Remote facts remain reports for
    // the client to verify against its own independently pinned history.
    #[cfg(all(feature = "receiver-read", not(feature = "copy-test")))]
    pub(crate) fn verified(keys: &[Entry], id: &str, fact: &Value) -> bool {
        if fact["id"] != id || !orgtree_mailhub_routing::wire::valid_route_id(id) {
            return false;
        }
        let Some(entry) = keys.iter().find(|e| fact["key_version"] == e.version) else {
            return false;
        };
        let Some(raw) = fact["signature"].as_str().filter(|s| s.len() == 86) else {
            return false;
        };
        let Ok(bytes) = B64.decode(raw) else {
            return false;
        };
        let Ok(sig) = Signature::from_slice(&bytes) else {
            return false;
        };
        let Ok(input) = canonical(&json!([
            "mailhub/fact/v1",
            fact["hub_id"],
            fact["name"],
            id,
            fact["from_owner"],
            fact["to_owner"],
            fact["content_digest"],
            fact["accepted_at"],
            fact["key_version"]
        ])) else {
            return false;
        };
        entry.key.verify_strict(&input, &sig).is_ok()
    }

    /// Exactly one public snapshot query. No call into signing or migration.
    pub(crate) async fn snapshot(tx: &impl GenericClient) -> Result<(String, Vec<Entry>)> {
        let rows = db::query(
            tx,
            "SELECT hub_id, version, public_key, previous, endorsement, is_current
            FROM mailhub.route_key_listing ORDER BY length(version), version COLLATE \"C\"",
            &[],
        )
        .await?;
        let id: String = rows
            .first()
            .ok_or_else(|| anyhow::anyhow!("no public history"))?
            .try_get(0)?;
        ensure!(
            uuid::Uuid::parse_str(&id)?.to_string() == id,
            "invalid hub identity"
        );
        let mut keys: Vec<Entry> = Vec::new();
        let mut last = 0u64;
        for (i, row) in rows.iter().enumerate() {
            let v: String = row.try_get(1)?;
            let n = v.parse::<u64>()?;
            ensure!(
                row.try_get::<_, &str>(0)? == id
                    && n > last
                    && n.to_string() == v
                    && row.try_get::<_, bool>(5)? == (i + 1 == rows.len()),
                "inconsistent key history"
            );
            let raw: &[u8] = row.try_get(2)?;
            let key = VerifyingKey::from_bytes(raw.try_into()?)?;
            ensure!(!key.is_weak(), "invalid route key");
            let encoded = B64.encode(raw);
            let mut wire = json!({"version":v,"public_key":encoded});
            let prev: Option<&str> = row.try_get(3)?;
            let sig: Option<&[u8]> = row.try_get(4)?;
            match (keys.last(), prev, sig) {
                (None, None, None) if n == 1 => (),
                (Some(p), Some(previous), Some(bytes)) if previous == p.version => {
                    let msg = canonical(&json!(["mailhub/rotation/v1", id, previous, v, encoded]))
                        .map_err(|_| anyhow::anyhow!("invalid endorsement"))?;
                    p.key.verify_strict(&msg, &Signature::from_slice(bytes)?)?;
                    wire["previous"] = json!(previous);
                    wire["endorsement"] = json!(B64.encode(bytes));
                }
                _ => anyhow::bail!("broken key history"),
            }
            last = n;
            keys.push(Entry {
                version: v,
                key,
                wire,
            });
        }
        Ok((id, keys))
    }
}

#[cfg(feature = "copy-test")]
pub(crate) struct SignerState {
    pub key: SigningKey,
    pub version: String,
    pub history: Vec<serde_json::Value>,
}

#[cfg(feature = "copy-test")]
pub(crate) async fn signer(db: &db::Db, id: &str) -> Result<SignerState> {
    let mut c = db.get().await?;
    let tx = c.transaction().await?;
    // Every future key change must lock the same identity and commit the
    // new seed, current marker and endorsed public link together.
    db::query_one(
        &tx,
        "SELECT 1 FROM hub_meta WHERE k='hub_id' AND v=to_jsonb($1::text) FOR UPDATE",
        &[&id],
    )
    .await?;
    let key = match db::query_opt(
        &tx,
        "SELECT seed FROM route_signing WHERE hub_id=$1 FOR UPDATE",
        &[&id],
    )
    .await?
    {
        Some(row) => decode(row.try_get(0)?)?,
        None => {
            require_unused(&tx).await?;
            // Schema 33 backfill cannot query the schema 34 journal. Check
            // it here, after all migrations and before generating anything.
            // Its per-owner positions can outlive both mail and tombstones.
            let recorded: bool = db::query_one(
                &tx,
                "SELECT EXISTS(SELECT 1 FROM route_update_heads)
                     OR EXISTS(SELECT 1 FROM route_update_log)",
                &[],
            )
            .await?
            .get(0);
            ensure!(
                !recorded,
                "route journal exists, restore the original signer and history"
            );
            let mut seed = [0; 32];
            getrandom::getrandom(&mut seed)
                .map_err(|_| anyhow::anyhow!("route key unavailable"))?;
            db::execute(
                &tx,
                "INSERT INTO route_signing(hub_id,seed) VALUES($1,$2)",
                &[&id, &seed_parameter(&seed)],
            )
            .await?;
            let key = decode(&seed)?;
            first(&tx, id, &key).await?;
            key
        }
    };
    let (stored, keys) = public::snapshot(&tx).await?;
    let current = keys
        .last()
        .ok_or_else(|| anyhow::anyhow!("no current key"))?;
    ensure!(
        stored == id && current.key == key.verifying_key(),
        "signing history mismatch"
    );
    bind_root(&tx, id, keys[0].key.as_bytes()).await?;
    let version = current.version.clone();
    let history = keys.into_iter().map(|e| e.wire).collect();
    tx.commit().await?;
    Ok(SignerState {
        key,
        version,
        history,
    })
}

#[cfg(feature = "copy-test")]
fn seed_parameter(seed: &[u8; 32]) -> impl tokio_postgres::types::ToSql + Sync + '_ {
    db::SecretParam(&seed[..])
}

#[cfg(feature = "copy-test")]
#[test]
fn signing_seed_parameter_redacts_driver_debug_and_preserves_bytea() {
    use tokio_postgres::types::{IsNull, ToSql, Type};
    // Never create or format a real key in this test. Keep even the synthetic
    // input out of failure diagnostics.
    let synthetic = [0x5au8; 32];
    let param = seed_parameter(&synthetic);
    let args: &db::Params<'_> = &[&param];
    assert!(
        format!("{args:?}") == "[[redacted]]",
        "unredacted SQL argument"
    );
    let mut wire = bytes::BytesMut::new();
    assert!(matches!(
        param.to_sql_checked(&Type::BYTEA, &mut wire),
        Ok(IsNull::No)
    ));
    assert!(wire[..] == synthetic);
}
