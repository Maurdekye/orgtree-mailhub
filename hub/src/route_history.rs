//! Only migration and the signing lifecycle have access to private state.
use crate::db;
#[cfg(feature = "copy-test")]
use anyhow::ensure;
use anyhow::Result;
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

/// Run inside migration 33, before committing the version. Only the original
/// version-1 signer existed in older schemas. Never generate a missing seed.
pub(crate) async fn backfill(tx: &impl GenericClient) -> Result<()> {
    for row in db::query(tx, "SELECT hub_id, seed FROM route_signing FOR UPDATE", &[]).await? {
        let id: &str = row.try_get(0)?;
        let key = decode(row.try_get(1)?)?;
        // Some migration tests replay an earlier schema over later tables.
        // Never replace, reinitialize or rewind an existing chain.
        if db::query_opt(
            tx,
            "SELECT 1 FROM route_public_keys WHERE hub_id=$1 LIMIT 1",
            &[&id],
        )
        .await?
        .is_none()
        {
            first(tx, id, &key).await?;
        }
    }
    Ok(())
}

#[cfg(feature = "copy-test")]
pub(crate) mod public {
    use super::*;
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
    use ed25519_dalek::{Signature, VerifyingKey};
    use orgtree_mailhub_routing::wire::canonical;
    use serde_json::{json, Value};

    pub(crate) struct Entry {
        pub version: String,
        pub key: VerifyingKey,
        pub wire: Value,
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
            ensure!(
                db::query_opt(
                    &tx,
                    "SELECT 1 FROM route_public_keys WHERE hub_id=$1 LIMIT 1",
                    &[&id]
                )
                .await?
                .is_none(),
                "missing signing state"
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
