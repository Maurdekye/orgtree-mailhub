//! Read-only operator comparison for a preconfigured local PostgreSQL instance.
//! A reader needs SELECT on mailhub.route_key_listing and no base tables.
use crate::{db::Db, route_history::public::snapshot};
use anyhow::{ensure, Result};
use orgtree_mailhub_routing::wire::sha256;
use serde_json::{json, Value};
use std::net::{IpAddr, Ipv4Addr};
use tokio_postgres::{config::Host, IsolationLevel};

fn local(pg: &mut tokio_postgres::Config) -> Result<()> {
    // A hostaddr overrides the host in the driver. Never try another host,
    // resolve an operator-supplied DNS name or contact a hub listener.
    match (pg.get_hosts(), pg.get_hostaddrs()) {
        ([], [ip]) if ip.is_loopback() => (),
        ([Host::Tcp(host)], []) if host.eq_ignore_ascii_case("localhost") => {
            pg.hostaddr(IpAddr::V4(Ipv4Addr::LOCALHOST));
        }
        ([Host::Tcp(host)], []) if host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()) => (),
        ([Host::Tcp(host)], [ip])
            if ip.is_loopback()
                && (host.eq_ignore_ascii_case("localhost")
                    || host.parse::<IpAddr>().ok() == Some(*ip)) =>
        {
            ()
        }
        #[cfg(unix)]
        ([Host::Unix(path)], []) if path.is_absolute() => (),
        _ => anyhow::bail!("local database required"),
    }
    Ok(())
}

async fn read() -> Result<Value> {
    let url = std::env::var("HUB_DATABASE_URL")?;
    ensure!(!url.trim().is_empty(), "missing database configuration");
    let mut pg = Db::pg_config(url.trim())?;
    local(&mut pg)?;
    if let Some(pw) = std::env::var("HUB_DATABASE_PASSWORD")
        .ok()
        .filter(|s| !s.is_empty())
    {
        pg.password(pw);
    }
    let db = Db::from_pg(pg, 1)?;
    let mut c = db.get().await?;
    let tx = c
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;
    let (id, history) = snapshot(&tx).await?;
    tx.commit().await?;
    let last = history.len() - 1; // snapshot rejects an empty history.
    let keys: Vec<_> = history
        .iter()
        .enumerate()
        .map(|(i, k)| {
            let role = if i == last { "current" } else { "historical" };
            json!({"version":k.version,"role":role,
            "fingerprint":format!("ed25519-sha256:{}",sha256(k.key.as_bytes()))})
        })
        .collect();
    Ok(json!({"hub_id":id,"keys":keys}))
}

/// Keep database and configuration diagnostics out of both output streams.
/// Return a complete record only after the entire chain has been checked.
pub async fn listing() -> Option<Value> {
    tokio::time::timeout(std::time::Duration::from_secs(10), read())
        .await
        .ok()?
        .ok()
}

#[test]
fn local_inspection_checks_the_effective_address_before_connection() {
    for (url, ok) in [
        ("host=127.0.0.1", true),
        ("host=::1", true),
        ("host=localhost", true),
        ("hostaddr=127.0.0.1", true),
        ("host=localhost hostaddr=192.0.2.1", false),
        ("host=other.invalid", false),
        ("host=127.0.0.1,192.0.2.1", false),
        ("host=192.0.2.1", false),
        ("dbname=test", false),
    ] {
        let mut pg = Db::pg_config(url).unwrap();
        assert_eq!(local(&mut pg).is_ok(), ok, "{url}");
    }
}
