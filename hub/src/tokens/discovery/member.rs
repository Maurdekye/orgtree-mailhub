//! Private diagnostic only. No production caller or transferable authority.
//! History and the eventual consumer would have to share this transaction.
use super::{candidate, AdmittedToken, Probe, SecretParam, TokenKind};
use crate::{clock, db, Hub};
use chrono::{DateTime, Utc};
use deadpool_postgres::Object;
use std::time::Duration;
use tokio::time::Instant;
use tokio_postgres::IsolationLevel;

const MEMBER: &str = "SELECT expires_at, revoked_at IS NULL, kind = 'member'
    FROM mailhub.access_tokens WHERE token_hash = $1 AND id = $2 FOR SHARE";

// Fast recycling does not roll back. Arm synchronously on checkout, before
// even starting BEGIN. Session teardown is asynchronous after detaching.
struct Checkout(Option<Object>);

impl Drop for Checkout {
    fn drop(&mut self) {
        if let Some(c) = self.0.take() {
            drop(Object::take(c));
        }
    }
}

fn live(hub: &Hub, p: &Probe<'_>, t: &AdmittedToken, at: DateTime<Utc>) -> bool {
    p.private_mode
        && !p.shutdown
        && !p.scope.request.is_nil()
        && p.scope.fixed_secure
        && p.scope.instance == hub.hub_id
        && hub.cfg.secure
        && hub.cfg.runtime_config_file.is_none()
        && !hub.shutdown.is_cancelled()
        && !t.cancel.is_cancelled()
        && t.kind == TokenKind::Member
        && t.id.len() == 20
        && t.id.starts_with("tok_")
        && t.id.as_bytes()[4..]
            .iter()
            .all(|b| matches!(*b,b'0'..=b'9'|b'a'..=b'f'))
        && t.expires_at.is_none_or(|end| at < end)
}

async fn observe(hub: &Hub, probe: &Probe<'_>, #[cfg(test)] audit: &tests::Audit<'_>) -> bool {
    let until = Instant::now() + Duration::from_secs(2);
    let Some(token) = probe.admitted else {
        return false;
    };
    let current = || live(hub, probe, token, clock::now()) && Instant::now() < until;
    if !current() {
        return false;
    }
    let Some(hash) = candidate(probe.headers) else {
        return false;
    };
    let work = async {
        let mut guard = Checkout(Some(hub.db.get().await.ok()?));
        if !current() {
            return None;
        }
        let c = guard.0.as_mut()?;
        #[cfg(test)]
        audit.checked(c).await;
        let tx = c
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(false)
            .start()
            .await
            .ok()?;
        for setting in [
            "SET LOCAL lock_timeout = '100ms'",
            "SET LOCAL statement_timeout = '500ms'",
            "SET LOCAL idle_in_transaction_session_timeout = '2s'",
        ] {
            db::execute(&tx, setting, &[]).await.ok()?;
        }
        if !current() {
            return None;
        }
        #[cfg(test)]
        audit.before_query(&tx).await;
        let result = db::query_opt(
            &tx,
            MEMBER,
            &[
                &SecretParam(hash.0.as_slice()),
                &SecretParam(token.id.as_str()),
            ],
        )
        .await;
        #[cfg(test)]
        audit.after_query(&tx, &result).await;
        let matches = match result {
            Ok(Some(row)) => {
                let expiry: Option<DateTime<Utc>> = row.try_get(0).ok()?;
                expiry == token.expires_at
                    && row.try_get::<_, bool>(1).ok()?
                    && row.try_get::<_, bool>(2).ok()?
            }
            Ok(None) => false,
            Err(e) if e.as_db_error().is_some() => false,
            Err(_) => return None,
        };
        let yes = matches && current();
        if yes {
            tx.commit().await.ok()?;
        } else {
            tx.rollback().await.ok()?;
        }
        // Only an acknowledged end permits ordinary pool return.
        drop(guard.0.take());
        #[cfg(test)]
        audit.ended.set(Some(yes));
        Some(yes)
    };
    let outcome = tokio::select! {
        biased;
        _ = hub.shutdown.cancelled() => None,
        _ = token.cancel.cancelled() => None,
        _ = tokio::time::sleep_until(until) => None,
        result = work => result,
    };
    outcome == Some(true) && current()
}

#[cfg(test)]
#[path = "../../../tests/support/mod.rs"]
mod support;

#[cfg(test)]
mod tests;
