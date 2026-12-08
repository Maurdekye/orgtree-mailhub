//! High-level `ConnectorRunner` helper: crash-safe cursor checkpointing, optional automatic
//! `delivered` receipts, retry/backoff on transient faults, and clean `CancelToken` shutdown.

use std::future::Future;
use std::sync::Mutex;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::client::HubClient;
use crate::error::{Error, Result};
use crate::rt;
use crate::types::{ReceiptBatch, SyncBatch, SyncChange, SyncConfig};

/// Durable cursor state checkpointed after each handled [`SyncBatch`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectorCursors {
    pub cursor: Option<String>,
    pub threads_cursor: Option<String>,
}

/// Persistence interface for [`ConnectorRunner`] cursors.
pub trait CursorStore {
    fn load(&self) -> Result<ConnectorCursors>;
    fn save(&self, cursors: &ConnectorCursors) -> Result<()>;
}

/// In-memory [`CursorStore`] (usable across native, Android, wasm32, and tests).
#[derive(Default)]
pub struct MemoryCursorStore {
    inner: Mutex<ConnectorCursors>,
}

impl MemoryCursorStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> ConnectorCursors {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

impl CursorStore for MemoryCursorStore {
    fn load(&self) -> Result<ConnectorCursors> {
        Ok(self.snapshot())
    }

    fn save(&self, cursors: &ConnectorCursors) -> Result<()> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        *g = cursors.clone();
        Ok(())
    }
}

/// Atomic file-backed [`CursorStore`] (temp file + sync + rename in the same directory).
#[cfg(not(target_arch = "wasm32"))]
pub struct FileCursorStore {
    path: std::path::PathBuf,
}

#[cfg(not(target_arch = "wasm32"))]
impl FileCursorStore {
    pub fn new(path: impl Into<std::path::PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn path(&self) -> &std::path::Path {
        &self.path
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl CursorStore for FileCursorStore {
    fn load(&self) -> Result<ConnectorCursors> {
        match std::fs::read(&self.path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| Error::InvalidInput(format!("corrupt cursor file: {e}"))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(ConnectorCursors::default()),
            Err(e) => Err(Error::Io(e)),
        }
    }

    fn save(&self, cursors: &ConnectorCursors) -> Result<()> {
        use std::io::Write;
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let bytes = serde_json::to_vec_pretty(cursors)
            .map_err(|e| Error::InvalidInput(e.to_string()))?;
        let tmp = self.path.with_extension(format!(
            "tmp.{}",
            uuid::Uuid::new_v4().simple()
        ));
        {
            let mut f = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
        }
        if let Err(err) = std::fs::rename(&tmp, &self.path) {
            // Windows rename fails if destination already exists; fall back safely via replace.
            if self.path.exists() {
                let _ = std::fs::remove_file(&self.path);
                std::fs::rename(&tmp, &self.path)?;
            } else {
                let _ = std::fs::remove_file(&tmp);
                return Err(Error::Io(err));
            }
        }
        Ok(())
    }
}

/// Configuration for [`ConnectorRunner`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ConnectorConfig {
    pub sync: SyncConfig,
    /// Automatically send `delivered` receipts for incoming non-self messages after handler succeeds.
    pub auto_delivered_receipts: bool,
    /// Initial retry delay on transient errors.
    pub retry_initial: Duration,
    /// Maximum retry delay on transient errors.
    pub retry_max: Duration,
}

impl ConnectorConfig {
    pub fn new(sync: SyncConfig) -> Self {
        Self {
            sync,
            auto_delivered_receipts: true,
            retry_initial: Duration::from_secs(1),
            retry_max: Duration::from_secs(30),
        }
    }

    pub fn auto_delivered_receipts(mut self, enabled: bool) -> Self {
        self.auto_delivered_receipts = enabled;
        self
    }

    pub fn retry_backoff(mut self, initial: Duration, max: Duration) -> Self {
        self.retry_initial = initial;
        self.retry_max = max.max(initial);
        self
    }
}

/// Crash-safe event loop wrapper around [`crate::SyncSession`].
pub struct ConnectorRunner<S: CursorStore> {
    client: HubClient,
    config: ConnectorConfig,
    store: S,
}

impl<S: CursorStore> ConnectorRunner<S> {
    pub fn new(client: HubClient, config: ConnectorConfig, store: S) -> Self {
        Self {
            client,
            config,
            store,
        }
    }

    pub fn client(&self) -> &HubClient {
        &self.client
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    /// Run the connector loop until `client.cancel_token()` is cancelled or a non-retryable error occurs.
    ///
    /// Cursors are persisted to [`CursorStore`] ONLY AFTER `handler` returns `Ok(())`.
    pub async fn run<H, Fut>(&self, mut handler: H) -> Result<()>
    where
        H: FnMut(HubClient, SyncBatch) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let saved = self.store.load()?;
        let mut sync_cfg = self.config.sync.clone();
        if saved.cursor.is_some() {
            sync_cfg.cursor = saved.cursor;
        }
        if saved.threads_cursor.is_some() {
            sync_cfg.threads_cursor = saved.threads_cursor;
        }
        let my_slug = self
            .config
            .sync
            .slug
            .clone()
            .or_else(|| self.client.auth().ok().and_then(|a| a.sole_slug().map(str::to_string)));

        let mut session = self.client.sync_stream(sync_cfg);
        let mut backoff = self.config.retry_initial;

        loop {
            if self.client.cancel_token().is_cancelled() {
                self.client.close_stream().await;
                return Ok(());
            }

            let batch = match session.next_batch().await {
                Ok(b) => {
                    backoff = self.config.retry_initial;
                    b
                }
                Err(Error::Cancelled) => {
                    self.client.close_stream().await;
                    return Ok(());
                }
                Err(Error::RateLimited { retry_after, .. }) => {
                    let wait = retry_after.max(self.config.retry_initial);
                    if self.sleep_or_cancel(wait).await {
                        self.client.close_stream().await;
                        return Ok(());
                    }
                    continue;
                }
                Err(err) if err.is_retryable() => {
                    tracing::warn!(error = %err, delay_ms = backoff.as_millis() as u64, "transient sync error; retrying");
                    let wait = backoff;
                    backoff = (backoff * 2).min(self.config.retry_max);
                    if self.sleep_or_cancel(wait).await {
                        self.client.close_stream().await;
                        return Ok(());
                    }
                    continue;
                }
                Err(err) => return Err(err),
            };

            let delivered: Vec<String> = if self.config.auto_delivered_receipts {
                batch
                    .changes
                    .iter()
                    .filter_map(|ch| match ch {
                        SyncChange::Message(env)
                            if my_slug.as_deref() != Some(env.from.as_str())
                                && env.delivered_at.is_none() =>
                        {
                            Some(env.id.clone())
                        }
                        _ => None,
                    })
                    .collect()
            } else {
                Vec::new()
            };

            let next_cursors = ConnectorCursors {
                cursor: Some(batch.cursor.clone()),
                threads_cursor: batch
                    .threads
                    .as_ref()
                    .map(|t| t.cursor.clone())
                    .or_else(|| session.threads_cursor().map(str::to_string)),
            };

            handler(self.client.clone(), batch).await?;

            if !delivered.is_empty() {
                let batch = ReceiptBatch::new().delivered(delivered);
                if self.client.cancel_token().is_cancelled() {
                    let _ = self
                        .client
                        .send_receipts_flush(batch, Duration::from_secs(2))
                        .await;
                } else {
                    let _ = self.client.send_receipts(batch).await;
                }
            }

            self.store.save(&next_cursors)?;
        }
    }

    async fn sleep_or_cancel(&self, duration: Duration) -> bool {
        tokio::select! {
            biased;
            _ = self.client.cancel_token().cancelled() => true,
            _ = rt::sleep(duration) => false,
        }
    }
}
