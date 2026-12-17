//! Stateful cursor-managed `SyncSession` (`POST /api/sync` over `/api/stream` or HTTP long-poll).

use serde_json::{json, Map, Value};

use crate::client::HubClient;
use crate::error::Result;
use crate::rt::CancelToken;
use crate::stream::TransportStatus;
use crate::types::{SyncBatch, SyncConfig};

/// Continuous sync session for a single identity (recommended for bots, bridges, and Hubchat).
pub struct SyncSession {
    client: HubClient,
    config: SyncConfig,
    cursor: Option<String>,
    threads_cursor: Option<String>,
    typing_seq: Option<u64>,
    reactions_cursor: Option<String>,
    feeds_cursor: Option<String>,
}

impl SyncSession {
    pub(crate) fn new(client: HubClient, config: SyncConfig) -> Self {
        let cursor = config.cursor.clone();
        let threads_cursor = config.threads_cursor.clone();
        let reactions_cursor = config.reactions_cursor.clone();
        let feeds_cursor = config.feeds_cursor.clone();
        Self {
            client,
            config,
            cursor,
            threads_cursor,
            typing_seq: None,
            reactions_cursor,
            feeds_cursor,
        }
    }

    pub fn cursor(&self) -> Option<&str> {
        self.cursor.as_deref()
    }

    pub fn set_cursor(&mut self, cursor: Option<String>) {
        self.cursor = cursor;
    }

    pub fn threads_cursor(&self) -> Option<&str> {
        self.threads_cursor.as_deref()
    }

    pub fn set_threads_cursor(&mut self, cursor: Option<String>) {
        self.threads_cursor = cursor;
    }

    /// Current feed news cursor (`None` when feed news is not requested).
    pub fn feeds_cursor(&self) -> Option<&str> {
        self.feeds_cursor.as_deref()
    }

    /// Start (`Some("")`), resume or stop (`None`) feed news.
    pub fn set_feeds_cursor(&mut self, cursor: Option<String>) {
        self.feeds_cursor = cursor;
    }

    pub fn transport_status(&self) -> TransportStatus {
        self.client.transport_status()
    }

    pub fn cancel_token(&self) -> &CancelToken {
        self.client.cancel_token()
    }

    /// Wait for and return the next [`SyncBatch`], advancing in-memory cursors automatically.
    ///
    /// Callers needing crash-safe resumption should persist `batch.cursor` (and
    /// `batch.threads.as_ref().map(|t| &t.cursor)` and `batch.feeds.as_ref().map(|f| &f.cursor)`)
    /// AFTER processing the batch.
    pub async fn next_batch(&mut self) -> Result<SyncBatch> {
        let caps = self.client.require_feature("sync").await?;
        let mut body = Map::new();
        body.insert("device_id".into(), json!(self.config.device_id));
        if let Some(name) = &self.config.device_name {
            body.insert("device_name".into(), json!(name));
        }
        if let Some(slug) = &self.config.slug {
            body.insert("slug".into(), json!(slug));
        }
        if let Some(cur) = &self.cursor {
            body.insert("cursor".into(), json!(cur));
        } else if self.config.start_now_if_empty {
            body.insert("start".into(), json!("now"));
        }
        body.insert("wait".into(), json!(self.config.wait_secs));

        if self.config.threads && caps.threads {
            let tc = self.threads_cursor.as_deref().unwrap_or("");
            body.insert("threads".into(), json!(tc));
        }
        if self.config.include_typing && caps.typing {
            match self.typing_seq {
                Some(seq) => {
                    body.insert("typing".into(), json!(seq));
                }
                None => {
                    body.insert("typing".into(), json!(true));
                }
            }
        }
        if caps.client_kinds {
            body.insert("client_kinds".into(), json!(true));
        }
        if caps.reactions {
            if let Some(rc) = &self.reactions_cursor {
                body.insert("reactions".into(), json!(rc));
            }
        }

        if caps.feeds {
            if let Some(fc) = &self.feeds_cursor {
                body.insert("feeds".into(), json!(fc));
            }
        }

        let batch = self
            .client
            .sync_raw(&Value::Object(body), self.config.wait_secs)
            .await?;

        self.cursor = Some(batch.cursor.clone());
        if let Some(tn) = &batch.threads {
            self.threads_cursor = Some(tn.cursor.clone());
        }
        if let Some(news) = &batch.feeds {
            if self.feeds_cursor.is_some() {
                self.feeds_cursor = Some(news.cursor.clone());
            }
        }
        if let Some(seq) = batch.typing_seq {
            self.typing_seq = Some(seq);
        }
        Ok(batch)
    }
}
