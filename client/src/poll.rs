//! First-class multiplexed multi-identity `PollSession` (`POST /api/poll` + `POST /api/ack`).

use std::collections::BTreeMap;

use serde_json::{json, Map, Value};

use crate::client::HubClient;
use crate::error::Result;
use crate::rt::CancelToken;
use crate::stream::TransportStatus;
use crate::types::{AckResponse, PollBatch, PollConfig};

/// Continuous long-poll/stream session for single- or multi-identity multiplexed clients
/// (such as Orgtree's multi-org poller) and legacy v1 hubs.
pub struct PollSession {
    client: HubClient,
    config: PollConfig,
    thread_cursors: BTreeMap<String, String>,
    feeds_cursors: Option<BTreeMap<String, String>>,
    route_start: usize,
}

impl PollSession {
    pub(crate) fn new(client: HubClient, config: PollConfig) -> Self {
        let thread_cursors = config.thread_cursors.clone();
        let feeds_cursors = config.feeds_cursors.clone();
        Self {
            client,
            config,
            thread_cursors,
            feeds_cursors,
            route_start: 0,
        }
    }

    pub fn thread_cursors(&self) -> &BTreeMap<String, String> {
        &self.thread_cursors
    }

    pub fn set_thread_cursor(&mut self, slug: impl Into<String>, cursor: impl Into<String>) {
        self.thread_cursors.insert(slug.into(), cursor.into());
    }

    /// Current per-identity feed news cursors (`None` when feed news is not requested).
    pub fn feeds_cursors(&self) -> Option<&BTreeMap<String, String>> {
        self.feeds_cursors.as_ref()
    }

    /// Start (`""`) or resume feed news for one identity.
    pub fn set_feeds_cursor(&mut self, slug: impl Into<String>, cursor: impl Into<String>) {
        self.feeds_cursors
            .get_or_insert_with(BTreeMap::new)
            .insert(slug.into(), cursor.into());
    }

    /// Stop feed news for all identities.
    pub fn clear_feeds_cursors(&mut self) {
        self.feeds_cursors = None;
    }

    pub fn transport_status(&self) -> TransportStatus {
        self.client.transport_status()
    }

    pub fn cancel_token(&self) -> &CancelToken {
        self.client.cancel_token()
    }

    /// Acknowledge queued messages after durable local persistence (`POST /api/ack`).
    pub async fn ack(&self, ids: &[impl AsRef<str>]) -> Result<AckResponse> {
        self.client.ack(ids).await
    }

    /// Wait for and return the next multiplexed [`PollBatch`], advancing per-slug thread cursors.
    pub async fn next_batch(&mut self) -> Result<PollBatch> {
        self.next_batch_with_routes(&[]).await
    }

    /// Send private sections only for identities in this poll's credentials.
    pub async fn next_batch_with_routes(
        &mut self,
        exchanges: &[crate::route_exchange::Exchange<'_>],
    ) -> Result<PollBatch> {
        let caps = self.client.capabilities().await?;
        let auth = self.client.auth()?;
        let active_slugs: Vec<String> = auth.slugs().into_iter().map(str::to_string).collect();

        let mut http_map = Map::new();
        let mut stream_map = Map::new();
        stream_map.insert("wait".into(), json!(self.config.wait_secs));

        if self.config.threads && caps.threads {
            let mut t_obj = Map::new();
            for slug in &active_slugs {
                let cur = self
                    .thread_cursors
                    .get(slug)
                    .cloned()
                    .unwrap_or_default();
                t_obj.insert(slug.clone(), json!(cur));
            }
            let tv = Value::Object(t_obj);
            http_map.insert("threads".into(), tv.clone());
            stream_map.insert("threads".into(), tv);
        }

        if caps.client_kinds {
            http_map.insert("client_kinds".into(), json!(true));
            stream_map.insert("client_kinds".into(), json!(true));
        }

        if caps.reactions {
            if let Some(r) = &self.config.reactions {
                http_map.insert("reactions".into(), r.clone());
                stream_map.insert("reactions".into(), r.clone());
            }
        }

        if caps.feeds {
            if let Some(cursors) = &self.feeds_cursors {
                let mut f_obj = Map::new();
                for (slug, cur) in cursors {
                    if active_slugs.iter().any(|s| s == slug) {
                        f_obj.insert(slug.clone(), json!(cur));
                    }
                }
                if !f_obj.is_empty() {
                    let fv = Value::Object(f_obj);
                    http_map.insert("feeds".into(), fv.clone());
                    stream_map.insert("feeds".into(), fv);
                }
            }
        }

        let extra = crate::route_exchange::poll(exchanges, &auth, &caps, &http_map, self.route_start);
        if !exchanges.is_empty() {
            self.route_start = (self.route_start + 1) % exchanges.len();
        }
        let http_body = if http_map.is_empty() {
            None
        } else {
            Some(Value::Object(http_map))
        };

        // A final suspension must not park, even if we drop optional fields
        // to fit the request or retry after validation failure.
        let wait = if exchanges.iter().any(|e| e.suspends(&auth)) {
            stream_map.insert("wait".into(), json!(0));
            0
        } else {
            self.config.wait_secs
        };
        let mut extended = None;
        if !extra.is_empty() {
            let mut stream = stream_map.clone();
            stream.extend(extra.clone());
            stream.insert("wait".into(), json!(wait.min(25)));
            let mut http = http_body.clone().unwrap_or_else(|| json!({}));
            http.as_object_mut().unwrap().extend(extra);
            extended = Some((Value::Object(stream), http));
        }
        let legacy = Value::Object(stream_map);
        let ordinary = || self.client.poll_raw(
            &legacy, http_body.as_ref(), wait, caps.client_kinds, &auth,
        );
        let batch = if let Some((stream, http)) = extended {
            match self.client.poll_raw(
                &stream, Some(&http), wait.min(25), caps.client_kinds, &auth,
            ).await {
                Err(e) if crate::route_exchange::optional_rejection(&e) => ordinary().await?,
                result => result?,
            }
        } else {
            ordinary().await?
        };

        if let (Some(feeds_map), Some(cursors)) = (&batch.feeds, self.feeds_cursors.as_mut()) {
            for (slug, news) in feeds_map {
                if cursors.contains_key(slug) {
                    cursors.insert(slug.clone(), news.cursor.clone());
                }
            }
        }
        if let Some(threads_map) = &batch.threads {
            for (slug, news) in threads_map {
                self.thread_cursors.insert(slug.clone(), news.cursor.clone());
            }
        }
        Ok(batch)
    }
}
