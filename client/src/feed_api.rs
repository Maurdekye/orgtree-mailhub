//! Feed operations on [`HubClient`] (Mail hub 2.11.0 `feeds`; feeds-client-contract.md A1 to A6).
//!
//! Every method needs the hub's `feeds` capability and refuses locally with
//! [`Error::UnsupportedFeature`] on an older hub, before anything is sent. Every
//! `/api/feeds` request carries the hub's `hub_id` beside `slug`: taken from `/healthz`
//! when the request leaves it `None`, and checked against `/healthz` (refreshed once on a
//! mismatch) when the caller supplies it, so a URL that now reaches a different hub fails
//! with [`Error::HubIdMismatch`] instead of acting there.

#[cfg(not(target_arch = "wasm32"))]
use bytes::Bytes;
use serde::Serialize;
use serde_json::{Map, Value};

use crate::capabilities::Capabilities;
use crate::client::HubClient;
use crate::error::{Error, Result};
#[cfg(not(target_arch = "wasm32"))]
use crate::transfers::encode_seg;
use crate::transfers::UploadSource;
use crate::types::*;

/// A feed file goes in ONE request (unlike a parted mail upload). Natively it has no
/// total limit but an idle bound: this long (or the request timeout, if longer) without
/// a chunk handed to the connection and without an answer fails it as `Io(TimedOut)`.
const UPLOAD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);
/// Chunks of an in-memory upload body, so that its progress is noticed as for a file.
#[cfg(not(target_arch = "wasm32"))]
const UPLOAD_BODY_CHUNK: usize = 256 * 1024;

/// wasm32 cannot stream a request body, so there the whole upload keeps a size-based
/// limit, at the mail path's floor: one [`UPLOAD_TIMEOUT`] per
/// [`crate::DEFAULT_UPLOAD_CHUNK_BYTES`] begun (at least one, and at least the request
/// timeout), which is about 70 KiB/s.
#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
fn wasm_upload_timeout(total: u64, request_timeout: std::time::Duration) -> std::time::Duration {
    let chunk = crate::DEFAULT_UPLOAD_CHUNK_BYTES as u64;
    let parts = total.div_ceil(chunk).max(1);
    UPLOAD_TIMEOUT
        .saturating_mul(u32::try_from(parts).unwrap_or(u32::MAX))
        .max(request_timeout)
}

fn invalid(msg: impl Into<String>) -> Error {
    Error::InvalidInput(msg.into())
}

fn check_feed_id(id: &str) -> Result<()> {
    if valid_feed_id(id) {
        Ok(())
    } else {
        Err(invalid(format!(
            "invalid feed id '{id}' (1-64 lowercase letters and digits in groups joined by single hyphens)"
        )))
    }
}

fn check_op(op: &str, what: &str) -> Result<()> {
    if valid_feed_op(op) {
        Ok(())
    } else {
        Err(invalid(format!(
            "invalid {what} '{op}' (1-64 ASCII letters, digits, hyphens or underscores)"
        )))
    }
}

fn check_slug(slug: &Option<String>) -> Result<()> {
    match slug {
        Some(s) if !crate::auth::valid_slug(s) => Err(invalid(format!("invalid slug '{s}'"))),
        _ => Ok(()),
    }
}

fn to_object(req: &impl Serialize) -> Result<Map<String, Value>> {
    match serde_json::to_value(req).map_err(|e| invalid(e.to_string()))? {
        Value::Object(m) => Ok(m),
        _ => Err(invalid("request must serialize to an object")),
    }
}

/// URL-encode a request object as query pairs (strings verbatim, numbers decimal, `true`/`false`).
fn to_query(obj: &Map<String, Value>) -> String {
    let mut ser = form_urlencoded::Serializer::new(String::new());
    for (k, v) in obj {
        match v {
            Value::Null => {}
            Value::String(s) => {
                ser.append_pair(k, s);
            }
            Value::Bool(b) => {
                ser.append_pair(k, if *b { "true" } else { "false" });
            }
            other => {
                ser.append_pair(k, &other.to_string());
            }
        }
    }
    ser.finish()
}

fn with_query(path: &str, obj: &Map<String, Value>) -> String {
    let qs = to_query(obj);
    if qs.is_empty() {
        path.to_string()
    } else {
        format!("{path}?{qs}")
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn header_str(resp: &reqwest::Response, name: &str) -> Option<String> {
    resp.headers().get(name)?.to_str().ok().map(str::to_owned)
}

impl HubClient {
    /// Require `feeds` and settle the request's `hub_id` against `/healthz`.
    async fn feed_hub(&self, hub_id: &mut Option<String>) -> Result<Capabilities> {
        let mut caps = self.require_feature("feeds").await?;
        let actual = |caps: &Capabilities| -> Result<String> {
            caps.health
                .hub_id
                .clone()
                .ok_or_else(|| Error::NotAHub("hub advertises feeds without a hub_id".into()))
        };
        match hub_id {
            None => {
                *hub_id = Some(actual(&caps)?);
            }
            Some(expected) => {
                if actual(&caps)? != *expected {
                    caps = self.refresh_capabilities().await?;
                    if !caps.feeds {
                        return Err(Error::UnsupportedFeature {
                            feature: "feeds",
                            hub_version: caps.version().map(str::to_string),
                        });
                    }
                    let now = actual(&caps)?;
                    if now != *expected {
                        return Err(Error::HubIdMismatch {
                            expected: expected.clone(),
                            actual: now,
                        });
                    }
                }
            }
        }
        Ok(caps)
    }

    async fn feed_get<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        query: &Map<String, Value>,
    ) -> Result<T> {
        let header = self.auth_header()?;
        let http = self
            .transport
            .client()
            .get(self.address().join(&with_query(path, query)))
            .header("X-Org-Auth", header)
            .timeout(self.request_timeout);
        self.transport.execute_json(http).await
    }

    async fn feed_post<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        body: &Map<String, Value>,
        idempotency_key: Option<&str>,
    ) -> Result<T> {
        let header = self.auth_header()?;
        let mut http = self
            .transport
            .client()
            .post(self.address().join(path))
            .header("X-Org-Auth", header)
            .timeout(self.request_timeout)
            .json(body);
        if let Some(k) = idempotency_key {
            http = http.header("Idempotency-Key", k);
        }
        self.transport.execute_json(http).await
    }

    // ------------------------------------------------------------------ A3 directory, send, read

    /// Browse feeds or list the caller's own (`GET /api/feeds`).
    pub async fn list_feeds(&self, mut req: FeedListRequest) -> Result<FeedPage> {
        self.cancel_token()
            .run(async {
                check_slug(&req.slug)?;
                self.feed_hub(&mut req.hub_id).await?;
                self.feed_get("/api/feeds", &to_object(&req)?).await
            })
            .await
    }

    /// Resolve one feed with its head and change position (`GET /api/feeds/resolve`).
    /// Never creates, subscribes or marks anything.
    pub async fn resolve_feed(&self, mut req: FeedResolveRequest) -> Result<FeedHead> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_slug(&req.slug)?;
                self.feed_hub(&mut req.hub_id).await?;
                self.feed_get("/api/feeds/resolve", &to_object(&req)?).await
            })
            .await
    }

    /// Set or clear a feed's display name (`POST /api/feeds/name`).
    pub async fn set_feed_name(&self, mut req: FeedNameRequest) -> Result<FeedNamed> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_op(&req.op, "op")?;
                check_slug(&req.slug)?;
                self.feed_hub(&mut req.hub_id).await?;
                self.feed_post("/api/feeds/name", &to_object(&req)?, None).await
            })
            .await
    }

    /// Post or reply in a feed (`POST /api/feeds/send`).
    pub async fn send_feed(&self, mut req: FeedSendRequest) -> Result<FeedSent> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_op(&req.op, "op")?;
                check_slug(&req.slug)?;
                if req.body.is_some() && req.body_part.is_some() {
                    return Err(invalid("provide body or body_part, not both"));
                }
                if req.body.is_none() && req.body_part.is_none() && req.files.is_empty() {
                    return Err(invalid("a feed post needs a body or at least one file"));
                }
                if req.body.as_deref().is_some_and(|b| b.contains('\0')) {
                    return Err(invalid("a feed post body cannot contain NUL"));
                }
                if req.files.len() > FEED_FILES_MAX {
                    return Err(invalid("at most 10 files per feed post"));
                }
                if req.name.is_some() && !req.create_if_missing {
                    return Err(invalid("an initial name applies only with create_if_missing"));
                }
                self.feed_hub(&mut req.hub_id).await?;
                self.feed_post("/api/feeds/send", &to_object(&req)?, None).await
            })
            .await
    }

    /// Read a page of posts and mark exactly the returned posts read (`POST /api/feeds/read`).
    ///
    /// `req.idempotency_key` is sent as `Idempotency-Key`; resend the same request after an
    /// uncertain failure to replay the original selection instead of consuming the next page.
    pub async fn read_feed(&self, mut req: FeedReadRequest) -> Result<FeedReadPage> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_op(&req.idempotency_key, "idempotency key")?;
                check_slug(&req.slug)?;
                if req.limit == Some(0) {
                    return Err(invalid("read limit must be at least 1"));
                }
                self.feed_hub(&mut req.hub_id).await?;
                let key = req.idempotency_key.clone();
                self.feed_post("/api/feeds/read", &to_object(&req)?, Some(&key))
                    .await
            })
            .await
    }

    /// List a feed's subscribers as this caller may see them (`GET /api/feeds/subscribers`).
    pub async fn feed_subscribers(
        &self,
        mut req: FeedSubscribersRequest,
    ) -> Result<FeedSubscribersPage> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_slug(&req.slug)?;
                self.feed_hub(&mut req.hub_id).await?;
                self.feed_get("/api/feeds/subscribers", &to_object(&req)?).await
            })
            .await
    }

    // ------------------------------------------------------------------ A4 delivery

    /// Subscribe and read a page as `read` does (`POST /api/feeds/subscribe`).
    /// The returned page never carries `newer`, `newer_unread` or `unread_cursor`.
    pub async fn subscribe_feed(&self, mut req: FeedSubscribeRequest) -> Result<FeedReadPage> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_op(&req.idempotency_key, "idempotency key")?;
                check_slug(&req.slug)?;
                self.feed_hub(&mut req.hub_id).await?;
                let key = req.idempotency_key.clone();
                self.feed_post("/api/feeds/subscribe", &to_object(&req)?, Some(&key))
                    .await
            })
            .await
    }

    /// Unsubscribe, change the listing and/or set `references_only` (`POST /api/feeds/state`).
    /// A request with `references_only` is refused locally on a hub without
    /// `feed_references` (5b addendum section 1), like every feed call without `feeds`.
    pub async fn set_feed_state(&self, mut req: FeedStateRequest) -> Result<FeedStateChanged> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_op(&req.op, "op")?;
                check_slug(&req.slug)?;
                match req.mode {
                    None | Some(FeedMode::Off) => {}
                    Some(_) => {
                        return Err(invalid(
                            "set_feed_state only accepts mode off; subscribe with subscribe_feed",
                        ))
                    }
                }
                if req.mode.is_none() && req.listed.is_none() && req.references_only.is_none() {
                    return Err(invalid("set_feed_state needs mode off, listed and/or references_only"));
                }
                let caps = self.feed_hub(&mut req.hub_id).await?;
                if req.references_only.is_some() && !caps.feed_references {
                    return Err(Error::UnsupportedFeature {
                        feature: "feed_references",
                        hub_version: caps.version().map(str::to_string),
                    });
                }
                self.feed_post("/api/feeds/state", &to_object(&req)?, None).await
            })
            .await
    }

    /// Fetch live changes of a subscribed feed (`POST /api/feeds/delivery`). Marks nothing read.
    pub async fn feed_delivery(&self, mut req: FeedDeliveryRequest) -> Result<FeedDeliveryPage> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_slug(&req.slug)?;
                self.feed_hub(&mut req.hub_id).await?;
                self.feed_post("/api/feeds/delivery", &to_object(&req)?, None).await
            })
            .await
    }

    /// Mark posts read by exact id and/or through a sequence, or record a visit
    /// (`POST /api/feeds/mark_read`). Ids the caller can't see (withdrawn, expired,
    /// hidden, or no post of this feed) are skipped and the others marked (K46); it is
    /// 404 `feed_not_found` only when the request gives ids alone and none is visible.
    pub async fn mark_feed_read(&self, mut req: FeedMarkReadRequest) -> Result<FeedReadState> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_op(&req.op, "op")?;
                check_slug(&req.slug)?;
                if req.ids.len() > FEED_MARK_IDS_MAX {
                    return Err(invalid("mark_read takes at most 100 ids per call"));
                }
                if req.ids.is_empty() && req.through.is_none() && !req.inspected {
                    return Err(invalid("mark_read needs ids, through or inspected"));
                }
                self.feed_hub(&mut req.hub_id).await?;
                self.feed_post("/api/feeds/mark_read", &to_object(&req)?, None).await
            })
            .await
    }

    /// One page of the caller's own exact read marks (`GET /api/feeds/read_state`,
    /// clarification P7). Persist a `read_rev` only after its last page; a 409 with reason
    /// `revision` means the marks changed between pages: start again without `after`.
    pub async fn feed_read_state(
        &self,
        mut req: FeedReadStateRequest,
    ) -> Result<FeedReadStatePage> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_slug(&req.slug)?;
                if req.limit == Some(0) {
                    return Err(invalid("read_state limit must be at least 1"));
                }
                self.feed_hub(&mut req.hub_id).await?;
                self.feed_get("/api/feeds/read_state", &to_object(&req)?).await
            })
            .await
    }

    // ------------------------------------------------------------------ A5 posts, files, pictures

    /// Withdraw the caller's own post (`POST /api/feeds/remove`).
    pub async fn remove_feed_post(&self, mut req: FeedRemoveRequest) -> Result<FeedRemoved> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_op(&req.op, "op")?;
                check_slug(&req.slug)?;
                if req.post_id.is_empty() {
                    return Err(invalid("post_id is required"));
                }
                self.feed_hub(&mut req.hub_id).await?;
                self.feed_post("/api/feeds/remove", &to_object(&req)?, None).await
            })
            .await
    }

    /// Add or remove a reaction on a post (`POST /api/feeds/reactions`).
    pub async fn react_feed(&self, mut req: FeedReactionRequest) -> Result<FeedReacted> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_op(&req.op, "op")?;
                check_slug(&req.slug)?;
                if req.post_id.is_empty() || req.emoji.is_empty() {
                    return Err(invalid("post_id and emoji are required"));
                }
                self.feed_hub(&mut req.hub_id).await?;
                self.feed_post("/api/feeds/reactions", &to_object(&req)?, None).await
            })
            .await
    }

    /// Stage a file for a post in one feed (`POST /api/feeds/files`, raw body).
    /// Size and SHA-256 are computed from `source`; a native file is streamed, not buffered.
    pub async fn upload_feed_file(&self, req: FeedUploadRequest, source: UploadSource) -> Result<FeedUploaded> {
        let idle = UPLOAD_TIMEOUT.max(self.request_timeout);
        self.upload_feed_file_idle(req, source, idle).await
    }

    /// [`Self::upload_feed_file`] with its idle bound given (tests use a short one).
    async fn upload_feed_file_idle(
        &self,
        mut req: FeedUploadRequest,
        source: UploadSource,
        idle: std::time::Duration,
    ) -> Result<FeedUploaded> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_op(&req.op, "op")?;
                check_slug(&req.slug)?;
                if req.name.is_empty() {
                    return Err(invalid("upload name is required"));
                }
                let caps = self.feed_hub(&mut req.hub_id).await?;
                let (total, sha256) = source.inspect().await?;
                let limit = caps.max_attachment_bytes();
                if total > limit {
                    return Err(Error::Refused(crate::error::Refusal::PayloadTooLarge {
                        max_bytes: Some(limit),
                        detail: format!("the file is {total} bytes; this hub accepts up to {limit}"),
                    }));
                }
                let mut q = Map::new();
                if let Some(h) = &req.hub_id {
                    q.insert("hub_id".into(), Value::String(h.clone()));
                }
                if let Some(s) = &req.slug {
                    q.insert("slug".into(), Value::String(s.clone()));
                }
                q.insert("feed_id".into(), Value::String(req.feed_id.clone()));
                q.insert("op".into(), Value::String(req.op.clone()));
                q.insert("name".into(), Value::String(req.name.clone()));
                q.insert("bytes".into(), Value::String(total.to_string()));
                q.insert("sha256".into(), Value::String(sha256));
                if let Some(m) = &req.mime {
                    q.insert("mime".into(), Value::String(m.clone()));
                }
                if req.create_if_missing {
                    q.insert("create_if_missing".into(), Value::Bool(true));
                }
                let header = self.auth_header()?;
                let http = self
                    .transport
                    .client()
                    .post(self.address().join(&with_query("/api/feeds/files", &q)))
                    .header("X-Org-Auth", header)
                    .header("Content-Type", "application/octet-stream");
                self.send_feed_upload(http, source, total, idle).await
            })
            .await
    }

    /// wasm32: the whole body at once, under the size-based limit.
    #[cfg(target_arch = "wasm32")]
    async fn send_feed_upload(
        &self,
        http: reqwest::RequestBuilder,
        source: UploadSource,
        total: u64,
        _idle: std::time::Duration,
    ) -> Result<FeedUploaded> {
        let http = http.timeout(wasm_upload_timeout(total, self.request_timeout));
        let UploadSource::Bytes(b) = source;
        self.transport.execute_json(http.body(b)).await
    }

    /// Native: a streamed body with no total limit, failing as `Io(TimedOut)` once no
    /// chunk was handed to the connection and no answer came for `idle`.
    #[cfg(not(target_arch = "wasm32"))]
    async fn send_feed_upload(
        &self,
        http: reqwest::RequestBuilder,
        source: UploadSource,
        total: u64,
        idle: std::time::Duration,
    ) -> Result<FeedUploaded> {
        use futures_util::StreamExt;
        let body: futures_util::stream::BoxStream<'static, std::io::Result<Bytes>> = match source {
            UploadSource::Bytes(b) => {
                let len = b.len();
                futures_util::stream::iter((0..len).step_by(UPLOAD_BODY_CHUNK).map(move |i| {
                    Ok(b.slice(i..(i + UPLOAD_BODY_CHUNK).min(len)))
                }))
                .boxed()
            }
            UploadSource::File(path) => file_stream(tokio::fs::File::open(&path).await?).boxed(),
        };
        let last = std::sync::Arc::new(std::sync::Mutex::new(std::time::Instant::now()));
        let noted = last.clone();
        let body = body.inspect(move |_| {
            if let Ok(mut t) = noted.lock() {
                *t = std::time::Instant::now();
            }
        });
        let http = http
            .header("Content-Length", total.to_string())
            .body(reqwest::Body::wrap_stream(body));
        let send = self.transport.execute_json::<FeedUploaded>(http);
        futures_util::pin_mut!(send);
        let tick = (idle / 4).max(std::time::Duration::from_millis(50));
        loop {
            if let Ok(out) = crate::rt::timeout(tick, &mut send).await {
                return out;
            }
            let quiet = last.lock().map(|t| t.elapsed()).unwrap_or_default();
            if quiet >= idle {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!(
                        "feed upload: the hub took no data and gave no answer for {} s; nothing is kept, send the whole file again",
                        idle.as_secs()
                    ),
                )));
            }
        }
    }

    /// Stream one feed file into `sink` (`GET /api/feeds/files/{id}`, optional
    /// `Range: bytes=<offset>-`). Returns the streamed count and the full size and
    /// SHA-256 the hub reports in `X-Feed-File-Size` / `X-Feed-File-SHA256`; the caller
    /// verifies the digest over the complete file before trusting it.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn download_feed_file(
        &self,
        mut req: FeedDownloadRequest,
        sink: &mut dyn FeedSink,
    ) -> Result<FeedDownloaded> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_slug(&req.slug)?;
                if req.file_id.is_empty() || req.post_id.is_empty() {
                    return Err(invalid("file id and post_id are required"));
                }
                self.feed_hub(&mut req.hub_id).await?;
                let path = format!("/api/feeds/files/{}", encode_seg(&req.file_id));
                self.feed_stream(&path, &req.hub_id, &req.slug, &req.feed_id, &req.post_id, req.offset, &req.file_id, sink)
                    .await
            })
            .await
    }

    /// Stream the whole text of a post whose `body` was cut into `sink`
    /// (`GET /api/feeds/body`, clarification P1; same headers and `Range` rules as a file
    /// download). Marks nothing read.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn feed_body(
        &self,
        mut req: FeedBodyRequest,
        sink: &mut dyn FeedSink,
    ) -> Result<FeedDownloaded> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_slug(&req.slug)?;
                if req.post_id.is_empty() {
                    return Err(invalid("post_id is required"));
                }
                self.feed_hub(&mut req.hub_id).await?;
                let post_id = req.post_id.clone();
                self.feed_stream("/api/feeds/body", &req.hub_id, &req.slug, &req.feed_id, &req.post_id, req.offset, &post_id, sink)
                    .await
            })
            .await
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[allow(clippy::too_many_arguments)]
    async fn feed_stream(
        &self,
        path: &str,
        hub_id: &Option<String>,
        slug: &Option<String>,
        feed_id: &str,
        post_id: &str,
        offset: Option<u64>,
        id: &str,
        sink: &mut dyn FeedSink,
    ) -> Result<FeedDownloaded> {
        use futures_util::StreamExt;
        let mut q = Map::new();
        if let Some(h) = hub_id {
            q.insert("hub_id".into(), Value::String(h.clone()));
        }
        if let Some(s) = slug {
            q.insert("slug".into(), Value::String(s.clone()));
        }
        q.insert("feed_id".into(), Value::String(feed_id.to_string()));
        q.insert("post_id".into(), Value::String(post_id.to_string()));
        let path = with_query(path, &q);
        let header = self.auth_header()?;
        let mut http = self
            .transport
            .client()
            .get(self.address().join(&path))
            .header("X-Org-Auth", header);
        let offset = offset.unwrap_or(0);
        if offset > 0 {
            http = http.header("Range", format!("bytes={offset}-"));
        }
        // No total limit (a file may be large), but an idle bound: the answer and each
        // chunk must come within the request timeout, or the call fails as a timed-out
        // transport and the caller resumes with `offset` (review m3eb4d185228c).
        let idle = self.request_timeout;
        let silent = |what: &str| {
            Error::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("feed download: no {what} from the hub for {} s; resume with offset", idle.as_secs()),
            ))
        };
        let resp = crate::rt::timeout(idle, self.transport.execute(http))
            .await
            .map_err(|()| silent("answer"))??;
        let status = resp.status().as_u16();
        if !(200..300).contains(&status) {
            let _: Value = crate::transport::parse_json_response(
                resp,
                self.transport.max_json_bytes(),
            )
            .await?;
            unreachable!("non-2xx always returns Err");
        }
        let bad = |what: &str| Error::NotAHub(format!("feed download: {what}"));
        if offset > 0 && status != 206 {
            return Err(bad("the hub ignored the requested range"));
        }
        if offset == 0 && status != 200 {
            return Err(bad("unexpected partial answer to a full request"));
        }
        let size: u64 = header_str(&resp, "x-feed-file-size")
            .and_then(|s| dec::parse(&s).ok())
            .ok_or_else(|| bad("missing or invalid X-Feed-File-Size"))?;
        let sha256 = header_str(&resp, "x-feed-file-sha256")
            .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
            .ok_or_else(|| bad("missing or invalid X-Feed-File-SHA256"))?;
        let expected = size.saturating_sub(offset);
        if let Some(len) = resp.content_length() {
            if len != expected {
                return Err(bad("Content-Length does not match the remaining size"));
            }
        }
        let mut streamed = 0u64;
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = crate::rt::timeout(idle, stream.next()).await.map_err(|()| silent("data"))? {
            let chunk = chunk.map_err(Error::Transport)?;
            streamed = streamed.saturating_add(chunk.len() as u64);
            if streamed > expected {
                return Err(bad("more bytes than the reported size"));
            }
            sink.write(&chunk)?;
        }
        if streamed != expected {
            return Err(bad("the body ended before the reported size"));
        }
        Ok(FeedDownloaded {
            id: id.to_string(),
            status,
            streamed,
            size,
            sha256,
        })
    }

    /// Fetch a feed's picture record (`GET /api/feeds/picture`).
    pub async fn feed_picture(&self, mut req: FeedPictureRequest) -> Result<FeedPicture> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_slug(&req.slug)?;
                self.feed_hub(&mut req.hub_id).await?;
                self.feed_get("/api/feeds/picture", &to_object(&req)?).await
            })
            .await
    }

    /// Set or clear a feed's picture (`POST /api/feeds/picture`).
    pub async fn set_feed_picture(&self, mut req: FeedPictureWrite) -> Result<FeedPictureChanged> {
        self.cancel_token()
            .run(async {
                check_feed_id(&req.feed_id)?;
                check_op(&req.op, "op")?;
                check_slug(&req.slug)?;
                self.feed_hub(&mut req.hub_id).await?;
                self.feed_post("/api/feeds/picture", &to_object(&req)?, None).await
            })
            .await
    }

    // ------------------------------------------------------------------ push

    /// Register or replace this device's push registration (`POST /api/push`).
    /// `feeds: true` needs the hub's `feeds` capability (an older hub would drop it silently).
    pub async fn register_push(&self, req: PushRegistration) -> Result<PushRegistered> {
        self.cancel_token()
            .run(async {
                check_slug(&req.slug)?;
                let caps = self.capabilities().await?;
                let needed = match req.kind {
                    Some(PushKind::WebPush) => "webpush",
                    _ => "unifiedpush",
                };
                if !caps.has(needed) {
                    return Err(Error::UnsupportedFeature {
                        feature: needed,
                        hub_version: caps.version().map(str::to_string),
                    });
                }
                if req.feeds && !caps.feeds {
                    return Err(Error::UnsupportedFeature {
                        feature: "feeds",
                        hub_version: caps.version().map(str::to_string),
                    });
                }
                if req.reactions.is_some() && !caps.reactions {
                    return Err(Error::UnsupportedFeature {
                        feature: "reactions",
                        hub_version: caps.version().map(str::to_string),
                    });
                }
                let header = self.auth_header()?;
                let http = self
                    .transport
                    .client()
                    .post(self.address().join("/api/push"))
                    .header("X-Org-Auth", header)
                    .timeout(self.request_timeout)
                    .json(&req);
                self.transport.execute_json(http).await
            })
            .await
    }

    /// Remove this device's WHOLE push registration, ordinary notifications included
    /// (`DELETE /api/push`). To stop one feed's alerts, unsubscribe with `set_feed_state`.
    pub async fn unregister_push(&self, req: PushRemoval) -> Result<PushRegistered> {
        self.cancel_token()
            .run(async {
                check_slug(&req.slug)?;
                let header = self.auth_header()?;
                let path = with_query("/api/push", &to_object(&req)?);
                let http = self
                    .transport
                    .client()
                    .delete(self.address().join(&path))
                    .header("X-Org-Auth", header)
                    .timeout(self.request_timeout);
                self.transport.execute_json(http).await
            })
            .await
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn file_stream(
    file: tokio::fs::File,
) -> impl futures_util::Stream<Item = std::io::Result<Bytes>> + Send + 'static {
    use tokio::io::AsyncReadExt;
    futures_util::stream::unfold(Some(file), |state| async move {
        let mut f = state?;
        let mut buf = vec![0u8; 256 * 1024];
        match f.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((Ok(Bytes::from(buf)), Some(f)))
            }
            Err(e) => Some((Err(e), None)),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn query_encodes_booleans_and_numbers() {
        let req = FeedListRequest::new()
            .hub_id("h1")
            .query("bu")
            .mine(true)
            .limit(50)
            .cursor("L1");
        let q = to_query(&to_object(&req).unwrap());
        let mut pairs: Vec<&str> = q.split('&').collect();
        pairs.sort_unstable();
        assert_eq!(pairs, ["cursor=L1", "hub_id=h1", "limit=50", "mine=true", "q=bu"]);
        let plain = to_query(&to_object(&FeedListRequest::new()).unwrap());
        assert_eq!(plain, "", "mine=false and absent options are left out");
        let mut obj = Map::new();
        obj.insert("create_if_missing".into(), json!(true));
        obj.insert("bytes".into(), json!("1040"));
        let mut pairs: Vec<String> = to_query(&obj).split('&').map(str::to_string).collect();
        pairs.sort_unstable();
        assert_eq!(pairs, ["bytes=1040", "create_if_missing=true"]);
    }
}

#[cfg(test)]
mod upload_time_tests {
    use super::*;
    use std::time::Duration;

    /// wasm32's size-based upload limit (review meb3c5216ecb7): one UPLOAD_TIMEOUT per
    /// mail upload part begun, at least one, at least the request timeout.
    #[test]
    fn wasm_upload_limit_uses_the_mail_floor() {
        let base = Duration::from_secs(60);
        let part = crate::DEFAULT_UPLOAD_CHUNK_BYTES as u64;
        assert_eq!(wasm_upload_timeout(0, base), Duration::from_secs(120));
        assert_eq!(wasm_upload_timeout(1, base), Duration::from_secs(120));
        assert_eq!(wasm_upload_timeout(part, base), Duration::from_secs(120));
        assert_eq!(wasm_upload_timeout(part + 1, base), Duration::from_secs(240));
        assert_eq!(wasm_upload_timeout(0, Duration::from_secs(300)), Duration::from_secs(300));
        assert_eq!(wasm_upload_timeout(1 << 30, base), Duration::from_secs(120 * 128));
        let _ = wasm_upload_timeout(u64::MAX, base);
    }
}

/// A hub that reads the upload's request head and then stops reading (review
/// meb3c5216ecb7): the native upload has no total limit but an idle bound, so it fails as
/// a timed-out transport once no chunk went out and no answer came for the idle time.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod upload_stall_tests {
    use super::*;
    use std::time::{Duration, Instant};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const HEALTH: &str = r#"{"ok":true,"name":"stall","hub_id":"96f6f426-1c2b-4a5d-9e8f-0123456789ab","version":"2.11.0","features":["feeds"],"max_attachment_bytes":1073741824}"#;

    async fn stalling_hub() -> String {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = l.accept().await else { return };
                tokio::spawn(async move {
                    let mut head = Vec::new();
                    let mut one = [0u8; 1];
                    while !head.ends_with(b"\r\n\r\n") {
                        if sock.read(&mut one).await.unwrap_or(0) == 0 {
                            return;
                        }
                        head.push(one[0]);
                    }
                    if head.starts_with(b"GET /healthz") {
                        let _ = sock
                            .write_all(
                                format!(
                                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{HEALTH}",
                                    HEALTH.len()
                                )
                                .as_bytes(),
                            )
                            .await;
                        return;
                    }
                    // The upload: read nothing more, answer nothing.
                    tokio::time::sleep(Duration::from_secs(3600)).await;
                    drop(sock);
                });
            }
        });
        url
    }

    #[tokio::test]
    async fn a_hub_that_stops_reading_fails_the_upload_as_a_timeout() {
        let url = stalling_hub().await;
        let c = HubClient::builder(&url)
            .unwrap()
            .auth(crate::Auth::Shared(crate::Identity::generate("stall", None).unwrap()))
            .request_timeout(Duration::from_secs(1))
            .build()
            .unwrap();
        // 64 MiB, far more than the socket buffers. vec![0; n] is zero-allocated, so only
        // the pages hashed and sent are ever touched.
        let body = Bytes::from(vec![0u8; 64 << 20]);
        let start = Instant::now();
        let r = tokio::time::timeout(
            Duration::from_secs(30),
            c.upload_feed_file_idle(FeedUploadRequest::new("build", "big.bin"), UploadSource::Bytes(body), Duration::from_secs(2)),
        )
        .await
        .expect("a hub that stops reading must not hold the upload for its whole size-based limit");
        let e = r.expect_err("the upload cannot finish");
        assert!(
            matches!(&e, Error::Io(io) if io.kind() == std::io::ErrorKind::TimedOut),
            "expected a timed-out transport, got {e:?}"
        );
        assert!(start.elapsed() < Duration::from_secs(15), "{:?}", start.elapsed());
    }
}
