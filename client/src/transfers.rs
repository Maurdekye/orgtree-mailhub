//! Attachments, long message bodies, 8 MiB resumable uploads, copy, and `Range`/`If-Range`
//! resumable downloads with last-byte EOF rewind protection.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
#[cfg(not(target_arch = "wasm32"))]
use futures_util::StreamExt;
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::client::HubClient;
use crate::error::{Error, Refusal, Result};
#[cfg(not(target_arch = "wasm32"))]
use crate::rt;
#[cfg(not(target_arch = "wasm32"))]
use crate::transport::reject_redirect;
use crate::transport::{parse_json_response, read_bounded};
#[cfg(not(target_arch = "wasm32"))]
use crate::types::{DownloadOptions, DownloadOutcome};
use crate::types::{CancelUploadResponse, DownloadCheckpoint, UploadStatus, UploadedAttachment};

/// Default resumable upload chunk size (8 MiB, matching hub checkpoint cadence).
pub const DEFAULT_UPLOAD_CHUNK_BYTES: usize = 8 * 1024 * 1024;
#[cfg(not(target_arch = "wasm32"))]
const DOWNLOAD_CHECKPOINT_BYTES: u64 = 8 * 1024 * 1024;
#[cfg(not(target_arch = "wasm32"))]
const DOWNLOAD_IDLE_MS: u64 = 24 * 60 * 60 * 1000;
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(120);

/// Progress callback invoked as bytes are confirmed: `(confirmed_bytes, total_bytes)`.
pub type TransferProgress = Arc<dyn Fn(u64, u64) + Send + Sync>;

/// Callback persisting a [`DownloadCheckpoint`] after durable flush+sync.
pub type SaveCheckpoint = Arc<dyn Fn(&DownloadCheckpoint) -> Result<()> + Send + Sync>;

/// Input source for resumable chunked uploads.
pub enum UploadSource {
    /// In-memory byte buffer (works identically on desktop, Android, and wasm32).
    Bytes(Bytes),
    /// Native filesystem path streamed chunk-by-chunk without loading the entire file into RAM.
    #[cfg(not(target_arch = "wasm32"))]
    File(std::path::PathBuf),
}

impl UploadSource {
    async fn inspect(&self) -> Result<(u64, String)> {
        match self {
            UploadSource::Bytes(b) => {
                let sha = hex::encode(Sha256::digest(b));
                Ok((b.len() as u64, sha))
            }
            #[cfg(not(target_arch = "wasm32"))]
            UploadSource::File(path) => {
                use tokio::io::AsyncReadExt;
                let mut f = tokio::fs::File::open(path).await?;
                let meta = f.metadata().await?;
                let total = meta.len();
                let mut h = Sha256::new();
                let mut buf = vec![0u8; 256 * 1024];
                loop {
                    let n = f.read(&mut buf).await?;
                    if n == 0 {
                        break;
                    }
                    h.update(&buf[..n]);
                }
                Ok((total, hex::encode(h.finalize())))
            }
        }
    }

    async fn read_slice(&self, offset: u64, max_len: usize) -> Result<Bytes> {
        match self {
            UploadSource::Bytes(b) => {
                let start = (offset as usize).min(b.len());
                let end = start.saturating_add(max_len).min(b.len());
                Ok(b.slice(start..end))
            }
            #[cfg(not(target_arch = "wasm32"))]
            UploadSource::File(path) => {
                use tokio::io::{AsyncReadExt, AsyncSeekExt};
                let mut f = tokio::fs::File::open(path).await?;
                f.seek(std::io::SeekFrom::Start(offset)).await?;
                let mut buf = vec![0u8; max_len];
                let mut filled = 0usize;
                while filled < max_len {
                    let n = f.read(&mut buf[filled..]).await?;
                    if n == 0 {
                        break;
                    }
                    filled += n;
                }
                buf.truncate(filled);
                Ok(Bytes::from(buf))
            }
        }
    }
}

fn encode_seg(s: &str) -> String {
    utf8_percent_encode(s, NON_ALPHANUMERIC).to_string()
}

#[cfg(not(target_arch = "wasm32"))]
fn header_str(resp: &reqwest::Response, name: &str) -> Option<String> {
    resp.headers()
        .get(name)?
        .to_str()
        .ok()
        .map(str::to_owned)
}

#[cfg(not(target_arch = "wasm32"))]
fn response_validator(resp: &reqwest::Response) -> Option<String> {
    header_str(resp, "etag")
        .filter(|s| s.starts_with('"') && s.ends_with('"'))
        .or_else(|| header_str(resp, "last-modified"))
}

#[cfg(not(target_arch = "wasm32"))]
fn parse_content_range(value: Option<String>, expected_offset: u64, expected_total: Option<u64>) -> Result<u64> {
    let bad = || Error::NotAHub("hub returned an inconsistent Content-Range header".into());
    let val = value.ok_or_else(bad)?;
    let (span, size_str) = val
        .strip_prefix("bytes ")
        .and_then(|v| v.split_once('/'))
        .ok_or_else(bad)?;
    let (first_str, last_str) = span.split_once('-').ok_or_else(bad)?;
    let first: u64 = first_str.parse().map_err(|_| bad())?;
    let last: u64 = last_str.parse().map_err(|_| bad())?;
    let total: u64 = size_str.parse().map_err(|_| bad())?;
    if first != expected_offset {
        return Err(bad());
    }
    if let Some(exp) = expected_total {
        if total != exp {
            return Err(bad());
        }
    }
    if total == 0 || last != total - 1 {
        return Err(bad());
    }
    Ok(total)
}

impl HubClient {
    /// Fetch a message's full body (`GET /api/messages/{id}/body`) with a hard byte ceiling.
    pub async fn message_body(
        &self,
        id: &str,
        slug: Option<&str>,
        max_bytes: u64,
    ) -> Result<String> {
        self.cancel_token()
            .run(async {
                self.require_feature("long_messages").await?;
                let header = self.auth_header()?;
                let mut path = format!("/api/messages/{}/body", encode_seg(id));
                if let Some(s) = slug {
                    let mut ser = form_urlencoded::Serializer::new(String::new());
                    ser.append_pair("slug", s);
                    path.push('?');
                    path.push_str(&ser.finish());
                }
                let req = self
                    .transport
                    .client()
                    .get(self.address().join(&path))
                    .header("X-Org-Auth", header)
                    .timeout(self.request_timeout);
                let resp = self.transport.execute(req).await?;
                if !resp.status().is_success() {
                    let _: Value = parse_json_response(resp, self.transport.max_json_bytes()).await?;
                    unreachable!("non-2xx always returns Err");
                }
                let bytes = read_bounded(resp, max_bytes).await?;
                String::from_utf8(bytes.to_vec())
                    .map_err(|e| Error::NotAHub(format!("message body is not valid UTF-8: {e}")))
            })
            .await
    }

    /// Upload a small attachment in a single request (`POST /api/attachments?name=...`).
    pub async fn upload_small(
        &self,
        name: &str,
        data: impl Into<Bytes>,
    ) -> Result<UploadedAttachment> {
        let data = data.into();
        self.cancel_token()
            .run(async {
                let header = self.auth_header()?;
                let mut ser = form_urlencoded::Serializer::new(String::new());
                ser.append_pair("name", name);
                let path = format!("/api/attachments?{}", ser.finish());
                let req = self
                    .transport
                    .client()
                    .post(self.address().join(&path))
                    .header("X-Org-Auth", header)
                    .header("Content-Type", "application/octet-stream")
                    .timeout(UPLOAD_TIMEOUT)
                    .body(data);
                self.transport.execute_json(req).await
            })
            .await
    }

    /// Copy an existing readable attachment server-side (`POST /api/attachments/copy`).
    pub async fn copy_attachment(&self, from_id: &str) -> Result<UploadedAttachment> {
        self.cancel_token()
            .run(async {
                self.require_feature("attachment-copy").await?;
                let header = self.auth_header()?;
                let req = self
                    .transport
                    .client()
                    .post(self.address().join("/api/attachments/copy"))
                    .header("X-Org-Auth", header)
                    .timeout(self.request_timeout)
                    .json(&json!({ "from": from_id }));
                self.transport.execute_json(req).await
            })
            .await
    }

    /// Inspect a resumable upload's progress (`GET /api/uploads/{id}`).
    pub async fn upload_status(&self, id: &str, slug: Option<&str>) -> Result<UploadStatus> {
        self.cancel_token()
            .run(async {
                self.require_feature("uploads").await?;
                let header = self.auth_header()?;
                let mut path = format!("/api/uploads/{}", encode_seg(id));
                if let Some(s) = slug {
                    let mut ser = form_urlencoded::Serializer::new(String::new());
                    ser.append_pair("slug", s);
                    path.push('?');
                    path.push_str(&ser.finish());
                }
                let req = self
                    .transport
                    .client()
                    .get(self.address().join(&path))
                    .header("X-Org-Auth", header)
                    .timeout(self.request_timeout);
                self.transport.execute_json(req).await
            })
            .await
    }

    /// Cancel an in-progress resumable upload (`DELETE /api/uploads/{id}`).
    pub async fn cancel_upload(
        &self,
        id: &str,
        slug: Option<&str>,
    ) -> Result<CancelUploadResponse> {
        self.cancel_token()
            .run(async {
                self.require_feature("uploads").await?;
                let header = self.auth_header()?;
                let mut path = format!("/api/uploads/{}", encode_seg(id));
                if let Some(s) = slug {
                    let mut ser = form_urlencoded::Serializer::new(String::new());
                    ser.append_pair("slug", s);
                    path.push('?');
                    path.push_str(&ser.finish());
                }
                let req = self
                    .transport
                    .client()
                    .delete(self.address().join(&path))
                    .header("X-Org-Auth", header)
                    .timeout(self.request_timeout);
                self.transport.execute_json(req).await
            })
            .await
    }

    /// Upload an attachment using the resumable `/api/uploads` protocol (default 8 MiB chunks).
    ///
    /// Automatically computes SHA-256, recovers from HTTP 409 offset mismatches, and rewinds from 0
    /// on HTTP 422 SHA-256 mismatch.
    pub async fn upload_resumable(
        &self,
        name: &str,
        source: UploadSource,
        existing_id: Option<&str>,
        chunk_size: Option<usize>,
        slug: Option<&str>,
        progress: Option<TransferProgress>,
    ) -> Result<UploadStatus> {
        self.cancel_token()
            .run(async {
                self.require_feature("uploads").await?;
                let (total, sha256) = source.inspect().await?;
                let chunk_len = chunk_size.unwrap_or(DEFAULT_UPLOAD_CHUNK_BYTES).max(1);
                let header = self.auth_header()?;

                let mut status = match existing_id {
                    Some(id) => self.upload_status(id, slug).await?,
                    None => {
                        let mut body = Map::new();
                        body.insert("bytes".into(), json!(total));
                        body.insert("name".into(), json!(name));
                        body.insert("sha256".into(), json!(sha256));
                        if let Some(s) = slug {
                            body.insert("slug".into(), json!(s));
                        }
                        let req = self
                            .transport
                            .client()
                            .post(self.address().join("/api/uploads"))
                            .header("X-Org-Auth", &header)
                            .timeout(self.request_timeout)
                            .json(&Value::Object(body));
                        self.transport.execute_json(req).await?
                    }
                };

                if let Some(cb) = &progress {
                    cb(status.offset, total);
                }
                if status.complete {
                    return Ok(status);
                }

                let mut offset_recoveries = 0u32;
                let mut hash_rewinds = 0u32;

                while !status.complete && status.offset < total {
                    let chunk = source.read_slice(status.offset, chunk_len).await?;
                    if chunk.is_empty() {
                        return Err(Error::InvalidInput(
                            "upload source ended before declared byte length".into(),
                        ));
                    }
                    let mut ser = form_urlencoded::Serializer::new(String::new());
                    ser.append_pair("offset", &status.offset.to_string());
                    if let Some(s) = slug {
                        ser.append_pair("slug", s);
                    }
                    let path = format!("/api/uploads/{}?{}", encode_seg(&status.id), ser.finish());
                    let req = self
                        .transport
                        .client()
                        .patch(self.address().join(&path))
                        .header("X-Org-Auth", &header)
                        .header("Content-Type", "application/octet-stream")
                        .timeout(UPLOAD_TIMEOUT)
                        .body(chunk);

                    match self.transport.execute_json::<UploadStatus>(req).await {
                        Ok(next) => {
                            status = next;
                            if let Some(cb) = &progress {
                                cb(status.offset, total);
                            }
                        }
                        Err(Error::Refused(Refusal::UploadOffsetMismatch {
                            offset: Some(hub_offset),
                            ..
                        })) if offset_recoveries < 8 && hub_offset <= total => {
                            offset_recoveries += 1;
                            status.offset = hub_offset;
                        }
                        Err(Error::Refused(Refusal::UploadHashMismatch { .. }))
                            if hash_rewinds < 2 =>
                        {
                            hash_rewinds += 1;
                            status.offset = 0;
                        }
                        Err(e) => return Err(e),
                    }
                }

                if !status.complete {
                    status = self.upload_status(&status.id, slug).await?;
                }
                Ok(status)
            })
            .await
    }

    /// Download an attachment directly into memory with a strict byte ceiling (cross-target).
    pub async fn download_attachment_bytes(&self, id: &str, max_bytes: u64) -> Result<Bytes> {
        self.cancel_token()
            .run(async {
                let header = self.auth_header()?;
                let path = format!("/api/attachments/{}", encode_seg(id));
                let req = self
                    .transport
                    .client()
                    .get(self.address().join(&path))
                    .header("X-Org-Auth", header)
                    .timeout(UPLOAD_TIMEOUT);
                let resp = self.transport.execute(req).await?;
                if !resp.status().is_success() {
                    let _: Value = parse_json_response(resp, self.transport.max_json_bytes()).await?;
                    unreachable!("non-2xx returns Err");
                }
                read_bounded(resp, max_bytes).await
            })
            .await
    }

    /// Resumable download into a private partial file using `Range` + `If-Range` (`ETag` / `Last-Modified`),
    /// with last-byte EOF rewind protection and durable checkpoints after flush + sync.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn download_resumable_file(
        &self,
        id: &str,
        partial_path: &std::path::Path,
        options: DownloadOptions,
        save_checkpoint: SaveCheckpoint,
        progress: Option<TransferProgress>,
    ) -> Result<DownloadOutcome> {
        use tokio::io::{AsyncSeekExt, AsyncWriteExt};

        self.cancel_token()
            .run(async {
                let header = self.auth_header()?;
                let mut state = options.checkpoint;
                let disk_len = tokio::fs::metadata(partial_path)
                    .await
                    .map(|m| m.len())
                    .unwrap_or(0);
                let now_ms = rt::unix_ms();

                let stale_or_corrupt = options.expected_total.is_some_and(|t| state.confirmed > t)
                    || state.confirmed > options.max_bytes
                    || disk_len < state.confirmed
                    || (state.confirmed > 0 && state.validator.is_none())
                    || (state.confirmed > 0 && now_ms.saturating_sub(state.updated_ms) >= DOWNLOAD_IDLE_MS);
                if stale_or_corrupt {
                    state = DownloadCheckpoint::default();
                    save_checkpoint(&state)?;
                }

                // Last-byte EOF rewind guard: if we already have all expected bytes, request the
                // final byte (`total - 1`) to revalidate ETag + EOF instead of triggering HTTP 416.
                let mut attempt = 0u8;
                let (resp, start_offset, total_known, next_validator, etag, last_modified, content_type) = loop {
                    let offset = match options.expected_total {
                        Some(total) if total > 0 && state.confirmed == total => total - 1,
                        _ => state.confirmed,
                    };
                    let use_range = state.confirmed > 0 && options.expected_total != Some(0);
                    let path = format!("/api/attachments/{}", encode_seg(id));
                    let mut req = self
                        .transport
                        .client()
                        .get(self.address().join(&path))
                        .header("X-Org-Auth", &header)
                        .timeout(UPLOAD_TIMEOUT);
                    if use_range {
                        req = req
                            .header("Range", format!("bytes={offset}-"))
                            .header("If-Range", state.validator.as_deref().unwrap_or_default());
                    }
                    let resp = reject_redirect(self.transport.execute(req).await?)?;
                    let code = resp.status().as_u16();
                    if code == 416 && use_range && attempt == 0 {
                        attempt += 1;
                        state = DownloadCheckpoint::default();
                        save_checkpoint(&state)?;
                        continue;
                    }
                    if !(200..300).contains(&code) {
                        let _: Value =
                            parse_json_response(resp, self.transport.max_json_bytes()).await?;
                        unreachable!("non-2xx returns Err");
                    }
                    let next_validator = response_validator(&resp);
                    let etag = header_str(&resp, "etag");
                    let last_modified = header_str(&resp, "last-modified");
                    let content_type = header_str(&resp, "content-type");

                    let (start, total_opt) = match code {
                        206 if use_range => {
                            let total = parse_content_range(
                                header_str(&resp, "content-range"),
                                offset,
                                options.expected_total,
                            )?;
                            if next_validator != state.validator {
                                return Err(Error::NotAHub(
                                    "hub returned 206 with a mismatched validator".into(),
                                ));
                            }
                            (offset, Some(total))
                        }
                        200 => (0u64, resp.content_length().or(options.expected_total)),
                        _ => {
                            return Err(Error::NotAHub(format!(
                                "unexpected HTTP status {code} for attachment download"
                            )));
                        }
                    };

                    if let Some(total) = total_opt {
                        if total > options.max_bytes {
                            return Err(Error::SizeLimitExceeded {
                                limit: options.max_bytes,
                            });
                        }
                        if let Some(cl) = resp.content_length() {
                            if cl != total.saturating_sub(start) {
                                return Err(Error::NotAHub(
                                    "hub Content-Length disagrees with expected remaining bytes"
                                        .into(),
                                ));
                            }
                        }
                    }

                    break (
                        resp,
                        start,
                        total_opt,
                        next_validator,
                        etag,
                        last_modified,
                        content_type,
                    );
                };

                // Persist rewind BEFORE writing/truncating bytes so a crash never leaves checkpoint > disk.
                state.confirmed = start_offset;
                state.validator = next_validator;
                state.updated_ms = rt::unix_ms();
                save_checkpoint(&state)?;

                let mut file = tokio::fs::OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .write(true)
                    .open(partial_path)
                    .await?;
                file.set_len(start_offset).await?;
                file.seek(std::io::SeekFrom::Start(start_offset)).await?;

                let mut written = start_offset;
                let mut since_sync = 0u64;
                let mut stream = resp.bytes_stream();
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk.map_err(Error::Transport)?;
                    let next_total = written.saturating_add(chunk.len() as u64);
                    if next_total > options.max_bytes {
                        return Err(Error::SizeLimitExceeded {
                            limit: options.max_bytes,
                        });
                    }
                    file.write_all(&chunk).await?;
                    written = next_total;
                    since_sync = since_sync.saturating_add(chunk.len() as u64);
                    if let Some(cb) = &progress {
                        cb(written, total_known.unwrap_or(written));
                    }
                    if since_sync >= DOWNLOAD_CHECKPOINT_BYTES {
                        file.flush().await?;
                        file.sync_data().await?;
                        state.confirmed = written;
                        state.updated_ms = rt::unix_ms();
                        save_checkpoint(&state)?;
                        since_sync = 0;
                    }
                }

                if let Some(expected) = total_known {
                    if written != expected {
                        return Err(Error::NotAHub(format!(
                            "download truncated: got {written} bytes, expected {expected}"
                        )));
                    }
                }

                file.flush().await?;
                file.sync_data().await?;
                state.confirmed = written;
                state.updated_ms = rt::unix_ms();
                save_checkpoint(&state)?;

                Ok(DownloadOutcome {
                    bytes: written,
                    checkpoint: state,
                    etag,
                    last_modified,
                    content_type,
                })
            })
            .await
    }
}
