//! Attachment upload, resumable upload, copy, and resumable download wire types.

use crate::routing::wire::FileDigest;
use serde::{Deserialize, Deserializer, Serialize};

fn canonical_hash(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

// v2 readers ignored this extension. Preserve the rest of the message
// even if a peer sent a malformed digest. Never normalize it into a proof.
pub(super) fn optional_hash<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    Ok(match serde_json::Value::deserialize(d)? {
        serde_json::Value::String(s) if canonical_hash(&s) => Some(s),
        _ => None,
    })
}

pub(super) fn descriptor<'a>(
    name: &'a str,
    bytes: u64,
    hash: Option<&'a str>,
) -> Option<FileDigest<'a>> {
    let sha256 = hash.filter(|s| canonical_hash(s))?;
    if name.is_empty() || name.contains('\0') || bytes > (1 << 53) - 1 {
        return None;
    }
    Some(FileDigest {
        name,
        bytes,
        sha256,
    })
}

/// Response from `POST /api/attachments` and `POST /api/attachments/copy`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct UploadedAttachment {
    pub id: String,
    pub bytes: u64,
    #[serde(default)]
    pub name: Option<String>,
    /// Hub-reported hash of the completed upload, if supplied in canonical form.
    #[serde(
        default,
        deserialize_with = "optional_hash",
        skip_serializing_if = "Option::is_none"
    )]
    pub sha256: Option<String>,
}

impl UploadedAttachment {
    /// Candidate descriptor. Check against the source bytes and intended hub
    /// before combining uploads. Never substitute the requested filename.
    pub fn file_digest(&self) -> Option<FileDigest<'_>> {
        descriptor(self.name.as_deref()?, self.bytes, self.sha256.as_deref())
    }
}

/// Response from `POST /api/uploads`, `PATCH /api/uploads/{id}`, and `GET /api/uploads/{id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(from = "UploadReply")]
pub struct UploadStatus {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    pub bytes: u64,
    pub offset: u64,
    pub complete: bool,
    #[serde(default)]
    pub expires_at: Option<String>,
    /// Set on decode only for complete, length-consistent uploads. Never
    /// derive this from the hash supplied in the upload request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
}

#[derive(Deserialize)]
struct UploadReply {
    #[serde(flatten)]
    file: UploadedAttachment,
    offset: u64,
    complete: bool,
    #[serde(default)]
    expires_at: Option<String>,
}

impl From<UploadReply> for UploadStatus {
    fn from(reply: UploadReply) -> Self {
        let UploadedAttachment {
            id,
            name,
            bytes,
            sha256,
        } = reply.file;
        Self {
            id,
            name,
            bytes,
            offset: reply.offset,
            complete: reply.complete,
            expires_at: reply.expires_at,
            sha256: sha256.filter(|_| reply.complete && reply.offset == bytes),
        }
    }
}

impl UploadStatus {
    /// Same requirements as [UploadedAttachment::file_digest], after finalization.
    pub fn file_digest(&self) -> Option<FileDigest<'_>> {
        if !self.complete || self.offset != self.bytes {
            return None;
        }
        descriptor(self.name.as_deref()?, self.bytes, self.sha256.as_deref())
    }
}

/// Response from `DELETE /api/uploads/{id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CancelUploadResponse {
    pub cancelled: bool,
}

/// Durable resume checkpoint for `Range` + `If-Range` attachment downloads.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DownloadCheckpoint {
    pub confirmed: u64,
    pub validator: Option<String>,
    pub updated_ms: u64,
}

/// Options for bounded/resumable attachment downloads.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct DownloadOptions {
    /// Expected total attachment size when known (enables strict `Content-Range` + EOF verification).
    pub expected_total: Option<u64>,
    /// Hard cap on downloaded bytes to protect against unbounded responses.
    pub max_bytes: u64,
    /// Resume checkpoint from an earlier interrupted download.
    pub checkpoint: DownloadCheckpoint,
}

impl DownloadOptions {
    pub fn new(max_bytes: u64) -> Self {
        Self {
            expected_total: None,
            max_bytes,
            checkpoint: DownloadCheckpoint::default(),
        }
    }

    pub fn expected_total(mut self, total: u64) -> Self {
        self.expected_total = Some(total);
        self
    }

    pub fn checkpoint(mut self, checkpoint: DownloadCheckpoint) -> Self {
        self.checkpoint = checkpoint;
        self
    }
}

/// Result of a completed attachment download.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct DownloadOutcome {
    pub bytes: u64,
    pub checkpoint: DownloadCheckpoint,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub content_type: Option<String>,
}
