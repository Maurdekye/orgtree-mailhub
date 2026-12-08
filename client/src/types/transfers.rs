//! Attachment upload, resumable upload, copy, and resumable download wire types.

use serde::{Deserialize, Serialize};

/// Response from `POST /api/attachments` and `POST /api/attachments/copy`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct UploadedAttachment {
    pub id: String,
    pub bytes: u64,
    #[serde(default)]
    pub name: Option<String>,
}

/// Response from `POST /api/uploads`, `PATCH /api/uploads/{id}`, and `GET /api/uploads/{id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct UploadStatus {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    pub bytes: u64,
    pub offset: u64,
    pub complete: bool,
    #[serde(default)]
    pub expires_at: Option<String>,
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
