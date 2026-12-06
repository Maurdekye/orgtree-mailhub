//! Profile updates and profile/thread picture wire types.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};
use crate::kind::ClientKind;
use crate::types::mail::RosterEntry;

/// Maximum normalized PNG size enforced by the hub (256 KiB).
pub const MAX_PICTURE_BYTES: usize = 256 * 1024;
/// Maximum normalized PNG width and height (square, 1..=512).
pub const MAX_PICTURE_DIM: u32 = 512;

/// Validate a logical picture revision string: `<20 decimal digits > 0>-<32 lowercase hex chars>` (53 bytes).
pub fn valid_picture_revision(s: &str) -> bool {
    s.len() == 53
        && s.as_bytes()[20] == b'-'
        && s.as_bytes()[..20].iter().all(u8::is_ascii_digit)
        && s[..20].parse::<u64>().is_ok_and(|n| n > 0)
        && s.as_bytes()[21..]
            .iter()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(c))
}

/// Mint a monotonically ordered picture revision string from a positive sequence/timestamp and random 128-bit suffix.
pub fn new_picture_revision(seq_or_ms: u64) -> String {
    let n = seq_or_ms.max(1);
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    format!("{n:020}-{suffix}")
}

/// Picture metadata carried on roster entries and thread rows (no raw bytes).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PictureMeta {
    pub revision: String,
    #[serde(default)]
    pub sha256: Option<String>,
    #[serde(default)]
    pub width: u32,
    #[serde(default)]
    pub height: u32,
    #[serde(default)]
    pub bytes: u64,
}

/// Full bounded picture record (or removal tombstone when `data` is `None`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PictureRecord {
    pub revision: String,
    pub sha256: Option<String>,
    pub width: u32,
    pub height: u32,
    pub bytes: u64,
    /// Base64-encoded canonical PNG bytes, or `None` for a removal tombstone.
    pub data: Option<String>,
}

impl PictureRecord {
    /// Create a removal tombstone for the given valid revision.
    pub fn removal(revision: impl Into<String>) -> Result<Self> {
        let rev = revision.into();
        if !valid_picture_revision(&rev) {
            return Err(Error::InvalidInput(
                "picture revision must be <20 digits > 0>-<32 lowercase hex>".into(),
            ));
        }
        Ok(Self {
            revision: rev,
            sha256: None,
            width: 0,
            height: 0,
            bytes: 0,
            data: None,
        })
    }

    /// Construct a picture record from already-normalized PNG bytes and dimensions.
    ///
    /// Computes `sha256`, `bytes`, and base64 `data` automatically.
    pub fn from_normalized_png(
        revision: impl Into<String>,
        width: u32,
        height: u32,
        png_bytes: &[u8],
    ) -> Result<Self> {
        use base64::Engine as _;
        let rev = revision.into();
        if !valid_picture_revision(&rev) {
            return Err(Error::InvalidInput(
                "picture revision must be <20 digits > 0>-<32 lowercase hex>".into(),
            ));
        }
        if width == 0 || width != height || width > MAX_PICTURE_DIM {
            return Err(Error::InvalidInput(format!(
                "picture dimensions must be square 1..={MAX_PICTURE_DIM}"
            )));
        }
        if png_bytes.len() > MAX_PICTURE_BYTES || !png_bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
            return Err(Error::InvalidInput(format!(
                "picture must be a PNG of at most {MAX_PICTURE_BYTES} bytes"
            )));
        }
        let hash = hex::encode(Sha256::digest(png_bytes));
        Ok(Self {
            revision: rev,
            sha256: Some(hash),
            width,
            height,
            bytes: png_bytes.len() as u64,
            data: Some(base64::engine::general_purpose::STANDARD.encode(png_bytes)),
        })
    }

    /// Validate and construct a picture record from raw PNG bytes using the `png` crate
    /// (enforcing the exact hub rules: square 1..=512, 8-bit RGB/RGBA, IHDR/IDAT/IEND chunks only).
    #[cfg(feature = "pictures")]
    pub fn from_png(revision: impl Into<String>, png_bytes: &[u8]) -> Result<Self> {
        let rev = revision.into();
        if !valid_picture_revision(&rev) {
            return Err(Error::InvalidInput(
                "picture revision must be <20 digits > 0>-<32 lowercase hex>".into(),
            ));
        }
        if png_bytes.len() > MAX_PICTURE_BYTES || !png_bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
            return Err(Error::InvalidInput("invalid PNG header or size exceeds 256 KiB".into()));
        }
        let mut at = 8usize;
        let mut ended = false;
        while at + 12 <= png_bytes.len() {
            let len = u32::from_be_bytes(png_bytes[at..at + 4].try_into().unwrap()) as usize;
            let end = at
                .checked_add(12)
                .and_then(|n| n.checked_add(len))
                .filter(|n| *n <= png_bytes.len())
                .ok_or_else(|| Error::InvalidInput("truncated PNG chunk".into()))?;
            let kind = &png_bytes[at + 4..at + 8];
            if !matches!(kind, b"IHDR" | b"IDAT" | b"IEND") {
                return Err(Error::InvalidInput(
                    "PNG must contain only IHDR, IDAT, and IEND chunks".into(),
                ));
            }
            at = end;
            if kind == b"IEND" {
                ended = true;
                break;
            }
        }
        if !ended || at != png_bytes.len() {
            return Err(Error::InvalidInput("PNG missing clean IEND terminator".into()));
        }
        let mut decoder = png::Decoder::new(std::io::Cursor::new(png_bytes));
        decoder.set_limits(png::Limits { bytes: 2 * 1024 * 1024 });
        let mut reader = decoder
            .read_info()
            .map_err(|e| Error::InvalidInput(format!("PNG decode failed: {e}")))?;
        let info = reader.info();
        let (w, h) = (info.width, info.height);
        if w == 0
            || w != h
            || w > MAX_PICTURE_DIM
            || info.bit_depth != png::BitDepth::Eight
            || !matches!(info.color_type, png::ColorType::Rgb | png::ColorType::Rgba)
        {
            return Err(Error::InvalidInput(
                "PNG must be square 1..=512, 8-bit RGB or RGBA".into(),
            ));
        }
        let mut pixels = vec![0u8; reader.output_buffer_size()];
        reader
            .next_frame(&mut pixels)
            .map_err(|e| Error::InvalidInput(format!("PNG pixel decode failed: {e}")))?;
        Self::from_normalized_png(rev, w, h, png_bytes)
    }

    /// Decode base64 PNG bytes, if this is not a removal tombstone.
    pub fn decode_bytes(&self) -> Result<Option<Vec<u8>>> {
        use base64::Engine as _;
        match &self.data {
            None => Ok(None),
            Some(b64) => base64::engine::general_purpose::STANDARD
                .decode(b64)
                .map(Some)
                .map_err(|e| Error::NotAHub(format!("invalid picture base64: {e}"))),
        }
    }
}

/// Request payload for `POST /api/profile`.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct ProfileUpdate {
    pub slug: Option<String>,
    pub name: Option<String>,
    pub about: Option<String>,
    /// `Some(Some("en"))` sets language; `Some(None)` clears language (`""`); `None` leaves unchanged.
    pub language: Option<Option<String>>,
    pub kind: Option<ClientKind>,
    pub at: Option<i64>,
    pub name_at: Option<i64>,
    pub about_at: Option<i64>,
    pub language_at: Option<i64>,
    pub kind_at: Option<i64>,
    pub allow_legacy_fallback: bool,
}

impl ProfileUpdate {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn slug(mut self, slug: impl Into<String>) -> Self {
        self.slug = Some(slug.into());
        self
    }

    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    pub fn about(mut self, about: impl Into<String>) -> Self {
        self.about = Some(about.into());
        self
    }

    pub fn language(mut self, lang: Option<String>) -> Self {
        self.language = Some(lang);
        self
    }

    pub fn kind(mut self, kind: ClientKind) -> Self {
        self.kind = Some(kind);
        self
    }

    pub fn at(mut self, ms: i64) -> Self {
        self.at = Some(ms);
        self
    }

    pub fn name_at(mut self, ms: i64) -> Self {
        self.name_at = Some(ms);
        self
    }

    pub fn about_at(mut self, ms: i64) -> Self {
        self.about_at = Some(ms);
        self
    }

    pub fn language_at(mut self, ms: i64) -> Self {
        self.language_at = Some(ms);
        self
    }

    pub fn kind_at(mut self, ms: i64) -> Self {
        self.kind_at = Some(ms);
        self
    }

    pub fn allow_legacy_fallback(mut self, allow: bool) -> Self {
        self.allow_legacy_fallback = allow;
        self
    }
}

/// Response from `POST /api/profile`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ProfileUpdateResponse {
    pub ok: bool,
    pub profile: Option<RosterEntry>,
    #[serde(default)]
    pub language: Option<String>,
    #[serde(default)]
    pub language_at: Option<i64>,
    #[serde(default)]
    pub stale: bool,
}

/// Response from `GET /api/profile-picture`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ProfilePictureResponse {
    #[serde(default)]
    pub picture: Option<PictureRecord>,
    pub picture_owner: String,
}

/// Response from `POST /api/profile-picture`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SetProfilePictureResponse {
    pub changed: bool,
    pub picture_owner: String,
    pub picture: PictureRecord,
}
