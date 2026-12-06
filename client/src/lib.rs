//! Structured Rust client library for the Orgtree Mail hub protocol.

pub mod address;
pub mod auth;
pub mod capabilities;
pub mod error;
pub mod kind;
pub mod rt;
pub mod stream;
#[cfg(all(feature = "stream", not(target_arch = "wasm32")))]
mod stream_native;
#[cfg(all(feature = "stream", target_arch = "wasm32"))]
mod stream_web;
pub mod tls;
pub mod transport;
pub mod types;

pub use address::{HubAddress, DEFAULT_PORT, DISCOVERY_PORTS};
pub use auth::{valid_slug, Auth, Identity, Secret, Slug};
pub use capabilities::{Capabilities, DoorInfo, Health, LEGACY_MAX_ATTACHMENT_BYTES};
pub use error::{classify_error, CancelRejectReason, Error, Refusal, Result};
pub use kind::{ClientKind, KIND_MAX_CHARS};
pub use rt::CancelToken;
pub use stream::{StreamConfig, TransportKind, TransportStatus};
pub use tls::{DeviceRootsSource, TlsConfig};
pub use transport::{ProxyPolicy, DEFAULT_MAX_JSON_BYTES};
pub use types::*;
