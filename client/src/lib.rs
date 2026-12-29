//! Structured Rust client library for the Orgtree Mail hub protocol.
//!
//! Supports Windows, macOS, Linux, Android (`aarch64-linux-android`), and browsers
//! (`wasm32-unknown-unknown`, using browser `fetch` and `WebSocket`).

pub mod address;
pub mod auth;
pub mod capabilities;
pub mod client;
pub mod connector;
pub mod error;
mod feed_api;
pub mod feed_ref;
pub mod kind;
#[cfg(all(feature = "mock-hub", not(target_arch = "wasm32")))]
pub mod mock;
pub mod poll;
pub mod route_exchange;
pub use orgtree_mailhub_routing as routing;
pub mod rt;
pub mod stream;
#[cfg(all(feature = "stream", not(target_arch = "wasm32")))]
mod stream_native;
#[cfg(all(feature = "stream", target_arch = "wasm32"))]
mod stream_web;
pub mod sync;
pub mod tls;
pub mod transfers;
pub mod transport;
pub mod types;
#[cfg(not(target_arch = "wasm32"))]
mod wire;

pub use address::{HubAddress, DEFAULT_PORT, DISCOVERY_PORTS};
pub use auth::{valid_slug, Auth, Identity, Secret, Slug};
pub use capabilities::{Capabilities, DoorInfo, Health, RouteKey, TokenProbe, LEGACY_MAX_ATTACHMENT_BYTES};
pub use client::{HubClient, HubClientBuilder};
#[cfg(not(target_arch = "wasm32"))]
pub use connector::FileCursorStore;
pub use connector::{
    ConnectorConfig, ConnectorCursors, ConnectorRunner, CursorStore, MemoryCursorStore,
};
pub use error::{
    classify_error, hub_token_error_from_code, CancelRejectReason, CopyErrorKind, Error, FeedErrorKind,
    FeedRefusal, HubTokenError,
    HubTokenErrorKind, Refusal, Result,
};
pub use feed_ref::{
    feed_mention, hub_part, parse_feed_mention, resolve_hub, valid_hub_slug, HubMiss, HubName, HubPart, Writer, HUB_SLUG_MAX,
};
pub use kind::{ClientKind, KIND_MAX_CHARS};
pub use poll::PollSession;
pub use rt::CancelToken;
pub use stream::{StreamConfig, TransportKind, TransportStatus};
pub use sync::SyncSession;
pub use tls::{DeviceRootsSource, TlsConfig};
pub use transfers::{
    SaveCheckpoint, TransferProgress, UploadSource, DEFAULT_UPLOAD_CHUNK_BYTES,
};
pub use transport::{ProxyPolicy, DEFAULT_MAX_JSON_BYTES};
pub use types::*;
