//! The orgtree mail hub, v2: org-to-org mail across machines.
//!
//! Protocol-compatible with the v1 hub (Python, FastAPI + SQLite): the same
//! routes, credentials, refusals, custody and receipt rules, so every
//! existing client keeps working unchanged. Records live in PostgreSQL;
//! attachment bytes stay files on disk.
//!
//! The design rules carried over from v1 (docs/mailserver-spec.md):
//! - Instances DIAL OUT and long-poll; nothing ever connects back to one.
//! - Joining is open; ADDRESSES are owned: the hub stores sha256(secret)
//!   and compares the full digest, never the 6-character display suffix.
//! - One multiplexed long poll per instance carries the mail for all its
//!   orgs, the receipts its senders are owed, and the roster with presence.
//! - Delivery is at-least-once: a message stays queued until the recipient
//!   acks custody; duplicates are the client's to collapse.
//! - `received_at` (hub clock) orders; `sent_at` is the sender's claim.
//! - ⚠ The hub sees every message in plaintext, and the read-only operator
//!   UI at `/` is unauthenticated by ruling: hub access is read access to
//!   all mail on the closed network it is built for.

// The isolated member/observe unit fixtures reuse tests/support's integration imports.
#[cfg(all(
    test,
    any(
        feature = "account-observe",
        all(
            feature = "receiver-read",
            not(any(
                feature = "route-test",
                feature = "copy-test",
                feature = "push-test",
                feature = "test-clock",
                feature = "translate-test"
            ))
        )
    )
))]
extern crate self as mailhub;

// Account-observation ingress/parser primitives (Slice A) and opt-in fixed-secure
// read-only handler (Slice B, feature `account-observe`, default-off).
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) mod account_observe;
pub mod api;
pub mod auth;
pub mod blobs;
pub mod blocks;
pub mod lockdown;
pub mod clock;
pub mod config;
pub mod db;
pub mod feeds;
pub mod import;
pub mod kinds;
pub mod log;
pub mod presence;
pub mod profile_times;
pub mod push;
pub mod reactions;
// Private routing primitives stay dormant until the authenticated exchange lands.
#[allow(dead_code)]
mod receiver_routes;
mod route_history;
#[cfg(feature = "receiver-read")]
pub mod route_inspection;
pub mod server;
pub mod sweep;
pub mod threads;
pub mod tokens;
pub mod translate;
pub mod typing;
pub mod web;
pub mod webpush;
pub mod wire;

pub use api::Hub;
pub use config::Config;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
