//! The after-commit worker that spreads a feed's changes to its
//! subscribers' news and push (`feeds.fanned_through`). Piece A2.
//!
//! Every mutation that records a change wakes it after its commit with
//! `hub.feed_fanout.notify_one()`; it also runs at start and periodically, so
//! a missed wake only delays.

use std::sync::Arc;

use crate::api::Hub;

/// Started in `server::prepare`, right after the token watcher, so tests
/// that build the hub with `prepare` have it too. It holds only a
/// `Weak<Hub>` and stops with the hub's watch stop / shutdown. A no-op
/// until piece A2 lands.
pub fn spawn(_hub: &Arc<Hub>) {}
