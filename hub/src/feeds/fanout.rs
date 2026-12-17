//! The after-commit worker that spreads a feed's changes to its
//! subscribers' news and push (`feeds.fanned_through`). Piece A2.
//!
//! Every mutation that records a change wakes it after its commit with
//! `hub.feed_fanout.notify_one()`; it also runs at start and periodically, so
//! a missed wake only delays.

use std::sync::Arc;

use crate::api::Hub;

/// Started with the server's other workers (`server::serve`). A no-op until
/// piece A2 lands.
pub async fn run(_hub: Arc<Hub>) {}
