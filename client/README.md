# `orgtree-mailhub-client` (`mailhub_client`)

Structured, zero-app-state Rust client library for the **Orgtree Mail hub** protocol (`1.x`–`2.10.x`).

- **Cross-target:** Windows, macOS, Linux, Android (`aarch64-linux-android`), and browsers (`wasm32-unknown-unknown` via browser `fetch` + `WebSocket`).
- **Client features:** `/healthz` capability cache + clock offset, secure hub tokens and invite redemption, symmetric `ClientKind` (`person`, `agent/*`, `agent/org/*`, `system/*`, custom), WebSocket `/api/stream` carrier with automatic HTTP long-poll fallback, `SyncSession`, first-class multiplexed `PollSession` + `ack`, `ConnectorRunner` with crash-safe cursor checkpointing, `cancel_send`, threads + `thread_pictures`, feeds (Mail hub 2.11.0: posts, reads and marks, subscriptions with delivery and feed news, files, long bodies, name, picture, reactions; `feed_references`: the reference mark on posts and `references_only`), 8 MiB resumable uploads, `Range`/`If-Range` resumable downloads with EOF rewind protection, receipts (`delivered`/`read`/`seen`), presence/status/typing, profile LWW + pictures, blocks/lockdown, and structured typed `Refusal` errors.
- **Zero central infrastructure:** consume via pinned Cargo Git tag (`v2.11.0`) or workspace path dependency.

## Documentation

- Connector author guide: [docs/connectors.md](../docs/connectors.md)
- Canonical wire protocol reference: [docs/protocol.md](../docs/protocol.md)
- Runnable command-bot example: [examples/command_bot.rs](examples/command_bot.rs)

## Verification Commands

```bash
# Hermetic unit + mock-hub tests (no PostgreSQL required)
cargo test -p orgtree-mailhub-client --features mock-hub,pictures --lib --test unit_core --test unit_protocol --test unit_feeds --test feeds_wire --test feeds_stall

# Full real-server contract suite against a disposable private PostgreSQL
# (hubtool_real_hub runs the hubtool binary named by HUBTOOL_BIN; without it that file fails)
cargo build --locked --manifest-path hubtool/Cargo.toml
HUB_TEST_DATABASE_URL="postgres://..." HUBTOOL_BIN="$PWD/hubtool/target/debug/hubtool" cargo test -p orgtree-mailhub-client --features mock-hub,pictures

# Cross-target compile checks
cargo check -p orgtree-mailhub-client --target wasm32-unknown-unknown
cargo check -p orgtree-mailhub-client --target aarch64-linux-android
```
