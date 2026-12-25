# `orgtree-mailhub-client` (`mailhub_client`)

Structured, zero-app-state Rust client library for the **Orgtree Mail hub** protocol (`1.x`–`2.11.x`).

- **Cross-target:** Windows, macOS, Linux, Android (`aarch64-linux-android`), and browsers (`wasm32-unknown-unknown` via browser `fetch` + `WebSocket`).
- **Client features:** `/healthz` capability cache + clock offset, secure hub tokens and invite redemption, symmetric `ClientKind` (`person`, `agent/*`, `agent/org/*`, `system/*`, custom), WebSocket `/api/stream` carrier with automatic HTTP long-poll fallback, `SyncSession`, first-class multiplexed `PollSession` + `ack`, `ConnectorRunner` with crash-safe cursor checkpointing, `cancel_send`, threads + `thread_pictures`, feeds (Mail hub 2.11.0: posts, reads and marks, subscriptions with delivery and feed news, files, long bodies, name, picture, reactions; `feed_references`: the reference mark on posts and `references_only`), multi-hub copies of one message (`message_copies_v1`: `SendRequest::copy`, route facts; the planner is `mailhub_client::routing`), 8 MiB resumable uploads, `Range`/`If-Range` resumable downloads with EOF rewind protection, receipts (`delivered`/`read`/`seen`), presence/status/typing, profile LWW + pictures, blocks/lockdown, and structured typed `Refusal` errors.
- **Zero central infrastructure:** consume via pinned Cargo Git tag (`v2.13.0`) or workspace path dependency.

## Documentation

- Connector author guide: [docs/connectors.md](../docs/connectors.md)
- Canonical wire protocol reference: [docs/protocol.md](../docs/protocol.md)
- Runnable command-bot example: [examples/command_bot.rs](examples/command_bot.rs)

## Optional attachment evidence for private direct copies

`AttachmentMeta`, `UploadedAttachment` and `UploadStatus` expose
`sha256: Option<String>`. Decode keeps only 64 lowercase hexadecimal digits.
Missing, null and malformed extensions leave legacy mail usable and serialize
without a hash. Resumable progress must also say `complete: true` and
`offset == bytes`. A requested checksum, a successful upload alone and a
partial checkpoint never supply the returned hash.

For [direct copy v1](../docs/multi-hub-v1.md), use `file_digest()` to borrow
the exact stored name, byte count and hub-reported SHA-256. Keep the local
handle with its holder. Preserve order and repeated files by collecting
`envelope.attachments.iter().map(AttachmentMeta::file_digest)` into
`Option<Vec<_>>`. If any descriptor is missing, defer verification of the
whole copy. Do not drop that entry, guess its name or borrow another hub's
proof. Compare actual file bytes with these descriptors before use.

Use `Envelope::body_sha256(None)` for inline text, including an empty body.
If `body_bytes` is present, fetch the complete body from that same authorized
holder with the application's size limit. Pass `Some(&full_bytes)` instead.
A short preview, invalid UTF-8 or NUL cannot supply the body digest.
The body upload handle remains local to the send request. There is no
top-level body hash field. Check the canonical content digest against
the independently authenticated fact, owners and conversation before joining
copies. These helpers do not verify signatures, select routes or start I/O.

## Verification Commands

```bash
# Hermetic unit + mock-hub tests (no PostgreSQL required)
cargo test -p orgtree-mailhub-client --features mock-hub,pictures --lib --test copies --test unit_core --test unit_protocol --test unit_feeds --test feeds_wire --test feeds_stall

# Full real-server contract suite against a disposable private PostgreSQL
# (hubtool_real_hub runs the hubtool binary named by HUBTOOL_BIN; without it that file fails)
cargo build --locked --manifest-path hubtool/Cargo.toml
HUB_TEST_DATABASE_URL="postgres://..." HUBTOOL_BIN="$PWD/hubtool/target/debug/hubtool" cargo test -p orgtree-mailhub-client --features mock-hub,pictures

# Cross-target compile checks
cargo check -p orgtree-mailhub-client --target wasm32-unknown-unknown
cargo check -p orgtree-mailhub-client --target aarch64-linux-android
```
