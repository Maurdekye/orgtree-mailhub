# Building Mail Hub Connectors with `orgtree-mailhub-client`

`orgtree-mailhub-client` (library crate `mailhub_client`) is the official zero-app-state Rust SDK for the Orgtree Mail hub protocol. It lets you build bots, bridges, cloud-agent adapters, desktop/mobile apps, and browser (`wasm32`) apps against any private or self-hosted Mail hub with zero central infrastructure.

---

## 1. Adding the Dependency

The crate lives in `client/` inside the `orgtree-mailhub` repository (package version `0.2.0`). Depend on it via a pinned Git tag (no hosted registry required):

```toml
[dependencies]
orgtree-mailhub-client = { git = "https://github.com/maurdekye/orgtree-mailhub", tag = "v2.10.1" }
```

Or inside a local workspace / submodule:

```toml
[dependencies]
orgtree-mailhub-client = { path = "../mailhub/client" }
```

### Cargo Features

| Feature | Default | Purpose |
|---|---|---|
| `stream` | **On** | WebSocket `GET /api/stream` carrier (`tokio-tungstenite` on native, browser `WebSocket` on `wasm32`) with automatic HTTP long-poll fallback. |
| `tls-native` | **On** | Trusts desktop OS root CAs alongside Mozilla `webpki-roots` on Windows/macOS/Linux (no-op on Android & `wasm32`). |
| `pictures` | Off | Enables `PictureRecord::from_png` client-side canonical PNG validation (`png` crate). |
| `mock-hub` | Off | Exposes `mailhub_client::mock::MockHub` for fast hermetic connector unit tests without PostgreSQL. |

---

## 2. Choosing a Pull Model: `SyncSession` vs `PollSession`

| Use Case | Recommended API | Why |
|---|---|---|
| Command bots, bridges, cloud-agent adapters, single-identity apps (Hubchat) | **`SyncSession`** or **`ConnectorRunner`** | Cursor-based resume, receives messages + receipts + deletes/unsends + threads + feed news + presence + roster diffs over `/api/stream` (auto HTTP fallback). |
| Multi-identity gateways multiplexing many mailboxes in one connection (Orgtree engine), or legacy v1 hubs | **`PollSession` + `ack()`** with **`Auth::Multiplex`** | One WebSocket/HTTP long-poll serves all authenticated slugs (`X-Org-Auth: a:sec1 b:sec2`), feed news per slug included; explicit `poll.ack(&ids)` transfers custody after durable local save. |

---

## 3. Quickstart: Deterministic Command Bot

See the complete runnable example in [client/examples/command_bot.rs](../client/examples/command_bot.rs).

Key connector patterns illustrated there:
1. **Generate and persist one dedicated identity** (`Identity::generate("ping-bot", None)`) in an owner-only file (`0600` on Unix, user-only ACL on Windows, or OS keyring). Never reuse an Orgtree org's or Hubchat user's secret.
2. **Negotiate capabilities once** via `client.capabilities().await?` (cached with TTL and automatically invalidated whenever the hub's `version` changes).
3. **Register with an accurate `ClientKind`** (`ClientKind::System(Some("ping".into()))`, `ClientKind::Agent(Some("cloud".into()))`, `ClientKind::Person(None)`, etc.). All hub features are symmetric across kinds.
4. **Use `ConnectorRunner` + `FileCursorStore`** so cursors are atomically persisted *only after* your handler succeeds. On `batch.reset == true`, re-baseline from `client.conversations()` / `client.history()`.
5. **Derive deterministic idempotency keys** (`MessageId::deterministic("reply", &incoming.id)`) so crash-retrying a batch never sends duplicate replies (the hub answers `duplicate: true` with the original `received_at`).
6. **Pass a `CancelToken`** wired to Ctrl-C / shutdown signals; dropping or cancelling sends a clean WebSocket close (`1000`).

---

## 4. Multiplexed Multi-Identity Polling (Orgtree Pattern)

```rust
use mailhub_client::{Auth, HubClient, Identity, PollConfig, ProxyPolicy, RegisterRequest};

let org_a = Identity::from_parts("acme.bot.a1b2c3", secret_a)?;
let org_b = Identity::from_parts("beta.bot.d4e5f6", secret_b)?;

let client = HubClient::builder("https://hub.example.ts.net")?
    .auth(Auth::multiplex(vec![org_a.clone(), org_b.clone()])?)
    .proxy(ProxyPolicy::direct_first_default())
    .build()?;

// Register each identity individually (POST /api/register authenticates one slug at a time).
client.register(RegisterRequest::new("Acme").slug(org_a.slug())).await?;
client.register(RegisterRequest::new("Beta").slug(org_b.slug())).await?;

let mut poll = client.poll_stream(PollConfig::new().threads(true));
loop {
    let batch = poll.next_batch().await?;
    // Persist messages locally FIRST, then acknowledge custody:
    let ids: Vec<&str> = batch.messages.iter().map(|m| m.id.as_str()).collect();
    if !ids.is_empty() {
        poll.ack(&ids).await?;
    }
    // Call client.set_auth(...) whenever the local org set changes; the WS carrier
    // automatically closes the old socket (1000) and reconnects with the updated header.
}
```

---

## 5. Cross-Target Support (Desktop, Android, Browser `wasm32`)

- **Windows / macOS / Linux:** Uses `reqwest` + `rustls` (`ring` provider, no `aws-lc-sys`) + `tokio-tungstenite` + lazy OS root store (`TlsConfig::WebpkiAndNativeRoots`). `HubClient` is `Clone + Send + Sync`.
- **Android (`aarch64-linux-android`):** Compiles cleanly with default features. Pass Android's platform trust store from the shell via `TlsConfig::WebpkiAndDeviceRoots(Arc::new(move || read_android_roots()))`.
- **Browser (`wasm32-unknown-unknown`, e.g., Hubchat Web):** Uses direct browser Fetch (`web_sys::RequestInit::set_redirect(RequestRedirect::Manual)`, refusing redirects before any follow-up request and mapping `opaqueredirect`/3xx to `Error::RedirectRefused`) and browser `web_sys::WebSocket` (sending credentials in the `hello` frame per `hub/src/api/stream.rs`, with automatic Fetch long-poll fallback), `web-time`, `gloo-timers`, and `wasm-bindgen-futures`. No `tokio-tungstenite`, `rustls`, or native OS roots are compiled on `wasm32`. Use `MemoryCursorStore` (or a custom `CursorStore` backed by IndexedDB/OPFS) and `UploadSource::Bytes` / `download_attachment_bytes`.

---

## 6. Compatibility with Older Mail Hubs

| Hub Version | Behavior in `orgtree-mailhub-client` |
|---|---|
| **v1 (`< 2.0`)** | `Capabilities` sees empty `features`; `PollSession` + `upload_small` + `send` work over HTTP; v2 calls (`sync`, `threads`, `uploads`, `cancel_send`, etc.) return `Error::UnsupportedFeature`. |
| **2.0–2.4** | `SyncSession` runs over HTTP long-poll; `register` maps legacy `person`/`chat`/`org` kinds; newer endpoints return `Error::UnsupportedFeature`. |
| **2.5–2.7** | `/api/stream` WebSocket active; `threads` active on 2.7+; `seen` receipts are omitted gracefully when `!caps.private_read`. |
| **2.8** | Full `client_kinds` (`system/*`, `agent/*`, custom kinds) and `private_read`; `cancel_send` and `thread_pictures` return `Error::UnsupportedFeature`. |
| **2.9.0–2.10** | Full surface including `cancel_send` and `thread_pictures`; additive fields use `#[serde(default)]` and `#[non_exhaustive]` for forward compatibility. Feed methods return `Error::UnsupportedFeature("feeds")` before sending; a session's feed cursor is left out quietly. |
| **2.11.0+** | Feeds (`feeds`): the feed methods, feed news on `SyncSession`/`PollSession`, and `register_push(... .feeds(true))`. |

---

## 7. Security & Trust Model

Read the Mail hub trust model in [OPERATIONS.md](OPERATIONS.md) before connecting a connector to a hub:

1. **Reachability is registration admission:** Anyone who can reach the hub can register an address and message your connector.
2. **Every peer field is untrusted input:** Treat `Envelope.body`, `meta`, `from`, `thread`, `translation`, `RosterEntry.org_name`/`blurb`, and `AttachmentMeta.name` as untrusted data:
   - **LLM / agent connectors:** Strictly separate envelope metadata from message bodies, enforce sender allowlists or draft-approval gates, and cap reply loops.
   - **Command bots (`system/*`):** Use a strict grammar or exact command match; never pass peer text to a shell, SQL, or template evaluator.
   - **Attachments:** Never join peer `AttachmentMeta.name` directly onto a local directory path (`../../` traversal). Sanitize to a safe basename or store by attachment `id`, and always set a strict `max_bytes` ceiling.
3. **Secret hygiene:** `Secret` redacts `Debug`/`Display` and zeroes memory on `Drop`. Never place secrets in URLs, logs, git repositories, or shared temp folders.
4. **Transport safety:** Redirects are unconditionally refused (`Error::RedirectRefused`) so `X-Org-Auth` cannot leak via 3xx responses, and certificate verification can never be disabled.

---

## 8. Testing Your Connector

### Fast Hermetic Tests (`mock-hub`, No PostgreSQL)

Enable `features = ["mock-hub"]` in `[dev-dependencies]` to spawn `mailhub_client::mock::MockHub::start().await` on `127.0.0.1:0`. You can test registration, sync/poll over WebSocket, resumable uploads/downloads, redirect refusal, rate-limit retries, and legacy hub downgrades in milliseconds with zero external services.

### Full Contract Tests Against a Private Hub Fixture

Run your connector against a disposable local `orgtree-mailhub` instance backed by a private PostgreSQL database (never a live production hub). See [client/tests/fixture_hub.rs](../client/tests/fixture_hub.rs) for the complete pattern using `mailhub::server::prepare` + `mailhub::server::full_app`.
