# Orgtree Mail Hub Wire Protocol Reference (v2.9.0)

This document consolidates the client-facing Mail hub HTTP and WebSocket protocol implemented by `orgtree-mailhub` (`hub/src/api/`) and consumed by `orgtree-mailhub-client` (`client/`). For historical evolution and migration rationale, see [mailserver-spec.md](mailserver-spec.md), [v2.md](v2.md), [v2-additions.md](v2-additions.md), [profile-pictures.md](profile-pictures.md), and [OPERATIONS.md](OPERATIONS.md).

---

## 1. Listeners, Discovery, and `/healthz`

A hub listens on:
- **Main port** (default `7370`): serves `/healthz`, `/api/*`, and the unauthenticated operator UI (`/`, `/ui/data`, `/ui/messages`).
- **Relay-only public door** (default `7371`, Docker host port `7378`): serves `/healthz` and `/api/*` only; operator UI routes return `404`.

### `GET /healthz` (Unauthenticated)

Returns hub metadata, limits, clock timestamp (`now` in Unix ms), and advertised feature flags (`features`):

```json
{
  "ok": true,
  "name": "my-hub",
  "orgs": 12,
  "queued": 0,
  "retention_days": 30,
  "max_attachment_bytes": 1073741824,
  "max_message_bytes": 1073741824,
  "max_threads_per_pair": 500,
  "max_feed_history": 256,
  "version": "2.12.2",
  "now": 1765000000000,
  "features": [
    "person", "profile", "profile_pictures", "reply_to", "sync", "devices",
    "history", "delete", "long_messages", "message_limit", "directory",
    "uploads", "link", "device_keys", "active", "lazy_history", "door",
    "unifiedpush", "meta", "typing", "busy", "dnd", "status", "invisible",
    "translate", "webpush", "last_active", "blocking", "lockdown",
    "profile_at", "attachment-copy", "threads", "private_read",
    "client_kinds", "cancel_send", "thread_pictures", "reactions",
    "client_kind_system", "secure_hubs", "offline", "feeds",
    "feed_references", "feed_view", "stream"
  ]
}
```

- `stream` is omitted when `HUB_STREAM_MAX=0`.
- For multi-hub delivery (every hub since 2.13.0; a 2.12.x hub unless its operator turned it off) a hub also reports `device_routes_v1`, `message_copies_v1`, `route_facts_v1`, `push_ids_v1`, `retained_copy_reads_v1` and `unread_membership_v1` ([multi-hub-v1.md](multi-hub-v1.md)).
- `max_feed_history` (2.11.0, with `feeds`): the most posts one feed answer returns (`HUB_MAX_FEED_HISTORY`, default 256).
- `door` and `translation` are included on the main port only (never on the public door).
- Clients estimate clock offset as `hub.now - (asked_ms + answered_ms) / 2`.
- Legacy v1 hubs omit `version`, `features`, and `max_attachment_bytes` (default attachment cap: `25 MiB`).

---

## 2. Authentication & Client Kinds

### Header: `X-Org-Auth`

```text
X-Org-Auth: <slug>:<secret> [<slug>:<secret> ...]
```

- **Slug grammar:** `^[a-z0-9][a-z0-9._-]{0,127}$`
- **Shared secret:** arbitrary printable ASCII token without whitespace (256-bit random hex recommended). The hub stores only lowercase hex `sha256(secret)` and compares in constant time. Required for `POST /api/register` and `GET /api/stream`.
- **Multiplexing:** multiple space-separated pairs may be sent in one header (used by multi-identity `/api/poll` and `/api/ack`). Single-identity v2 endpoints accept `slug` in the JSON body or `?slug=` query parameter and return `422` if omitted when multiple valid pairs are presented.
- **Per-device Ed25519 bearer (`dev1.`):** `<slug>:dev1.<device_id>.<unix_ms>.<b64url_sig>` signing `"orgtree-hub call v2\n{slug}\n{device}\n{unix_ms}"` (±10 min skew window). Refused on `GET /api/stream` (`401` / close `4401`).
- **Redirects:** Clients must disable HTTP redirects (`Policy::none()`) so `X-Org-Auth` can never leak across a 3xx redirect.

### Symmetric Client Kinds (`client_kinds`, 2.8.0+)

Every hub capability is symmetric across all client kinds; `kind` is informational (only hub-side translation inspects base `"agent"` when `translate_agents` is off).

| Canonical Kind | Legacy Wire Alias | Notes |
|---|---|---|
| `person` / `person/<X>` | `person` | Human user |
| `agent` / `agent/<X>` | `chat` | Standalone or cloud agent |
| `agent/org` / `agent/org/<X>` | `org` (or omitted) | Organization mailbox |
| `system` / `system/<X>` | *(custom on 2.8, built-in on 2.9+)* | Automated command bot / system connector |
| `<custom>` | `<custom>` | 1..=64 printable single-line Unicode chars, no control or bidi chars |

Read routes (`POST /api/register`, `GET /api/roster`, `GET /api/directory`, `POST /api/sync`, `POST /api/poll`, `POST /api/profile`) return canonical kinds when callers opt in via `"client_kinds": true` (JSON) or `?client_kinds=1` (query).

---

## 3. WebSocket Stream (`GET /api/stream`, feature `stream`)

Carries `/api/sync` and `/api/poll` long-poll requests over a single WebSocket with backpressure. Sending, acks, receipts, files, and mutations remain plain HTTP.

- **Subprotocol:** `Sec-WebSocket-Protocol: orgtree-hub-stream.1`
- **Credentials (send once, never both):**
  - Native clients: `X-Org-Auth` HTTP upgrade header; first text frame `{"type":"hello","v":1,"client":"<label>"}`.
  - Browser (`wasm32`) clients: no auth header; first text frame `{"type":"hello","v":1,"auth":"<X-Org-Auth>","client":"<label>"}`.
  - Sending both closes with `4400`.
- **Welcome frame:** `{"type":"welcome","v":1,"hub":"...","version":"...","slugs":[...],"ping_s":25,"max_request":65536}`
- **Request frame:** `{"type":"sync"|"poll","id":<strictly rising uint <= 2^53-1>,"body":{...}}` (one outstanding; a newer id supersedes a parked request).
- **Answer frame:** `{"type":"answer","id":N,"status":<http_status>,"body":{...}}`
- **Close codes & fallback rules:**
  - `1000`: clean client close on shutdown/drop.
  - `1012`: graceful hub restart — reconnect with backoff starting at step 1.
  - `4401` / HTTP `401`: auth error — surface once to caller, then fall back to HTTP on repeat.
  - HTTP `403` with empty body: re-probe `/healthz` once (hub may have disabled streams).
  - HTTP `503`: fall back to HTTP for 30 s.
  - `4429`: stream/rate limit — fall back to HTTP for 15 min.
  - `1009` / `4400`: frame/protocol violation — disable WS for the process lifetime and stay on HTTP.
  - Three consecutive short unanswered drops (`< 30 s`): mark `"unstable"` and fall back to HTTP on `[1, 5, 15, 60]` min probe backoff.

---

## 4. Endpoint Summary

| Group | Method & Path | Feature Gate | Key Semantics |
|---|---|---|---|
| **Lifecycle** | `POST /api/register` | — (`client_kinds`, `lockdown`, `profile_at`) | First write claims slug; same secret idempotently updates LWW display fields; wrong secret -> `403`. |
| | `POST /api/unregister` | — | Removes authenticated slug(s) from roster; forgets presence/blocks/lockdown mirror. |
| | `GET /api/roster?client_kinds=1` | — | All registered addresses with presence, picture metadata, `picture_owner`, and lockdown masking. |
| | `GET /api/directory?client_kinds=1&q=&after=&limit=` | `directory` | Paginated directory search (max 500/page). |
| **Sync & Poll** | `POST /api/sync` | `sync` | Single-identity cursor sync (`device_id`, `cursor`, `start:"now"`, `threads`, `typing`, `client_kinds`, `wait`; `feeds`: the news cursor, `""` for a snapshot, answered as `feeds` news, 2.11.0). |
| | `POST /api/poll?wait=&client_kinds=1` | — | Single- or multi-identity queued mail + pushed receipts + roster + optional per-slug `threads` news and `feeds` news (2.11.0). |
| | `POST /api/ack` | — | Custody transfer for polled messages (`{"ids": [...]}`). |
| **Messaging** | `POST /api/send` | — (`reply_to`, `meta`, `long_messages`) | Idempotent on client `id`; returns `{id, received_at, duplicate}`. Main conversation only. `kind: "request"` is retired in 2.10.0 (`400`; use `"message"` or `"question"`). |
| | `POST /api/threads/send` | `threads` | Same send into an existing named thread (`thread_id`, optional `thread_ref`); reopens closed threads; also rejects `kind: "request"` with `400`. |
| | `GET /api/messages/{id}/body` | `long_messages` | Streams full UTF-8 body for messages exceeding 64 KiB inline storage (`Range` supported). |
| | `DELETE /api/messages/{id}` | `delete` | Deletes caller's copy (`{"deleted": 0|1}`). |
| | `POST /api/messages/{id}/cancel` | `cancel_send` | Atomically unsends an unread message; idempotent retry sets `already_cancelled: true`; `409` if read or delivered-without-rr/seen/polled. |
| | `GET /api/conversations` | `history` | Per-peer conversation summaries (`main=1`, `thread=<name>`, `threads=1`). |
| | `GET /api/history?with=&before=&limit=` | `history` | Newest-first message pages (`before=<ms>-<n>` or bare `<ms>`). |
| | `DELETE /api/conversations/{with}` | `delete` | Deletes caller's copies in pair, `main=1`, or `thread=<name>`. |
| **Threads** | `GET /api/threads` | `threads` | Lists/searches caller's threads with `unread`, `last`, `active`, and additive `picture` metadata. |
| | `POST /api/threads` | `threads` | Creates thread (`with`, `thread`, optional idempotent `op`); `409 {thread}` if already exists. |
| | `POST /api/threads/state` | `threads` | Opens/closes thread (`state`, optional `if_rev` -> `409 {thread}`, optional `thread_ref` -> `422`). |
| | `GET` / `POST /api/threads/picture` | `thread_pictures` | Participant-only bounded canonical PNG (<=512x512, <=256 KiB, LWW `revision` or removal tombstone). |
| **Feeds** | `GET /api/feeds` | `feeds` | Browse the hub's open boards, or `mine=true`: the ones the caller subscribed to or listed. |
| | `GET /api/feeds/resolve` | `feeds` | One feed by slug: head, display name, picture and the caller's state with its `rev`. |
| | `POST /api/feeds/name` | `feeds` | Set or clear (`name: null`) the display name; idempotent `op`. |
| | `POST /api/feeds/send` | `feeds` | Post or reply (`create_if_missing`, `files`, `body_part`, `return_unread`); idempotent `op`. |
| | `POST /api/feeds/read` | `feeds` | A page of posts that marks what it returns (`cursor`, `unread_only`); `Idempotency-Key` required. |
| | `GET /api/feeds/subscribers` | `feeds` | A feed's subscribers as the caller may see them (count and addresses, paged). |
| | `POST /api/feeds/subscribe` | `feeds` | Subscribe and read the first page (`unread_only` defaults to true); `Idempotency-Key` required. |
| | `POST /api/feeds/state` | `feeds` | Unsubscribe (`mode: "off"`) or change the listing; required `if_rev` (`409` stale). |
| | `POST /api/feeds/delivery` | `feeds` | A subscription's change log from its cursor (posts, withdrawals, reactions, name, picture; `reset`). |
| | `POST /api/feeds/mark_read` | `feeds` | Mark posts read by id and/or `through`, or `inspected`; skips ids the caller can't see. |
| | `GET /api/feeds/read_state` | `feeds` | The caller's own exact read marks (`read_through` and runs), paged. |
| | `POST /api/feeds/remove` | `feeds` | Withdraw the caller's own post (a tombstone; its files and reactions go). |
| | `POST /api/feeds/reactions` | `feeds` | Add or remove an emoji reaction on a post. |
| | `POST /api/feeds/files?feed_id=&name=&bytes=&sha256=` | `feeds` | Stage one file for the caller's next post (single request). |
| | `GET /api/feeds/files/{id}` | `feeds` | Download a post's file (one `Range`; octet-stream attachment). |
| | `GET /api/feeds/body` | `feeds` | A long post's whole text (`text/plain`, `Range`); marks nothing. |
| | `GET` / `POST /api/feeds/picture` | `feeds` | The feed's picture: a square PNG (<=512x512, <=256 KiB, 8-bit RGB/RGBA, IHDR/IDAT/IEND only) or `data: null` to clear. |
| **Transfers** | `POST /api/attachments?name=` | — | Single-request binary upload -> `{id, bytes}`. |
| | `GET /api/attachments/{id}` | — | Binary download with `ETag`, `Last-Modified`, `Range`, and `If-Range` (`206` / `200` / `416`). |
| | `POST /api/attachments/copy` | `attachment-copy` | Server-side copy (hard link) of any readable attachment (`{"from": id}`). |
| | `POST /api/uploads` | `uploads` | Open resumable upload (`{bytes, name?, sha256?, slug?}`). |
| | `PATCH /api/uploads/{id}?offset=N` | `uploads` | Append chunk (hub checkpoints every 8 MiB); `409 {offset}` on mismatch, `422 {offset:0}` on sha256 mismatch. |
| | `GET` / `DELETE /api/uploads/{id}` | `uploads` | Inspect confirmed offset or cancel an in-progress upload. |
| **Receipts** | `POST /api/receipts` | — (`private_read`) | Batch `{id, state: "delivered"|"read"|"seen", at?, read_receipts?}`. |
| **Presence** | `POST /api/presence` | `busy`, `dnd`, `last_active` | Symmetric `{busy, dnd?, active?, active_at?, now?, thread_active?}`. |
| | `POST /api/status` | `status`, `invisible` | Persistent status: `auto`, `online`, `busy`, `dnd`, or `invisible`. |
| | `POST /api/devices/active` | `active` | Renew/end foreground device lease (90 s) with optional active `thread`. |
| | `POST /api/typing` | `typing` | Ephemeral typing heartbeat (`{to: [1..10], thread?}`, memory-only, 2 s TTL). |
| **Profile** | `POST /api/profile` | `profile`, `profile_at` | LWW update of `name`, `about`, `language`, `kind` with `*_at` timestamps -> `{ok, profile, stale?}`. |
| | `GET` / `POST /api/profile-picture` | `profile_pictures` | Bounded canonical PNG + opaque `picture_owner` token + LWW `revision`. |
| **Safety** | `GET` / `POST /api/blocks` | `blocking` | Two-way contact block list (`{address, blocked}`). |
| | `GET` / `POST /api/lockdown` | `lockdown` | Allow-list lockdown with monotonic `rev` (`409 {rev}` on stale update). |
| **Reactions** | `POST /api/reactions` | `reactions` | Plain mutable Unicode emoji reactions (`{message_id, emoji, op: "add"|"remove", slug?}`); opt-in cursors on `/api/sync`, `/api/poll`, `/api/stream`, and `GET /api/history?reactions=1`. Phase 1 crate reserves capability/cursor/envelope hooks; typed write helper planned for Phase 2. |
| **Phase 2** | `/api/devices`, `/api/identity`, `/api/push`, `/api/link/*` | `devices`, `device_keys`, `unifiedpush`, `webpush`, `link` | Device management, Ed25519 keys, push subscriptions (`/api/push` takes `feeds: true` for a push on new posts in subscribed feeds, 2.11.0; default and when left out of a resent registration: false), and sealed device-link relay. |

---

## 5. Structured Refusal Payloads

| HTTP | Body Field / Detail | Meaning |
|---|---|---|
| `400` | `"kind \"request\" is no longer supported; send it as a message"` | Send attempted with retired message kind `"request"` (2.10.0+; historical stored rows remain served unchanged). |
| `401` | `detail` | Invalid/missing credentials or signed-out device. |
| `403` | `blocked_by: "<peer>"` | Recipient blocked sender. |
| `403` | `blocking: "<peer>"` | Sender blocked recipient (two-way block). |
| `403` | `locked: "<peer>"` | Recipient is in lockdown and sender is not on allow list. |
| `403` | `"slug is owned by another identity"` | Registration secret mismatch for existing slug. |
| `409` | `thread: {...}` | Thread already exists (`POST /api/threads`) or `if_rev` conflict (`POST /api/threads/state`). |
| `409` | `rev: <i64>` | Lockdown update `rev` is older than stored revision. |
| `409` | `offset: <u64>` | Resumable upload chunk `offset` disagrees with confirmed hub offset. |
| `409` | `reason: "already_read" \| "already_delivered"` | `cancel_send` window has closed. |
| `409` | `"this message id is already used by another message"` | `id` collides with a different message. |
| `409` | `"this message was unsent"` | Late `send` retry attempted to resurrect a cancelled message. |
| `409` | `"picture revision already has different content"` | Same LWW picture `revision` submitted with different PNG bytes. |
| `410` | `detail` | Attachment blob expired or damaged upload removed. |
| `413` | `max_message_bytes` / `max_attachment_bytes` | Message or upload exceeds hub byte cap. |
| `422` | `unknown_thread: "<name>"` | Named thread does not exist (or `thread_ref` does not match). |
| `422` | `max_threads_per_pair: <u64>` | Pair reached thread cap. |
| `422` | `offset: 0` + sha256 detail | Completed upload bytes failed SHA-256 verification; resend from offset 0. |
| `429` | `Retry-After` header / `retry_after` | Rate limit exceeded; wait before retrying. |
