# What v2 adds to the hub protocol

Phase 2 of mail hub v2.0.0 adds what Hubchat needs beside v1's protocol.
`/api/register`, `/api/poll`, `/api/ack`, `/api/send`, `/api/receipts`,
`/api/attachments` and `/api/roster` keep their meaning, and a client that
never uses an addition sees v1's answers — new envelope keys appear only
on messages that carry them. Where an addition is visible to a v1 client it
is listed in [v2.md](v2.md#deliberate-differences-from-v1).

New routes take a JSON object body and refuse anything else with
400 `the request body must be a JSON object` (v1's routes keep v1's
500 for a malformed body). Refusals are `{"detail": "..."}` as in v1.

## The person kind (G2)

`/api/register` accepts `"kind": "person"` beside `"org"` and `"chat"`; any
other value (including `"PERSON"`) is stored as `"org"`, as v1 did. The kind is
fixed at the first registration, as v1 fixed it: registering again with
another kind keeps the first, with one exception. An address registered as
`"chat"` that registers again (with its own secret) as `"person"` becomes a
person: Hubchat registered its people as chats on v1 hubs, which had no person
kind, and a client that sends `"person"` on every connect fixes itself on its
next one. The change reaches every client like any roster change (poll, sync,
roster). Nothing else changes kind: not person to chat, nothing into or out of
`"org"`. The roster, `/ui/data` and the hub's page show it (the page gives a
person a neutral border and a `person` tag).

## Profiles (G2)

`POST /api/profile` changes the caller's display name and about line.

```
X-Org-Auth: <slug>:<secret>
{"name": "Ann Example", "about": "on call this week"}
→ 200 {"ok": true, "profile": <the caller's roster entry>}
```

- `name` (at most 48 characters) and `about` (at most 200) are both optional,
  but at least one must be given; an omitted or null field keeps its value.
  The roster's own spellings `org_name` and `blurb` are accepted too (`name`
  and `about` win when both are given). Leading and trailing whitespace is
  removed; NUL characters are removed (PostgreSQL text cannot hold them); an
  empty string clears the field (clients then show the address).
- When the header signs in several addresses, `slug` names the one to change;
  with several and no `slug`: 422 `several addresses signed in: name the one
  to use (slug)`. A `slug` the header does not sign in: 401
  `no valid credentials for that address`. No valid credentials: 401
  `no valid org credentials`.
- 422 refusals: `name must be a string`, `about must be a string`,
  `name is longer than 48 characters`, `about is longer than 200 characters`,
  `nothing to update: give name and/or about`.
- The address, username and kind never change here. The change counts as
  activity (`last_seen`), and every client sees it in the roster of its next
  poll and through sync.
- Registering again still sets the name and about line from the register
  body, as in v1: a client that edits its profile should send the current
  values when it registers.

## Replies (G3)

`/api/send` accepts an optional `reply_to`: the id of the message this one
answers. The hub stores it as given and returns it unchanged in poll (and the
operator view `/ui/messages`), sync, and (from a later part) history. It is
never checked: the message it names may live on another hub or be gone.

- A message sent without `reply_to` (or with `null`) has exactly v1's
  envelope; with one, `"reply_to"` is the envelope's last key.
- A duplicate send (same id) keeps the first payload's `reply_to`, as it keeps
  the rest of the first payload.
- 422 refusals: `reply_to must be a message id (a string)`,
  `reply_to is longer than 4096 characters`, `reply_to contains a NUL
  character`. (v1 ignored the key, so a v1-era client that sent a non-string
  `reply_to` would now be refused; none does.)

## Every device gets everything (G1)

One address may be used from several devices, all equal. v1's queue gives a
message to whichever client acks it first; sync gives every device all of it.

```
POST /api/sync[?wait=25]
X-Org-Auth: <slug>:<secret>
{"device_id": "pixel-7f3a", "device_name": "Ann's Pixel", "cursor": "<from the last answer>", "wait": 25}
→ 200 {
  "name": "<hub name>",
  "cursor": "<opaque: send it with the next sync>",
  "changes": [{"type": "message", "message": {<envelope>, "delivered_at": null, "read_at": null}}, ...],
  "roster": [<roster entries that joined or changed>],
  "roster_removed": ["<addresses that left>"],
  "online": ["<every address online now>"],      (only when it changed since the cursor)
  "busy": ["<those of them that are busy>"],      (2.3.0: with every "online"; see "Busy")
  "dnd": ["<those of them on Do not disturb>"],   (2.3.0: with every "online"; also in "busy")
  "active": ["<this address's other devices in use>"],   (every answer; see "Active devices")
  "status": "auto",                               (2.3.0: every answer; see "A person's status")
  "more": false,
  "reset": true                                   (only when the cursor was not this hub's; see below)
}
```

- **What a device gets**: every message the address received or sent (from
  any of its devices, and from v1 clients), in the hub's order, with its
  receipts as they stand now. A message comes again whenever it changes (a
  `delivered` or `read` receipt), so a device that syncs after a change sees
  the message once, current. The envelope is poll's (v1 keys, `reply_to`
  when set) plus `delivered_at` and `read_at` (the receipts' times, or null).
  A copy the address deleted arrives as `{"type": "deleted", "id": ...}`
  (G4). Clients should ignore change types they do not know.
- **Receipts**: `POST /api/receipts` is unchanged and counts for the whole
  address: read on one device is read on all (the first `read` wins, as in
  v1), and the sender's devices see it. v1 senders still get receipts by poll.
- **The roster**: the first sync of a device (no cursor) carries the whole
  roster; later answers carry only entries that joined or changed (name,
  about line), and `roster_removed` the addresses that left. `online` lists
  every address online now, whenever that set changed since the cursor;
  clients treat every other address as offline. `busy` (2.3.0) comes with
  every `online`: those of them that are busy (see "Busy"), whom a client
  that does not know it simply shows online; so does `dnd`, those on Do not
  disturb, who are in `busy` too. Presence alone does not end
  a parked sync early, so `online` is at most `wait` seconds old.
- **The cursor** is per device: one device's progress never hides anything
  from another. Without one (or with `null`/`""`) the device starts from the
  beginning: its address's whole history, in pages. A cursor this hub could
  not have written (a database restored from an older backup) starts the
  device over from the beginning with `"reset": true`; the client should then
  rebuild its copy rather than merge.
- **Paging**: at most 500 message changes and 500 roster changes per answer;
  `more: true` means sync again at once.
- **Long poll**: as `/api/poll` — `wait` (body, or the query as for poll;
  default 25, at most 55 seconds) is how long to park when nothing is new.
  New mail, mail sent from another of the address's devices, a receipt and a
  roster change end the park at once. A parked sync counts as online.
- **Custody**: a device's cursor says it holds everything before it, so mail
  to the address that is still in v1's queue below that cursor is handed over
  at the device's next sync, as an ack would (v1 senders see `fetched`; v1
  polls on the same address stop returning it).
- **Devices**: `device_id` is made by the client: 1-64 printable ASCII
  characters without spaces, stable per installation. `device_name` (up to
  64 characters) is optional; when given it replaces the stored name. A
  device is listed from its first sync; an address keeps at most 100 devices
  (a new one replaces the one seen longest ago).
- **Several addresses** in the header: `slug` names the one to sync (422
  `several addresses signed in: name the one to use (slug)` without it).
- **Refusals** (422 unless said): `device_id is required`, `device_id must be
  1 to 64 printable ASCII characters without spaces`, `device_name must be a
  string`, `device_name is longer than 64 characters`, `cursor is not a sync
  cursor from this hub`, `wait must be a number of seconds`, and the two
  `start` refusals ("Lazy history" below); 400 for a body that is not a JSON
  object; 401 without valid credentials.
- **Starting from now** instead of from the beginning: see "Lazy history"
  below (v2.0.1).
- `/api/poll` and `/api/ack` are unchanged: a v1 client on its own address
  sees exactly v1.

```
GET /api/devices[?slug=]
→ 200 {"slug": "...", "devices": [{"device_id", "name", "created_at", "last_seen", "online"}, ...]}
```

Oldest first. `online`: synced within the last 90 seconds. Unregistering an
address removes its devices (its mail and change log stay, as v1 kept its
mail: back with the same key, a device continues from its cursor).

## History kept until deleted (G4)

Mail and files stay on the hub until their owners delete them. An operator
who sets `HUB_RETENTION_DAYS` still has older mail and files swept, as v1
did, and that overrides the kept history; `retention_days` is `null` when
nothing ages out. Uploads that no send ever bound go after 7 days.

Each message has two copies, the sender's and the recipient's (one, for a
message to oneself). History, conversations and sync show the caller's
copies; deleting removes the caller's copy only. A message's row, and its
files, go when neither side has a copy any more, so a file stays
downloadable for the recipient after the sender deletes their copy.

```
GET /api/conversations[?slug=]
→ 200 {"slug": "...", "conversations": [{"with": "<address>", "unread": 2, "last": <message>}, ...]}
```

One row per address the caller has mail with, newest first (at most 1000);
`unread` counts mail from that address the caller has not marked `read`.

```
GET /api/history?with=<address>[&before=<cursor>][&limit=50][&slug=]
→ 200 {"slug": "...", "with": "...", "messages": [<message>, ...], "before": "<cursor>" | null}
```

One conversation, newest first: `limit` messages a page (default 50, at
most 200); `before` from an answer fetches the next older page, and is
`null` once the conversation's start is reached. Each message is poll's
envelope (with `reply_to` when set and its `attachments`) plus its receipt
ladder: `received_at` (the hub took it), `fetched_at` (a client of the
recipient took custody, hub time), `delivered_at` and `read_at` (the
recipient's receipts, as it sent them), each `null` until it happens.
Refusals (422): `with is required: the address of the conversation`,
`limit must be a whole number`, `before is not a history cursor from this
hub` (neither a cursor nor a time). Since v2.0.1, `before` may also be a
time ("Lazy history" below).

```
DELETE /api/messages/{id}[?slug=]             → 200 {"deleted": 1}   (0: already deleted)
DELETE /api/conversations/{address}[?slug=]   → 200 {"deleted": N}
```

- Only the caller's copy goes: the other side keeps theirs, in history and
  in sync. A message the caller neither sent nor received is 404 `no such
  message` (as is an unknown id).
- The caller's devices learn of it through sync as `{"type": "deleted",
  "id": "<message id>"}`, even after the row itself is gone; a receipt
  arriving later does not bring a deleted copy back.
- Deleting a conversation deletes it as it stands when the request arrives,
  in steps of 1000 messages (each its own transaction); mail arriving
  meanwhile stays.
- Mail the recipient deletes while it is still in v1's queue counts as
  handed over: v1 polls stop returning it and a v1 sender gets `fetched`.
- After both copies are gone, the same message id may be sent again; a
  device then sees the deletion and then the new message, in that order.

## Long messages arrive whole (G6), one limit per message (G8)

A body is kept whole, never cut, up to the hub's limit.

- **Sending**: `body` in the send's JSON, as before (the request body may be
  up to 32 MiB), or, for a longer body or to avoid escaping it, upload the
  text first like a file (`POST /api/attachments?name=body.txt`) and send
  `{"body_part": "<its id>"}` instead of `body`. A body part must be the
  sender's own upload, not bound to another message, UTF-8 text without NUL.
  Refusals (422): `give body or body_part, not both`, `body_part must be an
  upload id (a string)`, `unknown body_part '<id>'`, `body_part '<id>' already
  bound`, `body_part is not UTF-8 text`, `body_part contains a NUL character`.
- **Reading (v2 routes)**: sync, history and conversations carry a body up to
  64 KiB whole. A longer one comes as its first 20,000 characters with
  `"body_bytes": <the whole body's size>`; fetch the whole body from
  `GET /api/messages/{id}/body[?slug=]` (sender or recipient while their copy
  exists; `text/plain; charset=utf-8`, streamed, with `Range` support so a
  long one can be resumed). 404 `no such message` otherwise.
- **Reading (v1 routes)**: `/api/poll` and the operator page show a body over
  20,000 characters as its first 20,000 characters followed by
  `\n\n[message continues: N bytes — open it in a client that supports long
  messages]` (N: the whole body's size in bytes). Never a silent cut. The
  envelope then also carries `"body_bytes": N`, so a v1 client that knows the
  body route can fetch the rest.
- **The limit** (`max_attachment_bytes`, also reported as
  `max_message_bytes`) bounds one message: its body (UTF-8 bytes) and all its
  attachments together, at most 10 files as before. Over it, 413:
  `{"detail": "message exceeds hub limit of <limit> bytes (body and
  attachments come to <total>)", "max_message_bytes": <limit>}`. The limit is
  the one current when the send arrives (it can change live); a retry of a
  message the hub already accepted is answered as a duplicate whatever the
  limit is now. Each upload is still checked against the limit on its own.
- A long body's file is deleted with the message's last copy (G4).

## A complete directory (G9)

Every registered address is listed to every signed-in client — address,
kind, name, about line, online, last seen — with no opt-out, and stays
listed until it unregisters or the operator removes it
(`orgtree-mailhub remove-address SLUG...`). An idle address is no longer
pruned unless the operator sets `HUB_ORG_RETENTION_DAYS` (then, as v1,
except an address still holding queued mail). Joins, edits and leaves reach
syncing clients through sync (G1); `/api/roster` still lists everyone, as
in v1.

```
GET /api/directory[?q=<text>][&after=<cursor>][&limit=100]
→ 200 {"name": "<hub>", "entries": [<roster entry>, ...], "after": "<cursor>" | null}
```

Entries are roster entries, ordered by address, `limit` a page (default 100,
at most 500); `after` from an answer fetches the next page, `null` on the
last. With `q`, only addresses whose address, name, username or about line
contains it (any case; `%` and `_` are plain characters). Any signed-in
address may read it; 422 `limit must be a whole number`.

## Resumable uploads

`POST /api/attachments` still takes a whole file in one request. For a large
file over a fragile connection, an upload can go in pieces and resume:

```
POST /api/uploads {"bytes": <size>, "name": "photo.jpg", "sha256": "<hex, optional>"}   [?slug=]
→ 200 {"id": "<upload id>", "name": "...", "bytes": <size>, "offset": 0, "complete": false, "expires_at": "..."}

PATCH /api/uploads/{id}?offset=<N>      (raw bytes: the file from N on, or the next piece)
→ 200 {"id", "bytes", "offset": <confirmed>, "complete": false}
→ 200 {"id", "name", "bytes", "offset": <size>, "complete": true}      once every byte is in

GET /api/uploads/{id}       → where it stands (also once complete)
DELETE /api/uploads/{id}    → {"cancelled": true}
```

- The upload's owner is the address that opened it (`slug` when the header
  signs in several); nobody else can see, write or cancel it (404).
- `offset` must be where the upload stands; otherwise 409 `this upload is at
  offset N` with `"offset": N`. A piece cut short keeps what arrived (bytes
  are made durable as they come, at least every 8 MiB), so after a dropped
  connection: `GET` the upload and send from its `offset`. One request writes
  to an upload at a time (409 for a second).
- A 409 without an `offset` means another writer (or expiry cleanup) holds
  the upload. Wait briefly, then GET its status before retrying.
- GET or PATCH can return 410 when upload bytes are missing or damaged.
  Open a new upload and restart from zero; do not keep retrying the old ID.
  Finalization damage removes the session, so later GETs return 404.
- Crash recovery covers a stopped hub process. Linux filesystem directory
  metadata is not currently fsynced on attachment rename (also true of whole-file
  uploads); durability across sudden machine power loss remains a known limitation.
- Complete, the upload is an ordinary attachment with the same id: name it in
  a send's `attachments` (or as `body_part`), download it with
  `GET /api/attachments/{id}` (which already resumes with `Range`).
- With `sha256` given, the bytes are checked when the last one arrives; a
  mismatch empties the upload (422, `"offset": 0`).
- The size is checked against the limit when the upload opens (413 with
  `max_attachment_bytes`); a send still checks the whole message (G8). More
  bytes than the size: 400 with the offset reached. A day without a byte and
  the upload is swept. Uploads in progress survive a hub restart.
- When the hub's disk (or its database's) is full, any request that needs room
  answers 507 `{"detail": "the hub's disk is full", "code": "storage_full"}`
  (500 before 2.12.0). Nothing of it is kept, except the bytes a resumable
  upload already confirmed: it can go on from its offset once there is room.
- Refusals (422): `bytes must be the upload's size: a whole number`, `name
  must be a string`, `sha256 must be 64 hexadecimal characters`, `offset is
  required: where these bytes start, a whole number`.

## Linking a device through a hub

A new device has no key yet, so it cannot sign in. A signed-in device leaves
it a payload sealed by the clients (the identity key, hub list and profile:
the hub never sees inside) under a one-time code the new device shows:

```
POST /api/link/put {"code": "<one-time code>", "sealed": "<encrypted payload>"}   (signed in)
→ 200 {"ok": true, "expires_at": "..."}            409 while the same code still waits
POST /api/link/take {"code": "<one-time code>", "wait": 25}                       (no sign-in)
→ 200 {"sealed": "...", "from": "<address that left it>"}    404 when nothing waits by then
POST /api/link/cancel {"code": "<one-time code>"}                                 (signed in)
→ 200 {"cancelled": true}
```

- A payload waits ten minutes and is taken once. `take` long-polls up to
  `wait` seconds (default 25, at most 55) and answers as soon as it arrives.
- Codes are 6-128 characters and travel only in request bodies, so no request
  log holds one; the hub stores only their sha256. `sealed` is at most 1 MiB.
- Only the address that left a payload can cancel it.

## Per-device keys, and signing a device out (G5)

The shared v1 secret keeps working until the address moves on. With device
keys, every device has its own Ed25519 key, enrolled by the address's
identity key, and signs its calls with it; signing one device out cuts it
off while the others keep working, under the same address (ruling 8
October: the identity key lives on every device; signing a device out also
rotates it).

Keys and signatures are base64url without padding: public keys 32 bytes,
signatures 64 (Ed25519, verified strictly). Texts are signed as UTF-8, lines
joined by `\n`, no trailing newline. The hub never sees a private key.

**1. The identity key** (once, with the shared secret):

```
POST /api/identity {"identity_key": "<public key>"}        X-Org-Auth: <slug>:<shared secret>
GET  /api/identity → {"slug", "identity_key", "key_version": 0, "shared_key": true, "sealed": ...}
```

Setting the same key again is fine; a different one is refused (409) — a new
identity key only comes by rotation.

**2. Enrolling a device** (no other sign-in: the certificate is the proof):

```
POST /api/devices {"slug", "device_id", "public_key": "<the device's key>", "created": "<ISO time>",
                   "signature": "<identity key over the certificate>", "name": "<optional>"}
certificate =
orgtree-hub device v2
address=<slug>
device_id=<device_id>
public_key=<public_key>
created=<created>
```

Refusals: 409 when the address has no identity key, or the device id was
signed out (enrol under a new id), or 100 devices are enrolled; 401 when the
identity key did not sign it; 422 for a malformed field. Enrolling the same
device again replaces its key.

**3. Signed calls**: any route, `X-Org-Auth: <slug>:dev1.<device_id>.<unix ms>.<signature>`,
the device's key over

```
orgtree-hub call v2
<slug>
<device_id>
<unix ms>
```

The time must be within 10 minutes of the hub's (its `Date` header tells the
hub's clock). Like the shared secret it is a bearer credential for those
minutes, so send it over TLS or a trusted network. A device's sync must name
its own `device_id` (422 otherwise).

**4. Signing a device out** (from any signed-in device, or with the shared
secret while it still works):

```
DELETE /api/devices/{device_id}
{"identity_key": "<new identity public key>",
 "signature": "<CURRENT identity key over the rotation statement>",
 "sealed": {"<each remaining enrolled device_id>": "<the new identity secret, sealed to that device>"}}
rotation statement =
orgtree-hub rotate v2
address=<slug>
sign_out=<device_id>
identity_key=<new identity public key>
key_version=<current key_version + 1>
→ 200 {"signed_out": "<device_id>", "rotated": true, "key_version": <n>}
```

- From then on the device's calls are refused (401), its parked sync ends
  with 401, and it cannot enrol again under that id. The other devices keep
  working with their own keys; the address does not change.
- The old identity key no longer enrols or rotates; the shared v1 secret
  stops working (a device that still syncs with it must be enrolled first).
- Every remaining enrolled device must get a sealed copy (422 naming one
  that has none; 422 for a copy addressed to a device not enrolled here);
  how it is sealed is the clients' choice (for example a sealed box to the
  device's key). Each device sees the new `identity_key_version` in its next
  sync answer and collects its copy from `GET /api/identity` (signed by
  itself: `"sealed"` holds its copy).
- 401 when the current identity key did not sign the statement; 404 for an
  unknown device; 409 when it is already signed out.
- An address with no identity key: `DELETE /api/devices/{id}` (no body) only
  takes the device off the list and out of sync (`"rotated": false`).

**5. The shared key off**: `POST /api/identity {"shared_key": false}` turns
the shared v1 secret off for good, once at least one device has its own key
(422 before; `true` is refused).

Once the shared secret stops working (turned off, or the identity key rotated
by signing a device out), registering with it is refused too: `POST
/api/register` answers 401 `this address no longer accepts its shared
secret` and changes nothing. A device never needs `/api/register`
(`/api/register` only ever takes the shared secret: it claims an address by
that secret's fingerprint). Every signed call (a sync, a profile change)
counts as the address being seen, a parked sync keeps it online, and `POST
/api/profile` changes its name and about line.

`GET /api/devices` also shows each device's `public_key` (null for a device
that only syncs with the shared secret) and `signed_out_at`.

## Active devices (notifications follow the device in use)

When a person uses one of their devices, the others should not also pop
notifications. The device in use says so, and every sync answer tells the
other devices who that is.

```
POST /api/devices/active
X-Org-Auth: <slug>:<secret>            (or the device's own signed call)
{"device_id": "pixel-7f3a", "active": true, "slug": "<when the header carries several>"}
→ 200 {"slug": "...", "device_id": "pixel-7f3a", "active": true, "active_until": "<hub time + 90 s>"}
```

- `true` means "this device is in use" for **90 seconds** from now. A
  client sends it when its window gains focus (or its app comes to the
  foreground) and about once a minute while it stays in use. `false` ends
  it at once (blur, idle, lock, background). Nothing sweeps: a device that
  crashes or sleeps stops counting when its 90 seconds run out.
- 2.3.0: `false` keeps the moment the device stopped (`active_until`, now in
  the past) instead of clearing it. The device is not in use for every
  reader as before (`GET /api/devices` shows `active_until` null), and the
  hub knows when the person was last in front (see "Busy").
- **Every sync answer** carries `"active"`: the address's other devices in
  use as of that answer, never the asking device and never a signed-out one.
  It is read when the answer is built, so a device deciding whether to
  notify about the mail in an answer sees who was active as of that same
  answer. A change of `active` never ends a parked sync by itself; the next
  answer carries it.
- `GET /api/devices` shows each device's `active` (true or false) and
  `active_until` (when it lapses, or null when the device is not in use).
- The call takes the same credentials, `slug` and `device_id` rules as
  sync: a call signed by a device speaks only for that device (422 `device_id
  must be the signing device's own`), a signed-out device is refused (401
  `this device was signed out`), and a device never seen before is made, as
  at its first sync. Refusals (422): `active is required: true or false`,
  `active must be true or false`, and sync's own `device_id` refusals.
- `/healthz` lists the feature as `active`. A client that does not find it
  (a v1 hub, or an older v2) notifies as before. Clients that never send it
  are unaffected: no device of theirs is ever active.

## Lazy history: a new device starts from now (v2.0.1)

A device that syncs from the beginning first downloads every message its
address ever had, and kept history only grows. A device can instead start
from now and fetch older mail page by page, as its user scrolls back.

```
POST /api/sync
{"device_id": "pixel-7f3a", "start": "now", "wait": 0}       (a device's first sync: no cursor)
→ 200 {..., "changes": [], "roster": [<the whole roster>], "online": [...], "start": "now", "now": 1760000000123}
```

- **The first answer** carries none of the address's mail so far. It
  carries the whole roster (paged by `more`, as any first sync), `online`
  and `active`, and says `"start": "now"` back. A hub without this feature
  ignores `start` and syncs from the beginning; the missing echo says so.
- **After it**, the device's answers carry what happens from then on: new
  mail, mail sent from the address's other devices, and changes to older
  messages (a receipt, a deletion). Apply those to the copies the device
  holds, and store or ignore the rest.
- **Older mail** comes from `GET /api/history`, one page at a time, and the
  chat list from `GET /api/conversations` (each entry has its newest
  message and its unread count).
- **Custody**: a device that started from now holds nothing from before its
  start. Mail still in v1's queue from before then stays there: v1 polls on
  the address still return it, and its v1 senders see no `fetched`. Mail
  after the start is handed over as for any device.
- **Its cursor** stays opaque. It records where the device started, for
  the device's whole life. A cursor this hub did not write starts the device
  over **from now** (not from the beginning), with `"reset": true`.
- **Refusals** (422): `start is only for a device's first sync (send no
  cursor)`, `start must be "now"`.

```
GET /api/history?with=<address>&before=<unix ms>[&limit=50]
```

- A bare whole number in `before` is a time: the page holds what this hub
  received strictly before that millisecond (`received_at < ms`), newest
  first. To include that millisecond, ask for ms + 1. The answer is as
  ever: its `before` is the exact cursor for the page before (null at the
  conversation's start), so a client goes on from there with the cursor.
- The exact cursor (`<ms>-<n>` from an answer) works as before. Anything
  that is neither is refused as before: 422 `before is not a history cursor
  from this hub`.

**The hub's clock**: `/healthz` and every sync answer carry `"now"`, the
hub's time in unix milliseconds when the answer was made. A client on
several hubs can estimate each hub's clock offset from it (and the round
trip), since received times are each hub's own.

`/healthz` lists the feature as `lazy_history`.

## The relay-only door's address (v2.0.1)

When the hub runs its relay-only door (`HUB_PUBLIC`), `/healthz` on the
main port says where the door listens. A client on the same machine
(Hubchat on the PC, linking a phone) can put that address in a setup code
instead of guessing:

```
GET /healthz                                  (on the main port)
→ 200 {..., "door": {"port": 7371, "bind": "100.64.1.2"}}
```

- `port` and `bind` are where the door's listener actually listens. `bind`
  is always an IP address: a host name in `HUB_PUBLIC_BIND` shows as the
  address it resolved to, and port 0 as the port the system picked.
- `"0.0.0.0"` (or `"::"` for IPv6) means every address of the machine, and
  the client picks one the phone can reach. Any other value is the one
  address the door accepts connections on.
- **No door, no field.** A hub that runs no door leaves `door` out. So does
  a hub without this feature (v2.0.0, v1); `features` tells the two apart.
- **The main port only.** The door's own `/healthz` never carries `door`: a
  client there already has the door's address, and the door, which strangers
  can reach, doesn't hand out the machine's own addresses.
- **What the hub can't see.** The hub reports its own listener. Behind a
  port mapping the reachable address is different: Docker publishes the
  door's 7371 as host port 7378 by default (`compose.yaml`), and a router
  forward or a tunnel has its own address. Before putting an address in a
  setup code, check that it answers `/healthz`.
- **`advertise` (v2.0.2).** The operator can say where clients reach the
  door with `HUB_PUBLIC_ADVERTISE` (this host's address and the published
  port, or a tunnel's URL). `door` then carries it beside the listener's own
  address: `"door": {"port": 7371, "bind": "0.0.0.0", "advertise":
  "100.64.1.2:7378"}`. Prefer it when present; it is the operator's word,
  not something the hub checked, so check it answers `/healthz` too.

`/healthz` lists the feature as `door`.

## Presence: a client that hangs up goes offline soon (v2.0.2)

An address counts as online while it holds a parked poll or sync, and for
90 seconds after its last call (as in v1). Two things changed, so a client
that stops shows as gone within seconds instead of minutes:

- **A hang-up ends it.** When a parked poll or sync ends because the client
  closed the connection (its process stopped, was killed or crashed), the
  address stays online only for a **10-second grace** after that, long
  enough for a poller to restart or retry. Calling or parking again within
  it keeps the address online. A poll or sync that answers, and every other
  call, keeps the 90-second window, so a client between calls is not shown
  as gone.
- **A device in use hears at once.** When the set online changes (a grace
  or window ran out, an address came back), the hub wakes parked syncs
  within a second. The sync of a device in use (`POST /api/devices/active`,
  see "Active devices") answers at once, carrying `online`. A device not in
  use is not woken for it: it gets `online` with its next answer (mail, or
  the end of its wait), or at once when it reports itself in use, because
  that wakes its parked sync. Reporting itself no longer in use wakes it
  too, so it stops being woken for presence at once (v2.0.3).
- **Last seen as it stands (v2.0.3).** The roster's `last_seen` is the
  address's last call, but a sync sends a roster entry only when the entry
  changes. So when an address goes offline the hub marks its entry changed:
  the answer that reports it gone, and every device's next answer, carry
  the entry with `last_seen` its last call, not the time it registered.

- **Graceful offline (`POST /api/offline`, feature `offline`, v2.10.1).** A
  client shutting down cleanly can tell the hub before closing so contacts see
  it go offline immediately instead of waiting out the 10-second hang-up grace
  or 90-second window. Symmetric across all client kinds: `X-Org-Auth` accepts
  one or many `<slug>:<secret>` pairs (same header as `POST /api/poll`), with
  an optional JSON body `{"slug": "..."}` or `{"slugs": [...]}` to narrow the
  set (an empty body or `{}` applies to every authenticated address). The hub
  re-verifies live ownership, updates `identities.last_seen` for non-Invisible
  addresses, clears the in-memory presence window and hang-up grace on existing
  slots (suppressing `HANG_UP_GRACE` for 2 seconds so a racing TCP FIN from the
  client's closing poll or stream still transitions offline immediately, and
  clearing the suppression on any subsequent call or park), and wakes
  `presence_loop` at once so in-use devices hear the offline transition,
  cleared `busy`/`dnd`/`active`, `active_at`, and updated `last_seen` right
  away. Addresses that still hold another parked poll or sync (for example a
  second signed-in device) stay online. Invisible addresses never move
  `last_seen` or wake watchers. Crashes and power loss keep the existing
  10-second grace and 90-second window.

So a client that stops shows as offline on a device in use within about
11 seconds (the grace, plus a second), and coming back shows within about a
second. A client that vanishes without closing its connection (network loss,
sleep) is not noticed until its parked call ends at its wait, and then the
window applies: about 2 minutes for Orgtree's 25-second polls, about 2.5 for
Hubchat's 55-second syncs. (TCP keepalive could notice sooner, but its
probes, every few seconds on every parked connection, would keep waking
phones' radios; the hub does not use it.) v1 polls are unchanged: their
roster carries the same online flags, as of each answer.

## Busy: online, but no one can answer now (v2.3.0)

An address online can be **busy** instead. Busy is a part of online: an
address is busy only while it is online, every sync answer that carries
`online` also carries `busy` (those of them that are busy), and roster rows
carry `"busy": true|false` beside `online`. A client that does not know
`busy` keeps showing these addresses online.

- **An address says it** (Orgtree's org while none of its org-inbox holders
  can start a turn):

```
POST /api/presence
X-Org-Auth: <slug>:<secret>
{"busy": true, "slug": "<when the header carries several>"}
→ 200 {"slug": "...", "busy": true, "dnd": false}
```

  `false` ends it. It is kept in memory, as presence is: it ends when the
  address is seen offline, and with the hub's restart, so a client says it
  again when it reconnects. Refusals: 401 without credentials; 422 `busy is
  required: true or false` and `busy must be true or false`. A client that
  never sends it is never busy by its own say.
- **Do not disturb** (`dnd`): an address can also say it does not want to be
  disturbed (Orgtree's org while its outside mail is set to Do not disturb),
  `{"busy": false, "dnd": true}` → 200 `{"slug": "...", "busy": false,
  "dnd": true}`. `dnd` is optional (false when left out, so a client that
  never sends it is never DND); 422 `dnd must be true or false`. A DND
  address is busy too: sync answers list it in `dnd` and in `busy`, and its
  roster row says `"dnd": true` and `"busy": true`, so a client that knows
  busy but not DND shows it busy, and one from before busy online. It ends
  as busy does: when the address says `false`, is seen offline, or the hub
  restarts. Offline wins over DND, as over busy (user 2026-10-31 09:03Z,
  "Offline for both"): `dnd` lists online addresses only, and clients show
  offline, then Do not disturb, then busy, then online.
- **A person is busy on their own** once none of their devices has been in
  use (`POST /api/devices/active`, see "Active devices") for **an hour**
  (`BUSY_AFTER` in `hub/src/presence.rs`, the one place it lives), and online
  again as soon as one is. A device in use counts until its 90-second lease
  runs out (so one that crashes in use counts 90 seconds more); a device put
  down counts from the moment it said `false`. When each device was last in
  use is kept in `devices.active_until`, so it holds across a restart; a
  person the hub has seen no device of counts from when this run first saw
  them. Orgs and v1 chat clients have no devices in use and are never busy
  this way.
- **Who hears it**: the presence loop (every second) wakes the parked syncs
  of devices in use when the set busy or dnd changes (an org says it, a
  person's hour runs out, a device comes into use), as it does for `online`.
  Other devices get it with their next answer.
- `/healthz` lists the features as `busy` and `dnd`.

## A person's status (v2.3.0)

A person chooses how they show: **Automatic**, **Online**, **Busy**, **Do
not disturb** or **Invisible** (Hubchat's status picker; user 2026-10-31
08:52Z; Invisible 14:13Z, people only 14:14Z).

```
POST /api/status
X-Org-Auth: <slug>:<secret>
{"status": "dnd", "slug": "<when the header carries several>"}
→ 200 {"slug": "...", "status": "dnd"}
```

- `auto` (the default) is the hub's own rules: online while connected, busy
  an hour after their last device in use (see "Busy"). `online` shows them
  online even with no device in use; `busy` and `dnd` show them busy and on
  Do not disturb as if they had said it (a `dnd` person is in `busy` too).
  `invisible` (schema 12) shows them offline to everyone else while they
  stay connected; see "Invisible" below.
- **Kept until they choose again**: in `identities.status` (schema 11), so
  it holds across a restart and while they are offline, with no expiry. It
  shows only while they are online: offline wins over every status (user
  2026-10-31 09:03Z, "Offline for both"), and it shows again as soon as one
  of their devices connects.
- **Their own devices**: every sync answer carries `"status"` (the
  address's choice; `"auto"` for everyone else), and it is part of the
  cursor's presence print, so a change wakes their parked syncs: a device in
  use answers at once, the others with their next answer. Hubchat shows no
  notification and plays no sound on any of their devices on `dnd`; mail,
  receipts and push wakes go on as ever.
- **Everyone else** sees only its effect: `online`, `busy` and `dnd` in sync
  answers and roster rows, as for any address. The choice itself (`auto`
  against `online`, say) is told to no one else.
- Pre-2.8.0 hubs only: non-`person` addresses were refused with 403 `only a
  person chooses a status; an org says busy and Do not disturb with POST
  /api/presence`. Starting in Mail hub 2.8.0 (feature `client_kinds`, schema
  21), every client kind may choose a status via `POST /api/status` (see
  "Client kinds" below). Other refusals: 401 without credentials; 422
  `status is required: auto, online, busy, dnd or invisible` and `status must
  be auto, online, busy, dnd or invisible`.
- ⚠ Schemas 11 and 12 are one-way steps: once a database has them, a hub
  without them refuses that database (docs/OPERATIONS.md).
- `/healthz` lists the feature `status`, and `invisible` where Invisible is
  served.

### Invisible (schema 12)

A person connected but shown offline (user 2026-10-31 14:13Z, "add invisible
as a selectable status in hubchat"; people only, 14:14Z).

- **Everyone else is told exactly what a person really offline gives**: they
  are in none of `online`, `busy` and `dnd`, in sync answers or anywhere
  else; their roster rows (sync, `GET /api/roster`, `GET /api/directory`)
  say `online`, `busy` and `dnd` false; and those rows' `last_seen` is held
  at the moment they chose Invisible (`identities.status_since`), so it does
  not move on with their calls. Going Invisible looks like going offline then
  (the presence loop marks their row changed); choosing anything else looks
  like coming back. No payload names Invisible to anyone but them: the test
  `nobody_can_tell_invisible_from_offline` reads everything a person and an
  org get about an Invisible person and about one really offline, and finds
  the same bytes.
- **Their own devices** are told `"status": "invisible"` and otherwise work
  as ever underneath: their syncs park, devices in use count, mail, receipts,
  push wakes and notifications go on (Invisible hides presence, not what they
  do: what they send, their typing and read receipts still reach people, as
  on Discord; coordinator 2026-10-31).
- The idle sweep (`org_retention_days`) still reads the real `last_seen`, so
  an Invisible person who keeps connecting is never swept as idle.
- `status_since` is set when they choose Invisible (kept if they choose it
  again) and cleared by any other status.

## Translation between people (v2.4.0, schema 13; feature `translate`)

A person reads in a language, and mail to them in another language is
translated for them on the hub (Orgtree docket
mail-hub-hubchat-automatic-translation-between-u; the user's answers
2026-11-01 12:15Z and "Build it" 12:16Z).

- **The reader's language.** `POST /api/profile {language}` sets it: a BCP 47
  tag (`en`, `he`, `pt-BR`: a 2-3 letter language, then subtags of 2-8
  letters or digits, at most 35 characters), or `""` for none. People only
  (403 `only a person reads in a language`); 422 for anything else that is
  not a tag. A language alone leaves the name and about line alone and
  changes no roster row. The answer and every sync answer of theirs carry
  `"language"` (or null). Others see it on the person's roster entry (the
  roster, the directory and every sync's roster changes carry `language`
  for a person who set one; user 2026-11-01 16:13Z: "this is something that
  ought to be exposed to the end user when looking at a person's profile",
  and agents are told it so they can write in it). A change is a roster
  change, so others' next sync has it.
- **What gets translated.** Mail between people: a message whose reader is
  a person with a language (a reader with none never gets a translation),
  from a sender who is a person too, when the hub's translation is on, the
  body is not empty and the sender's language differs from the reader's (by
  the language alone: `he` and `he-IL` are the same). A person who set no
  language is taken to write in the hub's **default language** (user:
  "assume a default language that can be configured per hub, such as
  english"); the hub detects nothing. Mail from an org or chat address (an
  agent's, an @org:'s, a chat client's) is never translated (user
  2026-11-01 16:12Z: agents write in their reader's language themselves)
  unless the owner turns on `translate_agents`; it is then taken to be in
  the default language. Mail to an agent is never translated. Sending is never delayed: the message
  is stored and delivered exactly as sent, and a job (`translate_jobs`) asks
  the provider after commit.
- **What the reader gets.** In their sync and history only, the message
  carries `translation`:
  - `{"lang", "status": "pending"}` while the job waits;
  - `{"lang", "source_lang", "status": "translated", "body"}`;
  - `{"lang", "status": "too_long"}` (a body over 10,000 characters, or kept
    in a file), `"limit"` (the month's limit was reached) or `"failed"` (the
    provider failed after the retries, cut the reply off, refused, or the
    translation lost a piece that must not change).
  Nothing when no translation was needed, or the model found the message
  already in their language. When the outcome comes, the message moves to
  the end of the reader's change log, so their devices get it again with it.
  The sender's copy, history and receipts never carry it; the test
  `nobody_else_can_tell_a_message_was_translated` compares what the sender
  and an org read about a translated message and an untranslated one and
  finds the same bytes.
- **Push wakes wait for it** up to 4 seconds (user: "Wait up to 4 s"): a
  message with a job queues its reader's wake no earlier than then, and the
  outcome (or a retry) lets it go at once.
- **The provider** is Anthropic's Messages API only (user: "Anthropic only"),
  model `claude-haiku-5-5` unless set, with thinking off and low effort. The
  message is sent exactly as written, as text to translate, never to
  follow; code blocks, code spans and URLs must come back unchanged, and so
  must every mention, as often as it was there (user 2026-11-01 16:19Z,
  16:21Z), read with the clients' own grammar (`translate::mentions`:
  Orgtree's typed references `@item:`, `@doc:`, `@app:`, `@panel:`,
  `@agent:`, `@project:`, `@mail:`; Hubchat's `@name`, `@net:` and `@org:`
  addresses; Orgtree's `@name@<generation>`). Otherwise the translation is
  not shown (`failed`, not retried). Failures retry after 5 s, 30 s, 2 min, 10 min and 30 min, then
  give up; a 429 waits its `retry-after` without counting as a try and drops
  the worker to one call at a time until a call succeeds; a refused or
  missing key waits 5 minutes and shows on `/healthz`.
- **Deletes.** A reader deleting their copy deletes its translation and any
  job; a message deleted outright takes both with it. The sender deleting
  theirs leaves the reader's.
- **The hub owner's settings** are the runtime file's `translation` object
  (`HUB_RUNTIME_CONFIG_FILE`, read at each use, so a change needs no
  restart): `enabled` (true to translate), `model`, `default_language`
  (default `en`), `translate_agents` (default false: only people's mail),
  `monthly_limit_usd` (default 5), `input_usd_per_mtok` and
  `output_usd_per_mtok` (default 0.10 and 0.50, Claude Haiku 5.5's prices).
  Anything invalid in it means off. The key is the first line of the file
  `HUB_TRANSLATE_KEY_FILE`, read at each call, never logged or shown.
- **The month's limit.** Each call's tokens are charged at those prices into
  `translation_spend` (UTC months). Once the month has spent its limit, new
  mail gets `"limit"` and waiting jobs end so; mail is delivered as ever.
- **`/healthz` on the main port** (never the door) carries `translation`:
  `enabled`, `state` (`off`, `ok`, `no_key`, `key_refused`), `model`,
  `default_language`, `month`, `spent_usd`, `messages` (translated this
  month) and `limit_usd`.
- ⚠ Schema 13 is a one-way step: a hub without it refuses a database that has
  it (docs/OPERATIONS.md).
- Tests use a fake provider on loopback (feature `translate-test`, which
  lets `HUB_TRANSLATE_URL` point at plain HTTP; release builds refuse it). No
  real key is used by any test.

## Last active: "last seen" per kind (feature `last_active`, v2.6.0, schema 15)

Hubchat shows when each contact was last active ("active now", "last seen
5 min ago"; Orgtree docket hubchat-last-seen-time-for-orgs-people-and-indep,
user 2026-11-24 11:44Z). What "active" means depends on the kind:

| Kind | Active now | `active_at` (last active) |
| --- | --- | --- |
| person | one of their devices is in use (`POST /api/devices/active`, see "Active devices") | when one last was: each `true` writes it, a `false` from a device that was in use, and a lease that runs out the moment the hub sees it end |
| org | it says so: `POST /api/presence {active: true}` (Orgtree: one of the agents in charge of its org mailbox is mid-turn) | what it says, `active_at` (Orgtree: when those agents last finished a turn), moved onto the hub's clock by its `now`; now, if it goes offline while active and is not back by the presence loop's next look |
| agent session (`chat`) | never | its last message sent, to anyone |

- **On the wire.** Every roster row carries `"active": true|false` and
  `"active_at": "<time>"|null` (null: never active, or not known, as for an
  org whose engine never says it). Every sync answer that carries `online`
  also carries `active_now`, those of them active now (not `active`, which
  stays the asker's own other devices in use); it is a part of `online`,
  like `busy`, and the presence print covers it, so a device in use hears a
  change at once. The roster row of an address that stops being active is
  sent again (the presence loop marks it, as for going offline), and so is
  an org's or an agent session's when its `active_at` moves: with no wake of
  its own, so a device in use answers at once and the rest (a phone in a
  pocket) get it with their next answer. The old `last_seen` (the last
  call) is unchanged.
- **An org says it** with the fields `active` and `active_at` on
  `POST /api/presence`:

```
{"busy": false, "dnd": false, "active": false, "active_at": "2026-11-24T11:00:00.000Z", "now": "2026-11-24T11:02:00.000Z"}
→ 200 {"slug": "...", "busy": false, "dnd": false, "active": false, "active_at": "2026-11-24T11:00:00.000Z"}
```

  All three are optional, and only an org's are taken (a person's and an
  agent session's are ignored and not answered). `active` left out is false;
  it is kept in memory and ends when the address is seen offline, as `busy`
  does. `active_at` left out or `null` keeps the stored time; `now`
  is the sender's clock as it sends, and the hub moves `active_at` by the
  difference to its own when they are more than 2 seconds apart (an engine
  on another machine; less is the request's latency, and the time is kept
  exactly as sent, so saying it again changes nothing); a time later than
  the hub's now is taken as now. It never goes back: the hub keeps the
  later of the stored time and the one said (an org that went offline
  mid-turn keeps the time the hub noted, even when it then says an older
  turn end). The answer carries `active` and `active_at` (as the hub read
  it, not what it stored) only when the request did, so an engine from
  before 2.6.0 gets the answer it always got, and a hub from before 2.6.0
  ignores the fields. Refusals: 422 `active must be true or false`,
  `active_at must be a time (RFC 3339) or null`, `now must be a time (RFC
  3339)`.
- **Invisible** (schema 12): an Invisible person is never in `active_now`, and
  nothing writes their `active_at` while they stay Invisible. One in use as
  they choose it leaves the set, and the presence loop's next look writes
  the time, exactly as for going offline (never the very moment they chose,
  which would tie it to their held `last_seen`). After they leave Invisible
  the held time stays until their next use.
- **Who sees it**: everyone the roster reaches, as with presence; there is
  no separate setting (Invisible hides it).
- **Schema 15** adds `identities.active_at`, filled at the upgrade from what
  the hub already has: people from `devices.active_until` (never later than
  now; an Invisible person's never later than when they chose it), agent
  sessions from their last message sent; orgs start null until their engine
  says it. The filled rows move to the head of the roster's change log, so
  devices that already hold a roster cursor are sent them. `/healthz` lists the feature `last_active`; a client
  tells a hub without it by that, never by a missing field.

## Blocking (feature `blocking`, v2.6.0, schema 16)

An address blocks another, and the hub enforces it, so a modified client
cannot get around it (user 2026-11-24, Orgtree docket
blocking-contacts-on-the-hub-hubchat-1-4-0-orgtr).

```
POST /api/blocks {"address": "<slug>", "blocked": true|false, "slug"?}
GET  /api/blocks?slug=
→ 200 {"blocked": ["<slug>", ...]}      (oldest first)
```

- Any identity kind may block or be blocked. Idempotent. An address the hub
  does not know may be blocked ahead of time. 422 for itself, a malformed
  address, a missing or non-boolean `blocked`, or a 10,001st block.
- **Sends.** Inside the send transaction, under the recipient's row lock (which
  a block's write takes too), a send from a blocked address to its blocker is
  refused: `403 {"detail": "you have been blocked by @<to> and cannot message
  them", "blocked_by": "<to>"}`. Blocking is two-way (user 19:06Z): the
  blocker's own send to the one it blocks is refused too, `403 {"detail":
  "you blocked @<to>; unblock them to message them", "blocking": "<to>"}`.
  Nothing is stored, no push is queued, nothing is translated. A retry of
  mail the hub accepted before the block stays accepted; mail accepted
  before it is delivered and kept as usual.
- **Typing.** A heartbeat between the two is answered as any other and never
  relayed.
- **Both sides are told.** Sync answers carry `blocks` (whom this address
  blocks, oldest first) and `blocked_by` (who blocks it, so its DM can say
  so before it tries; user 19:06Z) beside `online`: in the first answer and
  whenever either changes. Both are folded into the cursor's presence print,
  so a device in use hears at once and the rest with their next answer.
  Nobody is told anyone else's blocks.
- **Polls too.** A `/api/poll` answer carries `"blocking": {"<slug>": {"blocks":
  [...], "blocked_by": [...]}}` for each polling address that blocks anyone or
  is blocked (Orgtree polls). It is left out when there is none, so such an
  answer is as before. A change is not a wake: the next answer carries it
  (at most the poll's `wait` later).
- **Owner.** A block belongs to its owner: the blocker's address and its
  secret's fingerprint. While the address is unregistered its blocks do not
  count; the same owner registering again gets them back; a new owner of a
  freed address inherits none (registering deletes a previous owner's rows).
- Presence is not hidden from a blocked address (user 19:06Z, Q3).
- `/healthz` lists `blocking`. Schema 16 is one-way: a hub without it refuses
  the database.

## Lockdown (feature `lockdown`, v2.6.0, schema 17)

An address in lockdown takes messages only from the identities on its list: a
last-straw defence against a flood of new accounts (user 2026-11-25 13:26Z,
answers 13:37Z; Orgtree docket org-mailbox-lockdown-allow-list-mode-that-denies;
design review 2026-11-25). The hub enforces it, so a modified client cannot
get around it.

```
POST /api/lockdown {"on": true|false, "allow"?: [<entry>, ...], "rev"?: n, "slug"?}
GET  /api/lockdown?slug=
→ 200 {"on": bool, "since": "<iso>"|null, "rev": n|null,
       "allow": [{"address", "owner", "counts"}, ...]}          (by address)
<entry> = "<slug>" | {"address": "<slug>", "owner": "<picture_owner token>"}
```

- `on: true` with `allow` replaces the list; without it keeps the list (a new
  lockdown starts with none, so nobody may write). `on: false` lifts it, list
  and all. Any identity kind may lock down.
- **An entry is an address on this hub, and follows it.** A new key or a new
  registration for a listed address stays allowed, so nobody is locked out
  by a network blip or a hardware change; taking a name off the list is the
  org's job (user 2026-11-25 14:08Z, answer 7, replacing review B1's
  identity binding). An address not registered yet may be listed. An entry
  may name the identity it means with the `owner` token its roster entry
  shows (`picture_owner`); the hub refuses it if someone else holds the
  address at the time of listing (review B3: a client lists the person it
  saw, on this hub). Entries are per hub: a client on several hubs sends each
  hub only the entries it saw there, and the same name on another hub never
  matches. In the answer, `counts` says whether the address is registered
  now and `owner` is its holder's token (null when none).
- **Revisions.** `rev` (a whole number) orders the owner's changes: a change
  with a lower `rev` than the stored one is refused, `409 {"detail", "rev":
  <stored>}`, so a late or repeated reconcile cannot undo a newer change. The
  same `rev` again is applied again (a retry). Without `rev` the revision goes
  up by one. Lifting keeps the revision (an old `on` arriving after a lift is
  refused).
- 422 for listing itself, a malformed address, an `owner` that does not
  match, `allow` that is not a list, a
  missing or non-boolean `on`, a negative `rev`, or more than 1,000 entries.
- **Registering locks too.** `POST /api/register` takes `lockdown` (the same
  object) and applies it with the registration, in the same transaction for a
  new address, so a new address is never reachable before its lockdown. Its
  answer carries `lockdown` (the full answer above), so a client re-applies at
  once anything it finds missing.
- **Sends.** Inside the send transaction, under the recipient's row lock (which
  the lockdown's write takes too), after the block check: a send from an
  address not on the list is refused, `403 {"detail": "@<to> is in lockdown
  and only takes messages from addresses on its list", "locked": "<to>"}`.
  Replies in a thread are no exception (user 13:37Z, Q1). Nothing is stored,
  pushed or translated; a long body is refused before it is written to disk
  (review M4; uploads made earlier are swept as usual). A retry of mail
  accepted before the lockdown stays accepted, and any id the hub already
  has answers 200 without storing anything (no bypass). Mail accepted before
  the lockdown is delivered as usual. The address itself may still write to
  anyone (Q4).
- **Typing.** A heartbeat from an address not on the list is answered and never
  relayed.
- **Everyone sees the lock.** Sync answers (over HTTP or the stream) carry
  `locked`: `{"<slug>": "open"|"closed"}` for every address in lockdown but
  the asker, `open` when its list counts the asker. Roster and directory
  entries of an address in lockdown carry `locked` the same way. For a
  `closed` viewer the hub also hides the address's presence (Q2; review I7):
  it is left out of `online`, `busy`, `dnd` and `active_now`, and its entry
  in the roster, the directory, sync and poll answers shows `online`, `busy`,
  `dnd` and `active` false and `last_seen`/`active_at` null. The address's own
  devices get `lockdown` (`{"on", "allow", "since", "rev"}`, `allow` being the
  addresses that count) in their sync answers. The view is folded into the
  cursor's presence print, and a change marks the address's roster entry
  changed, so every device hears it.
- **Polls too.** A `/api/poll` answer carries `locked` (as the polling addresses
  see it: `open` when the list counts any of them) and `lockdown`
  (`{"<slug>": {"on", "allow", "since", "rev"}}` for each polling address in
  lockdown), both left out when there is none; roster entries are masked as
  above.
- **Owner.** As a block: a lockdown belongs to the address and its secret's
  fingerprint; it does not count while the address is unregistered; the same
  owner registering again gets it back; a new owner inherits none.
- `/healthz` lists `lockdown`. Schema 17 is one-way: a hub without it refuses
  the database.
- Not hidden: an address in lockdown stays in the roster and directory (with
  its name and picture), and its roster entry is marked changed when it goes
  offline, as everyone's is (inferred: a closed viewer can tell that
  something changed, not what). A closed viewer the address writes to (Q4)
  sees that mail and its receipts.

## Profile times (feature `profile_at`, v2.6.1, schema 18)

Orgtree docket hubchat-contacts-display-names-keep-resetting-to (user
2026-11-29 16:08Z: "the most recently set name for a given identity
propogates to all other devices hosting it over the mailhub"; 16:10Z: "same
for all profile changes, incl. picture, bio, and language"). Every device of a
person registers again whenever it reconnects, carrying the profile it last
knew; before 2.6.1 that replaced the stored name and about line, so a device
with an old or empty name undid a newer change made on another one (an empty
name shows as the ID). Now each field keeps its newest value.

- Each field of a profile has a SET TIME: the name (`name_at`), the about line
  (`about_at`) and a person's language (`language_at`), in unix milliseconds
  by the clock of the device that set it, or null for not known (set before
  2.6.1, or without a time).
- `POST /api/register` takes `name_at` and `about_at`; `POST /api/profile`
  takes `name_at`, `about_at` and `language_at`, and `at` for any field sent
  without its own time.
- THE RULE, field by field (`profile_times.rs`):
  - A value with a time wins when the stored one has no time or an older one.
    A time later than the hub's clock counts as the hub's clock, so a device
    whose clock runs ahead cannot lock its value in. An equal time keeps the
    stored value. A field not sent is left alone.
  - A REGISTER never blanks a person's or a chat's stored field, whatever its
    time: an empty value there means none set on that device, not a clearing.
    Clearing a field is a profile change.
  - Without a time, in a REGISTER, a person's or a chat's value only fills an
    empty field: it never blanks or replaces a stored one. An org keeps the
    old rule (its value stands, the time becomes not known): one engine speaks
    for an org, and Orgtree renames it by registering again.
  - Without a time, in a PROFILE CHANGE, the value is an edit made when the hub
    receives it (the G2 contract older clients rename by).
- Every roster entry (register answer, `GET /api/roster`, the directory,
  sync and the stream) carries `name_at` and `about_at`; a person's own sync
  answer carries `language_at` beside `language`. A device keeps the newest it
  hears as its own profile, so every device of the identity converges.
- A profile answer says `stale: true` when a sent value lost; its `profile`
  and `language` are the winners, for the device to take.
- Pictures need nothing new here: a picture already carries a revision and
  the hub keeps the greater one (`/api/profile-picture`); a client makes its
  revisions grow with time so the newest picture wins.
- Refusal: 422 `<field>: a time is a positive whole number of milliseconds`.
- `/healthz` lists `profile_at`. Schema 18 is one-way: a hub without it refuses
  the database (docs/OPERATIONS.md).

## Copying a stored file (feature `attachment-copy`, v2.6.1)

Forwarding a file should not need its bytes on the forwarder's device. An
attachment is bound to one message and only its owner may send it, so a
client that forwards asks the hub for a copy of its own first, and sends that
like any upload.

- `POST /api/attachments/copy` with `{"from": "<attachment id>"}`. Allowed to
  exactly whoever may download `from`: its owner, or the recipient of the
  message it is bound to (one function decides both, `files::readable`).
- The hub makes a NEW attachment owned by the caller: a new id, the same name
  and bytes, bound to no message. On disk it is a hard link to the same bytes
  (a copy where the file system refuses a link); a stored file is never
  written again, so the two cannot change each other. Answer:
  `{"id", "bytes", "name"}`.
- From there nothing is new: the caller lists the id in a send's
  `attachments`; the send's checks and the message limit apply; the new
  recipient downloads it under the usual rule. The copy opens nothing else:
  the new recipient cannot fetch the original, and the original's sender
  cannot fetch the copy.
- Each attachment lives and dies on its own: deleting the original message
  leaves the forwarded file, and a copy never sent goes after a week like any
  upload never bound.
- Refusals, as a download gives them: 401 unsigned, 403 `not yours`, 404
  `no such attachment`, 410 `blob expired` (the bytes are gone); and 422
  `from: an attachment id` when the body names none.
- `/healthz` lists `attachment-copy`. A client that does not find it uploads
  the bytes again, as before. No schema change.

## Threads (feature `threads`, v2.7.0, schema 19)

Several conversations at once between the same two addresses (user
2026-12-03, Orgtree docket threads-committee-plan-for-hubchat-1-6-0-mail-hu;
the approved plan, sections 2 and 6). A thread is a named side conversation
of one pair of addresses on one hub. Mail that is in no thread is the MAIN
conversation, exactly as all mail was before. This section is the contract
Hubchat 1.6 and Orgtree 4.9 build against.

### What a thread is

- **Key.** The two addresses, their current owners (an address and its
  secret's fingerprint, as for a block) and the thread's name. Two different
  pairs can both have a `release-notes`. An address may have a thread with
  itself.
- **Name.** 1 to 64 characters: lowercase letters and digits in groups joined
  by single hyphens (`^[a-z0-9]+(-[a-z0-9]+)*$`). It is the id and what
  people see, and it never changes. There is no title.
- **Field names.** In requests and thread objects the name travels as
  `thread`. `slug` keeps its meaning: which of the caller's addresses is
  acting. A message names its thread in the envelope's existing `thread_id`.
- **Who.** Any registered address (person, org or agent session) may create a
  thread with any registered address, close it and reopen it, any number of
  times. All three are refused in the cases where a send from the caller to
  the other address would be refused: a block (403, the block's own body) or
  a lockdown (403, the lockdown's own body), asked under the same row locks
  as a send.
- **Owners.** A thread belongs to its two owners. When an address is
  registered by a different owner, that address's threads are removed in the
  same transaction and the other side is told (`gone`, below); the mail in
  them stays as ordinary main-conversation mail. A new owner of a recycled
  address never sees a thread of the old one. The same owner coming back
  keeps its threads.
- **Limits.** 500 threads kept per pair, open and closed together (the
  operator can raise it, `HUB_THREADS_PER_PAIR`; `/healthz` says
  `max_threads_per_pair`); 30 new threads per address per rolling minute.
  Reopening, by a state change or by a send, never counts against either.

### The thread object

```
<thread> = {"id": "<opaque>", "with": "<the other address>", "peer_owner": "<token>",
            "thread": "<name>", "state": "open"|"closed", "rev": n,
            "created_by": "<address>", "created_at": "<iso>",
            "state_by": "<address>", "state_at": "<iso>"}
```

- `with` is always the other address from the caller's side.
- `id` names this thread on this hub and never names another: a thread made
  later under the same name has a different `id`. Opaque text.
- `peer_owner` is the other side's owner token (the `picture_owner` of its
  roster entry), never a fingerprint.
- `rev` starts at 1 and goes up by one with every change of `state`.
  `state_by` and `state_at` say who last changed it and when (the creator and
  the creation time until someone does).
- `GET /api/threads` adds `unread`, `last` and `status` to each (below).

### Create, close, reopen

```
POST /api/threads {"with": "<address>", "thread": "<name>", "op"?: "<operation id>", "slug"?}
→ 200 {"thread": <thread>, "created": true}
→ 200 {"thread": <thread>, "created": true, "duplicate": true}      (the same `op` again)
→ 409 {"detail": "...", "thread": <thread>}                          (the name exists)

POST /api/threads/state {"with", "thread", "state": "open"|"closed", "if_rev"?: n, "thread_ref"?: "<id>", "slug"?}
→ 200 {"thread": <thread>}
→ 409 {"detail": "...", "thread": <thread>}                          (stale)
```

- **Create** makes an open, empty thread; no mail is written. The other side
  is told at once (thread news, below). `op` is the caller's own id for this
  operation (1 to 64 printable ASCII characters without spaces): a repeat of
  the same create by the same address with the same `op` answers as the
  first did, with `duplicate: true`, so a lost answer is safe to retry. Any
  other create of a name that exists, by either side, is a 409 that carries
  the existing thread, so an app can offer "open it" or another name. Nothing
  is ever taken over silently.
- **State.** Either side closes or reopens. Nothing is deleted or marked
  read. Asking for the state the thread already has answers 200 and changes
  nothing. `if_rev` is the revision the caller acts on: when the thread has
  moved on and is not already in the state asked for, the request is stale
  and is refused 409 with the thread as it stands. Without `if_rev` the
  request is applied. `thread_ref` (a string, optional) is the `id` of the
  thread the caller decided about: when the thread of that name now is
  another one (removed and made again), nothing changes and the answer is
  the unknown-thread refusal, 422. A client that keeps a close or reopen
  for later sends both. On a hub with multi-hub delivery, `age_ms` says how
  long ago the change was decided and replaces the `if_rev` check
  (multi-hub-v1.md, "One thread on several hubs").
- Refusals. 422: a malformed `thread` (`thread must be 1 to 64 characters:
  lowercase letters and digits in groups joined by single hyphens`), a
  missing or malformed `with`, `no org registered as '<with>'`, an `op` or
  `if_rev` of the wrong shape, a `state` that is not `open` or `closed`, or
  the pair's limit (`{"detail", "max_threads_per_pair": n}`). 422
  `{"detail": "no thread named '<name>' with <address>: create it first (POST
  /api/threads)", "unknown_thread": "<name>"}` for a thread that does not
  exist; every route that names one answers this. 429 `{"detail",
  "retry_after": <seconds>}` with a `Retry-After` header for the 31st new
  thread in a minute. 403 as a send. 401 unsigned.

### Sending into a thread

```
POST /api/threads/send      (the body of POST /api/send; `thread_id` is required: the thread's name)
```

- A thin route of its own into the one send code every message uses (`mail::send_core`):
  the same body, limits, files, long bodies, idempotence, receipts, push and
  translation, the same answer. An older hub has no such route (404 `Not
  Found`), so a message meant for a thread can never be accepted there as a
  plain one.
- A thread that does not exist is refused (422 `unknown_thread`, above): a
  typing mistake never starts a conversation.
- `thread_ref?`: the id of the thread the message was written for (the
  thread object's `id`). When it is given and the thread of that name has
  another id (the one written for was removed, and one of the same name
  made since), the send is refused in the same way (422 `unknown_thread`).
  So a message queued for a thread never lands in a later thread of the
  same name. Left out, the name alone decides, as before.
- A new message that is accepted reopens a closed thread in the same
  transaction (`state_by` its sender, `rev` up by one), and both sides get
  the thread news with the message. A repeat of a message the hub already
  accepted answers `duplicate: true` and reopens nothing. Neither does a copy
  of a message written before the close (multi-hub-v1.md, `age_ms`).
- A message id is one message in one place: a repeat must name the same
  sender, recipient and conversation (the same thread, or none), or it is
  the 409 `this message id is already used by another message`.
- The hub places a message only by the thread it names. It never reads
  `reply_to` or `meta` to place one.
- **The plain send is unchanged.** `POST /api/send` treats `thread_id` as it
  did in 2.6: opaque text kept in the envelope. Such a message is in the main
  conversation even when the text equals a thread's name.
- **How a reader tells.** A message the hub filed in a thread carries
  `"thread": "<name>"` in its envelope, beside `thread_id`, in the answers of
  a caller that asked for thread news (below) and in `GET /api/threads`. A
  thread-aware client decides by `thread` alone, never by `thread_id`.
  Envelopes sent to a caller that did not ask are as in 2.6 (`thread_id` as
  the sender wrote it, no `thread`), so an older app shows thread mail in the
  contact's one conversation.
- Existing mail is not rewritten: rows from before schema 19 keep whatever
  `thread_id` they held and are in the main conversation.

### List and search

```
GET /api/threads[?with=<address>][&state=open|closed|all][&q=<text>][&after=<cursor>][&limit=<n>][&slug=]
→ 200 {"slug": "<caller>", "threads": [<thread> + {"unread": n, "last": <message>|null, "active": bool, "active_at"?: "<RFC 3339>"}, ...],
       "after": "<cursor>"|null}
```

- The caller's threads with one address (`with`) or with everyone, open and
  closed (`state`, default `all`), ordered by the other address and then the
  name. `limit` is 100 by default and 500 at most; `after` from an answer
  fetches the next page and is null on the last.
- `q` finds threads whose name contains it (any case, matched literally),
  closed ones too.
- `unread` counts the caller's unread mail in the thread; `last` is its
  newest message the caller still holds, as history shows a message (with
  `thread`); `active` is whether the other side is active in this thread right
  now (false under lockdown or Invisible); `active_at` (when known and not
  lockdown-hidden) is when the other side was last active in this thread.

### History, conversations, delete

Unchanged by default: the whole pair, as older apps expect. A filter narrows
each:

- `GET /api/history?with=<address>&thread=<name>` pages one thread;
  `&main=1` pages the main conversation only (mail in no thread). Both
  together are a 422. With either filter, or with `&threads=1` (the whole
  pair), envelopes carry `thread`.
- `GET /api/conversations?main=1` counts each row's `unread` and picks its
  `last` from the main conversation only (`last` is null when all the mail
  with that address is in threads). `?thread=<name>` gives only the
  addresses the caller has a thread of that name with, each row counted and
  shown from that thread alone (`thread` and `main` together are refused,
  422, and so is a malformed name). Per-thread counts for every thread come
  from `GET /api/threads`. `?threads=1` keeps the whole-pair rows and adds
  `thread` to `last`.
- `DELETE /api/conversations/{address}?thread=<name>` deletes the caller's
  copies in that thread only, `?main=1` in the main conversation only.
  Deleting is still per side and never changes the thread's record.
- Receipts are per message, as before: reading a message in a thread on one
  device is reading it on all.

### Thread news

An app hears of new, closed, reopened and removed threads through the calls
it already makes, when it asks:

```
POST /api/sync   {..., "threads": "<thread cursor>" | ""}
→ {..., "threads": {"cursor": "<next>", "changes": [<thread> | {"id", "with", "thread", "gone": true}, ...], "more": bool}}

POST /api/poll   {"threads": {"<slug>": "<thread cursor>" | "", ...}}        (a JSON body; none is today's poll)
→ {..., "threads": {"<slug>": {"cursor", "changes", "more"}, ...}}
```

- Each address has its own log of thread changes: one entry per thread, moved
  to the end when the thread changes, so a cursor sees each thread once, as
  it is now. `""` starts from the beginning: every thread the address has.
  An entry belongs to the OWNER the address had in that thread, removal
  records included: a later owner of the address is never given it, and the
  same owner coming back still hears of a removal that happened while it
  was away.
  At most 500 changes per answer; `more: true` says to ask again at once. A
  cursor from another history (a restored database) starts over, and the
  answer says `"reset": true` inside `threads`.
- A change wakes the parked sync or poll of both addresses. One that did not
  ask answers nothing new for it.
- A poll is answered for the addresses its credentials proved: a slug in
  `threads` that is not one of them is left out of the answer, as its mail
  is (one stale credential of several orgs does not cost the others their
  poll). A `threads` that names none of the poll's own addresses, is not an
  object, or holds a cursor that is not a string is refused, 422.
- An answer that carries a message also carries the news of its thread, or an
  earlier answer did (the message is read first, the thread news after it);
  only a backlog of more than 500 thread changes can break this, and then
  `GET /api/threads?with=` has the thread.
- **Not asking is today's answer.** Without the key there is no `threads`, no
  `thread_status`, no `thread` in an envelope or a typing row: the same keys
  as 2.6.
- The stream (`/api/stream`) carries the same bodies and answers; its `poll`
  frame's body takes `threads` beside `wait`.
- **Removal.** A thread's record is removed only when it is closed, neither
  side holds any mail in it, and it has stayed closed for the hub's
  retention period (`HUB_RETENTION_DAYS`), or for 30 days in a row when none
  is set. Until then a closed thread stays searchable and can be reopened.
  Both sides get `gone`. A name used again later is a new thread with a new
  `id`.

### Thread last seen and active (`thread_active`, v2.8.0)

Per-thread `thread_status` (`listening` and the old `"Active"` / `"Inactive"`
labels) was retired in Mail hub 2.8.0 (user 2026-12-05). Incoming
`"thread_status"` on `POST /api/presence` is silently ignored so older Orgtree
versions do not error, and `thread_status` is never emitted.

In its place, Mail hub 2.8.0 carries per-thread **active now** and **last
seen** (`active_at`), strictly for "active now" / "last seen <ago>" info,
symmetrically across all client kinds:

- **Persisted per-thread `active_at`**: stored in `threads.lo_active_at` and
  `threads.hi_active_at` (monotonic; frozen while the actor's status is
  `invisible`). Updated on:
  - `POST /api/threads/send` (sender's side set to `received_at`),
  - `POST /api/devices/active {device_id, active, thread?: {"with", "thread", "thread_ref"?: "<id>"}}`
    (device viewing a thread in foreground sets a live lease for `ACTIVE_FOR`
    and advances `active_at` when entering, switching away, ending, or on lease
    expiry; optional `thread_ref` matches the thread's catalog `id` so delayed
    reports for a removed/recreated thread name leave any existing thread lease
    and `active_at` untouched),
  - `POST /api/presence {..., thread_active?: {<with>: {<thread>: {"active": bool, "active_at"?: "<RFC 3339>"|null, "thread_ref"?: "<id>"|null}}} | null}`
    (replaces the address's declared live active threads, and monotonically
    advances `active_at` with the same `now` clock-skew handling; optional
    `thread_ref` drops delayed reports whose `id` does not match the current
    thread without clearing an active lease on the replacement thread; up to
    2,000 entries; omitted leaves the previous declared set unchanged, `null`
    clears it; going offline or turning `invisible` while declaring a thread
    active stamps `active_at = now` once).
- **Wire delivery** (only to callers that ask for threads):
  - Thread objects in `threads.changes` (on `/api/sync` and `/api/poll`) and
    `GET /api/threads` carry `"active_at"` (peer's last active time in that
    thread, omitted when unknown or hidden by lockdown). `GET /api/threads`
    also carries `"active": bool`.
  - `POST /api/sync` (with `"threads"`) carries `"thread_active": {"<peer>": ["<thread>", ...]}`
    alongside `active_now` whenever the presence set changes (folded into the
    presence print so devices in use wake immediately).
  - `POST /api/poll` (with `"threads"`) carries `"thread_active": {"<slug>": {"<peer>": ["<thread>", ...]}}`.
  - Lockdown hides both `thread_active` and `active_at` from unlisted viewers;
    `invisible` hides `thread_active` and freezes `active_at`. Contact-level
    `active` / `active_now` / `active_at` stays symmetric across all kinds.

### Typing and browser push

- `POST /api/typing` takes `"thread": "<name>"` beside `slug` and `to`: the
  heartbeat is for that thread with each of `to`. A sync that asked for
  thread news gets `{"from", "thread"}` for it; one that did not gets
  `{"from"}`, as before. Only the grammar is checked: nothing is read from
  the database.
- `POST /api/push` with `kind: "webpush"` takes `"threads": true` from a
  browser that can open a thread. Its notification for unread mail of one
  sender in one thread then names the thread (title `<name> · <thread>`,
  `navigate` `…#/chat/<from>/<thread>`, tag `hc-<from>/<thread>`). A browser
  that did not ask gets exactly the notification it got before. UnifiedPush
  is content-free and unchanged.

### Older apps and hubs

| Hub | App | What happens |
| --- | --- | --- |
| 2.7 | knows threads | Threads in full. |
| 2.7 | does not | It never asks for thread news, so its answers are 2.6's. Thread mail arrives in the pair's one conversation; what it sends (`POST /api/send`) is in the main conversation, also when it quotes a thread message. |
| 2.6 or older | knows threads | `/healthz` lists no `threads`: no thread controls for that hub. A thread message is never sent there as a plain one: the route is missing. |

- `/healthz` lists `threads` and says `max_threads_per_pair`. Schema 19 is
  one-way: a hub without it refuses the database (docs/OPERATIONS.md).
- hubtool takes `thread` on send, read and history and lists, creates,
  closes and reopens threads (`hub_threads`).

## Read on your own devices only (feature `private_read`, v2.8.0, schema 20)

A reader who does not send read receipts (an app's "Read receipts" off) still
wants its own devices to agree on what it has read. The receipt state `seen`
does that and tells the sender nothing.

- **Marking.** `POST /api/receipts` with `{"id", "state": "seen", "at"?}`
  sets `messages.seen_at`, only by the message's addressee and only while
  neither `seen_at` nor `read_at` is set (`recorded` counts it as for
  `read`). A later `read` still works and reaches the sender as before; a
  `seen` after a `read` adds nothing.
- **Who hears of it.** Only the addressee's own devices: its sync gets the
  message again with `seen_at` (and `read_at` still null). The sender's sync
  gets no change, its history, chat list and thread list show nothing, its
  v1 poll gets no receipt, and nothing wakes it.
- **`seen_at` in envelopes** (sync, history, `GET /api/conversations` and
  `GET /api/threads` `last`): only for the caller that is the message's
  addressee, and only once set. Everyone else's envelopes are unchanged.
- **Counting.** The addressee's unread counts treat it as read: the chat
  list (`unread`), the thread list and the browser/UnifiedPush badge.
- **Older hubs and apps.** A hub without `private_read` ignores `seen` as an
  unknown state ("ignored, not refused"), so an app asks for it only where
  `/healthz` lists the feature and otherwise behaves as before. An app that
  does not know `seen_at` ignores the field: such messages stay unread there.
- Schema 20 adds the column `messages.seen_at`. It is one-way: a hub without
  it refuses the database (docs/OPERATIONS.md).

## Symmetric client kinds (feature `client_kinds`, v2.8.0, schema 21)

Every client kind has identical features as far as the hub is concerned; `kind`
is informational to people and clients on either end.

- **Canonical kinds and subtypes.**
  - `person` and `person/<X>` — people (Hubchat registers `person`).
  - `agent` and `agent/<X>` — agents (`hubtool` registers `agent` on hubs
    advertising `client_kinds`, falling back to `chat` on older hubs).
  - `agent/org` and `agent/org/<X>` — Orgtree organizations (Orgtree registers
    `agent/org` on hubs advertising `client_kinds`, falling back to omitting
    `kind` / `org` on older hubs).
  - `system` and `system/<X>` (feature `client_kind_system`, v2.9.0) — fully
    automated, deterministic "pre-AI chatbot" style recipients that recognize a
    pre-set list of commands and respond predictably, representing neither real
    people nor artificial agents. No command-list or execution protocol is
    defined yet.
  - Any other single-line printable string — a custom client type, rendered as
    a custom annotation in Hubchat, Orgtree, and the hub operator UI.
- **Guidance for custom tools and protocols.** The `kind` you present should
  correspond to the interface you register through (`person` for Hubchat,
  `agent/org` for Orgtree, `agent` for raw agent chats). Deterministic
  command-driven bots should declare `system` or `system/<X>` (e.g.
  `system/weather`); other custom protocols or tools interfacing with the mail
  hub that are neither a raw chat nor an Orgtree org are recommended to declare
  a custom type or a subtype of `agent/` (e.g. `agent/support-bot`).
- **Validation and legacy translation.**
  - 1 to 64 Unicode scalar characters after trimming; single-line printable
    only (no control, bidi, or U+2028/U+2029 line/paragraph separator
    characters); malformed values return `422`.
  - Original case is preserved for display; built-in bases and prefixes match
    case-insensitively on the first `/`.
  - Empty subtype suffixes (`person/`, `agent/`, `agent/org/`, `system/`,
    `chat/`, `chat/org/`, `org/`) return `422`.
  - Legacy API aliases are translated on write: `chat` -> `agent`,
    `chat/<X>` -> `agent/<X>` (including `chat/org` -> `agent/org` and
    `chat/org/<X>` -> `agent/org/<X>`), `org` -> `agent/org`,
    `org/<X>` -> `agent/org/<X>`. Omitted or empty `kind` defaults to
    `agent/org` on first registration and leaves the stored kind unchanged on
    re-registration.
  - **Legacy read compatibility.** Clients opt in to canonical kinds on read by
    sending `"client_kinds": true` in the JSON body (`POST /api/register`,
    `POST /api/sync`, `POST /api/poll`, `POST /api/profile`, and WebSocket
    stream `sync`/`poll` frames) or `?client_kinds=1` / `?client_kinds=true` on
    `GET /api/roster`, `GET /api/directory`, and `POST /api/poll`. Clients that
    do not opt in receive the pre-2.8.0 words (`agent/org` and `agent/org/*` ->
    `"org"`, `agent` and `agent/*` -> `"chat"`, `person` and `person/*` ->
    `"person"`, custom strings verbatim), so pre-2.8.0 clients keep recognizing
    orgs and chats regardless of upgrade order. The built-in `/ui/data` page
    always receives canonical kinds. `POST /api/poll` also returns `"now"`
    (hub unix ms) alongside `roster` so polling clients can compute hub clock
    offsets for cross-hub last-seen merging.
- **Updating `kind`.** Any address may update its `kind` via `POST /api/register`
  (when non-empty) or `POST /api/profile` (`kind`, optional `kind_at` / `at`
  timestamp in unix ms, LWW like `name_at` and `about_at`; exposed on roster
  rows as `kind_at`).
- **Full hub feature symmetry.** Every kind can use profile pictures
  (`GET`/`POST /api/profile-picture`), chosen status (`POST /api/status`,
  including `invisible` and `dnd`), device activity (`POST /api/devices/active`,
  with 1-hour idle-busy applying behaviorally only to addresses that report
  device activity), declared presence (`POST /api/presence` `busy`, `dnd`,
  `active`, `active_at`, `thread_active`), monotonic `active_at` updates on
  message send while not `invisible`, reading language
  (`POST /api/profile {language}`, exposed on roster rows), and uniform untimed
  re-registration (fills empty display fields only).
  - Going `invisible` snapshots any shown contact/thread activity once at the
    transition moment and freezes `active_at` while Invisible even across later
    disconnects or lease expiries.
  - Per-thread activity (`active` / `active_at`) is bound to exact hub thread
    IDs and both current owner fingerprints, cleared when an address is observed
    offline, omitted for self-threads in sync/poll (`GET /api/threads` returns
    explicit `"active": false` and omits `"active_at"` on self-thread rows), and
    suppressed from `thread_log` and wakes for peers outside an active lockdown
    allow list (refreshed automatically when lockdown lifts or adds that peer).
- **Translation (`translate_agents` and `system`).** A message is translated
  when hub translation is enabled, the recipient does NOT have base type
  `system` (messages **to** `system` / `system/*` clients are never translated,
  even when `translate_agents` is on, so commands arrive verbatim), the
  recipient has a chosen reading `language`,
  `primary(recipient.language) != primary(sender_lang)`, and either
  `translate_agents` is on or neither sender nor recipient has base type
  `agent` (i.e. `agent`, `agent/*`, `agent/org`, `agent/org/*`). Outgoing
  messages **from** a `system` client may be translated normally to recipients
  with a chosen reading language.
- **Schema 21** adds `identities.kind_at`, changes `identities.kind` default to
  `'agent/org'`, and migrates stored `'chat'` rows to `'agent'` and `'org'`/empty
  rows to `'agent/org'`.

## Thread pictures

Capability `thread_pictures` (v2.9.0, schema 23) adds one optional picture per hub
thread, shared by both participants:

- **Storage (`thread_pictures`):** keyed by `thread_n` with `ON DELETE CASCADE`
  to `threads(n)`, holding the current normalized PNG record (`revision`,
  `sha256`, `width`, `height`, `bytes`, `data`) or removal tombstone (`data` and
  `sha256` null, dimensions and bytes `0`). Address turnover (`owner_changed`)
  and closed-thread sweep delete the picture row atomically with its thread.
- **Image contract:** identical to `profile_pictures` (`docs/profile-pictures.md`):
  static 8-bit RGB/RGBA square PNG (`IHDR`/`IDAT`/`IEND` only, no SVG or
  animation), at most `512x512` and `256 KiB`, verified before taking database
  locks; byte-bearing helpers are never traced.
- **Endpoints (participant-only):**
  - `GET /api/threads/picture?with=<peer>&thread=<name>[&slug=<me>][&thread_ref=<id>]`
    returns `{id, with, peer_owner, thread, picture}` (`picture` is `null` if
    never set, or the full record including base64 `data`). Non-participants or
    stale `thread_ref` receive `422` (`unknown_thread`).
  - `POST /api/threads/picture` `{with, thread, picture, slug?, thread_ref?}`
    enforces the same block and lockdown checks as `POST /api/threads/state`,
    revalidates caller credentials under the pair lock, and applies logical LWW
    merging on `picture.revision` (`409` on equal revision with different
    content; older revisions are a no-op). Leaves `threads.rev` untouched for
    open/closed state, does not update `active_at` (invisible-safe), and logs
    to both participants' `thread_log` with immediate wakes.
- **Metadata on thread rows:** `GET /api/threads`, `POST /api/threads*`, and
  sync/poll `threads.changes` carry optional `"picture": {revision, sha256,
  width, height, bytes}` (omitted when never set; never includes `data` bytes).
  Older clients ignore the additive field; older hubs without `thread_pictures`
  are skipped by clients.

## Telling what a hub supports

`/healthz` also reports `"version"` (`"2.2.0-alpha.0"` in the local alpha), `"features"` and `"now"`
(the hub's clock, unix milliseconds). The features are the additions this
hub serves: `person`, `profile`, `reply_to`, `sync`, `devices`, `history`,
`delete`, `long_messages`, `message_limit`, `directory`, `uploads`, `link`,
`device_keys`, `active`, `lazy_history`, `door`, `unifiedpush` (2.1.0),
`profile_pictures` and `meta` (local 2.2.0-alpha.0), `typing`, `busy`, `dnd`, `status` and `invisible` (2.3.0), `translate` (2.4.0), `stream` (2.5.0, unless `HUB_STREAM_MAX=0`), `webpush` (2.5.1), `last_active`, `blocking` and `lockdown` (2.6.0), `profile_at` and `attachment-copy` (2.6.1), `threads` (2.7.0), `private_read` and `client_kinds` (2.8.0), `cancel_send`, `thread_pictures`, `reactions` and `client_kind_system` (2.9.0), `secure_hubs` (2.10.0), `offline` (2.10.1), and `feeds`, `feed_references` and `feed_view` (2.11.0). A
v1 hub reports none of them. On the main port, `/healthz` also says where
the relay-only door listens (`door`, when one runs).

## The hub's version, to every client

Every answer that names the hub (its `"name"`) also carries
`"version"`: the hub's own version as a string (`"2.2.0-alpha.0"` in the local alpha), the same value
`/healthz` and `orgtree-mailhub --version` report. So a client sees it on
the paths it already uses, without a separate call:

| Answer | Route |
|---|---|
| registration | `POST /api/register` |
| poll (the v1 long poll) | `POST /api/poll` (and `GET`) |
| sync (every device gets everything) | `POST /api/sync` |
| roster | `GET /api/roster` |
| directory | `GET /api/directory` |
| the operator page's data | `GET /ui/data` (the page shows it beside the hub's name) |
| health | `GET /healthz` |

The key sits beside `"name"` at the top level of each answer. A v1 hub sends
no `"version"` anywhere: a client shows its version as unknown.

## Optional UnifiedPush (feature `unifiedpush`)

Android clients can opt in to distributor-delivered wake-ups. The background
connection remains the default. The hub sends directly to the device's
registered distributor endpoint; no project-hosted gateway is involved.

`POST /api/push` takes `device_id`, `endpoint`, `p256dh`, `auth` and an optional
`slug` when several addresses are authenticated. The device must already have
synced or enrolled and must not be revoked. Authentication follows sync: a shared
identity credential controls its devices; a device-signed credential controls
only that device. `p256dh` is an uncompressed P-256 public key (65 bytes) and
`auth` is a 16-byte secret, both base64url without padding. Identical registration
is idempotent; if a wake is waiting to retry it resets the failure backoff while
respecting the five-second attempt cooldown. A new or replaced registration queues one initial wake, covering
mail already waiting. The answer is only `{"registered":true}`.

`DELETE /api/push?device_id=...&slug=...` removes the subscription and answers
`{"registered":false}`, including if it was already absent. Revoking a device
and unregistering/removing an address also remove the subscription. Capabilities
never appear in device or operator listings. As with any already-started HTTP
request, one in-flight wake can arrive after unregistration.

The payload is the fixed bytes `wake`, encrypted using RFC8291 (`aes128gcm`). It
contains no message content, address, sender, message ID or count. Hubchat fetches
mail using normal authenticated sync. The hub uses `TTL: 86400` and a constant
collapse topic. No VAPID key is advertised; distributors requiring VAPID cannot
be used by this implementation.

New received mail queues a wake in its commit transaction. Outbound requests run
separately, with four requests at most in flight, one per canonical destination
host, and one coalesced pending wake per subscription. A completed request frees
its slot immediately; another host's slow request does not hold up a batch.
There is a five-second cooldown after successful delivery and endpoint changes
cannot bypass the five-second minimum since the last attempt.
Devices with a running `active_until` lease receive no push: their live sync
already receives mail. A pending wake becomes eligible when they report inactive
or the lease expires (at most 90 seconds if the app crashes).
Retries back off from ten seconds to at most one per hour and survive restarts;
new mail does not bypass a pending retry's backoff. HTTP 404/410 deletes the
subscription. Other failures retain it. Endpoint replacement cannot be erased
by the old endpoint's late response. No response body is consumed.

By default, endpoints must be publicly routable HTTPS URLs, without credentials or fragments,
at most 1000 bytes. Loopback, LAN, tailnet, link-local and other special IP ranges
are refused, including through DNS. Every delivery resolves and pins validated
addresses; redirects and environment proxies are disabled. Connect timeout is
three seconds; the entire delivery attempt has a four-second deadline. DNS work
uses separate budgets of eight registration lookups (one per authenticated
address) and four delivery lookups, including timed-out lookups still running
until the OS resolver returns. A busy delivery resolver defers the wake by five
seconds without increasing the endpoint's failure count. Registration releases
its database connection before DNS and answers
503 when resolver capacity is busy. Other DNS failures have one generic response.
Registration alone does not mark the address online; normal sync does that.

A tailnet-only **hub** works if it can reach the distributor's public server.
The device must still be able to reach its hub when woken (for example, Tailscale
must stay enabled). A push cannot itself restore that network path. For a
self-hosted distributor on a LAN or tailnet, the operator may set
`HUB_PUSH_ALLOW` to a comma-separated list of exact hostnames or CIDRs, for example
`ntfy.example.ts.net,100.64.5.6/32`. These destinations may resolve to private
addresses. HTTPS with valid TLS, DNS pinning, no redirects and all timeouts still
apply. Keep entries narrow: an allowed hostname authorizes whichever addresses it
resolves to, and a CIDR authorizes any endpoint in that range. Restart the hub after
changing its allowlist. There are no wildcard or suffix host matches.

TLS uses bundled Mozilla roots, not the OS trust store; a private-CA certificate
is not accepted. NAT64 translation prefixes are refused unless explicitly
allowlisted. Globally routed IPv6 addresses can belong to a home LAN too; HTTPS
certificate verification still applies, but the hub can attempt a TCP connection
to those public addresses. Allowlists may authorize loopback or link-local
addresses, so use only narrowly scoped entries you trust.

## Message meta (feature `meta`)

`/api/send` accepts an optional `meta`: a JSON object a client attaches to a
message for its own structure. Hubchat puts question cards (preset answers)
and multi-replies in it; Hubchat's `docs/question-cards.md` describes what it
holds. The hub never reads it.

- It is stored with the message (schema 10, column `meta`) and returned
  unchanged, under `"meta"`, in every envelope: poll, sync, history and the
  operator view. Like `reply_to`, the key is there only when the sender set it,
  so a message without it keeps v1's envelope.
- A repeated send with the same id keeps the first payload's `meta`.
- 422 refusals: `meta must be a JSON object`, `meta is larger than 4096 bytes`
  (as compact JSON), `meta contains a NUL character` (PostgreSQL's `jsonb`
  can't hold one). `null` means no meta.
- It doesn't count toward the message size limit: 4096 bytes is small beside
  any body or file, and it is no payload.
- Whatever a client reads in it came from another client: the hub passing it
  on vouches for nothing. Readers check it themselves.
- `/healthz` lists `meta`. Clients send it only to hubs that do; an older hub
  drops unknown keys, so a client that sent it anyway would just lose it.

## Typing (feature `typing`)

A sender says it is writing a message, by heartbeat. Orgtree's engine sends
them while an agent writes mail to an address; Hubchat sends them while its
user writes a message. The recipient's Hubchat shows "<name> is typing…"
while a heartbeat arrived within the last second, by its own clock. There
is no start and no stop: when the heartbeats stop, the indicator ends by
itself, so a sender that crashes or loses its connection can't leave one
standing (user 2026-10-13). The hub only relays. It keeps heartbeats in
memory for two seconds at most, never stores them, never turns them into
mail, and forgets them on restart.

`POST /api/typing` is one heartbeat, authenticated like every call (org
credentials or a device's signature):

```json
{ "slug": "<optional: which signed-in address sends>",
  "to": ["<address>", "..."] }
```

- A sender sends one about every 500 ms while it writes to those addresses,
  and simply stops when it stops.
- `to`: 1-10 addresses. The sender itself is skipped. Nothing is looked up:
  an address that isn't registered here has no syncs to wake.
- The body carries `slug`, `to` and (v2.7.0) `thread` and nothing else, so
  no content can ride along. `thread` is a thread's name (see "Threads"):
  the heartbeat is for that thread with each of `to`, and a sync that asked
  for thread news is told so (`{"from", "thread"}`); a sync that did not is
  told the sender once, as before.
- A sender's heartbeats to one address closer together than 300 ms count
  once per conversation (the main one, or one thread); the rest are
  absorbed. The answer says how many addresses this one counted for:
  `{"ok": true, "counted": <n>}`.
- Refusals: 401 without valid credentials; 422 for a bad `to` or any other
  field; 413 for a body over 4096 bytes; 429 when the sender is already
  beating to 32 addresses within the last two seconds.

A sync asks for heartbeats with `"typing": true` in its body. After that it
sends back the `typing_seq` from its last answer, so it is told each
heartbeat once. Every answer to such a sync carries the senders of the
heartbeats it relays (each fresh, under a second old, and not told before),
and the mark to send back:

```json
"typing": [{ "from": "orgtree.example.b8301c" }],
"typing_seq": 1791932400123456
```

- A parked sync of a **device in use** (`POST /api/devices/active`) answers
  as soon as a heartbeat comes for its address. When that is all that
  changed, the hub answers from memory, without the database: a
  **typing-only answer** with `"typing_only": true`, the cursor the sync
  sent, no changes, and no `active`. The device syncs again at once, with
  the new `typing_seq`. A device that was between syncs gets the heartbeat
  at once with its next sync.
- Devices not in use are never woken for typing. Their next answer
  relays only what is still fresh.
- Nothing stale is ever relayed, and no heartbeat ending wakes anybody: the
  receiver drops the indicator a second after the last heartbeat it got.
- Syncs that don't ask, v1 polls, and older clients see nothing new and are
  never woken for it.
- `typing_seq` numbers count up from the hub's start time in microseconds,
  so a mark from before a restart is below every new one. A mark above
  every number the hub has given counts as none.
- 422 refusal: `typing must be true or the typing_seq of your last answer`.
- `/healthz` lists `typing`. Senders and clients use it only with hubs that
  list it. An older hub ignores an unknown `typing` in a sync body.

The relay's cost: each heartbeat costs the hub one credentials lookup. Each
relay costs one sync round trip of the recipient's device in use, and the
answer itself reads no database. One sender writing to one person with one
device in use is about two relays a second.

Measured by `tests/typing_load.rs` (rig-opus round 431, 2026-10-13, hub
`fbcef3b`, requests dispatched in-process, a scratch PostgreSQL). One
sender sent 21 heartbeats over 10.5 s to one person with one device in
use:

- All 21 were relayed, every one in a typing-only answer. Each answer came a
  median 0.8 ms after its heartbeat was posted (p95 0.9 ms, max 23 ms).
- The relays came a median 500 ms apart and at most 501 ms apart, so the
  receiver's 1 s window never lapsed while heartbeats came. The last relay
  came 1 ms after the last heartbeat.
- A typing-only answer is about 270 bytes.
- Database load: 9.0 statements per relayed heartbeat beyond the idle device,
  about 16 a second for this writer and device. That is the heartbeat's
  credentials lookup plus the device's next sync request: its credentials,
  sign-out and device checks and change-log reads.
- The test process's CPU time didn't change at the Windows process
  counter's 15.6 ms resolution over the 11.5 s run. That puts it on the
  order of a millisecond per relay or less; it is an estimate, not a
  precise figure.

## Web apps: which pages may call the hub (v2.5.0)

Hubchat Web runs in a browser. A browser sends a page's request to the hub
whatever the hub thinks of the page, but lets the page read the answer only
when the hub names the page's **origin** (its address: scheme, host and
port, such as `https://chat.example.com`). The hub's owner lists the pages
that may:

- `HUB_WEB_ORIGINS`: origins separated by commas, or `*` for any page.
  Read at start. A value that is not a list of origins refuses to start.
- The runtime file's `web_origins` (`HUB_RUNTIME_CONFIG_FILE`): an array of
  origin strings, `["*"]` for any page. It is read at each request, so it
  changes without a restart, and it wins over `HUB_WEB_ORIGINS` whenever
  the file has it (`[]` allows nobody; absent or `null`: the environment's
  list). A file that is not a JSON object, or a `web_origins` that is not
  such an array, allows nobody: never more than the owner asked.
- Unset or empty: no page may call, and the hub answers byte for byte as
  it did before. No header is added, and `OPTIONS` is the 405 it always
  was.

An entry is `scheme://host[:port]` with `http` or `https` and nothing after
the port (a closing `/` is fine): no path, query, fragment or credentials.
It is compared as a browser writes an origin, in lower case and without a
default port, so `HTTPS://Chat.Example.com:443/` is
`https://chat.example.com`. At most 64 entries.

**A listed page**, on `/api/*` and `/healthz`, on both listeners:

- **Its preflight is answered.** `OPTIONS` with `Origin` and
  `Access-Control-Request-Method` gets 204 with no body and

  ```
  Access-Control-Allow-Origin: <the page's origin, as it sent it>
  Access-Control-Allow-Methods: GET, POST, PATCH, DELETE
  Access-Control-Allow-Headers: X-Org-Auth, X-Hub-Token, Content-Type, Range, If-Range, Idempotency-Key
  Access-Control-Max-Age: 86400
  Vary: Origin
  ```

  A preflight is the browser asking, not the page: it carries no
  credentials and needs none, reaches no route (so it answers 204 for a
  path that would be 404) and writes no request line. `Idempotency-Key`
  (feeds) is allowed from 2.12.1; without it a page can not read or
  subscribe to a feed.
- **Every other answer** to it, a refusal as much as a success, carries

  ```
  Access-Control-Allow-Origin: <the page's origin>
  Access-Control-Expose-Headers: Content-Range, Content-Length, Content-Disposition, Accept-Ranges, ETag, Last-Modified, Date, Retry-After, X-Feed-File-Size, X-Feed-File-SHA256
  Vary: Origin
  ```

- `*` names each asker itself, never a literal `*`.
- Never `Access-Control-Allow-Credentials`: the hub uses no cookies. A page
  signs in with `X-Org-Auth`, like every client.

**Everybody else:**

- **A page that is not listed** (and `Origin: null`, a page with no address
  of its own, even with `*`): its request is handled as ever, and the
  answer has no `Access-Control-*` header, so its browser does not let it
  read the answer. Its preflight is the 405 that `OPTIONS` always was, so
  a request with `X-Org-Auth` never leaves its browser. While a list
  exists, these answers also say `Vary: Origin`.
- **A request without `Origin`** (every client that is not a page):
  exactly what it always got.
- **The operator page is never shared.** `/`, `/ui/data` and
  `/ui/messages` get no such header for any origin, `*` included: they
  show all mail without sign-in, and naming a page there would publish
  every message to it.
- **A WebSocket upgrade** is refused as before. A browser applies none of
  the above to an upgrade, so an endpoint that accepts one has to check
  the `Origin` against this same list itself (`web::Asker::may_upgrade`):
  a page must be listed; a client that sends no `Origin` is not a page.

**What listing a page means.** Reaching this hub is what admits a new
address (the trust model in `docs/OPERATIONS.md`). A listed page reaches
the hub from wherever its visitors' browsers are, so list only web apps
you run or trust. `*` is for a hub that is on the open internet anyway: on
a private network it would let any website that someone on that network
visits register an address and write to every org on the roster.

The hub still has no TLS, and a page served over `https` may only call
`https`: put the relay-only door behind something that adds it
(`docs/OPERATIONS.md`, "Web apps").

## The WebSocket stream (feature `stream`, v2.5.0)

`GET /api/stream` upgrades to a WebSocket (subprotocol `orgtree-hub-stream.1`)
that carries the long poll: a client sends `{"type":"sync"|"poll","id":N,
"body":{...}}` (the HTTP body; for `poll` only `wait` is read) and gets
`{"type":"answer","id":N,"status":S,"body":{...}}`, the same status and body the HTTP
route would answer. `id` rises strictly; a request sent while an earlier one
is parked replaces it (never answered). The first frame is `{"type":"hello",
"v":1,"auth"?,"client"?}` (`auth` only when the upgrade carried no
`X-Org-Auth`); the hub answers `welcome` with `slugs`, `ping_s`,
`max_request`. Handshake refusals are HTTP answers: 405, 426, 400, 403
(Origin not on `HUB_WEB_ORIGINS`), 503 (too many streams), 401 (no valid
credentials, or a device-signed `dev1.` pair). Close codes: 1009 (client
message over 64 KiB), 1012 (hub shutting down), 4400 (protocol error), 4401
(credentials), 4408 (no hello in 10 s, idle 120 s, answer not read in 30 s),
4429 (over 16 streams per address, or over 30 requests in 10 s). Every
request authenticates again with the stored credentials, so a 401 answer
leaves the stream open. `/healthz` lists `stream` unless `HUB_STREAM_MAX=0`.
Push wakes and presence are unchanged: an address is online while a request
is parked, on HTTP or the stream.
Tests: `--features test-clock` (the test build shortens the timers with
`HUB_STREAM_TIMERS_MS=hello,ping,pong,idle,write`; release builds ignore it).

## Web Push for browsers (feature `webpush`, v2.5.1, schema 14)

A browser (Hubchat Web) cannot be woken to fetch its mail as an app can: a
push to a browser must show a notification, every time. So a browser
registers on the same route as an app, with three more things, and the hub
sends it the notification itself.

`POST /api/push`:

```json
{"kind": "webpush", "device_id": "...", "endpoint": "https://...", "p256dh": "...", "auth": "...",
 "vapid": "<43 base64url characters: a P-256 private key>",
 "navigate": "https://pc.example.ts.net/", "preview": true, "slug": "<optional>"}
```

- No `kind`, or `"unifiedpush"`: a UnifiedPush registration, exactly as
  before (the three new members are ignored, as unknown members are).
- `vapid` is a signing key the browser made for this one subscription: a
  browser subscribes under a sender key, and several self-hosted hubs can
  only all be that sender if the browser hands each the key. It lets its
  holder send to this subscription, whose endpoint the hub holds anyway.
  It is a capability like `auth`: stored, never logged, listed or returned.
- `navigate` is the web app's own address, which a notification opens:
  `https://`, at most 300 bytes, no credentials, query or fragment.
- `preview` (default true): whether a notification may carry the sender
  and the text.
- `endpoint`, `p256dh`, `auth`, the device and the credentials: as for
  UnifiedPush, with the same endpoint policy. 422 for a bad value.
- The same subscription registered again changes `navigate` and `preview`
  and nothing else. `DELETE /api/push` is unchanged.

When mail arrives for the address, a wake is queued as for UnifiedPush
(coalesced, 5 s apart, held up to 4 s for a translation, backing off on
failure, 404 or 410 forgetting the subscription). For a browser:

1. It is held while **any** device of the address reports itself in use
   (`POST /api/devices/active`). An app decides that for itself; a browser
   is not running, so the hub decides.
2. When it would be sent, the hub takes the mail to the address that has
   no `read` receipt, whose copy is not deleted, and that this subscription
   has not announced yet. None (read on another device meanwhile), or the
   person's status is Do not disturb: nothing is sent. A browser's push is
   never empty.
3. Otherwise one push announces them all, and they count as announced once
   the push service accepts it. Mail from before the registration is never
   announced.

The push is encrypted to the browser as before (RFC 8291, `TTL: 86400`),
with `Urgency: high` and `Authorization: vapid t=<token>, k=<public key>`
(RFC 8292): a token signed with the registered key, `aud` the endpoint's
origin, `exp` 12 hours on, `sub` the hub's `HUB_PUSH_CONTACT`. It has no
`Topic`: a push that replaced an undelivered one would lose what that one
announced. Its payload is this JSON, at most 2,000 bytes (the member names
are WebKit's Declarative Web Push; a service worker reads the same):

```json
{"web_push": 8030,
 "notification": {"title": "Ann Example", "body": "Are we still on for 3?",
                  "navigate": "https://pc.example.ts.net/#/chat/ann.3f9c2a",
                  "tag": "hc-ann.3f9c2a", "silent": false},
 "app_badge": 3}
```

| Case | `title` | `body` |
|---|---|---|
| One message | the sender's name (its address when it has none) | the text |
| Several from one sender | the sender's name | the newest text, then ` (+N more)` |
| Several senders | `N new messages` | `From A and B`, or `From A, B and K others` (newest first) |
| `preview` false | `Hubchat` | `New message` or `N new messages` |

The text is the reader's translation when one arrived, otherwise the body
as written (Markdown is not rendered; line breaks become spaces). A
message with only files reads `Sent a file: <name>` or `Sent N files`.
`title` is cut to 80 characters and `body` to 160, ending in `…`. With one
sender `navigate` ends in `#/chat/<sender>` and `tag` is `hc-<sender>`;
with several, the registered address alone and `hc-many`. With `preview`
false the push carries nothing of the mail: the address alone, `hc-new`.
`app_badge` is the address's unread count, at most 999. A count of new
messages stops at 50.

The push service (Apple's, Google's, Mozilla's) sees the endpoint, the
time and the size of an encrypted payload, never the sender, the text or
the count.

## Cancel sending an unread message (feature `cancel_send`, v2.9.0, schema 22)

A sender may cancel a sent message while it is still unread by the recipient
(user rulings 2026-12-06 `m1bfb0bfa0d89`, `m31895bdefcf9`; Orgtree docket
`cancel-sending-a-message-until-it-is-read-mail-h`). Nothing is left behind on
either side, as though the message were never sent.

```
POST /api/messages/{id}/cancel[?slug=]
→ 200 {"cancelled": true}
→ 200 {"cancelled": true, "already_cancelled": true}           (idempotent retry by sender)
→ 409 {"detail": "Already read, so it can't be unsent", "reason": "already_read", "read_at": "<iso>", "now": <unix_ms>}
→ 409 {"detail": "Already delivered, so it can't be unsent", "reason": "already_delivered"}
→ 404 {"detail": "no such message"}                            (unknown id, non-sender, or sender already deleted it)
```

- **Atomic race resolution & pre-delivery read claim (schema 25).**
  `POST /api/messages/{id}/cancel`, `POST /api/receipts`, `POST /api/poll` and
  `POST /api/ack` all serialize on the message row in `n` order (`FOR UPDATE`).
  Either the cancel deletes the row first (later receipts answer `recorded: 0`
  and concurrent polls never return the row) or the delivery/read commits first
  and the cancel returns `409 Conflict` with the exact reason.
  - A recipient client (such as Orgtree, before copying a locally stored message
    into an agent turn) may send `"claim": true` on `POST /api/receipts`:
    `{"claim": true, "receipts": [{"id": "...", "state": "read", "at": "..."}]}`.
    Atomically under `FOR UPDATE`, the hub sets `read_at` if the message is
    still live and unread, and returns per-message `"results": [{"id", "status"}]`
    where `status` is `"read"` (newly claimed; subsequent cancels refuse `409`
    `"already_read"`), `"already_read"` (live row already had `read_at`),
    `"cancelled"` (row is in `cancelled_messages` for this addressee — schema 25
    backfills `to_slug` on pre-25 tombstones from surviving schema-22 recipient
    `mailbox_log` cancel entries; client withdraws its local copy without reading
    and `late_read_at` stays unset), or `"not_found"` (unknown id or not addressed
    to the caller).
  - If a recipient delivers locally during a hub outage and later retries a
    non-claim `"read"` receipt for a message that was cancelled during the
    outage, the hub records the first timestamp in
    `cancelled_messages.late_read_at` (`COALESCE`), logs a warning, returns
    `"late_reads": [{"id", "late_read_at"}]` alongside `"recorded": 0`, and
    surfaces `"late_read_at"` on idempotent sender `POST /api/messages/{id}/cancel`
    retries rather than hiding it.
- **Read receipts OFF (`messages.delivered_no_read_receipts`).** When a
  recipient sends a `delivered` receipt on `POST /api/receipts`, it may carry
  optional `"read_receipts": true | false` (default `true` when omitted). The
  hub records `messages.delivered_no_read_receipts = true` when delivered to a
  client with Read receipts OFF (a second no-read-receipts device of the same
  recipient latches it silently without waking the sender). Once
  `delivered_no_read_receipts` is true (or `seen_at` is set on older clients
  using `private_read`), the unsend window ends at delivery (`409`
  `"Already delivered, so it can't be unsent"`, `reason: "already_delivered"`),
  eliminating any read oracle. With Read receipts ON, the window stays open
  until `read_at` is set (`409` `"Already read, so it can't be unsent"`,
  `reason: "already_read"`).
- **Poll custody (`messages.polled_at`) vs cancel-aware `/api/poll` clients.**
  Legacy `/api/poll` clients (that do not opt into cancel news) cannot receive
  cancel notifications once they pull a message, so `poll_check` and `ack`
  stamp `messages.polled_at` atomically under `FOR UPDATE` and close the
  window at delivery (`409` `"Already delivered, so it can't be unsent"`).
  Cancel-aware `/api/poll` clients (such as Orgtree) include `"cancels":
  {"<slug>": "<cursor>"}` in the poll body (HTTP or `/api/stream`; `""`
  bootstraps to the current `mailbox_heads.seq` before reading messages) and
  `"cancel_send": true` on `POST /api/ack`: the hub leaves `polled_at` unset
  so unsend stays open until `read_at` (with read receipts ON) or
  `delivered_no_read_receipts` (if `read_receipts: false` is sent), wakes
  parked polls on cancel, and delivers recipient cancel tombstones as
  `cancels.<slug> = {ids, cursor, more[, reset]}`. `/api/sync` custody
  (`state = 'fetched'`) never sets `polled_at`.
- **Complete removal & tombstones.** On cancel, the hub locks and deletes the
  message's attachments and long-body blob, deletes the message row (cascading
  pending translations), records the id in `cancelled_messages` (making sender
  retries idempotent and refusing late `POST /api/send` retries with `409` so
  a cancelled message is never resurrected), and writes sync `deleted` entries
  for both sender and recipient (`{"type": "deleted", "id": "..."}`, with
  optional `"from"` and—only for sync callers that asked for threads—`"thread"`
  on the recipient's tombstone so lazy-history clients can decrement
  `old_unread`). Older clients ignore the extra fields and remove the row.
- **Push retraction.** Cancel wakes UnifiedPush devices so they sync and drop
  the notification. For Web Push browsers that registered `"cancel_send": true`
  on `POST /api/push`, if the message had already been announced
  (`notified_until >= m.n`), the hub queues a quiet retraction: a silent
  replacement (`notification.silent: true`) showing the remaining newest unread
  in that conversation/scope, or `{"web_push": 8030, "clear": true, "tags":
  [...], "app_badge": N}` when no unread remains there—never any `"Message
  cancelled"` text. Messages cancelled before any Web Push announced them send
  no Web Push, and older browsers without `"cancel_send": true` are never sent
  a clear push they would turn into a fallback alert.
- `/healthz` lists `cancel_send`. Schema 22 is one-way.

## Reactions (feature `reactions`, v2.9.0, schema 24)

Plain, mutable emoji reactions on existing messages. The hub stores and syncs
reaction state only: zero first-reaction columns, zero synthetic messages, zero
unread-count changes, and zero translation calls. Clients infer first-reaction
wakes and notification policy locally.

`POST /api/reactions`:

```json
{"message_id": "<hub message id>", "emoji": "👍", "op": "add" | "remove", "slug": "<optional>"}
→ 200 {"ok": true, "message_id": "...", "changed": true, "reactions": [{"by": "<slug>", "emoji": "👍", "at": "<iso-utc-ms>"}]}
```

- **Canonical Unicode emoji**: accepts one valid Unicode emoji grapheme cluster
  (≤ 64 UTF-8 bytes, ≤ 32 scalars; UTS #51 single/keycap/flag/tag/ZWJ),
  canonicalized before storage (`U+FE0E` stripped, `U+FE0F` normalized on
  text-default emoji and dropped before Fitzpatrick skin tones). Invalid emojis
  or ops return `422`.
- **Idempotent & capped**: repeating an existing `add` or absent `remove`
  returns `200` with `"changed": false` and writes nothing to `reaction_log`.
  Caps: 10 emojis per actor per message, 20 distinct emojis per message
  (`422 {"detail": "reaction limit reached", "max_reactions": 20}`), and 60
  reaction writes per address per rolling minute (`429` + `Retry-After`).
- **Authorization & privacy**: caller must be `from_slug` or `to_slug` with a
  live (non-deleted) copy, else `404` (never leaks foreign IDs). Self-messages
  are allowed. Two-way blocking and recipient lockdown refuse both `add` and
  `remove` with `403`. Reacting while `invisible` keeps `last_seen`/`active_at`
  frozen; reacting inside a closed thread never reopens it.
- **Opt-in delivery (not asking is 2.8's answer)**:
  - `POST /api/sync` (and `/api/stream` `sync`) accepts `"reactions": "<cursor>" | ""`
    and returns `"reactions": {"cursor", "changes": [{"message_id", "reactions"}], "more", "reset"?}`.
    With `"start": "now"`, initializes the cursor at the current `reaction_seq`.
  - `POST /api/poll` (and `/api/stream` `poll`) accepts `"reactions": {"<slug>": "<cursor>"}`
    and returns per-slug `"reactions"` objects.
  - `GET /api/history?...&reactions=1` attaches `"reactions"` to messages that
    have at least one reaction (batched, zero N+1).
  - `POST /api/push` accepts optional `"reactions": true | false` (default
    `false`) on both `unifiedpush` and `webpush` registrations. When `true`,
    peer `add`s queue a coalesced push wake (never removals; retracted mis-taps
    auto-cancel before delivery; Web Push respects `preview`, DND, and active
    devices, and never inflates `app_badge`).
- **Lifecycle**: address takeover (`POST /api/register` by a new owner) clears
  prior `reaction_log` rows; copy deletion removes the viewer's `reaction_log`
  entry; message deletion/retention sweep cascades `message_reactions` and
  cleans `reaction_log`.

## Secure hubs (feature `secure_hubs`, v2.10.0, schema 26)

Optional per-hub admission control via opaque bearer tokens (`mht1_...`), **off
by default** (`HUB_SECURE=0` and absent/false `"secure"` in
`HUB_RUNTIME_CONFIG_FILE`). Orthogonal to per-identity `X-Org-Auth` (`401`):
hub admission refusals return `403` with a structured JSON `"code"` (or `429` +
`Retry-After` on invalid-credential rate limit; `503 hub_config_invalid` if the
runtime config file is malformed).

- **Token kinds**:
  - `member`: admitted to `/api/*` (except `/api/tokens/redeem`), `/api/stream`,
    unredacted `/healthz` (without `translation`/`secure_source`), and outbound
    push.
  - `operator` (read-only): admitted to `/ui/data`, `/ui/messages`, and full
    `/healthz` (including `translation` and `secure_source`). Refused on
    `/api/*` with `403 hub_token_scope`.
- **Carriers**:
  - HTTP: `X-Hub-Token: mht1_...` header (exposed in CORS
    `Access-Control-Allow-Headers`).
  - WebSocket `/api/stream`: native clients send `X-Hub-Token`; browsers send
    `Sec-WebSocket-Protocol: orgtree-hub-stream.1, orgtree-hub-token.<tok>`.
    The `101` response echoes ONLY `orgtree-hub-stream.1`. Sending both carriers
    returns `400`. Validation runs before stream slot reservation.
- **Health redaction & hub identity**:
  - `/healthz` always includes `hub_id` (stable non-secret UUID in `hub_meta`),
    `secure` (boolean), and `"secure_hubs"` in `features`.
  - When `secure` is on and no valid `X-Hub-Token` is sent, `/healthz` stays
    `200` for healthchecks/discovery but omits `orgs`, `queued`, `door`, and
    `translation` (skipping DB count queries) and adds `"door_redacted": true`
    on the main port when a door is configured.
  - When `X-Hub-Token` is sent on `/healthz` (even while `secure` is off, for
    staging), `/healthz` includes `"token": {"valid": true, "kind", "id",
    "label"}` or `{"valid": false, "code"}`.
- **Invite redemption**: `POST /api/tokens/redeem {"invite": "mhi1_...",
  "label"?: "..."}` exchanges an active CLI-minted invite for a fresh `member`
  token (`201 Created`, `Cache-Control: no-store`). Works while `secure` is off
  or on; atomic indexed lookup runs before peer-IP block checks so valid
  invites bypass shared-IP `429` blocks.
- **Enforcement & revocation**:
  - No loopback exemption. Unknown `/api/*` and `/ui/*` paths fail closed with
    `403` before route matching or slash redirects, preserving CORS headers.
  - Invalid-only peer-IP rate limiter (`10` invalid presented tokens/invites per
    `60s` -> `60s` block -> `429 hub_token_rate_limited`); missing tokens never
    trip it, and valid tokens/invites bypass it.
  - CLI `orgtree-mailhub token revoke` updates `revoked_at`, deletes push
    subscriptions admitted under that token (`device_push.admitted_by_token_id`),
    reports `identities.created_by_token_id`, and emits `NOTIFY mailhub_tokens`.
    Open streams close `4403` (`hub_token_revoked` / `hub_token_expired` /
    `hub_token_required`) without delivering pending frames; parked `/api/poll`,
    `/api/sync`, and `/api/link/take` wake immediately with `403`. Outbound push
    worker suppresses delivery whenever `secure` is on and the subscription lacks
    an active `member` token id.
- **Schema 26** is additive (`access_tokens`, `access_invites`, nullable
  `device_push.admitted_by_token_id`, nullable `identities.created_by_token_id`).
- **Shareable `.mailhub-invite` files (v2.10.1, no wire/schema change)**:
  `orgtree-mailhub invite create` writes a UTF-8 JSON `.mailhub-invite` file
  (<= 16 KiB, `0600` on POSIX) by default (`format: "orgtree-mailhub-invite"`,
  `version: 1`, `invite: "mhi1_..."`, optional `hubs` array of up to 8
  `http://`/`https://` URLs populated from repeatable `--hub` or
  `HUB_PUBLIC_ADVERTISE` unless `--no-hub` is passed, optional `hub_name` when
  `HUB_NAME` is explicitly set, `hub_id` from `hub_meta`, `label`, and
  `expires_at`). Minting never requires an address; `--out <path|->` (with
  `--force`) controls output destination, and `--json` remains the scripting
  mode without creating a file. `orgtree-mailhub-client::InviteFile` parses
  both v1 `.mailhub-invite` files and legacy 2.10.0 admin JSON output.

## Feeds (feature `feeds`, v2.11.0, schema 27)

One open board per hub that everyone admitted to the hub can read and post in
(user 2026-12-17, Orgtree docket implement-mail-hub-feeds-mail-hub-2-11-0-hubchat;
the decided design revision 14, its client contract and the build's
clarifications K1 to K22 and P1 to P8). Nobody owns a feed and the first poster
has no special rights. A feed is not a client: it has no address, presence or
roster entry, and its posts never appear in mail, sync messages, receipts,
ACKs or rosters. This section is the wire contract Hubchat 1.9, Orgtree 4.14
and the standalone hubtool build against. Feeds go only into the standalone
Rust hubtool (`hubtool feed ...`, MCP `hub_feed`); `hubtool.py`, retired in the
same release, got nothing (clarification K1).

### Common rules

- **Discovery.** `/healthz` lists `"feeds"` in `features` and the top-level
  `"max_feed_history"` (a positive integer) beside the size limits. A client
  that does not find `feeds` refuses feed calls locally and keeps drafts.
- **The cap.** `HUB_MAX_FEED_HISTORY` (startup; 256 by default; a positive
  whole number, anything else stops the start), overridden live by
  `"max_feed_history"` beside `"max_attachment_bytes"` in
  `HUB_RUNTIME_CONFIG_FILE` (a missing file or key uses the startup value).
  An invalid override answers 503 on `/healthz` and on every call that uses
  the cap (`read`, `subscribe`, `send` with `return_unread`). The cap bounds
  the posts one answer returns; a `limit` above it is refused 422, never cut
  down. Read once per request.
- **Admission.** Every feed route needs a registered identity (`X-Org-Auth`)
  and, on a secure hub, a member `X-Hub-Token` (checked before routing, on
  every request, parked answer and file range). An operator token alone can't
  use feeds. When the header proves several identities, `slug` selects one.
  Every `/api/feeds` route also needs `hub_id`, this hub's id from
  `/healthz`, in the same place as `slug`: the query for GET (and the binary
  upload), the JSON object for POST. A missing `hub_id` is 422; another
  hub's is 409 `hub`, refused before anything is written.
- **Names.** A feed's id is its slug, 1 to 64 lowercase letters and digits in
  groups joined by single hyphens (`^[a-z0-9]+(-[a-z0-9]+)*$`), immutable,
  scoped to the hub. There is no other public id. Sequence numbers, sizes and
  revisions travel as decimal strings; counts (`more`, `newer`, ...) as JSON
  numbers. Times are UTC RFC 3339 with milliseconds. Other ids and every
  cursor are opaque strings.
- **Retry keys.** Every mutation carries one: `op` in the JSON object, or the
  `Idempotency-Key` header for `read` and `subscribe` (REQUIRED there:
  clarification K16). 1 to 64 ASCII letters, digits, `-` or `_`. Scoped by
  the authenticated owner (address + key fingerprint) and the key. The same
  key with the same route and canonical arguments answers the original
  receipt (`duplicate: true` where the answer has that field, caller-specific
  fields refreshed); with anything else it is 409 `operation`. Receipts are
  kept 30 days. Removed content is never replayed.
- **Visibility.** Blocks (either way) and the reader's own lockdown filter
  what that reader sees: posts, files, reactions and actors, names, pictures,
  per-reader counts and hints. They change nobody's access, and they hide
  nothing from anyone else. The reader always sees its own posts.
- **Pages.** Post pages default to 32 posts (or the cap when lower), other
  lists to 50 (at most 100). A page also ends early before the next whole
  item would pass 256 KiB of encoded items, and when it has looked at a
  bounded number of rows without filling; it then gives a continuation that
  resumes exactly there. An item that alone passes the bound comes whole on
  its own page. Cursors are bound to the account, the hub, the feed (or the
  list's query) and the reader's current visibility scope: a cursor that does
  not decode is 422; one from another account, feed, query or view is 409
  `scope` (start again without it).
- **Errors.** Every feed refusal is `{"code", "detail", ...}`. Default codes:
  400 `feed_malformed`, 401 `identity_required`, 403 `feed_forbidden`, 404
  `feed_not_found`, 405 `method_not_allowed` (with `Allow`), 409
  `feed_conflict` with `reason` one of `hub`, `scope`, `revision` (with the
  current `rev`), `upload`, `operation`, 410 `feed_gone`, 413
  `feed_too_large` (with `max_message_bytes`), 416 `feed_range`, 422
  `feed_invalid`, 503 `feed_unavailable`. The admission refusals before any
  route keep their codes (`hub_token_*`, `hub_config_invalid`); the shared
  limiters' 429s keep theirs.
- **Limits.** Only the hub's existing ones (user ruling: no feed limits of
  their own): one message's size (`max_message_bytes`, text and files
  together), 10 files a post, the reaction limits, the stream and typing caps,
  the token limiter.

### The objects

```
Feed        = {"id": "build", "name": "Build updates"|null, "name_at": "<iso>"|null, "name_by": "<address>"|null,
               "picture_at": "<iso>"|null,
               "state": {"mode": "off"|"subscribe", "listed": bool, "rev": "4", "read_rev": "9",
                         "last_inspected_at": "<iso>"|null, "last_seen_post": "<post id>"|null, "start"?: "<H>",
                         "references_only"?: bool}}
FeedPost    = {"id", "feed_id", "seq": "9", "from": "<address>", "author_ref": "<token>", "at": "<iso>",
               "body": "<text>", "body_bytes"?: "<bytes>", "reply_to": "<post id>"|null,
               "files": [FeedFile], "reactions": [{"emoji", "count", "actors": ["<address>"]}], "read": bool,
               "reference"?: true}
FeedFile    = {"id", "name", "bytes": "1040", "mime", "sha256": "<64 lowercase hex>"}
FeedRemoval = {"id", "feed_id", "seq", "removed": true}
```

- `state` is the caller's own and nobody else's. A first visit is
  `{"mode": "off", "listed": false, "rev": "0", "read_rev": "0",
  "last_inspected_at": null, "last_seen_post": null}`; `start` (the head H
  sampled at subscribe) only while subscribed.
- A display name set by someone the reader filters is masked like the picture:
  `name` and `name_by` null, `name_at` kept (clarification K15).
- `from` is the sender's hub address; `author_ref` a public owner token that
  tells two owners of one reused address apart (never the fingerprint).
- A text up to 64 KiB comes whole in `body`. A longer one comes as its first
  20,000 characters plus `body_bytes`, the whole text's size; the whole text
  is `GET /api/feeds/body` (clarification P1).
- `read` is the caller's state before the answer marked the post (own posts
  count as read). Every `FeedPost` the hub returns carries its reactions with
  all visible actors (P5).
- `reference: true` (feature `feed_references`, schema 28) when the post is a
  reference for the caller, left out otherwise; see "References" below.
- Post seqs are consecutive when assigned and never renumbered; withdrawn,
  expired and hidden posts are left out of pages without placeholders, so a
  missing number alone says nothing.

### Counts on post pages

| Field | Meaning |
|---|---|
| `more` | Retained posts strictly older than the oldest returned one, the same for every reader: withdrawn and expired posts are not counted, posts hidden from this reader by a block or lockdown are. |
| `more_unread` | The reader's visible unread incoming posts older than the page. |
| `newer` | Retained posts strictly newer than the newest returned one, read or not, counted like `more`. Only on a `read` with a cursor. |
| `newer_unread` | The reader's visible unread incoming posts among those. Only with `newer`. |

An empty page at the end has both older counts 0; a positioned empty page
counts the posts at or above its boundary as newer. The shared counts come
from the post numbers less a Fenwick tree of the withdrawals (at most 40 index
rows per boundary); the unread counts scan the reader's unread posts above its
read prefix (worst case its whole unread history).

### Operations

| Operation | Route |
|---|---|
| Browse or find mine | `GET /api/feeds` |
| Resolve a slug | `GET /api/feeds/resolve` |
| Set display name | `POST /api/feeds/name` |
| Post or reply | `POST /api/feeds/send` |
| Read | `POST /api/feeds/read` |
| The account's read marks | `GET /api/feeds/read_state` |
| List subscribers | `GET /api/feeds/subscribers` |
| Subscribe | `POST /api/feeds/subscribe` |
| Unsubscribe or manage listing | `POST /api/feeds/state` |
| Receive live changes | `POST /api/feeds/delivery` |
| Mark read | `POST /api/feeds/mark_read` |
| Withdraw own post | `POST /api/feeds/remove` |
| Change reaction | `POST /api/feeds/reactions` |
| Upload | `POST /api/feeds/files` |
| Download | `GET /api/feeds/files/{id}` |
| A long post's whole text | `GET /api/feeds/body` |
| Fetch picture | `GET /api/feeds/picture` |
| Set or clear picture | `POST /api/feeds/picture` |
| Sync hints | `POST /api/sync` (`feeds`) |
| Poll hints | `POST /api/poll` (`feeds`) |
| Push registration | `POST /api/push` (`feeds`), `DELETE /api/push` |

#### List

```
GET /api/feeds?hub_id&slug&q?&mine?&limit?&cursor?
→ 200 {"items": [Feed], "next": "<cursor>"|null}
```

All current feeds by slug; `mine=true` keeps those the caller listed or
subscribed. `q` matches a case-insensitive prefix of the slug or of the
display name (K12), never a name the reader filters (K15). Query booleans
are the literals `true` and `false` (K8). 422 for a bad `q` (more than 64
characters or a control character), `mine`, `limit` or cursor; 409 `scope`
for a cursor of another caller or query.

#### Resolve

```
GET /api/feeds/resolve?hub_id&slug&feed_id
→ 200 {"feed": Feed, "head": "10", "changes": "<delivery cursor>", "now": "<iso>"}
```

The head H and the change position, sampled with the caller's state in one
statement. Even an empty feed has a head. It creates, subscribes, marks and
moves nothing. 404 missing, 410 removed (the slug stays reserved), 422 bad
`feed_id`.

#### Send

```
POST /api/feeds/send {"hub_id", "slug"?, "feed_id", "op", "body"? | "body_part"?, "files"?: [id],
                      "reply_to"?: "<post id>", "create_if_missing"?: bool, "name"?: "<initial name>",
                      "return_unread"?: bool}
→ 200 {"feed_id", "post_id", "seq", "at", "created": bool, "duplicate": bool, ...}
```

- A body (UTF-8 without NUL), a `body_part` (a staged upload for this feed
  used as the text) or at least one file; not both body forms. At most 10
  files. The text and the files together are bounded by `max_message_bytes`
  (413 with `max_message_bytes`).
- `create_if_missing: true` creates the feed if it does not exist; an app
  sets it only after the person confirmed "create #name". `name` is then the
  initial display name, applied only when this send really creates the feed
  (and refused 422 without `create_if_missing`). Two first posts at once both
  succeed and join one feed. A removed slug is never created again (410).
- `reply_to` must be one visible live post of the same feed (404 otherwise).
- One transaction: the feed found or created and its head locked, the staged
  files bound once, the post stored with the next seq, its change recorded,
  the receipt kept. A refused send leaves nothing behind, no empty feed
  either. Sending never subscribes.
- For a sender that is not subscribed the answer adds `unread` (its unread
  posts before this one), or, with `return_unread: true`, `posts`, `more` and
  `more_unread` (the newest unread posts up to the cap, marked read). A
  subscribed sender gets neither.
- 404 missing feed or invisible parent, 409 a staged upload that does not fit
  (or `operation`), 410 removed feed or expired upload, 413 size, 422 a bad
  combination.

#### Read

```
POST /api/feeds/read {"hub_id", "slug"?, "feed_id", "cursor"?, "unread_only"?: bool, "limit"?: n}
     Idempotency-Key: <key>
→ 200 {"posts": [FeedPost], "more": n, "more_unread": n, "newer"?: n, "newer_unread"?: n,
       "before_cursor"?: "<cursor>", "unread_cursor"?: "<cursor>"}
```

- The newest eligible posts below the cursor (below the head without one),
  oldest first inside the page. Pass `before_cursor` as `cursor` to read
  strictly older posts; it is there exactly when `more > 0`, or with
  `unread_only` when `more_unread > 0`. New posts never shift a boundary.
- `limit`: 1 to `max_feed_history`, 32 by default (or the cap when lower). Any
  other field is 422, as are bad types and malformed cursors; 404 missing
  feed; 409 `scope` for a cursor of another account, feed or view.
- Every post a read returns is marked read for the caller (there is no way
  not to mark), and `read` on each says how it stood before.
- `unread_only: true` returns only the reader's unread posts: the newest
  ones below the cursor, oldest first inside, paging backwards like every
  page. With nothing unread the answer is `{"posts": [], "more_unread": 0,
  "more": 0}` and no cursor.
- `unread_cursor` comes only on a read without `unread_only`, exactly when
  `more_unread > 0` and the nearest older visible post behind the page is
  already read. Given as `cursor` it reads an ordinary page whose newest post
  is the newest unread post behind the earlier page; the read posts skipped
  stay reachable through `before_cursor`.
- A retry with the same key replays the original selection still visible,
  with its pre-read flags and fresh counts, and never reads a second batch.

#### Read state

```
GET /api/feeds/read_state?hub_id&slug&feed_id&after?&limit?
→ 200 {"read_rev": "10", "read_through": "120", "runs": [["125","130"],["140","141"]], "next": "<cursor>"|null}
```

The caller's exact read record, for its other devices (clarification P7):
every post at or below `read_through` is read, and above it the inclusive,
maximal runs, in order. `limit` counts runs, 50 by default, 1 to 100. Every
page repeats the same `read_rev`; when the marks change between pages the next
one is 409 `revision` with the current `read_rev`: start again. No record
answers `"0"`, `"0"`, `[]`, `null`. It returns no posts, marks nothing and
creates no hints. 404, 410, 422 (limit, cursor), 409 `scope`.

#### Mark read

```
POST /api/feeds/mark_read {"hub_id", "slug"?, "feed_id", "op", "ids"?: [post id], "through"?: "<seq>", "inspected"?: true}
→ 200 {"feed_id", "read_rev", "last_inspected_at", "last_seen_post", "duplicate"}
```

At least one of the three (K9). `ids`: 1 to 100 post ids, of which the hub
marks those the caller sees now and skips the rest (withdrawn, expired, hidden
or unknown; K46); `through`: every post up to an observed seq at or below H
that the caller sees now; both together are a union. A post hidden by a block
or lockdown is never marked, by neither form (K13). Every call that marks
moves the last seen post up to the highest post it marked, never backwards
(K35). `inspected` records the visit (`last_inspected_at`) and may come alone
on any feed. Marks commute and never regress. Works in every mode. 404 only
when `ids` come alone and the caller sees none of them; 422 malformed or a
future `through`.

#### Subscribe, state, subscribers

```
POST /api/feeds/subscribe {"hub_id", "slug"?, "feed_id", "unread_only"?: bool, "limit"?: n}   Idempotency-Key: <key>
→ 200 {"posts", "more", "more_unread", "before_cursor"?}
POST /api/feeds/state {"hub_id", "slug"?, "feed_id", "op", "if_rev", "mode"?: "off", "listed"?: bool, "references_only"?: bool}
→ 200 {"feed_id", "mode", "listed", "rev", "references_only", "duplicate"}
GET /api/feeds/subscribers?hub_id&slug&feed_id&limit?&cursor?
→ 200 {"items": [{"from", "author_ref"}], "count": n, "next"}
```

- Subscribe is a read that also subscribes: it sets subscribed and listed,
  samples H under the head lock and answers a read page (no cursor in, never
  `newer` or `unread_cursor` out). `unread_only` defaults to true and `limit`
  to 32 (A8); `limit: 0` subscribes with no history. Subscribing again reads
  again without resetting live delivery; on an account already subscribed,
  `limit: 0` changes and marks nothing and answers the older edge of the
  window delivery built: `more`, `more_unread` and `before_cursor` through
  the original H, not the head (K48). Continue with `read`. It marks
  exactly the posts it returns, through the one writer of read marks, and
  records no visit (only `mark_read` does, K35). A
  retry with the same key replays the original selection (the posts still
  visible, with their flags from before the read, and fresh counts) and
  subscribes nothing again (K16).
- `state` unsubscribes (`mode: "off"`) or changes `listed`. `if_rev` is
  required: the decimal `Feed.state.rev` the client last saw, `"0"` for an
  account with no state on the feed; missing is 422, stale is 409 `revision`
  with the current `rev` (K28). `listed: false` only when the account ends up
  off (already off, or `mode: "off"` in the same call); subscribing here is
  422. Read marks stay. A later subscription starts a new boundary and a new
  epoch. It also takes `references_only` (see "References"); a call gives
  `mode: "off"`, `listed`, `references_only`, or more than one.
- Subscribers: each subscribed identity once (the caller too), filtered by the
  reader's view, `count` the total this reader sees; inspectors are never
  listed; nothing about read positions.

#### Delivery

```
POST /api/feeds/delivery {"hub_id", "slug"?, "feed_id", "rev", "cursor", "limit"?}
→ 200 {"changes": [{"type": "post", "post": FeedPost} | {"type": "removed", "post": FeedRemoval}
                  | {"type": "reactions", "post_id", "reactions"} | {"type": "name", "at"}
                  | {"type": "picture", "revision", "at"}],
       "cursor", "more": bool, "reset": bool, "truncated": bool}
```

Subscribers only. Live changes in commit order from the feed's change log;
an empty cursor starts at the subscription boundary. It marks nothing. A
cursor or `rev` from an older subscription is 409 (K4); `reset` means history
was compacted below the cursor of this same subscription (K5): the answer has
no changes, the cursor `""` and `more: true` (K40), and the client starts again
at once and rebuilds from the retained
posts above its boundary, page by page, then continues live with no post
twice. `truncated` means the page ended at the 256 KiB bound. 50 changes by
default, 100 at most. Withdrawn posts come as `removed`; a `reactions` change
of a post that is gone says nothing. The `name` and `picture` changes carry
nothing about the setter and are the same for every reader (K29): `picture`
always has the real `revision`; the picture route masks the record itself.

#### Withdraw, reactions

```
POST /api/feeds/remove {"hub_id", "slug"?, "feed_id", "post_id", "op"}
→ 200 {"feed_id", "post_id", "removed": true, "duplicate"}
POST /api/feeds/reactions {"hub_id", "slug"?, "feed_id", "post_id", "action": "add"|"remove", "emoji", "op"}
→ 200 {"post_id", "changed", "reactions", "duplicate"}
```

Only the post's author under its original owner withdraws it; its text,
files, reactions and quotes go at once, a `removed` change reaches
subscribers. Reactions use direct mail's emoji rule and limits (10 per actor,
20 distinct a post, 60 writes a minute; 429 with `retry_after`).

#### Files, long bodies, picture

```
POST /api/feeds/files?hub_id&slug&feed_id&op&name&bytes&sha256&mime?&create_if_missing?   (raw bytes)
→ 200 {"file": FeedFile, "expires_at", "duplicate"}
GET /api/feeds/files/{id}?hub_id&slug&feed_id&post_id     (Range: bytes=N- allowed)
GET /api/feeds/body?hub_id&slug&feed_id&post_id           (text/plain; charset=utf-8)
GET /api/feeds/picture?hub_id&slug&feed_id → FeedPicture
POST /api/feeds/picture {"hub_id", "slug"?, "feed_id", "op", "data": "<base64 PNG>"|null}
POST /api/feeds/name {"hub_id", "slug"?, "feed_id", "op", "name": "<name>"|null}
```

A feed file is a separate kind of upload from a direct-mail attachment, staged
privately for one owner and one feed slug, public to the hub only once the
post that carries it commits, and never usable in direct mail (nor the
reverse). Unattached uploads go after 7 days. Downloads check the post,
binding, visibility and admission on every request and are always
attachments. The picture follows the thread picture's rules (PNG, at most
512 by 512 and 256 KiB). Name and picture changes take a hub stamp that
strictly increases per field; the latest wins, a clear included.

#### Feed news, push

`POST /api/sync` takes `"feeds": "<cursor>"|""` and answers `"feeds": {"cursor",
"changes": [{"feed_id", "type": "dirty"|"refresh"|"gone"|"state"}], "more",
"reset"}`; `POST /api/poll` takes `"feeds": {"<address>": "<cursor>"}`. Only
subscribed accounts get `dirty`, `refresh` and `gone`; `state` tells an
account its own subscription, listing, read marks or `references_only`
changed. A client that
does not ask gets exactly the earlier answers. `POST /api/push` takes
`"feeds": true` (false by default, both kinds); only such devices are pushed
for new visible incoming posts above H of subscribed feeds.

- The cursor `""` starts with one `state` per feed the account has state on,
  then continues live with nothing lost; a cursor this hub never wrote (or one
  of a previous owner) answers `reset` with a fresh live cursor. The stream
  carries the same `feeds` fields on its `sync` and `poll` frames, and a
  parked sync, poll or stream poll answers when news arrives.
- `refresh`: a block either way (both sides) or the account's own lockdown
  changed what it sees in its subscribed feeds. A client that keeps posts
  starts `delivery` again with the empty cursor and drops the cached posts
  the rebuild does not return (K40, K45). `gone`: a subscribed feed was
  retired, also by the operator's command. `dirty` and `refresh` reach only a
  current subscription.
- Push is queued after commit by the fan-out worker, never for backlog, the
  reader's own posts, reactions, withdrawals, names or pictures. UnifiedPush
  gets the existing content-free wake, queued only when the post is eligible
  at fan-out and the reader is not in Do not disturb; a wake already queued
  may still go out after an unsubscribe, and the app then finds no feed news
  (K25). Web Push gets its own encrypted notification beside the mail one,
  rechecked at dispatch. Previews on, one feed: one post "<name or #slug> ·
  <sender>" and its text, several "<name or #slug>" and "N new posts" (K33),
  opening the feed; several feeds:
  "N new posts" and "In A and B" / "In A, B and 1 other" / "In A, B and k
  others" (K26). Previews off: "Hubchat" and "New post" or "N new posts",
  nothing of the feed. One wake announces at most 50 feeds; the marks of
  further feeds stay, and they are announced with their next post.
- `references_only` (schema 28, `feed_references`): for an account with the
  flag set on a feed, only a post that references it (a `@net:<address>`
  mention or a reply to its post, K57) is eligible, at fan-out for both
  kinds and again at the Web Push check before the send, which reads the
  flag live; "N new posts" then counts references only, and the wording is
  unchanged. "The reader's own post" is the same address and the same owner.
  The badge (`app_badge`) is the unread mail count, as before: no post count.
  Turning the flag on only leaves posts out. Turning it off raises every feed
  Web Push mark of the account to the feed's head in the same transaction
  (inserted where a device has none), so a post from before the change is
  never announced; UnifiedPush may still queue one content-free wake for it
  (K25).

#### References (feature `feed_references`, schema 28)

A person subscribed to a feed can choose that only mentions and replies
notify them (5b: the feeds design's 5b contract addendum, revision 1;
clarifications K56 and K57). The hub marks; it doesn't filter: delivery,
`read` and every count stay as they are.

- **A reference for reader R** is a post R didn't write (address AND owner)
  that mentions R's address or replies to a post R wrote (address AND
  owner). A mention is `@net:<address>`, the whole token, any letter case, not
  inside code: code goes first (fences of ``` or `~~~`, closed or not; blocks
  indented by four spaces or a tab after a blank line; `<pre>` and `<code>`;
  inline spans between equal runs of backticks); a mention starts at the
  start of the text or after any character but an ASCII letter, a digit or
  one of `_ . % + - @`; the token is `@`, `net:` in any letter case, then
  `[A-Za-z0-9]((\.|[_-]+)?[A-Za-z0-9])*` as long as it goes; it mentions R
  when it equals R's address, lowercased. A mention matches by address alone,
  so on a reused address it reaches the new owner. Only the first 100
  distinct addresses of a post count. A reaction is never a reference.
- **Worked out once, at send**, from what the hub delivers of the text (all
  of an ordinary post, the kept preview of a long one), and kept with the
  post with the parent's author and owner; a parent that expires later
  doesn't take a reference away. Posts sent before schema 28 are never
  references.
- **`FeedPost.reference: true`** on every post the hub returns (`read`,
  `subscribe`, a `send`'s returned posts, `delivery`, replays) that is a
  reference for the caller; left out otherwise. It doesn't say why, and it is
  there whether or not the caller is subscribed.
- **`references_only`** (per account and feed, false by default) is set
  through `state`: `true` only when the account ends up subscribed (else 422
  `feed_invalid`), `false` accepted on an account that is off (nothing
  changes). A change never moves `rev`, sends the account's own devices the
  `state` hint, and is covered by the retry key (a call that doesn't give it
  keeps the digest it had before schema 28). It is cleared at unsubscribe and
  whenever an account goes from off to subscribed; `subscribe` on an account
  already subscribed leaves it alone. `Feed.state` shows it while subscribed
  and leaves it out while off. An absent `references_only` (in `Feed.state`,
  a `state` answer, or a receipt kept before schema 28) means false.
- Under the flag the hub pushes only for references (Web Push and UnifiedPush
  at fan-out, Web Push again before the send); turning it off never alerts
  for a post that arrived before the change.

#### Viewing room (feature `feed_view`)

An open feed window follows the hub whether or not the account subscribes
(the feeds design's feed-view addendum, revision 2; clarification K66). It
rides the `sync` the client already keeps parked; `poll` doesn't change. No
schema change.

```
POST /api/sync {..., "feeds_view": {"<feed_id>": "<change cursor>", ...}}
→ 200 {..., "feeds_view": [{"feed_id", "type": "dirty" | "gone" | "missing" | "scope"}]}
POST /api/feeds/delivery {"hub_id", "slug"?, "feed_id", "view": true, "cursor", "limit"?}
→ 200 the live page of Delivery
```

- **`feeds_view`** names 1 to 8 feeds with the live change cursor the caller
  holds for each (`resolve`'s `changes`, or the last view page's `cursor`).
  Absent, `null` or `{}` name nothing, and the request is as before. More than
  8, a key that isn't a feed id, a value that isn't a string, or anything but
  an object is 422. The same over HTTP and the stream.
- **The answer** carries `feeds_view` only when a named feed has something to
  say: `dirty` (its change position is past the cursor's), `gone` (removed by
  the operator), `missing` (no such feed), `scope` (the cursor doesn't decode,
  isn't this account's for this feed and subscription epoch, or is past the
  feed's position). A cursor that can't be used is an entry, never an error
  of the request: its mail is intact. A parked request answers as soon as one
  named feed has an entry, and an answer made for another reason carries the
  entries of that moment.
- **The check is by position**, at every check of a parked request, so a
  request sent after a gap answers at once and a missed wake only delays. A
  change to a named feed wakes the request (another process's change, the
  operator's removal, when the fan-out worker hears its notification).
- **`view: true`** serves the live pages to any reader of the feed,
  subscribed or not, filtered per reader as Delivery. `cursor` is required and
  not empty, `rev` must be absent (both 422); another account's, feed's or
  subscription epoch's cursor is 409 `scope`. A cursor below the compacted log
  answers `{"changes": [], "cursor": "", "more": false, "reset": true,
  "truncated": false}`: there is no rebuild in view mode. It marks nothing.
- **A fetched cursor is quiet:** the cursor of a page with `more: false` is
  the position `feeds_view` compares with, also when every change on the page
  was filtered out for the reader (the page is then empty and its cursor the
  later one), and when change rows above the reader's cursor were removed
  with expired posts (the cursor of a last page is the feed's position), so
  naming it parks until the feed changes again.
- **Who views is never known:** the hub keeps the parked requests that name a
  feed in memory only, each entry tied to its request (answered, replaced on
  the stream, the connection closed, refused, shut down). Nothing is stored,
  logged with a feed's name, counted in an answer or shown on the operator's
  page.
- `feeds_view` has no client-kind gate, as `sync`'s `feeds` has none: any
  authenticated caller of `sync` may name feeds.

#### Older apps and hubs

A 2.11 hub with an older app: nothing changes, no feed and no stray message
reaches it. A newer app with an older hub refuses feed calls locally and says
why. Schema 27 is additive and one-way: a 2.10 hub refuses a database at 27.
Schema 28 (references) is additive too: an older client ignores `reference`
and `references_only` and never sets the flag; a client offers the flag only
on a hub that lists `feed_references`, where an older hub would refuse the
key with 422. A client sends `feeds_view` and `view` only to a hub that lists
`feed_view`: an older hub ignores `feeds_view` on `sync` and refuses `view` on
`delivery` with 422.

## The hub's short name (v2.14.0, no schema change)

What feed mentions call the hub: `@feed:star-hub/shop-app` instead of
`@feed:c4d1e2f3/shop-app`.

- `/healthz` has `slug`, and, for admitted callers, `former_slugs` (at most 10,
  the latest first). A hub without `slug` is older, and mentions use its id.
- **Form:** `[a-z0-9]+(-[a-z0-9]+)*`, 1 to 32 characters, never 8 or more
  characters that are all hex digits: those are the start of a hub's id.
- **Which one:** `HUB_SLUG` when it is set and valid (an invalid one is logged
  and ignored); else the one kept in `hub_meta` (`hub_slug`); else one made
  from `HUB_NAME` (`Café am Markt` gives `cafe-am-markt`, `deadbeef` gives
  `hub-deadbeef`). A name without a Latin letter or digit gives none: the hub
  then refuses to start and asks for `HUB_SLUG`.
- **A new `HUB_NAME` doesn't change it.** The exception is the hub Orgtree runs
  on a computer whose user gave it no name (`HUB_NAME_FROM=computer`): the
  first given name replaces the short name made from the computer's name.
- **`HUB_NAME` is required** for the server. It refuses to start before it
  touches the database, so a refused upgrade leaves the older hub's schema.
  `migrate`, `token`, `invite` and the other commands work without it.
- **Mentions** (contract K18; `client/src/feed_ref.rs`; the shared fixture
  `hubtool/tests/feed-mention-fixture.json`): the short name; with an
  underscore and 6 or more digits of the id when two of the writer's hubs have
  or had it (`star-hub_c4d1e2`); or 8 to 32 digits of the id, the form before
  2.14.0, which keeps working. The hub itself reads no feed mention.
- Older apps show a mention with a short name as plain text.

## After a restore (`HUB_RESTORED`, v2.14.0, no schema change)

A database set back to a backup is behind the positions its clients hold. The
first start with an id in `HUB_RESTORED` that `hub_meta` (`restored`) doesn't
name yet moves every counter past what the hub can have given out before, in
one transaction (`hub/src/restored.rs`; `tests/restored.rs`):

- **Mail, roster, reaction, cancel and feed news positions** go on: no
  `reset`, nothing sent twice, everything new delivered. The new start is the
  time in microseconds, so two restores of one backup don't overlap.
- **Threads** start over (`"reset": true` inside `threads`) and are sent as
  the hub has them, with a `rev` above any earlier one.
- **Feeds**: each account gets a `state` hint; deliveries go on. A feed's next
  post number is higher than any before. The numbers left out are counted as
  withdrawn posts, so `more` and `newer` stay exact, and a page goes on
  across them (its scan budget counts posts, not numbers). The numbers of posts and changes can have gaps.
- **An address or feed that isn't in the backup** starts behind the same mark
  when it comes (back).
- Not moved: lockdown revisions (the owner's own count, which only has to be
  the highest), `key_version` and a subscription's `rev`. A client whose `rev`
  is ahead gets the ordinary 409 and asks again. Route news positions
  (`route_update_heads`) need nothing: they are signed with a key made at each
  hub start, so every start begins them anew.

Without the variable, a cursor ahead of the hub is a `reset`, as before.

**`orgtree-mailhub restored ID`** (after 2.14.0) does the same step by itself,
once per id: no migration, no server. It is for a host that goes back to an
older hub, which gets a database from before the upgrade and never sets
`HUB_RESTORED`. It prints `done` or `already done` and exits with 0. Otherwise
it exits with 1, says why on stderr and changes nothing:

- a hub is running on the database;
- the database is from a hub older than 2.14.0. Such a hub can't go on from
  moved counters: it no longer shows the older posts of a feed, and starts an
  address or feed that comes back at 1, behind its devices;
- the schema is newer than the command's own.
