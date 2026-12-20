# Direct message routing v1

This specification defines an optional extension to [v2](v2.md) for main and
named-thread mail. The reference planner and vectors ship first. Their presence
does **not** advertise or activate a feature. Feeds, linking, contacts, host
selection for thread management, and a legacy send retain their existing scope.

## 1. Negotiate on existing connections

Use `GET /healthz` on the configured connection. Its `features` array may
advertise independent strings `device_routes_v1` (private observations),
`message_copies_v1` (verified envelope and idempotent copy),
`route_facts_v1` (acceptance and reconciliation), and `push_ids_v1`
(per-registration assignments including reactions and alert cleanup).
The client freezes its local view and POSTs directly to each selected hub.
No send-time discovery round trip, redirect, hub relay or shared account
credential. Keep every existing hub token, account, visibility, block,
lockdown, ownership, quota and thread check. A feature flag grants no access.
When the server lacks a flag omit the corresponding extension. Discard cached
observations on downgrade. If an optional sync request is rejected, resume
the ordinary version from unchanged mail cursors. Never downgrade an
ambiguous send into another send.

A hub key is its verified `hub_id` UUID. Track continuity across endpoint
aliases, ownership and key changes. A legacy connection without proof uses
a distinct local key and only one route. The owner in this extension is
the existing opaque `picture_owner` (address plus full fingerprint provenance,
64 lowercase hex characters). Never match by suffix or export a credential
fingerprint. Use only integer milliseconds in the safe JSON integer range,
UTC day numbers since 1970 for epochs, and unpadded base64url for opaque
binary values unless otherwise specified. Generations are positive decimal
u64 strings without leading zeroes. Ignore unknown optional response fields.

## 2. Private background exchange

These are additive JSON members of authenticated `POST /api/sync`, also
used inside the existing sync stream frame. On `POST /api/poll` and its
stream equivalent each of these members is instead a map from an authenticated
slug in that request to its value. Responses use the same per-slug wrapping.
Never share a viewer section with a different principal in the same batch.

```json
{
  "receiver_dedup_v1": true,
  "routes": {"advertise":"AAECAwQFBgcICQoLDA0ODw","generation":"7","want":true,"epoch":42},
  "push_dedup": {"want":true,"epoch":42}
}
```

* Gate receiver and route fields on `device_routes_v1`. Support the receiver
  field even without routes. Advertise it only after installing reconciliation
  of both inbox and sent echoes, including replay, alerts, mailbox wakes and
  per-copy acknowledgement. No version, User-Agent, presence or unrelated
  feature implies this property. A routing advertisement requires it.
* `advertise` and `generation` are paired. Generate an independent random
  16-byte nonce per installation and local account, shared across the
  account's hubs, never per tab or agent. Never use hardware or account
  credentials. Elect one tab. Exclude from backups, portable export, linking
  and logs. Replace on logout, reset or account replacement. Persist increasing
  generations for new connections. Key live leases by hub, current owner
  and nonce hash. Authenticate each renewal. Only the current generation
  and latest request handle can change or end its lease. Reject stale frames.
* Bound parked participating requests to 25 s. A successful authenticated
  receive renews 90 s. On disconnect cap remaining live time at 10 s.
  Explicit offline or suspension ends live evidence. Drop live leases on
  restart. Bind valid push registration privately to the installation on this
  hub. A valid registration plus successful authenticated sync here within
  **24 hours** also counts the same alias once, including suspended Android.
  Neither registration nor provider acceptance renews that deadline. Clear on
  logout, revocation, expiry, removal, disabling push, owner change or permanent
  push failure (including 404/410). Treat temporary failure as uncertain until
  fresh authenticated confirmation. Revalidate after restart. Never infer an
  online indicator, read receipt or delivery from route evidence.
* `want:true` requests observations. Add optional `rev` from the last complete
  snapshot, or `next` from the previous page to resume. Cursors are opaque
  and scoped to hub, section, viewer, epoch and policy generation. Request
  `push_dedup` independently under `push_ids_v1`. Use a common epoch from
  median elapsed-time-adjusted health `now` samples. Allow an adjacent day
  only within 15 minutes of that shared midnight. On mismatch return
  `{"error":"epoch_skew","now":3628800000}` only in the affected section.
  Refresh in background and switch the entire view together.
* Wire limits apply to the encoded request with its full envelope, authentication
  and cursors. Split batched poll by bytes, at most 256 KiB over HTTP or
  min(64 KiB, advertised frame maximum) on stream. Repack on fallback. Defer
  optional fields or use HTTP if one entry cannot fit. Never truncate secrets
  or drop an identity.

Example response fragments (symbolic owners, aliases, revisions and selectors).

```json
{
  "routes":{"epoch":42,"rev":"r7","reset":true,"next":null,"peers":[
    {"address":"alex.123456","owner":"R","devices":[{"alias":"a","ttl_ms":54000}],
     "legacy_present":true,"all_duplicate_safe":false,"ttl_ms":54000}
  ]},
  "push_dedup":{"epoch":42,"rev":"p9","reset":true,"next":null,"peers":[
    {"address":"alex.123456","owner":"R","entries":[{"group":"g","selector":"s"}],"ttl_ms":54000}
  ]}
}
```

Include the viewer's own row for sender echoes and reaction assignments.
A reset replaces the section. A delta uses `reset:false`, `base` matching the
prior revision, whole replacement peers and `removed` owner tokens. A timeout
may include `renew:[{"owner":"R","ttl_ms":50000}]` for an unchanged row,
refreshing its contents only for a TTL valid for **all** its entries. No
implicit renewal on silence. Membership, authorization, expiry and policy
changes wake a parked request. Renewals alone need no immediate wake. Send
at most 100 aliases per peer per hub. Budget 64 KiB combined serialized
extension per response across all callers, round-robin continuations.
A non-null `next` continues the same revision. Do not install partial pages.
Keep an unexpired previous view while paging unless invalidated. Gaps,
overflow, missing sections or wrong scope require reset and unknown coverage.
Expire locally by monotonic deadline, subtracting conservative transport age
from each TTL (at most 90 s and never beyond underlying evidence). Refresh
the remaining set at the earliest deadline. Invalidate on disconnect, token
loss, stale generation, ownership or policy change and sign-out.

Conceal Invisible and offline activity identically. Filter per viewer before
returning any alias or compatibility flag. Keep `legacy_present` for visible
live non-advertising sessions only. `all_duplicate_safe` requires explicit
positive evidence per session in its current generation. No peer device names,
raw IDs, registration times, nonce, push keys, network addresses or sleep
status. Store observations in memory only, never log them or put them in
prompts or the public roster.

For the following hashes, frame each argument with a four-byte unsigned
big-endian byte length, including the domain. Encode strings as UTF-8, the
epoch as ASCII decimal without padding. Use the first 16 digest bytes.

* `alias` = HMAC-SHA-256 keyed by decoded nonce over framed
  ("mailhub/routes/v1", owner, viewer owner, epoch).
* `group` = SHA-256 over framed ("mailhub/webpush/v1", owner, viewer owner,
  epoch, decoded public p256dh bytes). Use all valid browser registrations
  for authorized contacts and self, even when closed for weeks or Invisible.
  Do not reveal activity. Each opaque random 16-byte selector is bound to
  the local hub, viewer, owner, group and registration generation. Expire
  with its snapshot or earlier invalidation. Browser overlap **never** counts
  as evidence for adding a route.

## 3. Selection and portable tests

Use [routing-v1.json](routing-v1.json) and
`mailhub_client::routing::Planner`. The vectors use symbolic keys, not real
identities. Each test provides `routes`, an optional priority hub and an
expected plan. Supply the suite's `epoch` and `now_ms`. Each route has a
stable `hub`, an `endpoint` defaulting to that key, `devices` (array of
aliases or null for unknown), and optional fields with these fixture defaults.

| Field | Default | Meaning |
| --- | --- | --- |
| epoch, expires | 42, 101 | Common day and monotonic expiry in milliseconds, exclusive |
| eligible | true | May carry this exact message |
| quoted, recent | false | Exact quoted origin and recent ingress in this conversation |
| rank | 0 | App preference, lower first |
| single_only | false | Cannot enforce copy, owner, outcome or browser push rules |
| unsafe_to, unsafe_from | false | Possible unsafe session for recipient or sender respectively |

Production requires affirmative evidence for safe defaults. Unknown session
safety counts as unsafe for that party. Missing capability, missing owner
proof or untrusted incarnation permits at most ordinary single-route use.
Never send to a **changed** owner. Only supply connected, enabled, authenticated
paths authorized for this owner pair. Normalize all endpoint aliases using
one current hub observation and safety classification. For alias disagreement
invalidate the observation until reconciled. Set eligible false on transfer
pin mismatch, missing original thread holder or changed incarnation, unavailable
uploads, size, policy or admission constraints. Never create or switch a thread
to fit the plan. Only compare verified equivalent incarnations. Application
rank uses configured order or online, last route and stable URL. A quoted
origin wins a tie, then recent ingress, then rank, stable hub key and immutable
endpoint key (bytewise UTF-8 order). Retain the best eligible endpoint per hub.

1. Expired, missing or different-day observations contribute no aliases and
   set `unknown`. Let D be the union of fresh observations before eligibility
   and R the union after. Report sorted `uncovered` = D minus selected coverage.
2. No eligible route gives `queued`. Empty R gives `store` on the eligible
   priority or first ranked route. Never broadcast on missing evidence.
3. If eligible priority covers any of R, require it. For `cover`, choose
   the **fewest** additional hubs covering the remainder. Break ties by the
   lexicographically first ranked list. A singleton is compatible. For multiple
   hubs reject single_only members or more than one unsafe hub for either
   party. Check alternative combinations before falling back. Never infer
   duplicate safety from old v2 fields. An unknown browser registration alone
   is not a live session. Results are in rank order, independent of input order.
4. When no compatible constrained cover exists, use `limited`. Prefer one
   hub covering all of R, then a priority reaching any of R, then the first
   ranked route reaching any. Disclose the limitation. Never add this fallback
   to a send already in flight.
5. Use a frozen generation in a worker. Slice at most 50,000 search nodes
   per step. After 1,000,000 without proof retain the queued intention,
   expose `solver_capped` and continue at lower priority. No greedy dispatch.
   Invalidate and replan on policy, connection, generation or expiry changes.
   Recheck eligibility before committing the plan. Durable outboxes store
   obligations and hub identities, never the observations or search frontier.

## 4. Send the same logical message

Use the existing authenticated `POST /api/send` or `POST /api/threads/send`
and add this `copy` member for a negotiated copy. A plan generation is owned
by the originating installation. Reserve all targets before dispatch. Use
the existing client-supplied `id` and original `sent_at` (both required here)
and one immutable logical envelope across attempts. The following is symbolic.

```json
{"copy":{"v":1,"from_owner":"S","to_owner":"R","conversation":"main",
 "content_digest":"digest","generation":"1","intended_legs":2,
 "push_selectors":{"to":["selector-on-this-hub"],"from":[]}}}
```

`conversation` is `main` or `thread:` plus a stable opaque logical
incarnation shared across verified holders. A thread send also requires the
hub's actual current `thread_ref`. Continue to use `messages.thread_n` for
membership. Neither opaque main `thread_id`, logical token nor name is
authority. `intended_legs` is the positive number of planned destinations,
including prior attempts in the plan. Never shrink it to one on retry.
Stage the body and files independently on each hub. Use the same logical
reply ID and immutable quote metadata. Local reply resolution is optional.
Neither upload nor selection proves acceptance.

### Immutable content

Construct a JSON array in the following order.

```text
["mailhub/content/v1", from_owner, to_owner, conversation, id, kind,
 sent_at, thread_id, reply_to, meta, body_sha256, [[name, bytes, sha256], ...]]
```

Use null for absent optional kind, opaque main thread_id, reply_to or meta.
On named threads the opaque thread_id slot is null. Use the original string
for sent_at, body UTF-8 bytes (empty if absent) or full uploaded body bytes,
and file bytes at finalization. No preview, translation, re-encoding, remote
locator or received time. All SHA-256 values including the digest over the
UTF-8 encoded array are 64 lowercase hex. Canonical v1 JSON has no spaces
outside strings. Sort object keys by UTF-8 bytes recursively, preserving all
meta keys and array order. Reject duplicate keys. Encode strings literally
without normalization, escaping only quote and backslash with a backslash,
and controls U+0000..001F as lowercase six-byte unicode escapes. Keep v2
validation, including its NUL refusal. Only safe integers within ±(2^53−1)
are supported in v1 canonical input. Encode as minimal decimal, zero as 0.
Use ordinary single-route v2 before planning if metadata cannot be represented
losslessly. Include question options, answers, fallback text and quotes.
See [wire examples](routing-wire-v1.json) for known byte sequences and hashes.

Record SHA-256 and size of every completed upload, including body parts.
Bind handles to their owner. Verify all contents before acceptance, using
actual bytes for any missing legacy hashes. Under the existing send locks
verify current owners, thread incarnation and all admission checks. A retry
of the same accepted ID and matching immutable content returns the original
outcome without binding new uploads or promoting new push origins. Refuse
conflicting ID reuse, incarnation or owner changes with HTTP 409 and code
`copy_conflict`, `thread_changed` or `owner_changed`. A malformed extension,
unsupported v, invalid count or digest mismatch gives HTTP 422
`invalid_copy`. Return normal v2 `detail` with the code. Preserve existing
auth, token, block and lockdown errors. A cancelled ID cannot be resurrected.

### Push selection

For each role independently group **only selected hubs'** complete, current,
same-epoch browser observations by group. Give each group to its highest
ranked eligible member. Pass that member's selectors only on its copy.
`to` covers mail and reactions to recipient, `from` only reactions to sender.
For multiple legs require both arrays. Empty means suppress for this role.
A stale or invalid selector suppresses its own assignment without rejecting
mail. Check viewer, owner, registration generation and hub on acceptance.
Never transfer assignments on ambiguous failure. Only definite non-acceptance
with current matching group evidence permits reassignment. Retry unchanged
or omit expired selectors after acceptance under the saved assignment.
Ordinary single-route sends keep local push behavior.

Persist eligibility and suppression by ID, party and registration generation.
Apply before enqueue and before LIMIT in every backlog, reaction, retry and
summary query. Reactions use an idempotent logical event ID. Maintain an
exact ledger of provider-accepted IDs, registrations and opaque non-reused
batch tags. Cancellation can clean up only the actual announced membership,
never by high-water mark. Reconcile cleanup on private sync without a silent
Web Push. Retain the existing 2,000-byte encoded payload cap, visible-only
push and no hub-local badge for multi-hub profiles. Keep the ledger out of
browser payloads. Native wakeups lead to local sync and one logical alert.

## 5. Acceptance, provenance and settlement

A successful POST keeps v2 `id`, `received_at` and `duplicate`. Add a
`route_facts` member to the response and authorized message history, sync,
poll and stream envelopes. For example, with symbolic values:

```json
{"route_facts":{"generation":"1","settled":false,"facts":[
 {"hub_id":"UUID","name":"Public","id":"m1","from_owner":"S",
  "to_owner":"R","content_digest":"digest","accepted_at":"2026-12-20T00:00:00Z",
  "key_version":"1","signature":"base64url"}
]}}
```

Persist each hub's original fact in the acceptance transaction. Sanitize its
public display name to at most 128 UTF-8 bytes without control characters,
local URLs or private labels. Keep original accepted time and name on retry,
rename or removal from local configuration. Sign the canonical array
`["mailhub/fact/v1",hub_id,name,id,from_owner,to_owner,content_digest,accepted_at,key_version]`
using Ed25519. Store keypair with the instance, rotate to a strictly newer
version with old-key endorsement and retain verification keys. Expose
`route_key:{version,public_key}` on trusted health (32 raw public bytes,
base64url). Pin UUID and key against local configuration. A clone requires
new identity. Suspend attribution and alias merging on unexpected changes
pending operator confirmation. A reported fact alone gives no network or
authorization rights. Label unverified public names as reported by sender.
Sharing facts reveals other successful UUIDs, public names and acceptance
times to each holder's operator.

For an original single-leg plan with no uncertain siblings commit
`settled:true` immediately. Otherwise use sender-authenticated
`POST /api/messages/{id}/routes` (percent-encoded ID), body equal to the
inner route_facts object above. Return `{"route_facts":...}` after merging.
Send the full known set to each accepted holder after each new fact and after
reconnect. Scope to an existing matching copy and serialize with cancellation.
Reject unavailable messages with 404, mismatched tuples with 409
`copy_conflict` and malformed fields with 422 `invalid_facts`. Only locally
verified facts prove acceptance. Keep third-party reports separate until
verified. Never replace a local fact with one carried by a peer. Merge by
hub UUID. Stale generations cannot remove facts or settle a newer plan.
Only the originating sender publishes settlement after all attempts resolve.
Replicate changes to both parties over private sync and per-slug poll news
(`route_updates` array of `{id,route_facts}` with existing replay cursors).
Reconcile from history on reset. A device seeing one holder can learn the
other acceptances once propagated. Show incomplete status until then.

## 6. Consumer and retry obligations

* Commit one outbox obligation per target and immutable ID before parallel
  bounded I/O. A timeout is uncertain. Reconcile that holder with the same
  ID before replanning. Keep earlier successful copies. Retry unsatisfied
  work independently. Never replan a settled message against new devices.
* Validate both owners, logical conversation, ID and digest before merging.
  Isolate mismatches. Keep one local ordering anchor, unread, body and alert,
  independent holder locators, per-hub timestamps, receipts and cursors.
  Apply also to sent echoes, lazy history, background downloads and reset.
  Acknowledge after local commit on each holder. With missing legacy hashes,
  compare immutable fields and verify file and body bytes before trusting an
  alternative source. A metadata-only update cannot create a chat entry.
* Sent means accepted somewhere. Fetched is not delivered. Delivered means
  acknowledged by the recipient account on any matching holder. A receipt
  never identifies a device. Keep private seen private across retries.
  Propagate the user's public read or private seen choice to every capable
  holder, including holders learned later. Merge reactions by actor, message
  and emoji. A receipt for one leg never discharges an owed sibling.
* On unsend freeze outstanding sends and resolve ambiguous attempts. Attempt
  existing authenticated cancellation on every possible holder. Preserve
  each outcome and expose partial failures. Allow an optional `outcomes`
  array alongside facts with `{hub_id,state}` where state is `cancelled`,
  `pending` or `refused`, reported by the sender to surviving holders.
  Report global success and restore the draft only after every copy is gone.
  Keep replay tombstones, including for user-local deletion. Never resubmit
  a cancelled ID, erase another valid copy or treat a report as authority.
* Enable hub capabilities first, then upgraded receivers, then comparison
  without dispatch, then multi-copy senders. On rollback stop new plans and
  finish obligations. Legacy clients and hubs keep their v2 exchange.
