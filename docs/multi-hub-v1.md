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
* To suspend, send `routes:{"advertise":"<nonce>","generation":"7","suspend":true}`
  with the receiver flag on a final authenticated zero-wait exchange. This
  ends only that live lease. Preserve independently valid push evidence.
  Reject stale generations, and require a greater generation on resumption.
  If this final request cannot be made the ordinary disconnect/expiry rules
  apply. Deregistration or logout still invalidates both kinds of evidence.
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
     "legacy_present":true,"all_duplicate_safe":false,"ttl_ms":54000,
     "closed":["b"],"closed_legacy":true}
  ],"listening_ms":734000},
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
changes wake a parked request. Renewals alone need no immediate wake, but a
parked request is answered before the rows its caller was last told of end, if
the hub then has rows that last longer, even with an unchanged `rev`. Send
at most 100 aliases per peer per hub. Budget 64 KiB combined serialized
extension per response across all callers, round-robin continuations.
A non-null `next` continues the same revision. Do not install partial pages.
Keep an unexpired previous view while paging unless invalidated. Gaps,
overflow, missing sections or wrong scope require reset and unknown coverage.
Expire locally by monotonic deadline. Every `ttl_ms` counts from when the
caller **sent** the request that got it, however long the request was parked (at
most 90 s, and never beyond the underlying evidence). Refresh
the remaining set at the earliest deadline. `rev` is opaque: send it back as it
came, and don't compare it to learn whether anything changed. Invalidate on disconnect (what
was known is then remembered as in section 3), token loss, stale generation, ownership or policy change and sign-out.

Conceal Invisible and offline activity identically. Filter per viewer before
returning any alias or compatibility flag. Keep `legacy_present` for visible
live non-advertising sessions only. `all_duplicate_safe` requires explicit
positive evidence per session in its current generation. No peer device names,
raw IDs, registration times, nonce, push keys, network addresses or sleep
status. Store observations in memory only (the hub's list of an account's
devices, below, is the exception), never log them or put them in prompts or the
public roster.

**Closed devices** (2.12.0-alpha.4). A row also names the account's devices that
received mail on this hub in the last 30 days and aren't shown as open:

* `closed`: their aliases, the same ones `devices` would use, at most the 100
  used last, sorted. An alias is in `devices` or in `closed`, never in both.
* `closed_legacy`: `true` when one of them never advertised, so it has no alias:
  an old app, or a device the hub knows only from before it had this list.

Leave each out when empty. An absent field means only that the hub has nothing
to say: an older hub never sends them. They mean "belongs to this account, not
shown as open" and no more. An Invisible account looks, from the
moment it chose that, like one whose apps were all closed then: `devices` keeps
only a phone with push, for the 24 hours after that moment, and the others move
to `closed` in the same answer. No order, time or `ttl_ms`
says more, and they never shorten the row's own `ttl_ms`. **They are not
presence.** Don't show them, count them as online or wait for them. What they do
tell a viewer: how many devices an account used here in 30 days, and, by a new
one appearing, that one was added, also while the account is Invisible.

The hub stores what this needs in its database, one entry per device: the
advertised nonce, its access token's ID and the time, exact to the hour. The
entry goes at once when the device is signed out (`DELETE /api/devices/{id}`),
its access token is revoked or the address is removed or changes owner, and
after 30 days without a receive. Callers that poll without a device ID share the
address's one queue and count as one device. A hub that starts takes devices it
knows from before into the list as `closed_legacy`, until they advertise.

**How long the hub has listened.** A `routes` answer that isn't an error may
carry `listening_ms`: for how many milliseconds this hub process has been taking
receives from devices. The hub counts from the moment all its listeners serve,
after it read the stored devices, by a clock that never jumps. It is the hub's
own measure: no caller compares it with a wall clock or with another hub's. It
is measured when the answer is put together, on every page. It is not part of `rev`
and not news: a parked request is never answered because of it. Its bytes count
in the budget. A sender uses it only as rule 0 of section 3 says. A missing
member, or one that isn't a whole number of 0 or more, means 0; an older hub
never sends it and an older app ignores it.

The time only shortens a wait. What keeps a device's copy is the stored list
above, which names the device as closed whenever no lease of this process shows
it as open: after a restart, and also when the process ran on while nothing
could reach it. So the hub **leaves the member out** as long as it knows of a
device that list can't name: one whose entry it couldn't write, until a write
for that device works (or 30 days pass), and an address with more live sessions
than the hub tracks one by one. It remembers a limited number of them; beyond
that it leaves the member out until it restarts. A receive whose device was
signed out or removed in the meantime is no such case: that device isn't named
while open either. A hub host that was suspended may show a device as open
for up to 90 seconds after waking, as before; that hub gets its copy either way.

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

0. Losing the connection to a hub, or an answer that can't be used, says nothing
   about who is there. Keep what the hub last said, in memory, for 30 days. It
   counts while the hub is down, until its first complete answer afterwards and
   for 5 minutes after that one, less that answer's `listening_ms` (section 2):
   a hub that restarted shows nobody as open until each device asks it again,
   and one that has listened for 5 minutes or more is believed at its first
   complete answer. Only that first answer sets the time. A later one doesn't
   move it, and an answer that can't be used or a page that isn't the last sets
   nothing. Without the member the 5 minutes are whole. Known limit: an old app
   without duplicate protection that was open when the connection was lost is
   remembered as such only during this wait. Afterwards the hub names it as
   `closed_legacy` until it asks again, and rule 4 may then send to two hubs
   that both reach it, so it can show a message twice. Rule 4 accepts the same
   for old apps that are closed. A connected hub is otherwise believed at once. Plan with
   the usable hubs, then add a hub that is down when it reached a device none of
   the chosen ones does: its copy is owed, sent when it is back (section 4), and
   doesn't hold up "sent". A device that is only remembered on a usable hub adds
   that hub the same way. It never counts as reached: it may have moved, so it
   must not make a hub that names it now unnecessary. Aliases of another day can't be compared, so such a
   device is owed a copy too. The rules against showing a message twice hold for
   remembered devices as well. With no usable hub, wait and plan again. An owed
   copy's `push_selectors` are worked out just before its first attempt; an old
   or missing browser list never turns the choice back to one hub. A hub that
   hasn't said which browsers it knows gets its copy with empty lists, and its
   place in the plan is after the hubs that have, so that no browser is alerted
   twice when it says so before its first attempt. An app
   stores, per hub and with its verified id, only which owners (its own too)
   count as being there and whether an old app is among them, never an alias.
   After a restart each of them is owed a copy on that hub like a device that
   can't be compared, until the hub has answered for 5 minutes less its
   `listening_ms`, or for 30 days.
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
   to a send already in flight (a stand-in, section 4, is another matter).
   Then add the hubs of closed devices. Each usable hub that names one in
   `closed` gets a copy too, unless a hub already chosen has that alias in
   `devices`. **Every** such hub: nobody can say through which the device will be
   back, or whether it left one for good, so a closed device never makes another
   hub unnecessary. Every usable hub with `closed_legacy` gets one too: nobody
   can tell whether two devices without an alias are the same one. When nobody is open anywhere, that is the
   `store` hub plus these. They come after the others, count no device as
   reached and don't hold up "sent": files and long texts go to the first hubs,
   then to these. A hub that is down is owed the copy, as in rule 0. An old app
   that uses two of these hubs may show the message twice when it's opened. That
   is better than a message nobody gets. For an old app that is open, rule 3 and
   its limit of one unsafe hub stay.
5. Use a frozen generation in a worker. Slice at most 50,000 search nodes
   per step. After 1,000,000 without proof retain the queued intention,
   expose `solver_capped` and continue at lower priority. No greedy dispatch.
   Invalidate and replan on policy, connection, generation or expiry changes.
   Recheck eligibility before committing the plan. Durable outboxes store
   obligations and hub identities, never the observations or search frontier.

### The sender's own devices

A message must also reach the sender's other devices: they see it only through a
hub that has it. `routing::sender::Book` applies these rules when the app gives it
the lists below. They need nothing from a hub that v2 doesn't have.

* **Where they are** comes from `GET /api/devices` on each hub, also one without
  the features of section 1: `device_id` is the same on every hub. Read the list
  when a hub connects and every few minutes, never for a message. The sending
  device doesn't count.
* A device counts for 30 days after its latest contact with any hub, on every hub
  it used within a day of that contact. One of those hubs is enough, open or closed.
* A device with `signed_out_at` doesn't count on that hub, nor on another one it
  hasn't used since: that hub may not have been told. A device that is no longer
  in a hub's list doesn't count there.
* While a hub that is there has no list, or one older than an hour, the sender's
  devices are left out and the message goes by the rules above. It never waits for
  a list. For a hub that is down the last list counts.
* **Choice.** The recipient comes first: never reach fewer of their devices, open
  or closed, than the rules above, and never leave a hub where they have an old app
  open. Among such choices take the one that reaches the most of the sender's
  devices, then the one with the fewest hubs, then the usual order. So a hub that
  reaches everybody takes the message alone, also when the last message or the
  quoted one came through another. A hub that only the sender's devices need gets a
  copy like any other, when the recipient is registered there and nobody could see
  the message twice. A hub that is down is owed it.
* **A priority hub** stays as it is: the sender's devices never add or change a hub.
* An app says when one of the sender's devices is left out although another hub
  could reach it (`Book::misses_own`), as it does for the recipient's.
* A stand-in (section 4) is chosen for the recipient alone. The silent hub keeps
  its copy for the sender's devices.
* **A new thread** is made first on the hub this choice gives for a message.

**A hub that names no devices** (it is older than 2.12.0, or a 2.12.x hub with this turned off) can only
take a message alone. What it does tell is whether an address is online:

* An organization is one device. Online there, it is reached there, as long as the
  other hubs name at most one device of it. This counts only for the choice above.
* An answer to a person goes back through such a hub, alone, when their latest
  message in the conversation came through it and they are online there: their app
  chose it for their devices. It must be a message they wrote, not the sender's own
  last one. A priority hub comes before this. The app shows no mark then, even if
  another hub names a device of theirs.
* Otherwise a hub that names a person's devices comes first, and the sender's
  devices on the other one can miss the message.
* When no hub names any device, choose only among those where the recipient is
  online, if there are any.
* The first and the last of these rules count only for a sender with other devices of
  its own, on lists that are current. Without them, as always for an organization, the
  choice stays as in rules 0 to 5: a message can go to a hub where the recipient is
  offline and wait there, though they are online on a hub that names no devices.

## 4. Send the same logical message

Use the existing authenticated `POST /api/send` or `POST /api/threads/send`
and add this `copy` member for a negotiated copy. A plan generation is owned
by the originating installation. Reserve all targets before dispatch. Use
the existing client-supplied `id` and original `sent_at` (both required here)
and one immutable logical envelope across attempts. The following is symbolic.

For v1 copies require a nonempty ID of at most 128 ASCII bytes drawn from
`A-Z a-z 0-9 - . _ ~`, excluding exactly `.` and `..`. Use the identical
literal segment on GET and POST routes. Reject invalid copy IDs with 422
`invalid_copy` before storing or dispatching. Never trim, normalize, escape
twice or substitute another ID on retry. Generate safe IDs at creation.
Ordinary v2 mail retains its existing ID rules. Never construct a routes
URL for an unsafe legacy ID, including during reset reconciliation.

```json
{"copy":{"v":1,"from_owner":"S","to_owner":"R","conversation":"main",
 "content_digest":"digest","generation":"1","intended_legs":2,
 "push_selectors":{"to":["selector-on-this-hub"],"from":[]}}}
```

The server requires `copy.conversation` exactly `main` on /api/send, and
`thread:` followed by the exact canonical stored thread name on
/api/threads/send. Require a matching current hub-local `thread_ref` on
the latter under the thread lock. Check the same reference on retries.
Reject inconsistent conversation strings with 422 `invalid_copy`. A changed
incarnation is a conflict. The existing main `thread_id` never sets membership.

Echo `conversation` and `content_digest` as top-level fields on each capable
copy's send result and message envelope (including sender sync, poll and
history). Also emit `thread` and `thread_ref` from the original
`messages.thread_n` on named copies. Keep the original local reference on
the copy record for conflict checks even if a name is reused. Each attached
file descriptor includes its `sha256`. Never expose selectors. Recipients
can reconstruct the digest with those fields and the fact's owner tokens.
The conversation string binds the name, **not** the incarnation. Before
associating copies or replaying a reference, map (hub UUID, owner pair,
thread_ref) through the local holder catalog. If the reference is not in it,
defer reconciliation until the hub has named that thread.

### One hub is enough, and goes silent

An ordinary message, or a copy with `intended_legs` 1, can only wait for its hub:
a hub that took it has closed the plan. So when one hub is enough but another
known one could take over, send it as a copy with `intended_legs` **2** and
explicit `push_selectors`: this hub, and room for one more.

* When the hub accepts, settle with that one fact. Nothing else is different.
* When it gives no clear answer (the request failed, or 10 seconds have passed
  since it was asked to take the message), add the smallest set of other hubs that
  reaches the recipient. Same ID, digest and generation. Each gives the number of
  hubs so far as its `intended_legs`. The silent hub keeps its obligation and its
  own number, and is asked again.
* Adding hubs and settling exclude each other. In one transaction: add only while
  no hub has accepted, and settle only while no leg is open. Store added legs
  before sending them. A hub cannot notice a mistake here.
* Never do this when a live session of either party on both hubs can't drop
  duplicates, or the first hub's browsers aren't known. Send an ordinary message
  and wait, as before.
* The first hub keeps the browsers it was given. An added hub alerts only those
  that no earlier one knows, so a closed browser may be alerted late but never twice.
* A definite refusal such as `owner_changed` ends the leg. When every leg was
  refused, read the recipient's owner again and send the message as an ordinary one.

### One thread on several hubs

A thread is made by its own `POST /api/threads` on each hub and has its own
`id` there. Threads with the same owner pair and the same exact name on
different hubs are **one** thread while the app holds at least one of them.
Never join on the name alone: the peer's owner token must be the same on both
hubs. When every hub has dropped it, a later thread of that name is another one.

* The app that makes a thread makes it on its usual hub first, then on the
  other hubs both sides share that have `message_copies_v1` and `threads`. Do
  this in the background, with a stored obligation per hub and a stable `op`,
  and retry while a hub is unreachable. A 409 that carries the existing thread
  settles it, whichever side made it. A hub's definite refusal, such as a full
  pair or a block, ends that obligation.
* The state with the newest `state_at` counts. A copy is made open. So
  never make a copy of a closed thread, and when the thread
  was closed meanwhile, close the new copy too.
* Apply a close or reopen to every holder. Keep it for a hub that is down and
  retry with that hub's `thread_ref`. Drop it when a newer change has been
  heard from any hub.
* A thread that is on some of these hubs only is added to the others the next
  time someone writes in it while it is open, by the same obligations. The
  message never waits for that. Its earlier messages stay where they are. Who
  made it, when, and its picture come from the original: a copy's own
  `created_by` and `created_at` only say who copied it.
* When a hub drops its copy, forget that copy. Add the thread there again
  under the rule above, and never when the address now has another owner (its
  owner token changed). A hub drops a thread only then, or in its own cleanup
  of a closed thread without mail on that hub; it never drops an open one.
* 429 with `retry_after` (an address makes at most 30 threads a minute on a
  hub) means later, not refused. The 422 for a full pair is final for that hub.
* Never move a thread. To send, use only hubs that hold it. Making the thread
  elsewhere is this separate step and never part of planning a message.
* Hubs without `message_copies_v1` get no copies of a thread.

#### Order by when it was decided

A hub hears of closes, reopens and messages late and in any order. So each says
how old it is, and the hub orders them by that, not by arrival. `age_ms` is an
optional integer on a copy (above), on `POST /api/threads/state` (how long ago the
person decided) and on `POST /api/threads` (how old the newest known state of the
thread is on the other hubs; leave it out when a person makes a new thread).
Compute it again for each attempt. The time meant is the hub's own now minus
`age_ms`. Negative counts as 0, more than ten years as ten years, and anything but
an integer is refused with 422. A hub reads it only while it serves
`message_copies_v1`. Without it everything is dated by its arrival, as in v2.

1. A message that reopens a closed thread sets `state_at` to the time it was
   written.
2. A close or reopen applies when it is newer than `state_at`, and `state_at`
   becomes the decision time. An older one is refused with 409 and the thread.
3. A close is also refused with 409 when a message in the thread was written
   after the decision, even if the thread was open when that message came.
   `state_at` then moves forward to that message's time.
4. For a thread already in the state asked for, the answer is 200, and a later
   decision moves `state_at` forward to it.
5. A copy of a thread is open with `state_at` at the given time, so a close
   decided after it still applies.

Moving `state_at` forward in 3 and 4 changes no `rev` and is no news. With
`age_ms` given, `if_rev` is not compared. Send it anyway, for hubs that ignore
`age_ms`; `thread_ref` is always compared. A 409 with a thread, on a hub that
reads `age_ms`, means that something newer happened there: take the state from
the answer and drop the obligation.

`intended_legs` is the positive number of planned destinations,
including prior attempts in the plan. Never shrink it to one on retry.
A hub compares it, `generation`, the digest and `thread_ref` only with its own
copy, and refuses a retry where one changed. `push_selectors` and `age_ms` may
change: until the hub has the message its latest attempt counts, after that
neither is read.
Stage the body and files independently on each hub. Use the same logical
reply ID and immutable quote metadata. Local reply resolution is optional.
Neither upload nor selection proves acceptance.

Optional `age_ms` (an integer) says how long ago the message was written, by the
sender's own clock at this attempt. It is not part of the content or the plan:
compute it again for each attempt and leave it out of retry comparisons. When it
is larger than the time since a closed thread's `state_at` by the hub's clock,
the message is stored and the thread stays closed. Otherwise, and without
`age_ms`, a new message reopens a closed thread as in v2. Only durations are
compared, so a clock that is wrong but steady doesn't matter. A clock that was
moved between writing and sending changes the age by that much; a negative
age counts as a message written now. Never derive the age from `sent_at` on
the hub.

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
meta keys and array order. For copy sends check raw JSON for duplicate
keys recursively before conversion to a map, including nested copy and meta
values (also on any carrier decoding raw requests). Reject duplicates with
422 `invalid_copy`. Use JSON string escaping as in RFC 8785. Escape the quote
and backslash, use `\b`, `\t`, `\n`, `\f`, `\r` for these five controls and
lowercase `\u00xx` for the rest of U+0000..001F. No other escaping or Unicode
normalization. Key order is **UTF-8 bytes**, unlike RFC 8785's UTF-16 order.
Reject U+0000 anywhere in copy text (including inline and uploaded bodies,
keys, kind, names, opaque thread_id and sent_at) with 422 `invalid_copy`
before legacy text conversion can strip it. Ordinary v2 is unchanged. Only safe integers within ±(2^53−1)
are supported in v1 canonical input. Encode as minimal decimal, zero as 0.
Use ordinary single-route v2 before planning if metadata cannot be represented
losslessly. Include question options, answers, fallback text and quotes.
See [wire examples](routing-wire-v1.json) for known byte sequences and hashes.

Record SHA-256 and size of every completed upload, including body parts.
On capable hubs POST /api/attachments and resumable completion return `name`
and lowercase `sha256` alongside `id` and `bytes`. Hash and display the exact
stored name after the existing platform basename, 255-character prefix,
empty-name fallback and database text normalization. Stage the same safe
basename on all hubs and refuse to combine divergent normalized descriptors.
A hub on Windows and one on Linux cut a path or drive off differently, so
upload under a name both store unchanged: `routing::wire::file_name`. Text and
files together must fit a hub's `max_message_bytes`. Leave a smaller hub out
before planning, and report the devices only it reaches as uncovered.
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
For one intended leg omit push_selectors for ordinary push. Explicit arrays
still bind, including empty suppression on a recovery leg. Null is invalid.
A recorded assignment always wins over a retry.
A stale or invalid selector suppresses its own assignment without rejecting
mail. Check viewer, owner, registration generation and hub on acceptance.
Work selectors out again at every attempt, for the browsers no earlier hub of the
plan knows; a selector is good for minutes. Never transfer assignments on ambiguous failure. Only definite non-acceptance
with current matching group evidence permits reassignment. Ordinary single-route sends keep local push behavior.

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
  "to_owner":"R","content_digest":"digest","accepted_at":"2026-12-20T00:00:00.000Z",
  "key_version":"1","signature":"base64url"}
]}}
```

Persist each hub's original fact in the acceptance transaction. Sanitize its
public display name to at most 128 UTF-8 bytes without control characters,
local URLs or private labels. Keep original accepted time and name on retry,
rename or removal from local configuration. Sign the canonical array
`["mailhub/fact/v1",hub_id,name,id,from_owner,to_owner,content_digest,accepted_at,key_version]`
using Ed25519. Sign the canonical UTF-8 bytes directly. Use the original
RFC 3339 UTC accepted_at with three fractional digits and literal Z, lowercase
hyphenated hub UUID and positive decimal u64 string key_version with no leading
zeros. All signatures are 64 raw bytes and public keys 32 raw bytes encoded
with unpadded base64url. Store the signing key with this hub's identity.

On `GET /healthz` only when not redacted (a secure hub requires valid hub
admission), expose `route_key:{version,public_key}` for the current key and
`route_keys:[{version,public_key}, {version,public_key,previous,endorsement}, ...]`
in strictly increasing version order, ending at that current key. Retain
historical keys. Version and previous use the same string rules as key_version.
For each rotation the immediately preceding key signs the canonical array
`["mailhub/rotation/v1",hub_id,previous,version,public_key]` where public_key
is the successor. Verify each link from the pinned key forward, never regress
the active version. On a new device obtain trusted historical pins from
local configuration or verify the authenticated key history on enrollment
under the operator's trust policy. Carried keys alone cannot establish trust.
The wire fixture includes fact and rotation verification cases.

Pin UUID and key against local configuration. A clone requires
new identity. Suspend attribution and alias merging on unexpected changes
pending operator confirmation. A reported fact alone gives no network or
authorization rights. Label unverified public names as reported by sender.
Sharing facts reveals other successful UUIDs, public names and acceptance
times to each holder's operator.

For an original single-leg plan with no uncertain siblings commit
`settled:true` immediately. Otherwise use sender-authenticated
`POST /api/messages/{id}/routes` (literal safe ID from section 4), body equal to the
inner route_facts object above. Return `{"route_facts":...}` after merging.
Send the full known set to each accepted holder after each new fact and after
reconnect. Scope to an existing matching copy and serialize with cancellation.
Reject unavailable messages with 404, mismatched tuples with 409
`copy_conflict` and malformed fields with 422 `invalid_facts`. Only locally
verified facts prove acceptance. Keep third-party reports separate until
verified. Never replace a local fact with one carried by a peer. Merge by
hub UUID. Stale generations cannot remove facts or settle a newer plan.
Only the originating installation can settle. Atomically freeze dispatch
and seal the complete set of accepted hubs in durable outbox state before
publishing settlement. Every attempt must be resolved, including any
in-flight or ambiguous result. A queued obligation must have completed or
been withdrawn before dispatch. Unresolved attempts forbid settlement.
An accepted single-leg send seals immediately, including if its response
is lost. Until its status is known, reconcile only that exact attempt.

The seal is permanent for this message ID across **all** generations.
No sender may add, retry or replan a send leg after settlement. An identical
replay already in transit may retrieve an existing acceptance without
creating work. A hub with a seal rejects an attempted reopen, a changed
set of holder UUIDs or a changed immutable fact with 409 `copy_conflict`,
even at a higher generation. A previously uninvolved hub cannot infer a
remote seal. Enforce it in the originating outbox as well. Keep the sealed
facts through cancellation, including on a second sender device. Metadata
replay and newer cancellation generations retain `settled:true` and the
same facts. They can change only per-holder outcomes. Never claim full
unsend from an unresolved manifest. See [transition vectors](routing-settlement-v1.json).

An optional `outcomes` member inside
route_facts (including POST, GET, envelopes and news) is an array of
`{"hub_id":"UUID","state":"pending"}` for known facts only. Per hub the
sender reports pending, then cancelled or refused. Terminal results cannot
be reversed by delayed pending updates. A later explicit attempt after
refusal needs a new cancellation generation, never a renewed send.
Cancellation is final. Conflicting terminal
reports for a generation give 409 `copy_conflict`. Never override local
evidence with a report. Reject stale writes with 409 `stale_generation`.
Identical updates succeed without new news.

### Replay metadata without consuming mail

Negotiate `route_facts_v1`. Add optional `route_updates:""` to sync, or
`route_updates:{"alice.123456":""}` to poll (same stream bodies). Empty
starts recovery. Otherwise pass the last durably applied opaque cursor for
this hub, account incarnation and device. Only authenticated slugs in this
request may be named. A sync response adds a **top-level** section as below.
A poll response places one such section per requested authenticated slug
under `route_updates[slug]`. No opt-in means no section.

```json
{"route_updates":{"cursor":"opaque","more":false,"reset":false,
  "changes":[{"id":"m1","route_facts":{"generation":"1","settled":false,
    "facts":[],"outcomes":[]}}]}}
```

The empty facts above abbreviate the full current object. Append to a
separate ordered log for each party in the same transaction as a fact or
outcome change. Wake parked readers after commit. Return up to 64 changes
in sequence order. Advance over filtered rows. `more` requests an immediate
next page. Never insert an ordinary mail change or touch queue claim/ack,
mail, feed, thread or reaction cursors merely to carry metadata. A lost
response replays from the last durable cursor. On empty, invalid, compacted
or out-of-scope cursor return reset true, empty changes, more false and a
fresh high-water cursor for this account only. Reconcile retained local
IDs on that hub by authenticated `GET /api/messages/{id}/routes` before
advancing past the reset, then continue from that high water. GET returns
`{"route_facts":...}` for the still-visible matching sender or recipient
under the usual owner and message access checks. Unavailable or hidden gives
404. A missing local message may later obtain facts via its normal envelope.
A metadata change alone never materializes a message or generates an alert.
A hub keeps the last 16,384 changes per account (1,024 before
2.12.0-alpha.3). A cursor from before them gets a reset.

## 6. Consumer and retry obligations

* Commit one outbox obligation per target and immutable ID before parallel
  bounded I/O. A timeout is uncertain. Reconcile that holder with the same
  ID before replanning. Keep earlier successful copies. Retry unsatisfied
  work independently before settlement. A settled ID can never send again.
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
  array inside route_facts as defined in section 5.
  Report global success and restore the draft only after every copy is gone.
  Keep replay tombstones, including for user-local deletion. Never resubmit
  a cancelled ID, erase another valid copy or treat a report as authority.
* Enable hub capabilities first, then upgraded receivers, then comparison
  without dispatch, then multi-copy senders. On rollback stop new plans and
  finish obligations. Legacy clients and hubs keep their v2 exchange.
