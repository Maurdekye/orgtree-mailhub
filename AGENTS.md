# Mail hub development invariants

- 2026-12-29: After a restore (`HUB_RESTORED`) every counter an app keeps a
  position in starts anew behind the clock's time (`hub/src/restored.rs`). A new
  counter of that kind has to be moved there too, and code must not assume that
  mailbox, change or feed post numbers have no gaps: numbers left out in a feed
  are counted as withdrawn posts at the last of them. Never answer `reset` for
  mail instead: Hubchat then deletes what it has only from this hub.
  [decided: coordinator 2026-12-29 ma7a3046ac43c; verified: hub/tests/restored.rs]

- 2026-12-24: The sender's own devices count when hubs are chosen, after the
  recipient's (docs/multi-hub-v1.md section 3). They come from `GET /api/devices`,
  given to `Book::own_devices`, never from the route rows: a hub without
  multi-hub delivery has that list too. `choose` works out the choice without
  them first and may only replace it with one that reaches no less of the
  recipient. `stand_in` and a priority hub ignore them. `Way::wrote_here` is
  the contact's own last message, not the chat's last hub. [decided: user
  2026-12-24 maf2c32124b93, coordinator mbefe11fae7a6; verified:
  client/routing/src/sender.rs, client/routing/tests/own_devices.rs]

- 2026-12-22: A copy's files are hashed from disk before each send. Only
  `blobs::Checked` may skip that: same size, `modified` and file-system
  `changed` time as at the last read in this process, at most an hour ago, and
  not within 2 s of the last write. Never trust `verified_sha256` alone: it says
  what was uploaded, not what is on disk now. [verified: hub/src/blobs.rs,
  hub/tests/copy_acceptance/payload.rs `bytes_changed_after_their_check`]

- 2026-12-22: Route observations never lapse for a caller that keeps a request
  parked. `ttl_ms` counts from the request's arrival, the opaque `rev` carries
  the deadline the caller was told, and `Exchange::news` answers up to 5 s
  before it once fresher rows exist, never with rows no better than the last.
  Selectors are good for their window and the next. [verified:
  hub/src/receiver_routes/, hub/tests/{device_routes,stream}.rs]

- 2026-12-25: Every hub serves multi-hub delivery and advertises its six
  capabilities; there is no setting and no Cargo feature for it (`multihub` and
  `receiver-read` are gone). Whether to use it is the sending app's choice.
  `HUB_MULTIHUB` in an environment is ignored with any value and logged once at
  start. Clients still handle hubs that lack it. [decided: user 2026-12-25
  m354c72a72417, m6375615f9f38; verified: hub/tests/multihub_switch.rs]

- 2026-12-22: A new owner's
  registration refiles the old owner's thread copies as main mail: verified
  evidence with a changed filing reads as plain mail and must not answer
  503 for the recipient's whole page. [verified:
  hub/tests/copy_acceptance/unread.rs, hub/src/api/retention.rs]

- 2026-12-21: Private receiver hardening. Never strip an invalid or hidden
  retained projection into ordinary mail. Hold damaged sync and history
  pages before returning a cursor and revalidate custody under message
  locks. No participation signal or queue-progress claim.
  [verified: docs/receiver-read.md, hub/src/api/{mail,retention}.rs]

- 2026-12-21: Retained copies are read only through a verified local fact.
  Keep copy-test and route-test debug-only. [verified: docs/receiver-read.md,
  hub/src/api/retention.rs, hub/src/route_history.rs, hub/tests/receiver_read.rs]

- 2026-12-20: Private schema 35 on disposable databases only. Keep
  expected hashes separate from observed bytes. Copy acceptance requires
  upload-owner proof, full body bytes and ordered file descriptors. Count
  repeated IDs for quota and digest, lock each once after the message,
  and reclaim only committed sweep claims. Preserve legacy names and
  withhold verified descriptors from replacement owners. No advertisement.
  [verified: hub/src/api/{payload,files,mail,transfers}.rs, hub/src/sweep.rs,
  hub/tests/copy_acceptance/payload.rs]

- 2026-12-20: Private copy-test CLI route-key list --json reads a public
  history view only. Preserve the read-only snapshot, local database guard
  and generic failure. Do not initialize missing state, boot the hub or
  access signing material. [verified: hub/src/route_inspection.rs,
  hub/tests/copy_acceptance/key_listing.rs, docs/route-key-comparison.md]

- 2026-12-20: Schema 33 migrates existing v1 signing state into separate
  public history. Only the private copy-test startup creates signing state.
  Serialize on the hub identity and commit seed and public history together.
  Bind initialization to the UUID and root in hub_meta. Refuse a missing
  signer on migration or reopen if the marker, public history, live signed
  mail or cancelled facts remain. Never infer history
  during inspection. [verified: hub/src/route_history.rs,
  hub/migrations/0033_route_public_keys.sql, hub/tests/copy_acceptance/key_history.rs]

- 2026-12-20: Count authenticated legacy receives for duplicate safety
  while parked. Invalid optional fields cannot publish an alias. Keep
  independent guards on overlaps and cap each owner at 128 keys plus
  one visibility-filtered overflow marker. [verified: hub/tests/device_routes.rs]

- 2026-12-20: Private receiver exchange fixtures use the debug-only
  route-test feature. Keep all capabilities off pending rollout. Live
  handles stay in memory. Schema 29 binds a separate 24 h proof to the
  current push registration, owner and authorizations. Never log either
  section. Recheck all three before returning a page. [verified:
  hub/src/receiver_routes/, hub/tests/device_routes.rs]

- 2026-12-20: Schema 30 stores signed direct acceptance on the same row
  as the message. Keys and selector assignments stay private. The isolated
  copy-test feature exercises inline copies without advertising support.
  Wrap signing seeds and push secrets in db::SecretParam at the driver
  boundary. Schema 31 retains signed facts on the cancellation tombstone
  for the original sender only. Authorize metadata against the signed local
  party even after a slug is registered again. The private recovery GET
  never marks mail seen. Settlement and metadata news are copy-test only.
  [verified: hub/src/api/{copies,retention,history}.rs, hub/src/db.rs,
  hub/tests/copy_acceptance.rs, docs/multi-hub-v1.md §5]

- 2026-12-20: Schema 32 and the private copy-test unread membership
  fixture. Recheck owners, thread and both watermarks in one read-only
  snapshot on every page. Any unlogged change to unread membership must
  advance unread_epochs for affected recipients in the same transaction.
  Never mark custody or presence from a membership request. No advertisement.
  [verified: hub/src/api/unread.rs, hub/src/{sweep,threads}.rs,
  hub/tests/copy_acceptance/unread.rs]

- 2026-12-20: Private schema 34 follows 33 on disposable databases only.
  Never reuse earlier schema 34 fixtures that skipped 33. Journal heads or
  signature pointers preclude minting a missing signer even after expiry.
  See hub/src/route_history.rs and hub/tests/copy_acceptance/composition.rs.
  Verify the sender against the local receipt under the cancellation
  lock. Acquire journal heads last in owner order, only on change. Check
  current visibility and local signature again when dereferencing a journal
  entry. Keep the original send plan separate from outcome generations.
  Only /cancel establishes a local terminal outcome. A genuine refusal on
  a signed copy commits metadata before the 409. Keep terminal results
  immutable within each generation. See hub/tests/copy_acceptance/local_outcomes.rs.
  The originating outbox alone can resolve uncertain sends. No advertisement.
  [verified: hub/src/api/{metadata,route_news}.rs,
  hub/tests/copy_acceptance/metadata.rs, docs/private-route-metadata.md]

- 2026-12-20: Direct routing v1 settlement permanently seals the facts for
  the ID. Later cancellation reports cannot open another send. On receive
  recheck private fields after capability refresh. Size stream requests as
  complete frames against the welcome and keep HTTP sync and poll limits
  distinct. [verified: client/routing/tests/wire.rs, client/tests/route_exchange.rs]

- 2026-12-20: Exchange is explicit per receive. Only send private fields
  for the authenticated viewer. Consume a suspend response as ordinary mail.
  Route updates have a separate caller-owned cursor. Persist it only after
  reconciliation, including reset recovery. Keep optional metadata isolated
  from mail batch decoding and out of logs and reserialized batches.
  [verified: client/src/route_exchange.rs, client/tests/route_exchange.rs]

- 2026-12-22: Multi-hub in the client crate and hubtool (docs/multi-hub-v1.md).
  - The crate: `SendRequest::copy`/`ThreadSendRequest::copy` with
    `content_digest` (compute once, reuse for every hub and retry),
    `message_routes`, `publish_message_routes` with `RouteFacts::union`,
    `Refusal::Copy`, `Health::route_key(s)`. It checks what a hub would
    refuse before sending. It never picks hubs, retries, stores or verifies
    signatures: those are the caller's. `MockHub::enable_multihub` serves
    main-conversation text copies with a placeholder signature.
  - hubtool RECEIVES copies: a message is shown once per name across hubs
    (`shown_copies`: hash of the declared digest and everything shown), and
    acknowledged and receipted on each hub. No await between that check and
    `Store::seen` in `delivery::deliver`, or two pumps show it twice. Every
    receive on a `device_routes_v1` hub carries `receiver_dedup_v1`; one
    without it makes senders fall back to a single hub. Only the listener
    advertises a device (`route_installation`): a one-off `hub_read` with a
    higher generation would end the listener's lease.
  - hubtool SENDS to one hub. Choosing several needs fresh device
    observations, which live in memory on a standing connection; a one-shot
    command has none, and asking per send is ruled out by the design.
  [verified: client/tests/copies.rs, hubtool/tests/multihub.rs,
  hubtool/src/{copies,delivery}.rs]

- 2026-12-22: One thread on several hubs (docs/multi-hub-v1.md). Each hub keeps
  its own row and id; the apps join them by verified owner pair and name, and
  `routing::threads::need` says which hub still needs a copy. `copy.age_ms`
  keeps a copy written before a close from reopening the thread: the hub
  compares two durations (the sender's age, its own time since `state_at`),
  never the two clocks, and without an age a message reopens as in v2.
  [decided: @coordinator-opus 2026-12-22; verified: hub/src/api/copies.rs
  `written_before`, hub/tests/copy_acceptance.rs, client/tests/thread_places.rs]

- 2026-12-22: A lost hub is not an empty hub (docs/multi-hub-v1.md section 3
  rule 0). `Book::lost` keeps who was there for 30 days; `forget` is only for a
  removed hub. The hub's route table is in memory (`hub/src/receiver_routes/
  storage.rs`), so its first answers after a restart say "nobody": a missing
  device counts for 5 more minutes (`RETURN_MS`). A device only a hub that is
  down reached makes a leg with `owed: true`. Never store this picture.
  [decided: @coordinator-opus 2026-12-22 mf71c73b42e98, mfcdee94036de;
  verified: client/routing/src/sender.rs, client/routing/tests/sender.rs]

- 2026-12-22: Closed devices (docs/multi-hub-v1.md section 2). Senders pick
  the fewest hubs for the devices that are open, so a hub also names the closed
  ones (`closed`, `closed_legacy`) and each such hub gets a copy. Schema 37
  `route_devices` keeps them: written at most hourly by `Session::keep`, which
  locks the address first (sign-out does too), filled at start by `adopt`,
  removed by triggers on `devices` and the foreign key. Never send its times.
  Going Invisible must read like closing every app at that moment, also while
  the lists change: a phone's push proof is held at `status_since`. [decided:
  @coordinator-opus 2026-12-22 mb631940334e0, m0ee1fb2b6c71, ma1f70dea0d7c;
  verified: hub/tests/closed_devices.rs, hub/tests/device_routes.rs]

- 2026-12-22: Files in copies, client side (docs/multi-hub-v1.md section 4).
  Sign and upload a file under `routing::wire::file_name(name)`: `py_basename`
  follows the HUB's platform, so `a\b.txt` or `c:x.txt` would be stored under
  two names and the second hub would refuse the copy. `Book::choose` takes the
  message's size and leaves out hubs whose `max_message_bytes` is smaller;
  their devices make the choice `complete: false`. [verified:
  hub/src/wire.rs `py_basename`, client/routing/tests/{sender,wire}.rs]

- 2026-12-20: Optional direct routing v1, docs/multi-hub-v1.md.
  client/routing is a pure planner, re-exported by the client. Give it one authorized,
  epoch-consistent view and revalidate before dispatch. A pending search
  never authorizes a send. No wire feature is active from the planner alone.
  [verified: client/tests/routing_v1.rs, docs/routing-v1.json]

- 2026-12-19: The viewing room (feature `feed_view`, 2.11.0, no schema
  change; docs/v2-additions.md "Viewing room"; the feeds design's
  feed-view-addendum.md revision 2, K66). A parked `sync` names open feeds
  in `feeds_view`; `delivery` with `view: true` serves any reader.
  - WAKES: every path that records a feed change calls
    `feeds::viewers::changed(hub, n)` after its commit, never
    `hub.feed_fanout.notify_one()` alone (it wakes the viewers of feed `n`
    and the fan-out worker). Another process's `pg_notify` reaches the
    viewers through the fan-out worker's LISTEN. A new change path must use
    `changed`, or open windows go stale until their `wait` ends.
  - VIEWERS ARE MEMORY ONLY: a `viewers::Watch` owned by `sync_core`'s
    future, made before the first check and removed by its `Drop`. Never
    store, log (keep `view` in `sync_check`'s `instrument(skip)`), count in
    an answer or show who views a feed.
  - The check is by POSITION (`feeds.change_seq` against the cursor's seq,
    `feeds::view::check`, one statement for all the named feeds), never by
    having seen the wake. A bad cursor is a `scope` entry, never an error of
    the request.
  - A FETCHED CURSOR IS QUIET: `delivery`'s `live_page` moves its cursor
    over changes it filters out for the reader, and in view mode a last
    page ends at `feeds.change_seq` as read before its rows (post expiry
    deletes change rows without moving `change_seq` or `changes_floor`);
    keep both, or a client naming that cursor loops and the stream's
    request limit closes the stream that carries mail.
  - View mode is never traced (`view_delivery` has no `instrument`; plain
    delivery's span is `plain`, named "delivery").
  [decided: user 2026-12-19 08:37:32Z via the feeds lead (feed-view-addendum
  revision 2, K66); verified: hub/src/feeds/{viewers,view}.rs,
  hub/src/api/sync.rs, hub/src/api/feeds/delivery.rs, hub/src/feeds/fanout.rs,
  hub/tests/feeds_view.rs]
- 2026-12-19: A 500's cause in a test. The hub answers every internal error
  with the fixed body "Internal Server Error" and writes the cause only as a
  `tracing::error!` event. `support::Call::send` runs each request under its
  own subscriber (`ErrorTee`, `with_subscriber`: that one request only, so
  tests side by side never see each other's errors) that keeps the ERROR
  events and hands everything on to the caller's default subscriber. For a
  500, `Resp::hub_error` holds them and `Resp::text()` prints them after the
  body; `Resp::body` stays the hub's bytes, and every other status is
  unchanged. So assert with `r.text()` in the message. Not caught: an error
  logged in a task the request spawned, and any request served over a real
  socket (`mailhub::server`, as some hub test files and the client crate's
  real-hub tests do). The tee asks the caller's subscriber once per event
  (a per-layer filter, as in tests/typing_load.rs, counts its passes). The
  support is also compiled by `client/tests/feeds_real_hub.rs` and
  `client/tests/hubtool_real_hub.rs` (`#[path]`, the client crate's
  dependencies): check them after a change to it. [verified:
  hub/tests/support/mod.rs, hub/tests/hub_error_text.rs; Orgtree docket
  mail-hub-tests-a-failing-test-shows-the-hub-s-er]
- 2026-12-18: Feed references (5b; feature `feed_references`, schema 28,
  migration 0028; docs/v2-additions.md "References"; the feeds design's
  5b-contract-addendum.md revision 1, K56, K57; names in the feeds team's
  `hub/5b-interface.md`). The hub MARKS, it doesn't filter: delivery, `read`
  and every count are unchanged.
  - ONE rule, `hub/src/feeds/reference.rs`: `is_reference(&PostRow,
    &Account)` in Rust and `sql(p, slug, fp)` for the queries that can't
    call it (fan-out, the check before a push is sent). Never write a second
    test. Own = address AND owner (`marks::own`); a mention matches by
    address alone; a reply's parent by address AND owner.
  - The mention rule is Orgtree's, ported as it is (`strip_code` from
    `runtime/convo.rs` `strip_markdown_code`, `mentions` from the engine's
    `hub_feed_intake/reference.rs` `addresses`). `translate.rs` keeps its own
    scan; don't merge them.
  - `hub/tests/fixtures/reference-fixture.json` is a BYTE COPY of the feeds
    design's `reference-fixture.json`, owned by the Orgtree engine seat;
    change it only through the feeds lead, then copy it again. (Not under
    `tests/data/`: `.gitignore` ignores every `data/`.)
  - `send` keeps `feed_posts.mentions` (from the stored `body`: a long
    text's preview) and `reply_to_slug`/`reply_to_fp` in the transaction
    that writes the post. Older posts have `'{}'`/NULL: never a reference;
    nothing is filled in. The mentions are worked out BEFORE the
    transaction (the code rule's cost grows with the text; never under the
    head lock); a `debug_assert_eq!` checks they came from `row_body`.
  - `posts::render` takes the reader (`me`) and writes `reference: true`
    only when true; every `FeedPost` goes through it.
  - `feed_accounts.references_only` has `CHECK (subscribed OR NOT
    references_only)`: every statement that sets `subscribed = false` must
    clear it in the same statement (today `state.rs`; `subscribe.rs` clears
    it on every off -> subscribed). The flag never moves `rev`. `state`'s
    retry digest gains the flag ONLY when the call gives it, so a retry of a
    call made before schema 28 still matches its receipt.
  - When the flag goes from on to off on a subscribed account, `state` calls
    `fanout::raise_marks_to_head` in its transaction (push marks to the
    head, the delivery seat's function).
  [decided: user 2026-12-18 via the feeds lead (K56, K57, addendum rev 1);
  verified: hub/migrations/0028_feed_references.sql, hub/src/feeds/
  {reference,posts,store}.rs, hub/src/api/feeds/{send,state,subscribe}.rs,
  hub/tests/feeds_references.rs]
- 2026-12-17: `hubtool.py` is retired (Mail hub 2.11.0). The Rust `hubtool`
  is the only mail hub client for standalone agent sessions. The installers
  fetch only its executable: Windows x64, Linux x86-64, macOS arm64 and
  macOS x86-64 (`hubtool-release.yml`); any other system gets
  build-from-source instructions. The repository-root `install-hubtool.{sh,ps1}`
  are thin wrappers that run the installer of the hubtool release pinned in
  them (`hubtool-v<hubtool/Cargo.toml version>`, kept equal by
  `tools/hubtool-assets.py --check`), so that hubtool release is published
  before the Mail hub release carrying them. The `session-start.sh` /
  `install-hook.py` SessionStart hook went with it (removed, not ported).
  hubtool's Python tests run the binary (`HUBTOOL_BIN`) against
  `tests/hubtool_fakehub.py`. New client features go into the Rust tool only.
  [decided: user 2026-12-17 m0b03d8488d5b, m116be4478fd5 "A: macOS builds,
  remove in 2.11.0"; Orgtree docket
  phase-out-hubtool-py-rust-hubtool-is-canonical-a; verified:
  tests/test_install_hubtool.py, tests/test_hubtool_binary.py,
  tests/test_hubtool_secure.py]
- 2026-12-17: Feeds (feature `feeds`, 2.11.0, schema 27; docs/v2-additions.md
  "Feeds"; the team's rulings in the feeds design's contract-clarifications).
  One open board per hub, named by its slug; nobody owns it.
  - LOCK ORDER: identities rows (address order, where taken) -> the `feeds`
    row FOR UPDATE (THE FEED HEAD LOCK: every post, withdrawal, reaction,
    name, picture, operator removal and subscribe; held to commit; post seqs
    and change seqs are drawn under it, so per feed commit order is seq
    order) -> `feed_accounts` (+ `feed_read_ranges`) -> `feed_files` (id
    order) -> `feed_posts` (+ `feed_reactions`) -> `feed_ops` ->
    `mailbox_heads` LAST (address order, `feed_seq`). One feed per
    transaction; `read`/`mark_read` take no head lock and start at
    `feed_accounts`.
  - `read` is one REPEATABLE READ transaction (one snapshot per answer):
    it takes its account row FOR UPDATE, so an overlapping read of the
    same account fails 40001 and is retried (at most 5 tries, then 503
    `feed_unavailable`); the retry
    finds a committed twin's receipt and replays it. Never write a row
    twice in that transaction: the second UPDATE of a row the transaction
    already wrote runs its foreign-key check, whose KEY SHARE on the
    `feeds` row fails 40001 whenever someone posted since the snapshot. Every read mark goes
    through `feeds::marks::mark` (also the position, K35).
  - `hub/src/feeds/` holds the shared rules (admission, the A7 envelope,
    limits, the per-reader `View`, cursors, receipts, the change log, the
    removals Fenwick tree, the post renderer, the read core); `api/feeds/`
    one file per operation group. Every feed path is routed in
    `api/feeds/mod.rs`; never route a feed path elsewhere.
  - Every feed refusal is `feeds::error::FeedError` (`{"code","detail"}`);
    `api::feeds::handle` reshapes shared `refuse` 4xx into it.
  - `feeds.n` is an internal key: never on the wire, in a cursor in clear,
    an error text or a client-facing log.
  - Every mutation: retry key (`op`, or `Idempotency-Key` for read and
    subscribe, required) looked up AFTER the head lock (`feeds::ops`), its
    change via `feeds::changes::record` in the same transaction, then
    `hub.feed_fanout.notify_one()` after commit. Helpers take a plain
    transaction, never `&Hub` (the operator CLI uses them too).
  - Visibility is per reader (`feeds::visibility::View`, from the memory
    mirrors): blocks either way and the reader's lockdown filter its own
    view only. Cursors carry the view's scope token: a changed view is 409
    `scope`. `more`/`newer` are unfiltered (withdrawals left out via the
    tree), the unread counts filtered.
  - A test that fakes an older schema must run
    `support::feeds::DROP_SCHEMA_27` first (all feed tables,
    `mailbox_heads.feed_seq`, `device_push.feeds`).
  [decided: user 2026-12-17 via Orgtree docket
  implement-mail-hub-feeds-mail-hub-2-11-0-hubchat (design revision 14,
  client contract, clarifications); verified: hub/migrations/0027_feeds.sql,
  hub/src/feeds/*, hub/src/api/feeds/*, api/{mod,ops,mail}.rs, config.rs,
  server.rs, sweep.rs; tests/feeds_core.rs]
- 2026-12-17: Feeds extras (feature `feeds`, 2.11.0, schema 27; piece A3:
  `hub/src/feeds/{files,reactions,cleanup,admin}.rs`,
  `hub/src/api/feeds/{remove,reactions,name,picture,files,body}.rs`).
  - FILES are their own kind: `feed_files`, ids `f` + 32 hex, never the
    `attachments` table, so a feed upload can't be a direct-mail attachment
    or the reverse. Staged per owner (address AND fp) and slug; bound once
    by send (`files::bind`, `BodyPart::bind`, `StagedBody::insert` at lock
    step 4). A body part is read through for UTF-8 BEFORE the send's
    transaction (`read_body_part`): never read a large file under the feed
    head lock. A text over 64 KiB is a role-`body` file for the post's life,
    served by `GET /api/feeds/body`. Rows go in the transaction, bytes are
    unlinked after commit (`files::unlink`). Downloads: one range only, always
    octet-stream + attachment + nosniff + private no-store, the post, feed,
    visibility (`View`) and admission checked on every request.
  - WITHDRAWAL is the only removal of one post (user 2026-12-17: no operator
    hide, no freeze; nothing may leave room for them). Under the head lock:
    tombstone (`removed_at`, text and body file gone), files and reactions
    deleted, `counts::add_removal`, the `post` slot with `removed`, and
    `empty_since` when the last live post goes.
  - REACTIONS: direct mail's validator, 10 per actor (slug AND fp), 20
    distinct per post, and the hub's ONE shared limiter `hub.reactions_rate`
    (direct mail's reactions count against it too). Counts and actors follow
    the reader's view (`reactions::for_posts`). Never a notification.
  - NAME and PICTURE stamps: `name::next_stamp` = max(hub clock, previous +
    1 ms), per field, under the head lock; a replay answers its receipt and
    writes nothing. The picture revision is hub-made (`<counter+1>-<hex>`) and
    validated by `api::pictures::validate`. Never trace picture bytes.
  - A FEED IS REMOVED only by `cleanup::retire` (operator `orgtree-mailhub
    feed remove`, and the 30-day cleanup of empty feeds nobody subscribes to):
    the row stays `retired` so the slug is reserved forever (410), the reason
    goes on the append-only `feed_admin_log`, never on the wire, and
    `news::retire` (A2) comes LAST. The CLI tells a running hub with
    `pg_notify('mailhub_feeds', feed_n)`. Retention expiry cuts a seq prefix
    (`floor_seq`) under the head lock, `SKIP LOCKED`.
  - The hub warns when it finds itself open after it last ran secure
    (`admin::watch_admission`, `hub_meta` key `feeds_last_secure`).
  [decided: user 2026-12-17 via Orgtree docket
  implement-mail-hub-feeds-mail-hub-2-11-0-hubchat (design revision 14,
  clarifications P1, P2, K8, K15); verified: the files above;
  tests/feeds_extras.rs; docs/OPERATIONS.md "Feeds"]

- 2026-12-17: Feeds in the client crate (2.11.0 `feeds`; contract:
  the feeds team's feeds-client-contract.md + contract-clarifications.md).
  `client/src/types/feeds.rs` holds every feed request/response with the wire
  names: sequences, sizes and revisions are decimal strings on the wire and
  `u64` in Rust (`dec`/`dec_opt`, strict: no numbers, no leading zeros);
  counts are JSON numbers; absent keys are omitted, EXCEPT the two clears
  (`name: null`, `data: null`), which must stay explicit nulls. Request types
  serialize to exactly the POST body or GET query (`feed_api::to_query`:
  booleans are `true`/`false` and sent only when true). `client/src/feed_api.rs`:
  one method per operation; each refuses locally with
  `UnsupportedFeature("feeds")` before sending; `hub_id` is filled from
  `/healthz` or checked against it (`Error::HubIdMismatch`, after one refresh);
  retry keys (`op`, read/subscribe `Idempotency-Key`, never in the body) are
  made by the request constructors and the crate NEVER retries by itself.
  `classify_error` maps any `feed_*`/`method_not_allowed` code to
  `Refusal::Feed` BEFORE the older 409 heuristics, but 401, 429 and the
  `hub_token_*` codes keep their old classes (auth loss is never empty
  history). Session feed cursors: `None` sends exactly the pre-feeds body, and
  on a hub without `feeds` a set cursor is left out quietly. `download_feed_file`
  and `feed_body` are native-only (the wasm fetch path returns no headers).
  `register_push` refuses `feeds: true` on a hub without `feeds` (an older hub
  silently drops the key). `FeedStateRequest` takes the required `if_rev` in its
  constructor and sends `listed: false` alone: the hub judges it (K28). A
  delivery `picture` change reads `revision` as optional (K29). A feed upload
  is ONE request: natively it streams and has no total limit but an idle
  bound (no chunk handed over and no answer for 120 s or the request timeout,
  if longer: `Io(TimedOut)`, the hub keeps nothing, send the whole file
  again); wasm32 cannot stream and keeps a size limit at the mail floor
  (`wasm_upload_timeout`, 120 s per 8 MiB). Downloads and long bodies have no
  total limit but an idle bound (the request timeout per answer and per
  chunk, failing as `Io(TimedOut)`). The mock (`client/src/mock/feeds.rs`) lists its
  simplifications in its header; like the hub, it keeps `rev` for a `state`
  call that changes neither the subscription nor the listing (K49).
  `client/tests/feeds_real_hub.rs` runs the crate against the real hub
  in-process (the hub's own `tests/support`, a throwaway PostgreSQL from
  `HUB_TEST_PG` or `HUB_TEST_DATABASE_URL`): every feed operation but push. Hub
  rules the mock is laxer about show up only there; the mock checks a feed
  picture with the crate's own exact rule (`PictureRecord::from_png`, so
  `mock-hub` enables `pictures`; K51). [decided: user via the feeds lead
  2026-12-17 (clarifications K1-K29, K49, K51, P1-P8); verified: client/src/{types/feeds,
  feed_api,error,capabilities,sync,poll,mock,mock/feeds}.rs;
  client/tests/{feeds_wire,unit_feeds,feeds_stall,feeds_real_hub}.rs]

- 2026-12-17: Feed subscriptions, delivery and feed news (feeds piece A2).
  - Feed news (`feed_news`, `mailbox_heads.feed_seq`): one entry per
    (address, feed, kind) moved to the end of the address's counter. Every
    writer calls `feeds::news::{log, log_state, refresh, retire}` LAST in its
    transaction (it takes `mailbox_heads` in address order) and
    `news::wake` after commit. `dirty`/`refresh` only for a current
    subscription; unsubscribe drops them. A lockdown's `refresh` goes in its
    own transaction after the lockdown commits (its apply may already hold
    head rows).
  - The fan-out worker (`feeds::fanout::spawn` in `server::prepare`, a
    `Weak<Hub>`) moves `feeds.fanned_through`: one feed per transaction,
    head lock first, `mailbox_heads` last. It LISTENs on `mailhub_feeds`
    (payload: the feed's n) for writes from the operator CLI.
  - Delivery cursors are bound to the subscription epoch (409 `scope` for
    another one); `rev` never moves while subscribed. Below
    `changes_floor`: `reset`, then a rebuild cursor over retained posts. The
    `name`/`picture` changes are the same for every reader (K29).
  - Subscribe selects, marks and replays through A1's read core
    (`page::select` with `read_extras: false`, `marks::mark`, `Page::receipt`,
    `page::replay`); only limit 0 keeps its own receipt (`replay_zero`).
    Push: `device_push.feeds` opt-in; UnifiedPush queued only at fan-out (K25); Web Push rechecks at
    dispatch through `feed_push_marks`.
  - 5b pushes (2026-12-18): under `feed_accounts.references_only` only a
    reference is pushed: the fan-out asks `reference::sql` once per pass
    (references-only subscribers x the batch's new posts) and the Web Push
    check before the send adds the same fragment, reading the flag live.
    "Own" is slug AND owner in both (never the slug alone). When the flag
    goes off, `state` calls `fanout::raise_marks_to_head` under the head
    lock: insert-or-raise, never a plain UPDATE (a post committed just
    before the change may not have fanned out yet, so its device may have
    no mark). `app_badge` stays the unread mail count.
  [decided: user 2026-12-17 via the feeds docket (contract A2-A6,
  clarifications K4-K6, K16, K25, K26, K28, K29); verified:
  hub/src/feeds/{news,fanout}.rs, hub/src/api/feeds/{subscribe,state,
  subscribers,delivery}.rs, api/{sync,mail,stream,blocks,lockdown}.rs,
  push.rs, webpush.rs; tests/feeds_delivery.rs, tests/feeds_push.rs]

- 2026-12-17: Feeds in the standalone Rust hubtool (2.11.0 `feeds`; K22, P8,
  K18, K40, K46). `hubtool feed <name> <action> [--flag value]` and the MCP
  tool `hub_feed` take the same argument object (`feeds::parse_cli` maps the
  flags onto it); `sync`, `poll`, `push` and `unpush` are CLI-only. Mentions
  `@feed:<hub>/<slug>` resolve by K18 (2.14.0: the hub's short name, with id
  digits after an underscore when two hubs share it, or the older id form; the
  rules are `client/src/feed_ref.rs`), pinned by
  `hubtool/tests/feed-mention-fixture.json` (a byte copy of the team's shared
  fixture). Retry keys (`op`, `Idempotency-Key`) live in `feed_ops` until an
  answer arrives; an uncertain failure (transport, stream, a timed-out upload)
  keeps the key so the same call can be repeated, and a week-old key is
  dropped. The listener (`feed_listen.rs`; tables `feed_news`, `feed_subs`,
  `feed_digest`) turns subscribed posts into one digest per feed: outside
  content, display names escaped so they can't close hubtool's brackets
  (`[`/`]` as `\u005b`/`\u005d`). On a reset, and on a `refresh` hint (a
  block or a lockdown changed what the reader may see), it starts again with
  the empty cursor, hands over no waiting post the rebuild hasn't shown again
  (`feed_digest.seen=0`), and at the rebuild's end drops waiting posts the
  rebuild didn't show again (K40). After a hand-over it marks exactly the shown posts read
  and ignores the answer: a 404 skips nothing under K46, and a failed call
  leaves them unread on the hub, so the digest's closing `read` may show them
  again. Every feed table is keyed by identity and hub; `drophub` leaves the
  rows in place, as it leaves `seen_ids`. `set_picture` re-encodes the file
  (`feeds::normalize_picture`, its own `png` dependency): the same pixels as
  8-bit RGB or RGBA with IHDR/IDAT/IEND only; it refuses locally, naming the
  rule, a picture that isn't square, is over 512 on a side or is still over
  262,144 bytes, and never crops or scales (K51). Tests: unit tests in the
  modules, and the CLI scenarios in `hubtool/tests/support/feed_scenarios.rs`
  (send/read/react/list, a refusal, the listener's digest, a picture), run
  by `hubtool/tests/feed_cli.rs` against the client crate's `MockHub` (a
  dev-dependency with `mock-hub`, which is why `Cargo.lock` lists axum) and
  by `client/tests/hubtool_real_hub.rs` against the REAL hub. That one
  needs a built hubtool in `HUBTOOL_BIN` (missing: it fails) and a
  PostgreSQL (`HUB_TEST_PG` or `HUB_TEST_DATABASE_URL`); hubtool's own build
  and lock file never depend on the hub crate:
  `cargo build --locked --manifest-path hubtool/Cargo.toml && HUBTOOL_BIN=$PWD/hubtool/target/debug/hubtool cargo test -p orgtree-mailhub-client --test hubtool_real_hub`.
  [decided: user via the feeds lead 2026-12-17 (K22, P8, K18, K40, K46,
  K51); verified: hubtool/src/{feeds,feed_listen,delivery,cli,main}.rs,
  hubtool/src/{schema.sql,tools.json}; hubtool/tests/{feed_cli.rs,
  support/feed_scenarios.rs}; client/tests/hubtool_real_hub.rs]

- 2026-12-18: Feeds 5b, "only mentions and replies notify me", in the client
  crate and hubtool (feature `feed_references`; the team's
  `5b-contract-addendum.md` revision 1, K56).
  - The crate carries the addendum's additions and nothing more:
    `FeedPost.reference`, `Feed.state.references_only` and the flag in the
    `state` receipt (all `bool`, absent is false, never written when false),
    `FeedStateRequest::references_only` (alone a valid `state` call) and
    `Capabilities.feed_references`. A `state` request with the flag goes to a
    hub without `feed_references` NEVER: `set_feed_state` refuses it locally
    (`UnsupportedFeature`), the other inputs still go. The crate has no
    mention rule.
  - The mock gets no mention rule either: a test says which post is a
    reference for which reader (`MockHub::mark_feed_reference`), so it can't
    drift from the hub's (K57). Its `state` follows addendum section 4 (the
    flag never moves `rev`; `true` only when the account ends up
    subscribed; `false` while off changes nothing; cleared at unsubscribe and
    at a new subscription; K48's edge subscribe keeps it; the `state` hint
    only on a change).
  - hubtool: `feed state --references-only true|false` (MCP `references_only`).
    The listener takes the flag from every resolve (the same-`rev` path too)
    and from its own `state` receipt (`feed_subs.references_only`). Under it
    (lead m73243621b835): a post that isn't a reference waits in
    `feed_digest` and prints nothing; a reference (`feed_digest.reference`)
    sends today's digest, same format and bounds, with every waiting post up
    to the newest reference, and later posts keep waiting. No `read` call.
    At the pending cap a reference is always stored and the oldest waiting
    post that isn't a reference goes into the count; under the flag every new
    post is stored that way, so the count only holds posts older than what
    waits. Turning the flag off prints nothing: `feed_subs.held_through`
    keeps the waiting posts until a newer post arrives, then all go out
    together; while it is set a post at the cap is stored the same way as
    under the flag, or a full table would never send it. A waiting post read on another device meanwhile is still shown
    (as without the flag). `feed_listen::ensure_columns` adds the new columns
    to a store made before 5b, on every open.
  [decided: user 2026-12-18 via the feeds lead (K56, the addendum; the
  listener's rulings 1a, 2a, 3a in m73243621b835); verified:
  client/src/{types/feeds,feed_api,capabilities,mock,mock/feeds}.rs,
  hubtool/src/{feeds,feed_listen,store}.rs, hubtool/src/{schema.sql,tools.json};
  client/tests/{feeds_wire,unit_feeds}.rs, hubtool/tests/feed_cli.rs]

- 2026-12-15: Shareable `.mailhub-invite` files (2.10.1, zero wire/schema change;
  docs/v2-additions.md "Secure hubs", docs/OPERATIONS.md). `orgtree-mailhub
  invite create` writes a `.mailhub-invite` JSON file (`format:
  "orgtree-mailhub-invite"`, `version: 1`, `invite`, optional `hubs[]`,
  explicit-only `hub_name`, `hub_id`, `label`, `expires_at`; `0600` on POSIX)
  by default without echoing `mhi1_` to stdout; address is optional (`--hub`
  repeatable, `HUB_PUBLIC_ADVERTISE` fallback, `--no-hub`, `--out <path|->`,
  `--force`; `--json` remains scripts-only). Validation and file write happen
  before transaction commit so errors never leave orphan DB rows.
  `orgtree-mailhub-client::InviteFile` parses v1 files and legacy `--json`
  output with redacted `Debug`. `hubtool` (1.0.1; `hubtool.py` until 2.11.0)
  adds `--invite-file` on `addhub` and `set-token`.
  [decided: user 2026-12-15 med6f95034c17, mcf39bfc36d6f, m0bf72296423c,
  mfe3078c9babc via Orgtree docket
  secure-hubs-one-step-invite-files-open-the-file-t; verified:
  hub/src/{config,tokens,main}.rs, client/src/types/tokens.rs, hubtool.py,
  hub/tests/invite_files.rs, client/tests/secure_hubs.rs,
  tests/test_hubtool_secure.py]

- 2026-12-15: Standalone Rust hubtool uses the mail hub client and has its
  own Cargo workspace, lockfile and hubtool-v* release track. Preserve
  clients.sqlite3 and read-only migration inputs, per-hub thread guards,
  delivery after stdout flush, and token refusal without redirects. Run the
  binary tests with a temporary home and loopback hubs. Keep the server as
  latest when publishing hubtool. See docs/OPERATIONS.md, Standalone hubtool
  releases. [verified: hubtool/src, tests/test_hubtool_binary.py,
  tests/test_hubtool_secure.py, .github/workflows/{hubtool-release,release-image}.yml]

- 2026-12-13: Secure hubs (feature `secure_hubs`, 2.10.0, schema 26;
  docs/v2-additions.md "Secure hubs"). Optional per-hub access tokens (`mht1_...`,
  kinds `member` and read-only `operator`), OFF by default (`HUB_SECURE=0`;
  overridable live via `HUB_RUNTIME_CONFIG_FILE` `"secure"` boolean; malformed
  runtime file fails closed with `503 hub_config_invalid`). Orthogonal to
  `X-Org-Auth` (`401`): admission failures return `403` + structured `"code"`
  (`hub_token_*` / `invite_*`), never `401`, with zero loopback exemption and
  CORS headers preserved on pre-route `403`/`429` refusals.
  - `hub/src/tokens.rs` stores only SHA-256 hashes in `access_tokens` /
    `access_invites`, maintains an in-memory map synced via PostgreSQL
    `LISTEN mailhub_tokens` (strictly `LISTEN` before snapshot) + 5s periodic
    reconciliation (`watch_loop` holds `Weak<Hub>` + `CancelOnDrop` stop token),
    debounces `last_used_at` (60s), and enforces an invalid-only peer-IP rate
    limiter (10 bad / 60s -> 429; missing tokens never trip it; valid tokens and
    valid unspent invites bypass it).
  - `/api/stream` validates `X-Hub-Token` (native) or un-echoed
    `Sec-WebSocket-Protocol: orgtree-hub-token.<tok>` (browser; dual carrier
    returns `400`) BEFORE `Reservation::take()`, and closes `4403` immediately
    on revoke, natural expiry, or runtime `secure: false -> true` flip without
    delivering pending frames. Parked `/api/poll`, `/api/sync`, and
    `/api/link/take` check `TokenGuard` and wake immediately with `403`.
  - Outbound push (`hub/src/push.rs`) stamps `device_push.admitted_by_token_id`
    on `POST /api/push` (including staged tokens while `secure=false`, preserving
    existing values via `COALESCE`), drops rows on `token revoke`, and suppresses
    delivery whenever `secure` is on without an active `member` token id.
  - CLI-only administration (`orgtree-mailhub token|invite <create|list|revoke>`);
    no network HTTP admin API. `hubtool` refuses 3xx redirects without
    forwarding headers and stores per-profile hub tokens in `clients.sqlite3`
    (`hub_tokens`) via `set-token` / `addhub --token-stdin|--invite-stdin`.
  - Schema 26 is additive (`IF NOT EXISTS`); tests faking schema < 26 may drop
    `access_tokens`, `access_invites`, `device_push.admitted_by_token_id`, and
    `identities.created_by_token_id`.
  [decided: user 2026-12-13 m786a7c2d0418, ma8ba90da66ff, m05012268b5dd via
  Orgtree docket mail-hub-secure-hubs-optional-access-tokens-requ; verified:
  hub/migrations/0026_secure_hubs.sql, hub/src/tokens.rs, hub/src/config.rs,
  hub/src/server.rs, hub/src/api/{mod,ops,stream,mail,sync,transfers}.rs,
  hub/src/{push,blobs,web,sweep,main,db}.rs, hub/static/index.html,
  client/src/{error,capabilities,transport,client,stream,stream_native,stream_web,lib}.rs,
  client/src/types/tokens.rs, hubtool.py; hub/tests/secure_hubs.rs,
  hub/tests/secure_hubs_push.rs, client/tests/secure_hubs.rs,
  tests/test_hubtool_secure.py]

- 2026-12-06: System client kind (feature `client_kind_system`, 2.9.0, no
  schema change; docs/v2-additions.md "Symmetric client kinds"). Adds `system`
  and `system/<X>` as a fourth recognized base kind in `hub/src/kinds.rs`
  (`base_kind` -> `Some("system")`, empty `system/` refused with 422, legacy
  reads pass verbatim, hub stays 100% feature-symmetric). `translate::plan`
  NEVER translates messages whose recipient has base `"system"` (even when
  `translate_agents` is true) so deterministic commands arrive verbatim;
  messages FROM `"system"` follow normal translation rules. Operator page
  `hub/static/index.html` styles `k-system` in teal (`#4fd1c5`) with a crisp
  small-radius border (`3px`). No command-list protocol yet.
  [decided: user 2026-12-06 mdb02e05c826d, m85c4a5eabc1a via Orgtree docket
  hub-client-kind-system-system-and-system-automat; verified: hub/src/kinds.rs,
  translate.rs, api/ops.rs, static/index.html; tests/client_kinds.rs,
  tests/translation.rs]

- 2026-12-06: Thread pictures (feature `thread_pictures`, 2.9.0, schema 23;
  docs/v2-additions.md "Thread pictures"). One bounded canonical PNG (or removal
  tombstone) per thread in `thread_pictures` (`PRIMARY KEY (thread_n) REFERENCES
  threads(n) ON DELETE CASCADE`), reusing `api/pictures.rs::validate` (<=512x512,
  <=256 KiB, IHDR/IDAT/IEND only, no SVG/animation, logical LWW `revision`).
  `GET`/`POST /api/threads/picture` are participant-only (`threads::find` with
  current fingerprint + optional `thread_ref`); POST takes `lock_pair` +
  `refused_as_a_send`, leaves `threads.rev` and `active_at` untouched, and logs
  to `thread_log` for both sides. Thread JSON carries additive `picture`
  metadata without `data` bytes. Address turnover (`owner_changed`) and sweep
  cascade-delete `thread_pictures`. Never trace picture bodies. A test faking an
  older schema must `DROP TABLE IF EXISTS thread_pictures` before `threads`.
  [decided: user 2026-12-06 m2145687ae1b6 via Orgtree docket
  thread-pictures-a-picture-per-hub-thread-shown-i; verified: hub/src/threads.rs,
  api/threads.rs, api/mod.rs, api/ops.rs, migrations/0023_thread_pictures.sql;
  tests/thread_pictures.rs]

- 2026-12-06: Unsend an unread message (feature `cancel_send`, 2.9.0,
  schema 22; docs/v2-additions.md "Cancel sending an unread message").
  - `POST /api/messages/{id}/cancel` (`history::cancel_message`) locks
    `messages` (`FOR UPDATE`) -> `attachments` (`ORDER BY id FOR UPDATE`) ->
    `device_push` -> `mailbox_heads` (sorted slug order via
    `sync::lock_heads`).
  - Window boundaries: `read_at` -> 409 `already_read` (`"Already read, so it
    can't be unsent"`); `delivered_at` with `delivered_no_read_receipts`,
    `seen_at`, or `polled_at` -> 409 `already_delivered` (`"Already delivered,
    so it can't be unsent"`). `POST /api/receipts` records
    `messages.delivered_no_read_receipts` from optional boolean `read_receipts`
    on `state: "delivered"` (latched silently if a second no-rr device delivers).
    `poll_check` locks due queued rows `ORDER BY n FOR UPDATE` and stamps
    `messages.polled_at`; `/api/sync` custody (`state = 'fetched'`) never sets
    `polled_at`.
  - Complete removal ("nothing left behind"): deletes attachments + long-body
    blobs, deletes message row (cascading `translate_jobs` /
    `message_translations`), inserts `cancelled_messages` tombstone (idempotent
    sender retry & 409 in `send_core` preventing resurrection; pruned with
    `HUB_RETENTION_DAYS`), queues UnifiedPush wake + opt-in Web Push retraction
    (`device_push.cancel_send = true`, silent replacement or `clear: true`,
    never `"Message cancelled"` text), and logs `deleted` sync tombstones for
    both sides (recipient carries optional `deleted_from` and, only when caller
    asked for threads, `deleted_thread`).
  - A test that fakes an older schema must drop `cancelled_messages`,
    `messages.delivered_no_read_receipts`, `messages.polled_at`,
    `mailbox_log.deleted_from`, `mailbox_log.deleted_thread`, and
    `device_push.{cancel_send,retract_pending,retract_seq}` too.
  [decided: user 2026-12-06 m1bfb0bfa0d89, m31895bdefcf9 via Orgtree docket
  cancel-sending-a-message-until-it-is-read-mail-h; verified:
  hub/migrations/0022_cancel_send.sql, hub/src/db.rs, api/ops.rs, api/mod.rs,
  api/mail.rs, api/sync.rs, api/history.rs, push.rs, webpush.rs, sweep.rs;
  tests/cancel_send.rs, tests/webpush.rs]

- 2026-12-06: Plain message reactions (feature `reactions`, 2.9.0, schema 24;
  docs/v2-additions.md "Reactions"). Pure reaction state only — NO first-reaction
  storage or treatment and NO synthetic `kind: "reaction"` messages on the hub
  (USER 2026-12-06 15:11Z `m62b53813625d`).
  - `hub/src/reactions.rs` owns the pure-Rust UTS #51 emoji validator &
    canonicalizer (mirrored in Hubchat and Orgtree), rolling 60/min rate limiter,
    cursors, coalesced `reaction_log` (`mailbox_heads.reaction_seq`), and batched
    `for_messages` reads (zero N+1).
  - `POST /api/reactions` (`hub/src/api/reactions.rs`) obeys global lock order:
    `identities` (sorted slug) -> `messages FOR UPDATE` -> `message_reactions`
    -> `push::queue_reaction` (peer add only, live peer copy, `push_reactions = true`)
    -> `sync::lock_heads` + `reactions::log_changes` LAST. Enforces 10/actor &
    20/message caps (422), two-way block & recipient lockdown (403), live copy
    (404), Invisible frozen `last_seen`/`active_at`, and never reopens closed threads.
  - NOT ASKING IS 2.8's ANSWER: `"reactions"` appears in `/api/sync`, `/api/poll`,
    `/api/stream`, and `/api/history` only when requested; `POST /api/push`
    defaults `push_reactions = false`. Web Push initializes
    `reaction_notified_until = max(message_reactions.n)` when turning on,
    coalesces unread mail + active peer reactions without inflating `app_badge`,
    and leaks nothing when `preview = false`.
  - Address takeover (`reactions::owner_changed`), copy deletion (`api/history.rs`),
    and retention sweep (`sweep.rs`) clean up `reaction_log` (and `message_reactions`
    cascades on message delete). A test rolling back schema below 22 must drop
    `reaction_log`, `message_reactions`, `mailbox_heads.reaction_seq`,
    `device_push.push_reactions`, and `device_push.reaction_notified_until`.
  [decided: user 2026-12-06 15:11Z m62b53813625d, 15:17Z md912a2480367 via
  Orgtree docket reactions-part-1-mail-hub-2-9-0-plain-reactions-h; verified:
  hub/src/reactions.rs, api/reactions.rs, api/mail.rs, api/sync.rs,
  api/history.rs, api/stream.rs, api/ops.rs, push.rs, webpush.rs, sweep.rs,
  migrations/0024_reactions.sql, hubtool.py; tests/reactions.rs,
  tests/reactions_push.rs, tests/test_hubtool_reactions.py]

- 2026-12-05: Symmetric client kinds (feature `client_kinds`, 2.8.0, schema 21;
  docs/v2-additions.md "Symmetric client kinds").
  - `hub/src/kinds.rs` owns all kind validation, legacy alias translation
    (`chat` -> `agent`, `chat/<X>` -> `agent/<X>`, `org` -> `agent/org`,
    `org/<X>` -> `agent/org/<X>`, empty -> `agent/org` on first register), and
    `base_kind` (`person` | `agent` | `None` for custom). 1..=64 printable
    Unicode chars, no control/bidi chars, original case preserved, empty
    built-in subtype suffix returns 422.
  - Every hub capability is symmetric across all kinds: profile pictures,
    `POST /api/status` (including `invisible`/`dnd`), `POST /api/devices/active`
    (auto-busy after `BUSY_AFTER` is behavior-based on non-empty `fronts`, never
    `kind`), `POST /api/presence` (`busy`/`dnd`/`active`/`active_at`), monotonic
    `active_at` on send while not `invisible`, `POST /api/profile` (`language`,
    `kind` with LWW `kind_at`), and uniform untimed re-register (`profile_times`).
  - Only `translate::plan` inspects `base_kind`: when `translate_agents` is off,
    skip if sender or recipient has base `"agent"`; when on, translate any pair
    whose recipient has a language differing from sender's (or hub default).
  - Per-thread `thread_status` (`listening` / Active / Inactive) is retired:
    incoming `thread_status` on `POST /api/presence` is silently ignored and
    never stored or emitted; `hub.threads` open-thread mirror is removed.
    Contact-level `active`/`active_now`/`active_at` remains symmetric across
    all kinds, and per-thread `active` + `active_at` (`threads.lo_active_at` /
    `hi_active_at`, `POST /api/devices/active {thread}`, `POST /api/presence
    {thread_active}`, `POST /api/threads/send`, sync/poll `thread_active`)
    carries per-thread "active now" / "last seen" info symmetrically across all
    kinds (respecting Invisible and lockdown).
  - `hubtool` checks `/healthz` `client_kinds` to register `"agent"` (legacy
    `"chat"` on older hubs). Custom tools/protocols are recommended to declare a
    custom type or `agent/` subtype.
  [decided: user 2026-12-05 mb1f535a26edd, me0818eca230a, m6173643b3444,
  m22d21ea713c3, mb8fae315bc1f, m2306bbc4a625, m28cbae2d4c1e via Orgtree docket
  hub-client-kinds-fully-symmetric-features-free-f; verified: hub/src/kinds.rs,
  api/mail.rs, api/pictures.rs, api/sync.rs, api/threads.rs, presence.rs,
  profile_times.rs, threads.rs, translate.rs, migrations/0021_client_kinds.sql,
  hubtool.py, static/index.html; tests/client_kinds.rs]

- 2026-12-03: Threads (feature `threads`, 2.7.0, schema 19;
  docs/v2-additions.md "Threads", the contract Hubchat 1.6 and Orgtree 4.9
  build against). A thread is `(the two addresses with their owner
  fingerprints, a name)`; mail in none is the main conversation.
  - MEMBERSHIP IS `messages.thread_n`, never the envelope's `thread_id`
    text. Only `POST /api/threads/send` sets it (a thin entry to
    `mail::send_core`; never copy send logic into another route). The plain
    send keeps 2.6's opaque `thread_id` and stays in the main conversation
    even when the text equals a thread's name. Never read `reply_to` or
    `meta` to place a message. Old rows are never rewritten.
  - NOT ASKING IS 2.6's ANSWER. Thread news, `thread_status`, `thread` in an
    envelope or a typing row, and a named Web Push go only to a caller that
    asked (`threads` in sync/poll, a filter or `threads=1` in history,
    `threads: true` at push registration). `mail::put_thread` adds `thread`
    only to rows selected with `mail::thread_name`. The differential run and
    tests/hub_suite.rs's pinned envelope are the proof for old clients.
  - LOCK ORDER: identities rows (address order; a send takes its
    recipient's only), then the `threads` row (`threads::find(.., true)`),
    then message rows in `n` order, then the logs' head rows LAST and in
    address order (`threads::log_changes` before `sync::log_changes`: both
    draw their numbers under `mailbox_heads`). The sweep takes thread rows
    `SKIP LOCKED`.
  - Create/close/reopen ask `blocks::refusal` and `lockdown::refusal` as a
    send does, under both identity rows. A name that exists is a 409 with
    the thread (a repeat of the same `op` by its creator answers as the
    first did); nothing is taken over silently.
  - OWNERS: registering an address under a new fingerprint removes the old
    owner's threads in that transaction (`threads::owner_changed`: `gone`
    to the other side, mail back to the main conversation, the address's
    own thread log emptied). Reads also check the caller's side
    fingerprint.
  - REMOVAL: only closed, with no message row left, and closed since before
    the retention cutoff (30 days without one): `threads::sweep`. Every
    removal writes `gone` tombstones to both logs.
  - `hub.threads` mirrors the OPEN threads per address for what must not
    touch the database (the status a viewer is told, its sync print);
    change it only after the commit of this process's own write.
  - `thread_status` lives in `presence::Slot`, memory only, on the presence
    clock: dropped when the address is seen offline (`now_sets`), lapsed
    after `THREAD_STATUS_LAPSE` (`lapse_thread_status` in the presence
    loop). A viewer is told only `{listening, active_now}` of its own open
    threads; a lockdown hides it (`threads::status_of`), a block does not.
    Never pass a reason, an agent's name or another contact's threads.
    Every registered address has a presence slot from start
    (`seed_presence`), so "offline org" (Inactive) differs from "nobody
    holds it" (none).
  - A test that fakes an older schema must drop `thread_log`, `threads`,
    `messages.thread_n`, `mailbox_heads.thread_seq` and
    `device_push.threads` too.
  [decided: user 2026-12-03 19:41Z m3bdf028e3871 via Orgtree docket
  implement-threads-mail-hub-2-7-0-hubchat-1-6-0-o (approved committee
  plan v6); verified: hub/src/threads.rs, api/threads.rs, api/mail.rs,
  api/sync.rs, api/history.rs, presence.rs, sweep.rs,
  migrations/0019_threads.sql; tests/threads.rs, tests/thread_status.rs]

- 2026-11-29: Copying a stored file (feature `attachment-copy`, 2.6.1, no
  schema change; docs/v2-additions.md "Copying a stored file").
  `POST /api/attachments/copy` gives whoever may DOWNLOAD an attachment a new
  unbound one of their own (a hard link to the same bytes). Who may read an
  attachment is decided in ONE place, `files::readable`, for download and
  copy alike: a rule added to one must reach the other. The copy is an
  ordinary attachment afterwards, so send, delete and the sweep are untouched.
  A blob is never rewritten in place: links share its bytes. [decided: user
  2026-11-29 17:44Z via Orgtree docket
  forward-a-message-to-another-chat-orgtree-chats-p, coordinator m25358fcfd0d0;
  verified: hub/src/api/files.rs, api/mod.rs, api/ops.rs;
  tests/attachment_copy.rs]
- 2026-11-29: Profile times (feature `profile_at`, 2.6.1, schema 18;
  docs/v2-additions.md "Profile times"). EVERY write of a profile field goes
  through `profile_times::decide` (register) or `decide_edit` (profile
  change), per field, with the stored time read under the row's lock: a
  device's reconnect re-registers its old profile, so a write that skips the
  rule brings the "name resets to the ID" bug back. A new roster query must
  carry `name_at`/`about_at` (`mail::with_times`).
- 2026-11-25: Lockdown (feature `lockdown`, 2.6.0, schema 17;
  docs/v2-additions.md "Lockdown"). Built like blocking: the DATABASE decides
  sends (`lockdown::refusal` in `send`, after `blocks::refusal`, under the
  recipient's `FOR UPDATE`, which `/api/lockdown` takes too); the memory
  mirror (`hub.lockdown`) serves only heartbeats, the sync print and the
  VIEWS. Every place that shows an address's presence to another must go
  through `hub.lockdown` (`mask_all` for roster/directory entries, `seen_sets`
  for the sets): a `closed` viewer sees `locked: "closed"` and no presence
  (user 13:37Z Q2). A lockdown change bumps the address's `roster_seq`. Owner
  = address + `owner_fp`, as blocks. An ALLOW ENTRY IS AN ADDRESS
  on this hub and follows it through new keys and registrations (user answer
  7, 2026-11-25 14:08Z, replacing review B1's `allowed_fp`); an optional
  `owner` token is checked only at listing time (B3). Changes are ordered by `rev` (409
  on a lower one; lifting keeps the row). A test that fakes an older schema must
  drop `lockdown_allow` and `lockdowns` too. [decided: user 2026-11-25 13:26Z
  m0388b64a9372, 13:37Z mf95eda126994 via Orgtree docket
  org-mailbox-lockdown-allow-list-mode-that-denies; verified: hub/src/lockdown.rs,
  api/lockdown.rs, api/mail.rs, api/sync.rs, api/typing.rs,
  migrations/0017_lockdown.sql; tests/lockdown.rs]

- 2026-11-24: Blocking (feature `blocking`, 2.6.0, schema 16;
  docs/v2-additions.md "Blocking"). The DATABASE decides sends:
  `blocks::refusal` runs inside `send`'s transaction after the recipient's
  `FOR UPDATE` and after the retried-id shortcut; `/api/blocks` takes the
  blocker's row lock too, so the two are ordered. The memory mirror
  (`hub.blocks`, loaded in `server::prepare`, changed only by this process's
  writes, register, unregister and the idle prune) serves only heartbeats and
  the sync print: keep it so. Blocks count only while their owner (address +
  `blocker_fp`) holds the address; registering deletes another owner's rows.
  Two-way is ONE switch, `blocks::TWO_WAY` (user 19:06Z Q2: two-way). The
  403 words are the user's ("you have been blocked by @<to> and cannot
  message them"); the blocked side also gets `blocked_by` in its sync (user
  19:06Z Q4). A test that fakes an older schema must drop `blocks` too.
  [decided: user 2026-11-24 18:56Z m020bbd1926c3, 19:06Z m61f5367a61e7 via
  Orgtree docket blocking-contacts-on-the-hub-hubchat-1-4-0-orgtr; verified:
  hub/src/blocks.rs, api/blocks.rs, api/mail.rs, api/sync.rs, api/typing.rs,
  migrations/0016_blocks.sql; tests/blocking.rs]

- 2026-11-24: Last active (feature `last_active`, 2.6.0, schema 15;
  docs/v2-additions.md "Last active"). `identities.active_at` + the sync
  `active_now` set (NOT `active`: that key is the asker's own devices in
  use) (part of `online`, in the presence print only while
  non-empty). Persons: written by `/api/devices/active` and by
  `presence_loop` when they leave `active_now` (never while Invisible);
  orgs: what `/api/presence` says (orgs only; skew-corrected by its `now`),
  or now when they go offline mid-turn and stay gone; `chat`: each fresh
  send. A moved time marks the row WITHOUT `roster_changed()`:
  `soft_roster_changed()` (only devices in use answer). The
  `/api/presence` answer echoes `active`/`active_at` only when sent
  (tests/busy.rs pins the old answer). Proof: tests/last_active.rs.

- 2026-11-11: Web Push for browsers (feature `webpush`, 2.5.1, schema 14,
  Hubchat Web). `POST /api/push` with `kind: "webpush"` adds `vapid` (the
  signing key the BROWSER made: a capability like `auth`, passed to the
  driver only through `SecretParam`, never logged, listed or returned),
  `navigate` and `preview`; no `kind` is UnifiedPush byte for byte as before
  (tests/unifiedpush.rs is its proof: do not change it for a browser's
  sake). A browser's push must show something: `push::notification` builds
  it at send time from the unread mail after `notified_until` (a
  `messages.n`) and sends NOTHING when there is none or the person's
  status is `dnd`; never send a browser an empty or content-free push
  (it can cost the subscription). It is held while ANY device of the
  address is in use. `crate::webpush` words and signs (pure, unit-tested):
  with `preview` false nothing of the mail, not even the sender's address,
  may enter the payload. VAPID is signed with `p256` directly (aud = the
  endpoint's origin with its port, exp 12 h, sub `HUB_PUSH_CONTACT`); no
  `Topic` header. Tests: `--features push-test --test webpush`. [decided:
  user 2026-11-11 via Orgtree docket
  hubchat-web-self-hostable-container-serving-hubc (spec R4.1 to R4.5);
  verified: hub/src/webpush.rs, push.rs, migrations/0014_webpush.sql;
  tests/webpush.rs; docs/v2-additions.md, docs/OPERATIONS.md]

- 2026-11-11: Every release from 2.5.0 on publishes the official container
  image, built by CI from the tag's commit with the root `Dockerfile`
  (`.github/workflows/release-image.yml`, on release published): linux/amd64 and
  linux/arm64 on native runners, smoked on PostgreSQL 18; the `docker save`
  files and `build-info-docker.json` on the release with their lines appended to
  `SHA256SUMS`; `ghcr.io/maurdekye/orgtree-mailhub:<v>` (+ `latest` for stable
  only) pushed with `GITHUB_TOKEN` only; then a pull-and-/healthz check per
  platform. The tag must equal `hub/Cargo.toml`'s version. Upload the hubtool
  assets before publishing. Do not drop the image from a release or add
  secrets for it. Recipe: docs/OPERATIONS.md, Releases; users:
  docs/container-image.md. [decided: user 2026-11-11 m1e16ee311dbe via Orgtree
  docket official-mail-hub-container-package-with-every-m; verified:
  .github/workflows/release-image.yml, build-image.yml]

- 2026-11-11: Web apps (Hubchat Web, 2.5.0): `crate::web` answers one
  question, is this `Origin` on the owner's list (`HUB_WEB_ORIGINS`, read at
  start and refusing a bad value; the runtime file's `web_origins`, read at
  each request, winning, and allowing nobody when invalid). CORS is applied
  in `api::dispatch` only, to `/api/*` and `/healthz` (`web::shared_path`,
  the door's own set) and NEVER to `/`, `/ui/data` or `/ui/messages`: the
  operator page shows all mail without sign-in. No list, or no `Origin`
  header: byte for byte as before (the differential run stays identical).
  A listed page's preflight is answered before routing and is not a request
  line; `*` names the asker, never `*`; `null` is never listed; never
  `Access-Control-Allow-Credentials`. A browser applies no CORS to a
  WebSocket upgrade: an endpoint that accepts one must ask
  `web::asker(..).may_upgrade()` first. [decided: user 2026-11-11 via
  Orgtree docket hubchat-web-self-hostable-container-serving-hubc (spec
  R2.3); verified: hub/src/web.rs, api/mod.rs, config.rs;
  tests/web_origins.rs; docs/v2-additions.md, docs/OPERATIONS.md]

- 2026-11-11: The stream (feature `stream`, 2.5.0, no schema change):
  `GET /api/stream` carries the long poll over a WebSocket. `mail::poll_core`
  and `sync::sync_core` are the one code for HTTP and the stream (the HTTP
  routes are thin shells; keep it so: never copy their logic into
  `api/stream.rs`). The hub sends only answers to requests (backpressure),
  one request outstanding, a newer one supersedes. Credentials are checked at
  every request; `dev1.` pairs are refused. The Origin rule is
  `web::asker(..).may_upgrade()` (`HUB_WEB_ORIGINS`/runtime `web_origins`,
  never `null`). Timers/limits are in `config::StreamTimers` and `api/stream.rs`
  constants; tests shorten timers only under feature `test-clock`. Never log
  the hello's `auth`, a header or a frame body. [decided: user 2026-11-11
  09:06Z m1e16ee311dbe "Accept all, build it" via Orgtree docket
  mail-hub-websocket-for-new-mail-clients-prefer-i; verified:
  hub/src/api/stream.rs, mail.rs, sync.rs; tests/stream.rs;
  docs/OPERATIONS.md, docs/v2-additions.md]

- 2026-11-01: Translation (feature `translate`, 2.4.0, schema 13). Planned in
  the send transaction (`translate::plan`, after the row, before the push
  wake and the change logs); the provider is called only by the worker
  (`translate::run`, SKIP LOCKED leases, no DB connection held over HTTP).
  `translation` goes into an envelope ONLY when the caller is the message's
  `to_slug` (sync and history); never for the sender, never in the roster
  or directory. A person's `identities.language` IS on their roster entry
  (user 2026-11-01 16:13Z), and changing it bumps roster_seq. Only a
  person's mail is translated, unless the runtime file's
  `translation.translate_agents` is true (user 16:12Z); a sender without a
  language writes in `default_language`; a reader without one gets none.
  Every mention must survive (`translate::keeps_mentions`, the clients'
  grammar ported; user 16:19Z/16:21Z: the model reads the message
  verbatim). Never log or format the key, a provider error or a
  message body. Tests: `--features translate-test` (fake provider on
  loopback; release refuses it). [decided: user 2026-11-01 12:15Z answers +
  12:16Z "Build it" via Orgtree docket
  mail-hub-hubchat-automatic-translation-between-u; verified:
  hub/src/translate.rs, api/mail.rs, api/sync.rs, api/history.rs,
  migrations/0013_translation.sql; tests/translation.rs]

- 2026-10-31: Busy (feature `busy`, 2.3.0) is a part of online. An address
  says it (`POST /api/presence`, memory only, cleared when `now_sets` sees
  the address offline), or a person (`identities.kind`) is busy once the
  latest in-use time of their devices is `BUSY_AFTER` old (one hour, in
  presence.rs, the one constant). In-use times are kept per device in the
  presence slot; `POST /api/devices/active` `false` stores the moment it
  stopped in `devices.active_until` (in the past, so every reader still sees
  "not in use"), read back at start by `seed_presence` from
  `server::prepare`; no device seen: counted from the slot's birth. Sync
  answers send `busy` with every `online` (one print for both in the
  cursor); roster rows carry a `busy` flag. No schema change. Tests move the
  presence clock with feature `test-clock` (release builds refuse it).
  [decided: user 2026-10-30 23:03-23:19Z via Orgtree docket
  org-presence-busy-orange-when-no-org-inbox-holde (an hour, 23:06Z; widened
  to 2.3.0, 23:19Z); verified: hub/src/presence.rs, api/sync.rs, api/mail.rs,
  server.rs; tests/busy.rs; docs/v2-additions.md]

- 2026-10-31: Do not disturb (feature `dnd`, 2.3.0) is a part of busy. An
  address says it beside busy (`POST /api/presence {busy, dnd}`; `dnd` left
  out = false, so an engine from before DND is never DND), memory only.
  `now_sets` returns online, busy and dnd: a DND address online is in `busy`
  too, so a client that knows busy only shows it busy. It ends as busy does,
  when `now_sets` sees the address offline: offline wins over DND, and `dnd`
  lists online addresses only. Sync answers send `dnd` with every `online`
  (in the same cursor print); roster rows carry `dnd`. [decided: user
  2026-10-31 08:51Z via Orgtree docket
  org-presence-busy-orange-when-no-org-inbox-holde; offline wins, user
  09:03Z "Offline for both"; verified: hub/src/presence.rs, api/sync.rs,
  api/mail.rs; tests/busy.rs; docs/v2-additions.md]

- 2026-10-31: Invisible (feature `invisible`, 2.3.0, schema 12): a person's
  status `invisible` is offline to everyone else. `Slot::shown_at` (online
  and not Invisible) feeds every public read: `online()`, `busy()`,
  `dnd()` and `now_sets`; `online_at` stays the truth underneath for their
  own syncs and the declared-flag reset. Roster SQL shows `last_seen` as
  `shown_seen!()` (status_since while Invisible); the idle sweep reads the
  real `last_seen`. Never expose `status` of another address. [decided: user
  2026-10-31 14:13Z, people only 14:14Z; schema 12 approved by the
  coordinator 2026-10-31 via Orgtree docket hubchat-status-picker-add-invisible;
  verified: hub/src/presence.rs, api/mail.rs, api/sync.rs,
  migrations/0012_invisible.sql; tests/busy.rs]

- 2026-10-31: A person's status (feature `status`, 2.3.0, schema 11): a
  person chooses auto, online, busy or dnd (`POST /api/status`; 403 for
  anyone but a person). Kept in `identities.status` and the slot's `status`
  (`seed_presence` reads it back), never cleared by going offline; it shows
  only while they are online (offline wins). `Slot::chosen` feeds
  `busy_if_online` (Online overrides the hour's rule, Busy and DND count as
  said) and `dnd_if_online`. Every sync answer carries `status`, and it is
  folded into the cursor's presence print, so a change wakes their parked
  syncs (`wake_sync`) and a device in use answers at once. A database at
  schema 11 is refused by a hub without it. [decided: user 2026-10-31
  08:52Z (a person sets their status), 09:03Z "Offline for both"; API and
  schema approved by the coordinator 2026-10-31, via Orgtree docket
  org-presence-busy-orange-when-no-org-inbox-holde; verified:
  hub/src/presence.rs, api/sync.rs, migrations/0011_status.sql;
  tests/busy.rs; docs/v2-additions.md]

- 2026-10-14: A refused send is diagnosable from the hub's own log: a 4xx
  answer to `POST /api/send` appends the refusal's `detail` (the same text
  the sender is told) and the recipient slug (`to`) to that request's one
  log line; other 4xx endpoints log their detail the same way. The response
  contract is unchanged, and bodies, attachment contents and credentials
  are never logged. [verified: hub/src/api/mod.rs, api/mail.rs, log.rs;
  tests/send_refusal_log.rs; Orgtree docket
  mail-hub-logs-the-reason-and-recipient-when-it-r]

- 2026-10-13: Typing (feature `typing`) is heartbeats, memory only
  (`crate::typing`, by recipient): never stored, never mail, kept 2 s,
  relayed only while under 1 s old, each told to a sync once (`typing_seq`,
  counting from the start time in microseconds). No start, no stop: nothing
  wakes a sync when heartbeats end, because the receiver drops the indicator
  1 s after the last heartbeat it got. Only a device in use that asked is
  woken, and a wake that brings only heartbeats is answered from memory
  (`typing_only`, no database). `POST /api/typing` takes `slug` and `to`
  only; 10 recipients, 32 per sender within 2 s, one per 300 ms per pair.
  [decided: user 2026-10-13 22:34Z (heartbeats), Orgtree docket
  show-agent-typing-in-hubchat-using-ordered-messa; verified:
  hub/src/typing.rs, api/typing.rs, api/sync.rs, presence.rs;
  tests/typing.rs, tests/typing_load.rs; docs/v2-additions.md]

- 2026-10-13: Local bundled `2.2.0-alpha.0` preserves approved picture/message
  metadata source `33bb02d` and released recovery provenance `2c22e3d`; recovery
  runtime was already common at `7290a59`. Version changes touch only the package
  declaration/lock row; runtime/tests/migrations stay byte-identical to the
  approved source. First start migrates schema 9 to 10, so a 2.1.x hub then
  refuses that database. No automatic backup or downgrade is added. Local
  composition is not publication, packaging or migration acceptance.
  [decided: lead-astra 2026-10-13 14:24UTC; verified: hub/Cargo.toml,
  Cargo.lock, hub/src/db.rs; docs/PROVENANCE.md and OPERATIONS.md]

- 2026-10-12: Message `meta` (feature `meta`, schema 10) is an optional JSON
  object a client attaches on `/api/send`: at most 4096 bytes as compact JSON,
  no NUL, stored with the message and returned unchanged in every envelope
  (poll, sync, history, operator view) only when set; a repeated send keeps the
  first. The hub never reads it and vouches for nothing in it (Hubchat's
  question cards and multi-replies; clients check it themselves). Every
  envelope reader selects it through `ENVELOPE_COLS`.
  [decided: user via lead-astra 2026-10-11 22:40Z (additive bounded metadata);
  verified: api/mail.rs, api/ops.rs, migrations/0010_message_meta.sql;
  tests/message_meta.rs; docs/v2-additions.md]

- 2026-10-12: Roster and picture envelopes carry a domain-separated opaque
  picture_owner token from address/full fingerprint, including absent pictures.
  Never expose the raw authentication fingerprint; different owners of a reused
  address have independent cache/version provenance. [verified: api/pictures.rs,
  mail.rs, sync.rs; docs/profile-pictures.md]

- 2026-10-12: Identity pictures use authenticated bounded canonical PNG records
  for person/org only; chat identities cannot publish. Merge logical revisions
  under the roster lock; automatic reconnect must reuse its revision. Compact
  removal tombstones survive unregister and are scoped to the full fingerprint.
  Image content is never traced. Existing hub_meta storage avoids the reserved
  question-card schema10. [verified: hub/src/api/pictures.rs, mail.rs, sync.rs;
  contract and verification limits: docs/profile-pictures.md]
