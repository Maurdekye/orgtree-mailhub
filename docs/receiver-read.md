# Private receiver verification

This candidate uses a default-off Cargo feature, `receiver-read`. Build the
server alone with that feature for disposable receiver checks. There is no
runtime switch or capability announcement. The Dockerfile still selects the
default build. A receiver cannot create signed traffic, even on a fresh hub.

| Surface | Default | receiver-read alone | copy-test (debug only) |
| --- | --- | --- | --- |
| Schema at startup | 35 | 35 | 35 |
| Public keys on admitted GET /healthz and local route-key list --json | absent | existing history only | fixture history |
| Authenticated v2 envelope projections in sync, poll, history, conversations and threads | ordinary | verified local owner | fixture owner |
| GET /api/messages/{id}/routes | unavailable | visible owner, original sender only after cancellation | same visibility |
| POST /api/sync with route_updates, including sync frames | ignored | scoped journal reads | scoped journal reads |
| POST /api/poll with route_updates | ignored | ignored | per-address journal |
| POST /api/unread-membership | unavailable | authenticated snapshot | authenticated snapshot |
| Explicit copy on /api/send or /api/threads/send | v2 ignores extension | 422 before enqueue | fixture acceptance |
| POST /api/messages/{id}/routes | unavailable | unavailable | fixture publication |
| New signer, observation exchange | off | off | fixture only |
| Routing feature strings | none | none | none |

`copy-test` includes `receiver-read` and `route-test`. The latter alone
enables only fixture observations and still rejects non-debug builds. Never
combine either test flag with an alpha build. Ordinary v2 sends, receipts,
custody and cancellation remain available. A receiver refuses a plain send
reusing a retained signed message for the same parties. A local cancellation
may retain the existing tombstone outcome. No journal writer or settlement
publisher is present in the receiver. Sync retains ordinary mail side effects.

After existing migrations, receiver startup reads the public chain and checks
the recorded hub UUID and root fingerprint. It never initializes signing
state. A blank legacy store returns no comparison key. Retained evidence
without its marker fails startup. The local inspection CLI still uses only
the public view. That listing cannot establish signer recoverability.
Secure anonymous health stays redacted. Only one matching local fact with
a valid canonical signature under its recorded version can grant a read.
Other holders' facts remain reports. Clients still verify their pinned
keys, conversation binding, full body and ordered attachment bytes.

## Receiver package boundary

Hubchat can recover one ID by GET, read journal pages through HTTP or
stream sync, and request unread membership. Orgtree can read direct-copy
envelopes on poll and recover a single ID by owner-scoped GET. A multiplexed
poll journal is separate follow-up work and outside this package.

For sync, an omitted or null route_updates field requests no page. Other
non-string values get 422. An empty or unrecognized string requests a
reset. Resume with the returned cursor for the same owner and device.
On ordinary sends a retained copy is a taken ID. Both block and lockdown
refusals precede that conflict, including the pre-body lockdown check.
An accepted ordinary v2 retry retains its existing behavior.

## Private source correction for retained rows

With receiver-read, a message is ordinary only when copy_envelope,
copy_plan and copy_targets are all SQL NULL. JSON null is evidence of a
damaged row. A duplicate local fact, missing key, bad signature, mismatched
digest, inconsistent filing or malformed local file descriptors cannot
produce a fallback envelope. A verified local fact for another account hides
the row from this viewer. No synthetic marker is sent. Body reads also check
the projection. Membership never converts a surviving reservation to a
legacy ID. This cannot recover a row stripped of every distinguishing trace.
An upload owner alone does not distinguish a copy from a plain fixture send.

Poll withholds failed rows without stamping polled_at. A list cannot show
their preview. Sync (including stream) and history refuse a damaged page
with 503 and no continuation. Retry the same cursor after repair. This
can delay ordinary mail. A verified different owner's row is outside the
view and can be passed without custody. Both cursor custody and explicit
ACK recheck eligibility under ordered message locks. Ordinary side effects
for earlier valid pages still apply. The local signed fact is the authority
for GET and journal metadata, which do not carry a message envelope.

The poll window still stops at 500 candidates. There is no per-request
participation signal. Old readers can ignore extensions on a valid copy.
This patch does not authorize mixed-client rollout, receipt policy changes,
protected dispatch, queue progress, or discovery. Keep the debug fixture
separate from product signature verification. Exercise receiver_read in
both modes before using the source candidate.

## Verification plan pending clearance

1. Build the pinned v2.11.0 baseline (1c1894a8) and the candidate in separate
   serial phases. Record binary hashes before changing feature sets.
   Use locked offline single-job builds. Check default and receiver-read
   alone, including the actual optimized receiver binary. Confirm no debug
   feature in either product build. Keep all runs on disposable PG18.
2. For each mode create a distinct isolated cluster and data directory.
   Check the connected data directory on the same connection before CREATE.
   Use the baseline to populate schema 28 with a main and named message,
   queued, delivered and read mail, a cancelled ID, an attachment and a
   spilled body. Save IDs, owner tokens, UUID, cursor, receipt states and
   byte hashes. Shut the baseline down before upgrading.
3. Start the selected product binary, verify schema 35 and unchanged
   identity, mail, states, blob hashes and cursor continuity. Verify no
   signing initialization, advertisement or publication. Check ordinary
   send, sync, attachment retrieval, receipt and cancellation. Reopen and
   repeat the persistence comparisons. Never downgrade a database or
   reuse the early schema 34 branch that skipped migration 33.
4. Run `hub/tests/receiver_read.rs` serially in both modes. The extra
   receiver-only case checks block and lockdown precedence and legacy
   retries. Separately run `route_updates_optional_cursor_over_http_and_stream`
   in the stream suite with test-clock alone and with test-clock plus
   receiver-read. The clock fixture is excluded from packaged binaries.
   The public-only synthetic fixture seeds a signed row and journal pointer
   with no private key stored. Check receiver visibility, replacement owner,
   tamper refusal, secure redaction, missing marker and unchanged signer table.
   For binary-level verification separately prepare retained copies with
   the reviewed debug fixture, stop it, then reopen with the receiver alone.
   Verify the seed-denied operator view and journal reset and recovery
   against those copies. Keep the prior debug pair receipts separate.
5. Require named outcomes, exact flags and hashes, isolated teardown and
   independent review. No sender dispatch, deployment or feature discovery
   is part of this verification.
