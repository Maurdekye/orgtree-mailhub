# Private receiver verification

How a hub reads the copies it retained. Written in December 2026 for a separate
receiver build (the Cargo feature `receiver-read`); since 2.13.0 there is no such
build. Every hub does what this page says, and also accepts and signs copies
([multi-hub-v1.md](multi-hub-v1.md)).

`copy-test` and `route-test` are fixtures for the tests; release builds refuse
them.

After the migrations, startup reads the public chain and checks the recorded hub
UUID and root fingerprint. Only a database that never had a signing key gets a
new one: retained evidence without its signing key fails startup. The local inspection CLI still uses only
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

A message is ordinary only when copy_envelope,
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
