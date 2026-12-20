# Private fixture for route metadata

Use only disposable databases with the debug copy-test feature. This
candidate applies public key history at 33 before the metadata journal at
34. Never reuse databases from the earlier journal-only branch. Their
version number skips 33. No capability is advertised.

A populated 33 has signed live copies and may retain cancelled facts.
Upgrade leaves the new journal empty. Recover these facts by message ID.
The hub records changes made after upgrade in the journal. On startup
a surviving journal head or signature pointer also proves prior use,
even when the original messages and cancellation records have expired.
If the signer is missing, restore the original signing state and history.
A working public listing alone cannot establish signer recovery.

## Authority and replay

The existing credential proves control of the sender account. The hub
cannot tell which installation originated a shared-secret send or whether
another hub has a pending attempt. The originating outbox must resolve
those attempts and seal its plan durably before publishing. Fixture clients
that hold the same credential are inside that trust boundary.

POST merges into the sender's live copy or retained cancellation record
under the same row lock as cancellation. It requires the unchanged local
fact. Remote reports are structurally checked and must match its tuple.
Only a separately trusted key can confirm a remote report. A seal requires
all accumulated facts, then keeps them immutable across generations. A
local cancellation is final even if a sender report arrives later.

Only the local cancellation handler can establish this hub's terminal
outcome. A genuine already-read or already-delivered refusal on a signed
copy commits the outcome and journal pointers before returning the usual
409. Store only "refused" in the outcome. Publication can echo that
result without learning whether an unread copy could still be cancelled.
A conflicting terminal result returns 409 copy_conflict before deletion.
To retry a refused cancellation, first publish pending at a higher
generation. Unsigned mail keeps the ordinary cancellation path.

The private fixture limits a manifest to the same 64 KiB as an inline body
because a poll may include 500 envelopes. On a live copy, measure the
merged document with one local cancelled outcome, replacing the local
entry if present. This leaves space for the longest local result without
charging twice for a refusal or its retry. A tombstone already has its
final local outcome. Reject over-limit input or merged state without
partial updates. Resolve this fixture limit before public
negotiation. The original generation and intended leg count identify a
replay together with the content digest and conversation reference. Keep
the original push assignment. A pre-34 unsealed copy has no recorded
leg count. Recover it with GET instead of guessing the count on a send.

## Independent replay stream

Each owner retains the last 1,024 journal pointers. A transaction locks
these heads in sorted order after ordinary mailbox locks. A new acceptance,
a changed manifest and a new local cancellation outcome each append one pointer
per distinct owner. Identical reports do nothing. Notify parked readers
after commit.

Return the current visible facts at each pointer in order, including
repeated IDs. A repeatable read checks the owner, revocation, visible
side and local receipt signature. Skip deleted, replaced and unavailable
copies while advancing the cursor. A cancelled recipient sees no facts.
A page scans up to 64 entries per owner. Divide 1 MiB of estimated change
bytes across requested viewers. An oversized first entry, missing journal
position, invalid cursor or restart requests the normal GET recovery.
A shared-credential poll has no device identifier and uses its own scope,
separate from device-signed polls and sync. Store cursors per receiver.
On optional metadata failure after a poll claim, preserve ordinary delivery
and retry from the last committed cursor when the section is absent.
