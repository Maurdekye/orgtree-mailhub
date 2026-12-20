# Local route key comparison

Private `copy-test` builds support `orgtree-mailhub route-key list --json`.
The only connection is to the existing local PostgreSQL database specified
by `HUB_DATABASE_URL` and optionally `HUB_DATABASE_PASSWORD`. Use one
loopback address or an absolute Unix socket directory. Plain `localhost`
uses 127.0.0.1. Specify ::1 explicitly for IPv6. Remote hosts, host lists
and redirects through a remote hostaddr are rejected before connecting.
The command never contacts a hub or reads its admission tokens.

Use a dedicated database login with CONNECT to this database, USAGE on
schema `mailhub` and SELECT on `mailhub.route_key_listing` only. No grant
on underlying tables is required. Inspection performs a single query in a
read-only snapshot. It runs no migrations, identity initialization or repair.
Unavailable configuration, absent public state and inconsistent chains
produce a nonzero exit, empty stdout and a generic error.

The operator and user independently identify the saved endpoint over a
trusted channel. Compare its full lowercase UUID, version string, role and
entire fingerprint. A fingerprint is `ed25519-sha256:` followed by the
64 lowercase hex digits of SHA-256 over the 32 public key bytes. Compare
all four fields exactly. Restart comparison if the key rotates. Historical
matches cannot authorize a different current key. Output does not identify
an endpoint, enroll a device or authorize automatic trust.

The [synthetic fixture](route-key-comparison-v1.json) gives the exact
`initial` and `rotated` response shapes. Schema 33 backfills original
version 1 during migration. Private startup creates an initial public key
and its signing seed together with a UUID and root fingerprint marker
in one transaction. If the seed is missing but the marker, public history,
signed mail or cancellation evidence survives, restore from the original
backup. The hub refuses to mint another version 1. Loss of every trace
of initialization is indistinguishable from genuine first use.

Startup checks the latest public key
against the signer before serving. Retained entries use the
[wire endorsement chain](multi-hub-v1.md). Future rotation must lock the
same hub identity and atomically replace the signing state and append the
endorsed public entry while marking the previous key historical. There is
no rotation command in this change.
