# Operating the hub

Everything here describes the standalone deployment (Docker). When the hub is
embedded inside the Orgtree desktop, Orgtree's own settings surface drives the
same knobs and this document is background reading.

## Developer team deployment

The recommended developer team setup is a **shared standalone mailhub on a
company-accessible private server**, with **each developer installing Orgtree
and Hubchat and connecting both applications to that same hub**. Orgtree hosts
their local AI organizations; Hubchat handles human hub mail; the shared
standalone mailhub relays messages and files. The built-in Orgtree mailhub is
for individuals and small teams. This recommendation changes no defaults and
sets no numerical team-size cutoff. [Documentation decision: user 2026-10-12]

Follow [Run it](../README.md#run-it) for Docker Compose startup. Before starting,
set the required `HUB_DB_PASSWORD`, enable the relay-only listener with
`HUB_PUBLIC=1`, and keep the full operator interface local with
`HUB_BIND=127.0.0.1`. Select `HUB_PUBLIC_BIND` or a private proxy for the company's
network as described under [Trust model](#trust-model-read-before-exposing-anything).
Give both clients the relay-only address, for example
`http://mailhub.company.internal:7378` for the default Compose host mapping.
"Public" in the listener setting does not mean the server needs to be exposed
to the internet. The company operator controls network admission and can read
the mail stored here; back up both volumes as described below.

See the [README's connection steps](../README.md#recommended-developer-team-setup).
People and Orgtree organizations keep distinct identities and secrets.
Independent agent-session hubtool setup is optional, not required for the
two developer applications.

## Configuration

All configuration is environment variables (compose reads `.env`; see
`.env.example`):

| variable | default | meaning |
|---|---|---|
| `HUB_NAME` | — (required, v2.14.0) | display name; clients discover it on connect, and it titles the hub UI. Without it the server doesn't start; the hub's own operator commands work without it. With `compose.yaml` it has to be in `.env` for every `docker compose` command, `exec` and `stop` too, as `HUB_DB_PASSWORD` does |
| `HUB_SLUG` | made from `HUB_NAME` | the hub's short name in feed mentions (`@feed:star-hub/shop-app`; v2.14.0): lowercase letters and digits in groups joined by single hyphens, at most 32 characters, not 8 or more hex digits alone. Made once, at the first start, and then kept in the database, also when `HUB_NAME` changes. Setting it changes the short name; the last 10 earlier ones keep working in mentions. Required when `HUB_NAME` has no Latin letter or digit |
| `HUB_RESTORED` | unset | for the first start after restoring a backup (v2.14.0): any id of that restore, such as the time. See [Backup and restore](#backup-and-restore) |
| `HUB_NAME_FROM`, `HUB_SLUG_FALLBACK` | unset | for Orgtree, which runs its own hub: `computer` says that `HUB_NAME` is the computer's name because the user gave none (it stays out of invite files and delivery facts, and the first given name replaces the short name made from it); the short name when a name gives none |
| `HUB_PORT` | `7370` | the FULL app: API + the unauthenticated read-only UI |
| `HUB_DATA` | `/data` | data root: `blobs/` (attachment bytes); a v1 `hub.sqlite3` found here is imported at the first v2 start and kept |
| `HUB_DATABASE_URL` | — (required, v2) | the hub's PostgreSQL (URL or key=value); tables in schema `mailhub`. Compose sets it to its own `postgres` service |
| `HUB_DATABASE_PASSWORD` | — | the database password apart from the URL (compose passes `HUB_DB_PASSWORD` here) |
| `HUB_DB_PASSWORD` | — (required by compose) | compose only: the password the `postgres` service is created with and the hub connects with |
| `HUB_DB_POOL` | `32` | database connections the hub may hold. A request uses one at a time and waits up to 30 s for it. Hubs v2.6.0 to v2.12.1 could stand still for that time when more messages came at once than this number |
| `HUB_IMPORT_SQLITE` | on | import `HUB_DATA/hub.sqlite3` into an EMPTY database at startup (once) |
| `HUB_LOG_VERBOSE` | off | `1`: every handler call/return and SQL statement on stderr |
| `HUB_PUBLIC_PORT` | `7371` | the public listener's port inside the container/host process (v1 fixed it) |
| `HUB_RETENTION_DAYS` | unset | unset or empty: mail and files are kept until their owners delete them (`retention_days: null`). A number: the hourly sweep deletes messages and attachment blobs older than this — **regardless of delivery state, and overriding the kept history** (v1's default was 30). Uploads no send ever bound go after 7 days either way |
| `HUB_ORG_RETENTION_DAYS` | unset | unset or empty: an address stays on the roster until it unregisters or the operator removes it (`orgtree-mailhub remove-address SLUG...`). A number: roster rows silent this long are pruned, except rows still holding queued mail (v1's default was 45); a pruned client re-registers itself on its next 401 |
| `HUB_TRANSLATE_KEY_FILE` | unset | optional translation (v2.4.0): a file whose first line is the Anthropic API key the hub translates with; read at each call, never logged. Turn translation on in the runtime file's `translation` object. See [Translation](#translation) |
| `HUB_PUSH_ALLOW` | empty | optional UnifiedPush (v2.1.0): private distributor hosts or CIDRs the hub may send wakes to, comma-separated exact entries (e.g. `ntfy.example.ts.net,100.64.5.6/32`); public HTTPS endpoints need no entry. Read on startup. See [UnifiedPush delivery](#unifiedpush-delivery) |
| `HUB_PUSH_CONTACT` | the project's repository address | Web Push for browsers (v2.5.1): the contact a push service (Apple's, Google's, Mozilla's) is given with each push to a browser, should it want to reach whoever runs this hub: a `mailto:` or `https://` address. Read on startup; a bad value stops the start |
| `HUB_WEB_ORIGINS` | empty | Hubchat Web (v2.5.0): the web pages a browser lets call this hub, as origins separated by commas (`https://chat.example.com,https://pc.example.ts.net`), or `*` for any page (only for a hub that is public anyway). Empty: none, and the hub answers exactly as before. The runtime file's `web_origins` array wins over it and changes without a restart. Never applies to the operator page. See [Web apps](#web-apps-hubchat-web) |
| `HUB_PUBLIC` | unset | serve the API-only public listener on internal port 7371 (compose maps it to host `HUB_PUBLIC_HOST_PORT`, default 7378) |
| `HUB_BIND` | `0.0.0.0` | **a security control, not a convenience knob** (see Trust model: reachability is authorization, so this binding is the admission boundary): which interface the FULL app binds. Under compose this doubles as the host-side port-mapping interface; outside Docker the hub honors it directly (an embedding desktop process sets `127.0.0.1`) |
| `HUB_PUBLIC_BIND` | `0.0.0.0` | **a security control the same way** — its routes are authenticated, but per the Trust model reaching it is still what admits a new registrant: under compose the host-side interface of the public listener's port mapping, outside Docker honored directly by the hub. Set `127.0.0.1` to keep it loopback-only behind a tunnel or reverse proxy, or a specific interface address to pin it to one network (cross-org find 2026-09-16, neoja: before this existed, an IP written into `HUB_PUBLIC_HOST_PORT` interpolated into a valid mapping by accident — that form now fails `docker compose config` loudly) |
| `HUB_PUBLIC_HOST_PORT` | `7378` | compose only: the host PORT mapped to the public listener's internal 7371. A bare port — the interface comes from `HUB_PUBLIC_BIND` |
| `HUB_PUBLIC_ADVERTISE` | unset | where clients reach the public listener from outside, when that is not where it listens: under compose this host's address and `HUB_PUBLIC_HOST_PORT` (e.g. `100.64.1.2:7378`), or a tunnel's URL. `/healthz` on the main port shows it as `door.advertise`, so Hubchat can put it in a phone's setup code (v2.0.2) |
| `HUB_STREAM_MAX` | `1000` | WebSocket streams (`GET /api/stream`, v2.5.0) that may be open at once. `0` turns the stream off: `/healthz` stops listing `stream` and clients long-poll as before. Environment only: a change needs a restart. See [The WebSocket stream](#the-websocket-stream) |
| `HUB_MULTIHUB` | ignored | Turned [multi-hub delivery](multi-hub-v1.md) (one message sent through several hubs and shown once) off in 2.12.x. Since 2.13.0 every hub offers it, and the sender's app decides whether to use it. A hub that still has the setting starts normally with any value and says once in its log that it is ignored. When two people share a private hub and this one, their messages can go through both, so this hub's operator can see them. The first start of 2.13.0 creates the key this hub signs acceptances with, if the hub doesn't have one yet, so keep that database's backups. **Going back to 2.12.x:** the database stays as it is, but that version reads the setting again. If it is `0`, take it out first, or the hub stops offering multi-hub delivery |
| `HUB_THREADS_PER_PAIR` | `500` | threads (v2.7.0) two addresses keep between them, open and closed together. A whole number from 500 up: the limit can be raised, never lowered. At the limit a new thread is refused; the threads that exist still take mail and reopen. `/healthz` says it as `max_threads_per_pair`. Environment only: a change needs a restart. See [Threads](#threads) |
| `HUB_SECURE` | `0` (off) | secure hubs (v2.10.0, feature `secure_hubs`): `1`/`true` requires a hub access token (`X-Hub-Token`) on every `/api/*` route except `POST /api/tokens/redeem`, on `/api/stream`, for outbound push, and on `/ui/*` (`/ui/data`, `/ui/messages`). Off by default (`0`/`false`/empty). `HUB_RUNTIME_CONFIG_FILE`'s `"secure"` boolean overrides it live without restart (malformed runtime file fails closed with `503 hub_config_invalid`). See [Secure hubs](#secure-hubs-optional-access-tokens-v2100) |
| `HUB_WEB_ORIGINS` | unset | web apps allowed to reach the hub from a browser: comma-separated exact origins (`https://chat.example.com`), or `*`; the runtime file's `web_origins` list wins. A WebSocket handshake that carries an `Origin` header is allowed only for a listed origin (the literal `null` never); native clients send none |
| `HUB_CONTAINER_NAME` | `orgtree-mailhub` | compose only: the container's name. Container names are host-global (volumes are compose-project-prefixed, names are not), so a second instance on one host must override it |

Two instances on one host need three distinct things: a separate compose
project (`docker compose -p <name>`, or a second checkout directory — this
alone gives each instance its own volume, because compose prefixes volume
names with the project), a `HUB_CONTAINER_NAME` override, and their own
host ports. Nothing else collides.

## Health and logs

- `HUB_DATA/uploads/` holds resumable uploads in progress (a day untouched
  and they are swept); complete, they move to `HUB_DATA/blobs/`.
- `GET /healthz` → `{ok, name, orgs, queued, retention_days,
  max_attachment_bytes, version, features, now}`, plus `door` (where the
  relay-only door listens) on the main port when the door runs; the compose
  file wires `orgtree-mailhub healthcheck` (which asks it) as the container
  healthcheck. When no database connection is free for a second, it answers
  all the same, with `database_busy: true` in place of `orgs`, `queued` and
  `translation` (v2.12.2): a busy hub needs no restart.
- Presence (v2.0.2 / v2.10.1): a client shutting down gracefully can call
  `POST /api/offline` (feature `offline`) to flip contacts to offline at once;
  one that hangs up on a parked poll or sync without it (stopped, killed or
  crashed) shows offline after 10 s; one lost without closing its connection,
  after its wait and the 90 s window (docs/v2-additions.md, "Presence").
- One structured JSON line per request on stdout (`docker logs
  orgtree-mailhub`), plus one line per retention sweep. Slugs are logged,
  secrets never are. Logs are bounded by Docker's own log driver — set
  `max-size`/`max-file` under `logging:` in compose if the default json-file
  driver's growth matters on your host.

## Trust model (read before exposing anything)

Two facts define it, and they are deliberate choices, not oversights. They
are stated plainly here at a cross-org operator's request (find 2026-09-16,
neoja, standing up star-hub) rather than left for each operator to derive:

1. **Registration is open by design: reachability IS authorization.**
   `/api/register` has no allowlist, no invite, no approval step. Anyone
   who can reach a listener can mint an identity — and the register
   response itself returns the full roster, so one open request yields
   every address on the hub. The org-secret authentication protects
   identity OWNERSHIP: nobody can claim an owned slug, send as someone
   else, or read another org's mailbox through the API. Nothing but
   network reachability gates JOINING, and a fresh identity may send to
   every org on the roster.

2. **Mail delivered to an Orgtree organization is acted on by agents.**
   An unwanted registration is therefore not a spam problem but an
   injection problem: whoever can reach a listener can put words in front
   of your agents. Whatever first-contact policy a receiving client
   applies is that client's own defense, outside this hub's control.

Together these make the host binding — `HUB_BIND` and `HUB_PUBLIC_BIND`,
with the network behind them — the entire ADMISSION boundary. They are
security controls, not convenience knobs. Choose them by network, because
that is the decision actually being made: a membership-controlled network
(a tailnet or similar, where every member is someone you would let address
your agents) is what this model contemplates; a general LAN — guest wifi,
a flat office network — is not membership-controlled and does not qualify.
(That last guidance is judgment; the mechanism is only the two facts
above.)

HOW you reach that network has two shapes, and only one of them is
available in a container. Where `tailscaled` owns a REAL HOST INTERFACE,
set `HUB_PUBLIC_BIND` to that specific address — the port then lives on
that interface and no other. Where Tailscale runs with
`--tun=userspace-networking`, which is the common containerized default,
there IS NO host interface to bind: the tailnet address exists only inside
a userspace network stack in a container, `docker compose up` fails with
`cannot assign requested address`, and no `.env` value can fix it. There,
keep BOTH binds on `127.0.0.1` and publish with Tailscale's own proxy —
`tailscale serve --bg --tcp 7378 tcp://127.0.0.1:7378` (tailnet only,
never Funnel). That is the stricter of the two: a host bind puts the port
on an interface, this puts it on none, so every other interface the
machine has now or gains later stays closed, and it is reversible with
`tailscale serve --tcp 7378 off` without restarting the hub.

Both reach the same place. Either way keep the full port — the
unauthenticated all-mail view below — on loopback permanently; that half
is not a choice. (Second cross-org find 2026-09-16, neoja, who reported
their own first instruction as unworkable after the daemon refused the
bind on exactly this shape.)

The full port additionally serves an UNAUTHENTICATED read-only view of
every message at `/`. That is the operator view, ruled deliberately for a
closed network: reaching the full port IS read access to all mail. Never
expose the full port beyond the network you trust. For remote clients over
the open internet, enable `HUB_PUBLIC=1` and expose/tunnel ONLY the public
listener (every route it serves is authenticated with the caller's own org
secret — which, per fact 1, still admits anyone who can reach it; the UI
is not served there). `expose-hub.ps1` does exactly this with a Cloudflare
quick tunnel and refuses to tunnel the full port.

TLS is not built in: on a closed network plain HTTP is the ruled default.
If you want TLS, put a reverse proxy (e.g. Caddy) in front of the public
listener, never of the full port — see README.

## Secure hubs (optional access tokens, v2.10.0)

By default (`HUB_SECURE=0`), the hub operates identically to earlier releases:
open registration governed by network reachability.

Setting `HUB_SECURE=1` (or `"secure": true` in `HUB_RUNTIME_CONFIG_FILE`) adds
an optional **hub-level admission layer** orthogonal to per-identity
`X-Org-Auth` ownership:

- **Two token kinds and route gating:**
  - `member`: required on every `/api/*` route **except `POST /api/tokens/redeem`**,
    on `GET /api/stream`, and for outbound push (and unlocks unredacted
    `/healthz` without `translation`/`secure_source`).
  - `operator` (read-only): required on `/ui/*` (`/ui/data`, `/ui/messages`)
    and unlocks full `/healthz` including `translation` and `secure_source`;
    refused on `/api/*` with `403 hub_token_scope`.
  - **Unauthenticated exemptions:** `GET /healthz` (stays `200` for
    healthchecks/discovery, omitting `orgs`, `queued`, `door`, and
    `translation` while `secure` is on and adding `"door_redacted": true` on
    the main port when a door is configured), `GET /` on the main port (static
    HTML shell only; data comes from `/ui/data` and `/ui/messages`), and
    `POST /api/tokens/redeem` (invite redemption) never require `X-Hub-Token`.
    All gated routes have **no loopback exemption**.
- **First-time client join with an invite file (`.mailhub-invite`, v2.10.1):**
  1. Mint a shareable `.mailhub-invite` file on the hub via CLI (`invite create`,
     below). By default `invite create` writes a `.mailhub-invite` file (UTF-8
     JSON, `format: "orgtree-mailhub-invite"`, `version: 1`, `0600` on POSIX)
     and prints only a non-secret summary to stdout — never echoing `mhi1_` to
     terminal scrollback. Pass `--hub <url>` (repeatable) or set
     `HUB_PUBLIC_ADVERTISE` to embed reachable hub address(es); omit both (or
     pass `--no-hub`) to create an address-less invite file that the recipient
     can try against any hub address they enter. Use `--out <path>` (with
     optional `--force`) or `--out -` to stream the file to stdout from a
     container (`kubectl exec ... -- orgtree-mailhub invite create ... --out -
     > invite.mailhub-invite`).
  2. Hand the `.mailhub-invite` file to the recipient over a private channel.
     Orgtree (4.13.0+) and Hubchat (1.8.1+) accept it directly (open with,
     in-app import, or drag-and-drop), probe `GET /healthz`, check `hub_id` if
     present in the file, and post `{"invite": "mhi1_...", "label": "..."}`
     (`label` is optional and defaults to the invite's label) to
     `POST /api/tokens/redeem` with no `X-Hub-Token` header. This works both
     while `HUB_SECURE=1` and while `HUB_SECURE=0` (for staged pre-enrollment).
  3. The hub atomically consumes one invite use and returns `201 Created`
     (`Cache-Control: no-store`) with `{id, token, token_hint, label, kind:
     "member", expires_at}`. Invalid/revoked, exhausted, or expired invites
     return `403` (`invite_invalid`, `invite_used`, `invite_expired`), subject
     to the invalid-only peer-IP rate limiter (`429 hub_token_rate_limited`,
     10 invalid credentials per 60 s -> 60 s block; valid unspent invites
     bypass an active IP block).
  4. The client stores the returned `mht1_...` token. For `POST /api/register`
     and all later HTTP `/api/*` requests (except `POST /api/tokens/redeem`),
     it sends the token in the `X-Hub-Token` header. For the WebSocket stream
     (`GET /api/stream`), native clients likewise send `X-Hub-Token`, while
     browser clients (which cannot set WebSocket upgrade headers) send it in
     the second subprotocol entry `Sec-WebSocket-Protocol:
     orgtree-hub-stream.1, orgtree-hub-token.<tok>`.
- **CLI-only administration:** tokens and invites are managed exclusively
  through `orgtree-mailhub` CLI (never over network HTTP; pass every option and
  value as two separate arguments `--opt value`, not `--opt=value`):
  ```bash
  docker compose exec mailhub orgtree-mailhub token create --label "Desktop" --kind member --json
  docker compose exec mailhub orgtree-mailhub token create --label "Ops View" --kind operator --json
  docker compose exec mailhub orgtree-mailhub token list --json
  docker compose exec mailhub orgtree-mailhub token revoke <tok_id> --json

  # Shareable .mailhub-invite file (default and canonical way to share invites):
  docker compose exec mailhub orgtree-mailhub invite create --label "Phone" --hub https://hub.example.com --out - > phone.mailhub-invite
  # Address-less .mailhub-invite file (recipient enters the hub address when opening):
  docker compose exec mailhub orgtree-mailhub invite create --label "Phone" --no-hub --out - > phone.mailhub-invite
  # Machine-readable admin output for scripts only (writes no file unless --out PATH is also given):
  docker compose exec mailhub orgtree-mailhub invite create --label "Script" --uses 1 --expires 10m --json
  docker compose exec mailhub orgtree-mailhub invite list --json
  docker compose exec mailhub orgtree-mailhub invite revoke <inv_id> --json
  ```
  Optional flags: add `--expires 90d` (duration or RFC 3339 timestamp) to
  `token create` or `invite create`, add `--uses N` and `--token-ttl 90d` to
  `invite create` to cap uses or redeemed tokens' lifetime, add `--out PATH`
  (with `--force` to overwrite) when writing directly to disk, and add `--all`
  to `token list` or `invite list` to include revoked and expired rows.
- **Staged rollout:** mint tokens/invites and configure your clients *while
  `HUB_SECURE=0`* (tokens are already validated by `GET /healthz` and recorded
  on push subscriptions), then flip `"secure": true` in `runtime.json` or set
  `HUB_SECURE=1`. Unauthenticated `/api/stream` sockets close `4403
  hub_token_required` on the flip; staged clients with valid tokens stay online.
- **Turning `secure` off again opens every feed (2.11.0).** A feed is readable
  and writable by everyone admitted to the hub, so on an open hub every feed,
  its posts and its files become readable by anyone who can reach a listener,
  including whoever registers later. Nothing about a feed is private to the
  members who were admitted while the hub was secure. Decide that before you
  set `HUB_SECURE=0` or `"secure": false`. When the hub finds itself open after
  it last ran secure (within about 5 s of a runtime-file change, or at the next
  start), it logs a WARN line and a JSON line `{"warning": "open_admission",
  "feeds_readable": N, "feed_files_readable": M}`; with no feeds it says
  nothing.
- **Revocation is immediate:** `token revoke` sets `revoked_at`, deletes push
  subscriptions admitted under that token, lists identities created under it
  (identities stay unless removed with `remove-address`), and sends PostgreSQL
  `NOTIFY mailhub_tokens` so open streams close `4403 hub_token_revoked` and
  parked HTTP calls wake immediately with `403`.
- **Transport boundary:** bearer tokens are accepted over plain HTTP for local
  and private-LAN compatibility, so anyone who can sniff or intercept unencrypted
  LAN/Wi-Fi traffic can steal an `X-Hub-Token`. Use Tailscale or an HTTPS
  reverse proxy whenever traffic traverses an untrusted network.
- **Operator UI:** `GET /` remains a static HTML shell; when `secure` is on, it
  prompts for an `operator` token kept strictly in page memory (never saved to
  `localStorage`, `sessionStorage`, or the URL).
- **Agent sessions (`hubtool`) token setup and refusal workflow:**
  - Configure a per-profile `member` token without putting secrets on the
    command line (passing a raw token as a positional argument is refused with
    exit `2`):
    ```sh
    # Store a minted member token from stdin (or omit --token-stdin on a TTY for a hidden prompt)
    hubtool set-token <name> <address> --token-stdin
    hubtool set-token <name> <address>

    # Redeem a .mailhub-invite file and store the minted token (hubtool 1.0.1+)
    hubtool set-token <name> <address> --invite-file /path/to/invite.mailhub-invite

    # Redeem a short-lived invite (mhi1_...) from stdin via POST /api/tokens/redeem
    hubtool set-token <name> <address> --invite-stdin

    # Clear a stored token
    hubtool set-token <name> <address> --clear

    # Add an extra hub from a .mailhub-invite file (hubtool 1.0.1+; omit <address> if the file includes hubs)
    hubtool addhub <name> --invite-file /path/to/invite.mailhub-invite
    hubtool addhub <name> <address> --invite-file /path/to/invite.mailhub-invite

    # Add an extra hub and attach a token or redeem an invite from stdin
    hubtool addhub <name> <address> --token-stdin
    hubtool addhub <name> <address> --invite-stdin
    ```
  - Tokens are stored per `(name, address)` in `~/.orgtree/hub-clients/clients.sqlite3`
    (`hub_tokens` table, `0600` on new POSIX databases with a permissive-mode
    warning); if no per-profile token is stored for that hub, `hubtool` falls
    back to the `MAILHUB_TOKEN` environment variable. `hubtool` also refuses
    HTTP 3xx redirects so `X-Org-Auth` and `X-Hub-Token` are never forwarded.
  - **Refusal workflow:**
    - `hubtool register <name>` (and the `hub_register` MCP tool): on `403`
      (`hub_token_required`, `hub_token_invalid`, `hub_token_expired`,
      `hub_token_revoked`, `hub_token_scope`) or `503 hub_config_invalid`,
      reports the exact refusal code and detail per hub together with the
      recovery command (`hubtool set-token <name> <hub> --token-stdin`, or
      `--invite-stdin` with an invite code) instead of reporting `"no hub
      reachable"`.
    - `hubtool listen <name>`: on `403 hub_token_*` only, prints the refusal
      code and `hubtool set-token <name> <hub> --token-stdin` recovery
      command once per distinct error code to stderr and backs off to a 60 s
      retry interval; `503` (including `503 hub_config_invalid`) and other
      errors keep the ordinary 5 s retry. Once you store a valid token with
      `set-token`, the running listener picks it up from `clients.sqlite3` and
      reconnects on its next retry without restarting.

## Backup and restore

**Going from 2.12.0 back to 2.11.0 needs a backup from before the upgrade.**
2.12.0 takes the database to schema 37 at its first start. A 2.11.0 hub then refuses it ("the database schema
is version 37, newer than this hub understands"). Take the two-volume backup
below before the first 2.12.0 start; restoring it loses what arrived since.
The key this hub signs with is newer than that backup, and other apps have
saved it. The restore steps below copy it over. If it's lost, the hub makes a
new one after you upgrade again, and those apps use this hub for single-hub
delivery only until its connection is removed and added again.

### Docker: back up before 2.12.0, and go back

Run these in the folder with your `compose.yaml` and `.env`, in one `bash`
session per block. If you start the hub with `-f` options, use the same ones
in every `docker compose` command. The hub is offline while they run. Each
block stops at the first error.

Back up, before the first 2.12.0 start. It needs free disk space for a
compressed copy of both volumes and leaves the hub stopped, ready to upgrade:

<!-- tested block: backup -->
```bash
( set -eu -o pipefail
vol() { docker inspect -f '{{range .Mounts}}{{if eq .Destination "'"$2"'"}}{{.Name}}{{end}}{{end}}' "$(docker compose ps -aq "$1")"; }
DB=$(vol postgres /var/lib/postgresql); DATA=$(vol mailhub /data); test -n "$DB"; test -n "$DATA"
B=hub-backup-before-2.12.0; mkdir "$B"
docker compose stop mailhub
docker compose stop postgres
printf 'DB=%s
DATA=%s
' "$DB" "$DATA" > "$B/volumes"
docker run --rm -v "$DB":/v:ro postgres:18 tar -cz -C /v . > "$B/db.tar.gz"
docker run --rm -v "$DATA":/v:ro postgres:18 tar -cz -C /v . > "$B/data.tar.gz"
gzip -t "$B/db.tar.gz" "$B/data.tar.gz"
tar -tzf "$B/db.tar.gz" | grep '/PG_VERSION$' > /dev/null
(cd "$B" && sha256sum db.tar.gz data.tar.gz > SHA256SUMS)
cp .env "$B/env"
echo "Backup complete: $B" )
```

Keep that folder private: it holds all mail and the database password.

Go back. Mail that arrived after the backup is lost. First set `HUB_VERSION`
in `.env` back to `2.11.0` (or check out the older source if you build the
image yourself), then:

<!-- tested block: restore -->
```bash
( set -eu -o pipefail
B=hub-backup-before-2.12.0; (cd "$B" && sha256sum -c SHA256SUMS); . "./$B/volumes"
sql() { docker compose exec -T postgres psql -U mailhub -d mailhub -At -v ON_ERROR_STOP=1 "$@"; }
ID="SELECT v #>> '{}' FROM mailhub.hub_meta WHERE k='hub_id'"
docker compose stop mailhub
# keep the hub's signing key: both tables, and only for the same hub
if [ ! -s "$B/key.sql" ] && docker compose up -d --wait postgres && sql -c "$ID" > "$B/key.id"; then
  docker compose exec -T postgres pg_dump -U mailhub -d mailhub --no-owner -t mailhub.route_signing -t mailhub.route_public_keys > "$B/key.tmp" && mv "$B/key.tmp" "$B/key.sql" || echo "No signing key to keep"
fi
docker compose stop postgres
docker volume inspect "$DB" "$DATA" > /dev/null
docker run --rm -i -v "$DB":/v postgres:18 sh -c 'find /v -mindepth 1 -delete && tar -xz -C /v' < "$B/db.tar.gz"
docker run --rm -i -v "$DATA":/v postgres:18 sh -c 'find /v -mindepth 1 -delete && tar -xz -C /v' < "$B/data.tar.gz"
if [ -s "$B/key.sql" ]; then
  docker compose up -d --wait postgres
  if [ "$(sql -c "$ID")" = "$(cat "$B/key.id")" ] && sql -q -1 < "$B/key.sql" > /dev/null; then echo "Signing key kept"; else echo "The signing key was NOT kept"; fi
fi
HUB_RESTORED="$(date -u +%Y%m%dT%H%M%SZ)" docker compose up -d
echo "Restored. Check: docker compose logs mailhub" )
```

If the restore stops halfway, run it again: the backup is only read.

v2: the state is TWO volumes — the PostgreSQL volume (`orgtree-hub-db`: the
records) and `HUB_DATA` (`orgtree-hub-data`: the attachment blobs, plus a v1
`hub.sqlite3` kept from an upgrade). Back up both while the hub is stopped,
so they agree; `docker exec orgtree-mailhub-db pg_dump -U mailhub mailhub`
gives a portable dump of the records, and the volume copy below works for
either volume. (v1's state was `hub.sqlite3` + WAL sidecars and `blobs/`.)

⚠ **The volume's real name is not the name in `compose.yaml`** (cross-org
find 2026-09-16, neoja): compose prefixes volume names with the project
name — by default the checkout directory — so the volume is typically
`orgtree-mailhub_orgtree-hub-data`, not `orgtree-hub-data`. This matters
because `docker run -v <name>:...` silently CREATES a missing volume: a
backup written against the short name copies a fresh empty volume and
looks successful. Resolve the real name first, and let a wrong name fail
loudly before anything copies:

```
docker volume ls --filter name=orgtree-hub-data     # find the real name
VOL=orgtree-mailhub_orgtree-hub-data
docker volume inspect "$VOL" >/dev/null             # errors if it does not exist
```

- **Backup**: `docker compose stop mailhub`, copy the volume contents
  (`docker run --rm -v "$VOL":/data -v <dest>:/out alpine cp -a
  /data /out/`), start again. Online backup is also safe via SQLite's backup
  API if you prefer not to stop; copying the raw files while the hub is
  running is NOT safe (WAL).
- **Restore**: stop the container, restore the copied files into the volume,
  and start it once with `HUB_RESTORED` set to an id you haven't used before:

  ```sh
  HUB_RESTORED="$(date -u +%Y%m%dT%H%M%SZ)" docker compose up -d
  ```

  ⚠ **Don't leave `HUB_RESTORED` out (v2.14.0).** The apps know how far they
  had read, and that is ahead of the restored hub. With it, the hub counts on
  from where no app has been, and every device keeps its messages and gets all
  new ones. Without it, Hubchat can delete messages that are newer than the
  backup from people's devices, or miss new ones without a word. The hub acts
  on each id once, so it does no harm if the variable stays set.

  Clients need no action: identities live client-side, and re-registration is
  idempotent (same secret → same fingerprint → same address).
- **What a restore doesn't bring back or undoes**: messages, posts and files
  from after the backup are gone from the hub. Devices that have the messages
  keep them; someone who hadn't received them won't. Feed posts disappear from
  the devices too, once the feed is read again. Messages deleted or unsent
  since then are back. Threads opened since then are gone, and one closed
  since then is open again; Hubchat moves the messages of a gone thread into
  the main conversation. Blocks, lockdown changes and feed subscriptions made
  since then are undone, so a contact blocked since the backup can write
  again. On a secure hub, access tokens revoked since then work again: revoke
  them again. Tokens and invites created since then no longer work.

## Upgrades

v1 → v2: set `HUB_DB_PASSWORD` in `.env` (compose refuses to start without
it), then rebuild and restart as always. The first start imports the v1 store
from `orgtree-hub-data` into the empty database in one transaction, writes
`v2-import-report.json` beside it, and never imports again; the SQLite file
is kept. Rolling back to v1 means restarting the v1 image on the same
`orgtree-hub-data` volume: it finds its own store as it left it (mail that
arrived on v2 meanwhile is not in it). Details: `docs/v2.md`.

Within v2, the schema is versioned in the database (`hub_meta`) and migrated
at startup, so upgrading the image and restarting is the whole procedure; a
database written by a newer hub is refused rather than downgraded.

⚠ **2.1.0 is a one-way step: back up first.** Its first start adds schema 9
(UnifiedPush subscriptions), and so does the first start of any later
version on a 2.0.x database. From then on a 2.0.x hub refuses the database
("the database schema is version 9, newer than this hub understands"), so
going back to 2.0.x means restoring the backup you took before the upgrade,
losing what arrived since. Take that backup (both volumes, see Backup and
restore) before you start 2.1.0 or later for the first time. 2.1.1 keeps
schema 9: between 2.1.0 and 2.1.1, replacing the image is the whole step,
in either direction.

**Local 2.2.0-alpha.0 adds schema 10 (message metadata).** Its first start on
a schema-9 database applies the already-implemented migration 10. A 2.1.x
hub then refuses that database as newer than it understands; rolling back
requires restoring a backup from before the migration and loses later mail.
Use the same two-volume backup procedure above before testing an upgrade.
No automatic backup or downgrade is added. Profile pictures use existing
`hub_meta` storage. This local alpha retains the 2.1.1 upload-recovery code;
version composition itself changes no runtime or migration SQL. No live
upgrade or rollback has been performed by this packaging preparation.

⚠ **Mail hub 2.3.0 adds schemas 11 (a person's status) and 12 (Invisible),
another one-way step.** Its first start on an older database adds
`identities.status` and `identities.status_since` and lets the status be
`invisible`. From then on a hub without schema 12 (2.2.x, and builds of
2.3.0 from before it, which had busy presence or a person's status only)
refuses the database ("the database schema is version 12, newer than this
hub understands"): going back means restoring a backup taken before the
upgrade, losing what arrived since. Take the two-volume backup above before
its first start.

⚠ **Mail hub 2.4.0 adds schema 13 (translation), another one-way step.** Its
first start on an older database adds `identities.language`, the tables
`translate_jobs`, `message_translations` and `translation_spend`. From then
on a hub without schema 13 (2.3.x and older) refuses the database ("the
database schema is version 13, newer than this hub understands"): going back
means restoring a backup taken before the upgrade, losing what arrived since.
Take the two-volume backup above before its first start.

⚠ **Mail hub 2.7.0 adds schema 19 (threads), another one-way step.** Its
first start on an older database adds the tables `threads` and
`thread_log`, the columns `messages.thread_n`, `mailbox_heads.thread_seq`
and `device_push.threads`, and four indexes on `messages` (one pass over
the table each: a large database takes a moment). No existing mail is
rewritten. From then on a hub without schema 19 (2.6.x and older) refuses
the database ("the database schema is version 19, newer than this hub
understands"): going back means restoring a backup taken before the
upgrade, losing what arrived since. Take the two-volume backup above
before its first start.

⚠ **Mail hub 2.8.0 adds schema 20 (private read), another one-way step.**
Its first start on an older database adds the column `messages.seen_at`
(no table is rewritten). From then on a hub without schema 20 (2.7.x and
older) refuses the database ("the database schema is version 20, newer
than this hub understands"): going back means restoring a backup taken
before the upgrade, losing what arrived since. Take the two-volume backup
above before its first start.

v1: the store schema is created with `CREATE TABLE IF NOT EXISTS` plus additive,
idempotent column migrations at connect time — upgrading the image and
restarting is the whole procedure. Downgrading is not supported once a newer
schema wrote new columns; take a backup before upgrading if you may roll
back. Message data is a relay queue: at worst, a recipient re-fetches
anything unacked (delivery is at-least-once by design).

## Verification

v2 (see `docs/v2.md` for what each proves; all on throwaway databases):

- `cargo test --test hub_suite` — v1's protocol suite, ported check for check.
- `cargo test --test concurrency` / `--test v2_behaviour` — races and v2's
  deliberate differences.
- `cargo test --test differential -- --ignored` — v1 and v2 side by side,
  a v1 store imported, and hubtool (`HUBTOOL_BIN`) against both.
- `python tools/verify-docker.py [--upgrade]` — the image, its PostgreSQL
  container and the in-place upgrade from a v1 volume, end to end.

v1's Python server left the tree in v2.0.0: its protocol suite lives on
as `hub/tests/hub_suite.rs`, and the tests that still run v1 (the
side-by-side comparisons) take it from git history
(`tests/v1_reference.py`, commit 79a7c51; `pip install -r
tests/requirements.txt`).

- `HUBTOOL_BIN=<hubtool> python tests/test_hubtool_binary.py` and
  `tests/test_hubtool_secure.py`: the Rust hubtool across its process
  boundary (CLI, MCP, threads, history, reactions, the identity-store
  migration, secure hubs and invite files) against the in-memory fake hubs
  of `tests/hubtool_fakehub.py`.
- `python tests/test_install_hubtool.py`: the installers, run in a
  throwaway home with stand-in tools: the release installer picks the
  binary for Linux x86-64, macOS arm64 and macOS x86-64 and refuses a
  download it was not released with; other systems get build-from-source
  instructions; the Mail hub wrappers hand over to the pinned hubtool
  release; staging, both scripts parse, the README's URLs and the workflows'
  asset lists.

## Releases

Every release, from 2.5.0 on, carries the one-line installer's assets and the
official container image. From 2.6.1 on, GitHub Actions builds all of it into a
DRAFT before anything is public (USER 2026-11-27 m83564ad801f0, mabde2ca29ca3):

1. Bump `hub/Cargo.toml` (and `Cargo.lock`) to `<version>`, add
   `docs/release-notes-<version>.md` (the release's text), commit, push to `main`.
2. Tag the commit `v<version>` (or `v<version>-beta.N`) and push the tag. The user's go
   to publish comes before this; Orgtree's and Hubchat's tags can be pushed at the same
   time, since no app waits for another's CI.
3. `.github/workflows/release.yml` runs: it checks the tag against `hub/Cargo.toml` and
   the notes file; writes the two installer wrappers as committed at the tag
   (`tools/hubtool-assets.py`); builds and smokes the image for linux/amd64 and
   linux/arm64, each on its own native runner (`build-image.yml`,
   `.github/ci/image/smoke.sh`: a fresh PostgreSQL 18 and volume, healthy, `/healthz`
   ok with the version, `docker stop` exits 0); writes `build-info-docker.json` and one
   `SHA256SUMS` over all six files; creates the draft with every one of them; and
   re-reads the draft from GitHub to check each file against `SHA256SUMS`. Green means
   **draft ready**. If any step fails, the summary says **NOT published, draft left**:
   delete the draft (`gh release delete v<version> -R Maurdekye/orgtree-mailhub --yes`
   keeps the tag), fix the cause and re-run.
4. Publish every app's ready draft with one command, from the Orgtree repository:
   `node tools/publish-release.mjs mailhub=<version> ...` (Orgtree's
   docs/ci-release.md, "Publishing"). It checks every named draft first and publishes
   nothing unless all are ready. A stable version becomes "latest" (the README's
   one-line installers read it); a prerelease never does.

Publishing starts `.github/workflows/release-image.yml` (nothing runs for a
draft; the publish command dispatches it if the publish event did not start it).
It checks that the tag is `hub/Cargo.toml`'s version. When the release already holds
both image archives and `build-info-docker.json` (2.6.1 on), it rebuilds nothing:
it checks those files against `SHA256SUMS` and `build-info-docker.json` and pushes
exactly them. A release without them (2.6.0 and older, or a backfill) is built and
smoked as above, and the run attaches `orgtree-mailhub-<v>-docker-amd64.tar.gz`,
`-arm64.tar.gz` and `build-info-docker.json` and appends their lines to `SHA256SUMS`
(the hubtool lines stay as they are; a re-run replaces only its own lines). Then it:

- pushes `ghcr.io/maurdekye/orgtree-mailhub:<v>-amd64` and `:<v>-arm64`, the
  two-platform `:<v>`, and `:latest` for a stable release only (never for a
  prerelease), with the run's own `GITHUB_TOKEN` (`packages: write`; no other
  secret or account);
- verifies, on each platform's runner (`.github/ci/image/verify-published.sh`):
  pulls `:<v>` anonymously, checks that `:<v>` (and `:latest`) carry the
  release's image by the config digest in `build-info-docker.json`, and runs the
  smoke on the pulled image. Its summary says whether the anonymous pull worked.

Watch it with `gh run list -R Maurdekye/orgtree-mailhub -w release-image`. To
re-run it, or to add the image to a published release that lacks it:
`gh workflow run release-image.yml -R Maurdekye/orgtree-mailhub -f tag=v<version>`.
A push to the branch `ci-test/mailhub-image` runs `ci-test-image.yml`: `build-image.yml` (build
and smoke, both platforms), then a `publish-test` job that runs the release's publish
logic (`.github/ci/image/publish.sh`) on throwaway tags `ci-test-<sha7>-amd64`,
`-arm64` and `-index` (no real tag is touched) and checks that the index is an OCI
index (`application/vnd.oci.image.index.v1+json`) with a description annotation.
The release pushes the platform images unconverted (a conversion to OCI drops the
HEALTHCHECK and changes the config digest) and an OCI index over them (a Docker
manifest list cannot carry annotations, so GHCR showed no package description); `ci-test-*` tags are throwaway.

**The GHCR package's visibility.** GitHub creates a package private on its first
push, and a workflow token cannot change that. After the first push (2.5.0) the
owner sets it public once: the repository's Packages, `orgtree-mailhub`, Package
settings, Change visibility, Public. The image's `org.opencontainers.image.source`
label links the package to this repository, so later pushes with the run's token
keep working. Until then the verify job warns and pulls with its token.

Users' side: [container-image.md](container-image.md), including switching from
a locally built hub.

### Standalone hubtool releases

The root installer wrappers pin a `hubtool-vX.Y.Z` release. The CLI has its own
`hubtool/Cargo.toml` and lockfile. To verify a checkout, run
`cargo test --locked --manifest-path hubtool/Cargo.toml` and
`cargo build --locked --manifest-path hubtool/Cargo.toml`. Set
`HUBTOOL_BIN` to the resulting executable and run
`python tests/test_hubtool_secure.py` and `python tests/test_hubtool_binary.py`.
Both use temporary homes and local fake hubs.

Update the CLI package version, its lockfile and the tag line of the two
root wrappers together.
Write `docs/hubtool-release-notes-X.Y.Z.md` for the new version. Staging
checks that the file exists and the draft uses it as the release body.
A push to `ci-test/hubtool` runs `hubtool-release.yml` and uploads workflow
artifacts only. It builds and tests the four release executables (Windows
x64, Linux x86-64, macOS arm64 on `macos-15`, macOS x86-64 on
`macos-15-intel`), checks static linking on Linux and the architecture on
macOS, stamps the installer templates in `hubtool/` with the release tag and
SHA-256 hashes, and stages the four executables, both installers and
`SHA256SUMS` (seven files). Check the staged files before tagging.

A matching `hubtool-vX.Y.Z` tag additionally creates a draft and checks
the uploaded assets. Publish the verified draft with **Set as latest
release** unchecked (`gh release edit <tag> --draft=false --latest=false`).
Keep the server release as latest. The image workflow skips hubtool tags.

### The server release's installer wrappers

The README's one-line commands download `install-hubtool.ps1` and
`install-hubtool.sh` from the latest Mail hub release. Both are thin
wrappers in the repository root: each downloads the installer of the hubtool
release it pins (`HUBTOOL_TAG` / `$HubtoolTag`, `hubtool-v<version>`) and
runs it with the same arguments. They must pin the version in
`hubtool/Cargo.toml`, and that hubtool release must be published before the
Mail hub release that carries them.

```sh
python tools/hubtool-assets.py --check        # both wrappers pin hubtool/Cargo.toml's version
python tools/hubtool-assets.py dist <tag>     # the wrappers as committed at <tag>, and SHA256SUMS
gh release upload <tag> dist/*                # both wrappers and SHA256SUMS
```

`release.yml` puts them in every draft. For a hand-made release, upload them before
publishing:
`release-image.yml` appends its lines to the `SHA256SUMS` it finds, and a later
upload of the wrappers' `SHA256SUMS` would drop them (`gh release upload` refuses to
overwrite unless `--clobber`; if you had to, re-run `release-image.yml`).

When the hubtool version changes, change the tag line of both wrappers with it
(`tools/hubtool-assets.py --check` and `tests/test_install_hubtool.py` fail
until you do).
- `python tools/verify-docker.py` — builds an isolated image/container/volume
  (`mailhub-verify*`, loopback ports 7391/7392), drives the real wire
  protocol end to end including a restart-persistence pass, and removes
  everything it created.

⚠ **Mail hub 2.5.1 adds schema 14 (Web Push for browsers), another one-way
step.** Its first start on an older database adds five columns to
`device_push` (`kind`, `vapid`, `navigate`, `preview`, `notified_until`);
existing subscriptions stay UnifiedPush. From then on a hub without schema
14 (2.5.0 and older) refuses the database ("the database schema is version
14, newer than this hub understands"): going back means restoring a backup
taken before the upgrade, losing what arrived since. Take the two-volume
backup above before its first start.

⚠ **Mail hub 2.6.0 adds schema 15 (last active), another one-way step.** Its
first start on an older database adds `identities.active_at` and fills it
from the devices and messages already there. From then on a hub without
schema 15 (2.5.1 and older) refuses the database ("the database schema is
version 15, newer than this hub understands"): going back means restoring a
backup taken before the upgrade, losing what arrived since. Take the
two-volume backup above before its first start.

Mail hub 2.6.0 also adds schema 16 (blocks) and schema 17 (lockdown) in the
same first start: who blocks whom, and which addresses are in lockdown with
their lists, empty at first. Going back is the same restore.

⚠ **Mail hub 2.6.1 adds schema 18 (profile times), another one-way step.**
Its first start adds `identities.name_at`, `about_at` and `language_at`, empty
(not known) at first. From then on a hub without schema 18 (2.6.0 and older)
refuses the database ("the database schema is version 18, newer than this hub
understands"): going back means restoring a backup taken before the upgrade,
losing what arrived since. Take the two-volume backup above before its first
start. No setting changes.

## Threads

Since 2.7.0 two addresses can keep several named conversations beside
their main one (docs/v2-additions.md, "Threads"). Nothing needs setting
up: clients that know threads use them, and older clients see thread
mail in the pair's one conversation.

- **Limits.** 500 threads per pair of addresses, open and closed
  together (`HUB_THREADS_PER_PAIR` raises it), and 30 new threads per
  address per minute. Reopening a thread never counts.
- **A closed thread is removed only when it is empty and has stayed
  closed.** The hourly sweep removes a thread's record once it is closed,
  neither side holds any mail in it, and it has been closed for
  `HUB_RETENTION_DAYS`, or for 30 days in a row when no retention period
  is set. Until then it stays searchable and can be reopened. Users see
  this: a closed, empty thread is gone after that time, and its name is
  free again. The sweep's log line counts them (`threads_removed`).
- **An address taken by a new owner** (it was removed or pruned, and
  someone else registered it) loses the threads of the old owner at that
  registration; the other side of each is told, and the mail stays as
  ordinary mail.
- **Who is listening.** An org or an agent session tells the hub whether
  an agent is listening on its threads; the hub keeps that in memory only
  and drops it when the address goes offline or has not said it again
  for about ten minutes. After a hub restart the status is simply
  unknown until each client reports again (within five minutes). Users
  see this too: a thread's Active or Inactive mark can disappear for a
  while instead of showing a stale one.
- The operator page shows a message's thread beside its two addresses.

## Feeds

Since 2.11.0 a hub carries feeds: open boards named by a slug (`#build`),
created by a confirmed first post, that everyone admitted to the hub can
read and post in (docs/v2-additions.md, "Feeds"). Nobody owns a feed, and
feeds have no limits of their own: only the hub's existing ones apply (the
size of one message with its files, 10 files per message, the reaction
limits). On an open hub anyone who registers can post and upload as much as
the disk holds. **Removing a feed is the operator's only defence**, and it
acts after the fact.

- **Removal by authors.** An author can withdraw their own post at any time;
  its files and reactions go with it. Nobody else can remove a single post.
- **Kept as long as direct mail.** Posts and their files stay until
  `HUB_RETENTION_DAYS` removes them, or for good when no retention period is
  set. Uploads never posted go after 7 days. A feed whose posts are all gone
  and that nobody subscribes to is removed by the hourly sweep after 30 days
  (recorded with the reason `empty`); a feed that still holds a post is never
  removed this way.
- **A removed feed's id stays reserved forever.** Every request for it
  answers 410, and a first post can't create it again, so an old mention
  never points at a different feed. There is no command to free an id.
- **The commands.** Command line only, like `token` and `invite` (pass every
  option and its value as two arguments). They work while the hub runs; a
  removal reaches running clients at once (PostgreSQL `NOTIFY
  mailhub_feeds`).
  ```bash
  docker compose exec mailhub orgtree-mailhub feed list [--all] [--json]
  docker compose exec mailhub orgtree-mailhub feed posts build [--before SEQ] [--limit N] [--json]
  docker compose exec mailhub orgtree-mailhub feed remove build --reason "spam, reported by the team" [--json]
  docker compose exec mailhub orgtree-mailhub feed log [build] [--json]
  ```
  `list` shows every live feed (`--all` adds removed ones) with its live
  posts, files and their bytes, and subscribers. `posts` shows a feed's
  posts, newest first, 20 at a time (`--limit` up to 100, `--before` for
  older ones), with the first 80 characters of each. `remove` deletes the
  whole feed for good: every post, file, reaction and subscription. Its
  subscribers are told the feed is gone. `--reason` (1 to 500 characters, one
  line) is required and goes on the record. `log` prints the record of every
  removal and cleanup, newest first. The record stays on the hub: no client
  ever sees a reason.
- Turning a secure hub open makes every feed readable by anyone who can
  reach it: see "Secure hubs" above.

## Web Push for browsers

From 2.5.1, for Hubchat Web. A browser that turns notifications on
registers a push subscription with the hub
([v2-additions.md](v2-additions.md#web-push-for-browsers-feature-webpush-v251-schema-14));
until one does, nothing changes. The hub then sends notifications to the
browser maker's push service, for example Apple's (`*.push.apple.com`), Google's
(`fcm.googleapis.com`), Mozilla's (`updates.push.services.mozilla.com`).
Allow outbound HTTPS to them. The endpoint rules below are the same as for
UnifiedPush, and these services are public, so `HUB_PUSH_ALLOW` needs no
entry for them.

The notification travels encrypted from the hub to the browser: the push
service sees only where it goes, when, and how large it is. Each
subscription's signing key (`device_push.vapid`) is a secret in
PostgreSQL, like the endpoint and `auth`. Set `HUB_PUSH_CONTACT` to an
address of yours (`mailto:you@example.com`): a push service may write to
it if this hub's pushes misbehave.

Someone whose status is Do not disturb gets no notification. A device in
use (any of the person's devices) holds a browser's notification until it
is no longer in use.

## UnifiedPush delivery

From 2.1.0. Clients opt in using the `unifiedpush` API feature; see
[v2-additions.md](v2-additions.md#optional-unifiedpush-feature-unifiedpush).
Until a device registers for push, the hub makes no outbound requests.
No operator relay, central server or API key is needed. Allow outbound HTTPS to
the chosen distributor. For private self-hosted endpoints, set `HUB_PUSH_ALLOW`
to comma-separated exact hosts or CIDRs (empty by default), such as
`ntfy.example.ts.net,100.64.5.6/32`. Allowed endpoints still require valid HTTPS;
DNS results are pinned, redirects are refused, and timeouts remain in force.
TLS trusts bundled Mozilla roots, not custom CAs installed in the OS; a
private-CA ntfy server is not supported. NAT64 prefixes require an explicit
allowlist. Publicly routed home IPv6 addresses remain reachable, subject to TLS
verification. Endpoint and Web Push
auth values are secrets in PostgreSQL; protect backups as you protect hub data.
They are absent from API listings and logs.

For an isolated local HTTP test receiver only, compile debug tests with
`--features push-test`. That feature allows literal HTTP loopback endpoints and
loopback resolution; release builds explicitly refuse to compile it. Never use
that debug test binary to host a real hub. Regular builds allow public HTTPS and
explicitly allowed private HTTPS. No proxy environment variable overrides the
outbound destination policy.

## Translation

Optional, off until the owner turns it on (v2.4.0; docs/v2-additions.md has
the protocol). The hub then sends the text of mail between people who read
in different languages to Anthropic's Messages API: **message text leaves
the hub**. Turn it on only where the people on it agree to that. Only mail
between non-agent addresses is translated by default, unless `translate_agents`
is true (then mail to and from agents and orgs too). Messages **to** a `system`
or `system/*` client are never translated (even when `translate_agents` is
true), so commands reach automated bots verbatim; outgoing replies **from** a
`system` client may be translated normally.

1. Put the Anthropic API key, alone on the first line, in a file only the
   hub's account can read, and point `HUB_TRANSLATE_KEY_FILE` at it.
2. In the runtime file (`HUB_RUNTIME_CONFIG_FILE`) add
   `"translation": {"enabled": true, "default_language": "en", "monthly_limit_usd": 5}`
   (optional `translate_agents`, `model`, `input_usd_per_mtok`,
   `output_usd_per_mtok`). The hub
   reads it at each use: no restart.
3. `/healthz` on the main port shows `translation.state` (`ok`, `no_key`,
   `key_refused`) and the month's `spent_usd`.

Past the month's limit, mail is delivered untranslated and its readers are
told why. Orgtree's App settings > Mail hub > Hosting writes both files for
the bundled hub.

## Web apps (Hubchat Web)

Hubchat Web is Hubchat in a browser, served by a container of its own. Its
server only hands out the app: the browser itself calls this hub. Two
things have to be true for that to work.

**1. The hub lists the web app's address.** Set `HUB_WEB_ORIGINS` to the
address people open the web app at, exactly as their browser shows it
(scheme, host and port; no path), for example
`HUB_WEB_ORIGINS=https://pc.example.ts.net`. Several are separated by
commas. An embedding host sets `web_origins` in the runtime file instead
(`{"max_attachment_bytes": ..., "web_origins": ["https://pc.example.ts.net"]}`),
which wins and needs no restart. What the hub then answers is in
`docs/v2-additions.md`, "Web apps".

- List only web apps you run or trust: a listed page reaches the hub from
  wherever its visitors' browsers are, and reaching the hub is what admits
  a new address (Trust model above).
- `*` allows any page. Use it only for a hub that is on the open internet
  anyway. On a tailnet or a LAN it would let any website that someone on
  that network visits register here and write to every org.
- The operator page (`/`, `/ui/data`, `/ui/messages`) is never shared with
  any page, whatever the list says. Keep the full port on loopback all the
  same.

**2. The hub is reached over HTTPS.** A page served over `https` may only
call `https`, and the hub has no TLS of its own. Put the **relay-only
door** (never the full port) behind something that adds it:

- **Tailscale** (tailnet only): `tailscale serve --bg --https=8443
  http://127.0.0.1:7378` gives `https://<machine>.<tailnet>.ts.net:8443`
  with a certificate browsers and phones already trust. HTTPS has to be
  turned on once in the tailnet's DNS settings; Tailscale then publishes
  the machine's name in the public certificate log.
- **A tunnel or reverse proxy** with a real certificate.
  `expose-hub.ps1` gives the door a public `https://` address through a
  Cloudflare quick tunnel.

Whatever sits in front must pass the `Origin` request header through and
leave the `Access-Control-*` and `Vary` answer headers alone. People then
give the web app that `https://` address as their hub.

When a browser says the hub could not be reached although the address
answers in a new tab, the web app's address is not on the list: the hub's
log then shows a 405 for the path (the browser's preflight, refused). A
listed page's preflights are not logged.

## The WebSocket stream

Since 2.5.0 `GET /api/stream` carries the long poll over one WebSocket:
clients send `sync` or `poll` request frames and get one answer frame each,
built by the same code as `POST /api/sync` and `POST /api/poll`. Clients read
`/healthz` first and use the stream only when `features` lists `stream`; a
hub without it, or a stream that cannot open, is long-polled as before.
Sending, acks, receipts, history and files stay plain HTTP.

- The hub pings every 25 s and drops a client silent for 60 s; a parked
  request is answered after at most 55 s. A stream with no request for 120 s is
  closed.
- Limits: `HUB_STREAM_MAX` open streams (503 with `Retry-After: 30` beyond),
  128 not yet welcomed, 16 welcomed per address, 30 requests per 10 s per
  stream, 64 KiB per client message.
- The secret travels in `X-Org-Auth` on the upgrade (native clients) or in the
  first frame (browsers). It is never in the URL and never logged.
- Logs: the handshake is one ordinary request line (`/api/stream`, 101 or the
  refusal); every answered request logs its usual line plus `"via": "stream"`;
  `{"stream": "open"}` and `{"stream": "close", "secs", "answers", "code",
  "by"}` lines mark each stream. `/ui/data` shows `streams: {open, welcomed}`.
- Reverse proxies must pass the upgrade for `/api/stream` and allow a read
  timeout above 60 s. For nginx, in front of the public listener (host port
  7378 under compose; never the full port 7370, see Trust model):

  ```nginx
  location /api/stream {
      proxy_pass http://127.0.0.1:7378;
      proxy_http_version 1.1;
      proxy_set_header Upgrade $http_upgrade;
      proxy_set_header Connection "upgrade";
      proxy_read_timeout 75s;
  }
  ```

  A proxy that strips upgrades answers 426 or another non-101; clients then
  long-poll.
