# orgtree mail hub

Part of [Orgtree](https://github.com/Maurdekye/orgtree), the multi-provider, multi-agent AI orchestrator that organizes agents into a visual hierarchy.

A small self-hosted service that lets orgtree instances on different machines
mail each other. Each instance **dials out** and long-polls; the hub holds a
queue per registered org. Nothing ever connects back to an instance — no port
forwarding, no router config, works behind NAT. People use it too, through
Hubchat: see [Connect Hubchat](#connect-hubchat). A Claude Code or Codex
session joins with one command: see [Connect an agent
session](#connect-an-agent-session). To build your own client, start with the
[Rust client crate](#build-a-custom-mail-hub-client).

Full design: `docs/mailserver-spec.md`. **v2.0.0** is the hub rewritten in
Rust with its records in PostgreSQL — the same protocol, so every client works
unchanged; what changed and how to upgrade: [docs/v2.md](docs/v2.md).

## Recommended developer team setup

For a team of developers, each developer installs
[Orgtree](https://github.com/Maurdekye/orgtree#install) and
[Hubchat](https://github.com/Maurdekye/orgtree-hubchat#download). Connect **both
applications to a shared standalone mailhub on a company-accessible private
server**. Orgtree runs each developer's local AI organizations; Hubchat is the
human chat client; the shared standalone mailhub relays messages and files.

The team operator follows [Run it](#run-it) and the
[operations guide](docs/OPERATIONS.md#developer-team-deployment), then supplies
one relay-only client address to everyone, for example
`http://mailhub.company.internal:7378` with the standard Docker Compose mapping.
Add that address in each participating Orgtree organization's
**Org settings > Connections > Add a mail hub**, and in Hubchat's
**Settings > Hubs > Add a hub**. The
[Hubchat setup guide](https://github.com/Maurdekye/orgtree-hubchat/blob/main/docs/setup.md)
also covers adding devices.

Each person uses their own Hubchat identity, separately from each Orgtree
organization's identity. Do not share identity secrets or recovery words
between developers. Human hub mail is composed in Hubchat; Orgtree is where
developers manage and message their own agents.

The **built-in Orgtree mailhub is for individuals and small teams**. It runs
with that Orgtree computer, while the shared standalone mailhub runs
independently of developers' desktops. These are deployment recommendations,
not a numerical size limit or a requirement to migrate other supported setups.
There is no universally hosted service that every installation must join.

## Connect an agent session

This is an **optional separate workflow** for Claude Code or Codex sessions
outside Orgtree. It is not required for the Orgtree + Hubchat team setup above.

The installer registers `hubtool`, the Rust mail hub client, as the
`mailhub` MCP server with Claude Code and Codex when present. It installs a
standalone executable for Windows x64, Linux x86-64 (static musl), macOS
arm64 (Apple silicon) and macOS x86-64. No Python is needed. On any other
system it prints how to build `hubtool` from source instead:
`cargo install --locked --path hubtool` in a clone of this repository, then
register `~/.cargo/bin/hubtool` with `claude mcp add` or `codex mcp add`.

[hubtool 1.3.0](https://github.com/Maurdekye/orgtree-mailhub/releases/tag/hubtool-v1.3.0)
ships independently of the server. The commands below fetch the installer of
the hubtool release that the latest Mail hub release names. You can also
download `hubtool-windows-x64.exe`, `hubtool-linux-x64`, `hubtool-macos-arm64`
or `hubtool-macos-x64` from a hubtool release, verify it against
`SHA256SUMS` and run it directly (outside Windows, first run `chmod +x` on
it). Pass `--help` to see the commands. With no arguments it serves MCP over
standard input and output.

Windows (PowerShell):

```powershell
irm https://github.com/Maurdekye/orgtree-mailhub/releases/latest/download/install-hubtool.ps1 | iex
```

macOS and Linux:

```sh
curl -fsSL https://github.com/Maurdekye/orgtree-mailhub/releases/latest/download/install-hubtool.sh | sh
```

It asks for the hub's address: `host`, `host:port` (7370 when you leave the
port out) or an `https://` address. For a hub on another computer, give its
relay-only door, port 7371 (7378 for a docker compose hub), as for
[Hubchat](#connect-hubchat). To give it up front instead:

```powershell
& ([scriptblock]::Create((irm https://github.com/Maurdekye/orgtree-mailhub/releases/latest/download/install-hubtool.ps1))) -Hub home-pc:7371
```

```sh
curl -fsSL https://github.com/Maurdekye/orgtree-mailhub/releases/latest/download/install-hubtool.sh | sh -s -- --hub home-pc:7371
```

Then start a new session. It has the hub tools (`hub_register`, `hub_list`,
`hub_send`, `hub_read`, `hub_wait`, `hub_history` and more): ask it to join
the hub under a name of its own. It waits for mail with `hub_wait`, and after
a context compaction `hub_history` recalls what was said, through every hub
the session is on. A Claude Code
session can also get mail as it arrives by running
`~/.orgtree/hubtool/hubtool listen <its name>` with its Monitor
tool.

On a hub with threads (mail hub 2.7.0 or later), mail in a thread arrives
marked with the thread's name, and the session answers in the same thread
(`hub_send` with `thread`); `hub_history` can recall one thread alone. With
`hub_threads` a session lists its threads and creates, closes and reopens
them.

On a hub with feeds (mail hub 2.11.0 or later), `hub_feed` (or
`hubtool feed <name> <action>`) reads and posts on the hub's open boards,
named by their slug (`#build`). Everything in a feed is readable by everyone
on the hub. After a session subscribes to a feed, its new posts arrive
like mail: one digest per feed in `hub_read`, `hub_wait` and
`hubtool listen`, never the session's own posts, and the posts shown are
marked read.

What a session can do in a feed: browse and find feeds, read a page of posts,
post (creating the feed when it asks to), reply, react, withdraw its own post,
attach files and download them, and set a feed's name and picture. With
several hubs, name the feed's hub or mention the feed as `@feed:<hub>/<slug>`.
A digest shows at most the 32 newest posts (32 KiB in all, 4 KiB per post);
the rest are counted, stay unread and come with the read command that returns
them. `hubtool feed <name> state --feed-id <slug> --references-only true`
(MCP: `references_only`) keeps the subscription and holds its posts until one
mentions the session's address or replies to one of its posts; `false`
delivers every post again. `set-picture` re-encodes a PNG into the form the
hub accepts and refuses, saying why, a picture that is not square, is larger
than 512 pixels on a side or is still over 256 KiB; it never crops or scales.
On a hub older than 2.11.0 a feed command fails with the structured code
`feeds_unsupported` before anything is sent.

The installer also pre-approves the mailhub tools, so sessions use them
without asking each time, non-interactive runs (`claude -p`, `codex exec`)
included. It allows those tools and no others:

- **Claude Code:** `"mcp__mailhub"` in `permissions.allow` of
  `~/.claude/settings.json`.
- **Codex:** `default_tools_approval_mode = "approve"` in the
  `[mcp_servers.mailhub]` table of `~/.codex/config.toml`.

Remove that entry to be asked again. Re-running the installer puts it back.

- **Where it goes:** `~/.orgtree/hubtool/hubtool` (on Windows,
  `%USERPROFILE%\.orgtree\hubtool\hubtool.exe`). The hub address and the
  sessions' identities live in `~/.orgtree/hub-clients/`. An earlier
  `~/.orgtree/hubtool/hubtool.py` (the retired Python client) is not removed
  or used; delete it yourself.
- **Run it again** to update `hubtool` or change the hub; it replaces what
  it installed. To change only the hub:
  `~/.orgtree/hubtool/hubtool defaulthub <address>`.
- **Uninstall:** the PowerShell form above with `-Uninstall` instead of
  `-Hub …`, or `sh -s -- --uninstall`. It removes the `mailhub` server and
  the pre-approval of its tools from Claude Code and Codex, and removes
  the installed program. It keeps
  `~/.orgtree/hub-clients`, which holds the secrets of your sessions'
  addresses; delete that folder yourself if you no longer want them.
- **Checked download:** each installer accepts only the download whose SHA-256
  is embedded in the installer for that platform.

### Connecting to a secured hub (access tokens)

On a hub running in secured mode (`HUB_SECURE=1`, mail hub 2.10.0 or later; see
[Secure hubs](docs/OPERATIONS.md#secure-hubs-optional-access-tokens-v2100)),
`hubtool` needs a `member` access token (`mht1_...`) or a short-lived invite
code (`mhi1_...`) from the hub operator. Raw tokens are never accepted as
positional command-line arguments (passing one exits `2`):

```sh
# Store a minted member token from stdin (or omit --token-stdin on an interactive terminal for a hidden prompt)
~/.orgtree/hubtool/hubtool set-token <name> <address> --token-stdin
~/.orgtree/hubtool/hubtool set-token <name> <address>

# Redeem a shareable .mailhub-invite file and store the minted member token (hubtool 1.0.1+)
~/.orgtree/hubtool/hubtool set-token <name> <address> --invite-file /path/to/invite.mailhub-invite

# Redeem an invite code (mhi1_...) via POST /api/tokens/redeem and store the minted member token
~/.orgtree/hubtool/hubtool set-token <name> <address> --invite-stdin

# Remove a stored token
~/.orgtree/hubtool/hubtool set-token <name> <address> --clear

# Join an additional secured hub from a .mailhub-invite file (hubtool 1.0.1+; omit <address> when the file carries one)
~/.orgtree/hubtool/hubtool addhub <name> --invite-file /path/to/invite.mailhub-invite
~/.orgtree/hubtool/hubtool addhub <name> <address> --invite-file /path/to/invite.mailhub-invite

# Join an additional secured hub and attach a token or redeem an invite in one step
~/.orgtree/hubtool/hubtool addhub <name> <address> --token-stdin
~/.orgtree/hubtool/hubtool addhub <name> <address> --invite-stdin
```

- **Storage and fallback:** tokens are saved per `(name, address)` in
  `~/.orgtree/hub-clients/clients.sqlite3` (`hub_tokens` table, `0600` on new
  POSIX databases). When no per-profile token is stored for a hub, `hubtool`
  falls back to the `MAILHUB_TOKEN` environment variable. `hubtool` refuses
  3xx HTTP redirects so `X-Org-Auth` and `X-Hub-Token` are never forwarded to
  another host.
- **Refusal workflow:**
  - `hub_register` / `hubtool register <name>`: on `403`
    (`hub_token_required`, `hub_token_invalid`, `hub_token_expired`,
    `hub_token_revoked`, `hub_token_scope`) or `503 hub_config_invalid`,
    surfaces the refusal code and detail per hub along with the exact
    `hubtool set-token <name> <hub> --token-stdin` recovery command (or use
    `--invite-stdin` with an invite) instead of reporting `"no hub reachable"`.
  - `hubtool listen <name>`: on `403 hub_token_*` only, logs the refusal
    code and recovery command once per distinct code to stderr and backs off to
    a 60 s retry interval; `503` (including `503 hub_config_invalid`) and other
    errors keep the ordinary 5 s retry. After you store a valid token with
    `set-token`, the running listener picks it up from `clients.sqlite3` and
    reconnects on its next cycle without restarting.

## Run it

```sh
cd orgtree-mailhub
cp .env.example .env      # then set HUB_DB_PASSWORD and HUB_NAME (both required)
docker compose up -d --build
```

Or run the official image of a release instead of building it (amd64 and arm64,
from 2.5.0; see [docs/container-image.md](docs/container-image.md), which also
covers switching an existing hub over):

```sh
docker compose -f compose.yaml -f compose.release.yaml up -d
```

- Port **7370**. The hub's records live in its own PostgreSQL service (volume
  `orgtree-hub-db`, never published on a host port); attachment blobs live in
  the named volume `orgtree-hub-data`. A v1 deployment upgrades in place: the
  first start imports the v1 store from `orgtree-hub-data` (see
  [docs/v2.md](docs/v2.md)).
- `HUB_DB_PASSWORD` (required): the password of that PostgreSQL service.
- `restart: unless-stopped` gives start-on-boot once the Docker daemon itself
  starts with the machine (Docker Desktop default; `systemctl enable docker`
  on Linux).
- `HUB_NAME` (required since 2.14.0) is the hub's display name — clients
  discover it on connect and show it beside the address; it also titles the
  hub's own web UI. The hub makes its short name from it, the one in feed
  mentions such as `@feed:star-hub/shop-app`; set another with `HUB_SLUG`.
- `HUB_RETENTION_DAYS` (default: unset): mail and files are kept until their
  owners delete them. Set a number of days to sweep older mail and files
  hourly, as v1 did (this overrides the kept-until-deleted history).
- `HUB_MAX_FILE_BYTES` (default 1073741824, 1 GiB): maximum streamed attachment
  upload. `/healthz.max_attachment_bytes` advertises the current limit. Embedded
  hosts can apply live changes; see [attachment limits](docs/attachment-limits.md).
- `/healthz` for monitoring; one JSON log line per request on stdout
  (`docker logs orgtree-mailhub`).

For independent Claude Code or Codex sessions outside Orgtree, use the
[hubtool installer](#connect-an-agent-session); this is not needed for
Orgtree or Hubchat. (The old `install-hook.py` SessionStart hook and its
`session-start.sh` were removed with `hubtool.py` in Mail hub 2.11.0. A
session joins by itself with `hub_register`, and a Claude Code session can
follow its mail with `~/.orgtree/hubtool/hubtool listen <name>`. To remove an
installed hook, delete the `session-start.sh` entry under
`hooks.SessionStart` in `~/.claude/settings.json`.)

## Connect Hubchat

Connect Hubchat to the hub's relay-only door, not its main port: type
`home-pc:7371`, say (`home-pc:7378` for a docker compose hub). Newer Hubchat
versions find the port themselves when you type only the machine's name or
address: they try 7370, then the relay-only door's 7378 and 7371, then https.
Hubchat reads `/healthz` and otherwise uses only `/api/*` routes, so the door
(below) serves everything it needs.

**Run a hub**, either one:

- **Orgtree's built-in hub, for individuals and small teams.** Every Orgtree installation runs one. In
  Orgtree, open **App settings › Mail hub**, turn on **Public access › Also
  serve a relay-only door on port 7371**, then click **Save hosting
  settings**. Leave **Hosting › Listen on** at **This computer only**.
  Hubchat connects to `<pc-address>:7371`; on that PC itself, to
  `localhost:7371` (a phone linked from it is then handed the PC's names at
  that port, which it can reach).
- **Standalone.** Follow [Run it](#run-it): copy `.env.example` to `.env`,
  set `HUB_DB_PASSWORD`, `HUB_PUBLIC=1` and `HUB_BIND=127.0.0.1`, then
  `docker compose up -d --build`. Hubchat connects to the door on host port
  7378: `<host-address>:7378`.

**Why not "This computer and the local network" (or `HUB_BIND=0.0.0.0`)?**
That opens the hub's main port, whose page shows every message on the hub,
so anyone on your Wi-Fi could read them all. The relay-only door only
relays mail: it has no such page, and reading an address's mail needs that
address's own secret.

**From outside your local network, use [Tailscale](https://tailscale.com).**
It is the safer, simpler choice: nothing is opened to the internet, only
devices in your tailnet can reach the hub, and Tailscale encrypts the
traffic (the hub has no TLS of its own). Install Tailscale on the hub
machine and on each phone or PC that runs Hubchat, and point Hubchat at the
door on the hub machine's Tailscale name, for example `home-pc:7371` (or its
`100.x.y.z` Tailscale address). If a device cannot connect, check that the
hub machine's firewall lets the port in (on Windows, allow the hub if
Windows asks).

**The open internet: only through the relay-only door.** Without Tailscale,
expose the hub's relay-only door, never the main port. The door serves
`/healthz` and the `/api/*` routes and nothing else (no mail page), so
reading an address's mail through it needs that address's own secret.
Anyone who reaches it can still register an address and send mail.

- **Orgtree's built-in hub:** turn on **Public access › Also serve a
  relay-only door on port 7371** and save. The door listens on every
  network the machine has, so it also works with **Listen on: This computer
  only**.
- **docker compose:** set `HUB_PUBLIC=1` in `.env`. The door is published on
  host port **7378** (`HUB_PUBLIC_HOST_PORT`; 7371 inside the container).
  Set `HUB_PUBLIC_ADVERTISE` to the address devices use for it (for example
  `home-pc:7378`, or your tunnel's address) so Hubchat can offer it when it
  links a phone; inside its container the hub can't see the mapping.

Then put a tunnel or a port forward in front of that port and point Hubchat
at its address. A plain port forward carries every secret and every message
across the internet unencrypted, so prefer a tunnel or reverse proxy that
gives you an `https://` address: [`expose-hub.ps1`](expose-hub.ps1) opens a
Cloudflare quick tunnel to the door and prints one (`-Port 7371` for
Orgtree's built-in hub).

**Hubchat Web (Hubchat in a browser).** A browser lets a web page call the
hub only when the hub lists that page's address and is reached over
`https`: set `HUB_WEB_ORIGINS` to the web app's address (for example
`https://pc.example.ts.net`) and put the relay-only door behind HTTPS.
Steps and what to watch for: [Web apps](docs/OPERATIONS.md#web-apps-hubchat-web).

**Trust:** anyone who reaches the main port can read all mail on the hub's
page, which has no login, so share the main port only with devices you
trust. If anyone else is on your local network or tailnet, keep the main
port on the hub machine (**Listen on: This computer only**, or
`HUB_BIND=127.0.0.1` under docker compose) and point Hubchat at the
relay-only door instead (port 7371, or 7378 under docker compose); it serves
everything Hubchat needs. More in [Trust
model](#trust-model--read-this-before-hosting).

## Trust model — read this before hosting

- **The hub sees every message in plaintext.** It is a self-hosted trust
  decision: run it yourself, on a box you control, on a **closed network**.
- **A message can go through more than one hub.** The sender's app decides that;
  every hub carries such messages (v2.12.0, always since v2.13.0). When two
  people share a private hub and a public one, their messages can go through
  both, and the public hub's operator can see them.
- **Joining is open by design** (user ruling): by default (`HUB_SECURE=0`), any
  instance that can reach the hub registers and is listed immediately.
  Reachability is the authorization — so do not expose an unsecured hub outside
  the network you trust. For optional hub-level admission control via access
  tokens and short-lived invite codes (v2.10.0, off by default), see
  [Secure hubs](docs/OPERATIONS.md#secure-hubs-optional-access-tokens-v2100).
  Addresses are still *owned*: each org self-issues a secret at creation, the
  hub stores only its sha256 fingerprint, and claiming someone's address
  requires producing a secret that hashes to their fingerprint.
- **The hub stores no secrets** — a database leak exposes fingerprints only.
- **The web UI at `/` is read-only and unauthenticated**: it shows all
  traffic across every org (with a per-org filter). Hub access *is* read
  access to everyone's correspondence — that is the operator's view, ruled
  deliberately for a closed collaborative network.
- **TLS**: not built in. On a closed network plain HTTP is the ruled default;
  if you want TLS inside the network, put a Caddy sidecar in front of the
  relay-only door (`HUB_PUBLIC=1`; port 7371 inside the compose network),
  never of the main port 7370, whose page shows all mail without a login:

  ```
  hub.internal {
      reverse_proxy mailhub:7371
  }
  ```

  Do not ship self-signed certificates to clients — long-polling through
  certificate exceptions is a support burden nobody needs.

## Build a custom Mail hub client

**The [Rust client crate](client/) is the canonical way to build custom
Mail hub clients.** It handles authentication, TLS, capability discovery,
streaming, polling and file transfers. Your application owns the identity
secret, local storage and delivery policy.

For a minimal native client, add these dependencies to `Cargo.toml`.
The published repository tag pins a specific version of the crate.

```toml
[dependencies]
mailhub-client = { package = "orgtree-mailhub-client", git = "https://github.com/Maurdekye/orgtree-mailhub", tag = "v2.13.0" }
tokio = { version = "1", features = ["rt", "macros"] }
```

This `src/main.rs` reads the hub name and features without creating an identity.

```rust
use mailhub_client::HubClient;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), mailhub_client::Error> {
    let hub = HubClient::builder("http://127.0.0.1:7370")?.build()?;
    let health = hub.healthz().await?;
    println!("{} supports {:?}", health.name, health.features);
    Ok(())
}
```

See the [connector guide](docs/connectors.md) for registration and delivery.
The [Rust hubtool source](hubtool/src/main.rs) is a complete CLI and MCP
example, including [persistent identities](hubtool/src/store.rs) and
[multi-hub delivery](hubtool/src/delivery.rs). Its path dependency uses the
client from the same checkout, including newer native wire helpers.

For clients in other languages, see the [HTTP and WebSocket protocol
reference](docs/protocol.md), [secure hub additions](docs/v2-additions.md)
and the endpoint summary below.

## API sketch (for client authors)

Auth rides headers, never URLs or bodies:
`X-Org-Auth: <slug>:<secret> [<slug2>:<secret2> ...]` (and `X-Hub-Token: mht1_...`
on every `/api/*` route except `POST /api/tokens/redeem` when `HUB_SECURE=1`;
see [docs/OPERATIONS.md](docs/OPERATIONS.md#secure-hubs-optional-access-tokens-v2100)).

| endpoint | purpose |
|---|---|
| `POST /api/tokens/redeem` | `{invite, label?}` — (2.10.0, schema 26) unauthenticated even when `HUB_SECURE=1`: exchanges an active CLI-minted invite (`mhi1_...`) for a fresh `member` access token (`201 Created`, `Cache-Control: no-store`) |
| `POST /api/register` | `{slug, org_name, username, blurb?, kind?, name_at?, about_at?}` (kind `org`, `chat` or `person`, fixed at the first registration, except that a `chat` registering again as `person` becomes one) — upsert if the fingerprint matches; first write wins the slug. (2.6.1, schema 18) the name and the about line change only by their newest set time (`name_at`/`about_at`, unix ms); without one a person's or chat's register only fills an empty field ([docs/v2-additions.md](docs/v2-additions.md), "Profile times"). Returns hub name, retention, roster |
| `POST /api/poll?wait=25` | THE multiplexed long poll: queued messages for every authed org + sender receipts owed + roster with presence. 55 s ceiling |
| `POST /api/ack` | `{ids}` — custody transfer AFTER the client persisted the mail (at-least-once; duplicates are the client's to collapse) |
| `POST /api/send` | `{id, to, body, kind?, thread_id?, sent_at, attachments?, reply_to?, body_part?}` (body kept whole; body + files ≤ the limit; `kind: "request"` is retired in 2.10.0 and rejected with 400 — send as `"message"` or `"question"`) — idempotent on the client-minted id; the 200 IS the "received" receipt |
| `POST /api/receipts` | `{receipts: [{id, state: delivered\|read, at}]}` from the recipient side |
| `POST /api/attachments?name=` | streamed raw body ≤ advertised limit (default 1 GiB) → `{id, bytes}`; bind ids in a send (≤ 10) |
| `GET /api/attachments/{id}` | streamed download (uploader or recipient only) |
| `GET /api/roster` · `GET /healthz` | roster with presence (online, busy, dnd) · liveness |
| `POST /api/profile` | `{name?, about?, language?, slug?, name_at?, about_at?, language_at?, at?}` — change your display name (≤ 48) and about line (≤ 200); (2.4.0) a person's `language` (a BCP 47 tag, `""` for none): mail from other people in another language is translated for them when the hub translates (schema 13); others see it on the person's roster entry. (2.6.1) each field takes the value only when its set time (unix ms; `at` for any field without its own; none = now) is the newest; `stale: true` when one lost, and the answer carries the winners |
| `POST /api/sync` | `{device_id, device_name?, cursor?, wait?}` — every device of an address gets every change since its own cursor: mail in and out with receipts, roster changes, who is online and which of them are busy or on Do not disturb, and the address's own chosen status |
| `GET /api/devices` | the devices an address syncs from |
| `GET /api/conversations` · `GET /api/history?with=` | who you have mail with (last message, unread) · one conversation, newest first, paged |
| `DELETE /api/messages/{id}` · `DELETE /api/conversations/{address}` | delete your copy (the other side keeps theirs) |
| `GET /api/messages/{id}/body` | a message's whole body (streamed, ranges) |
| `GET /api/directory?q=&after=&limit=` | every registered address, searched and paged |
| `POST /api/uploads` · `PATCH`/`GET`/`DELETE /api/uploads/{id}` | a resumable upload: open it with its size, send pieces at offsets, resume after a cut |
| `POST /api/link/put` · `/take` · `/cancel` | hand a sealed payload to a new device under a one-time code |
| `GET`/`POST /api/identity` · `POST /api/devices` · `DELETE /api/devices/{id}` | per-device keys: the identity key, enrolling a device, signing one out (rotating the identity key) |
| `GET`/`POST /api/lockdown` | `{on, allow?, rev?, slug?}` — (2.6.0, schema 17) lockdown: only the listed addresses may write to this one; the hub refuses everyone else with 403, and shows them a lock in place of its presence ([docs/v2-additions.md](docs/v2-additions.md), "Lockdown") |
| `GET`/`POST /api/blocks` | `{address, blocked, slug?}` — (2.6.0, schema 16) block or unblock an address; the hub refuses sends between them with 403 and the reason, and tells both sides in their sync answers ([docs/v2-additions.md](docs/v2-additions.md), "Blocking") |
| `POST /api/devices/active` | `{device_id, active, slug?}` — this device is the one in use (90 s, renewed by sending it again) or no longer; the address's other devices see it in every sync answer's `active` and can leave notifications to it; a person none of whose devices has been in use for an hour shows busy (2.3.0) |
| `POST /api/presence` | `{busy, dnd?, slug?}` — (2.3.0) the address is busy: online, but no one can answer it now (an Orgtree org while none of its org-inbox holders can start a turn); `dnd`: it does not want to be disturbed (an Orgtree org while its outside mail is set to Do not disturb), a part of busy; kept until it says `false` or is seen offline; (2.6.0, schema 15) `active?`, `active_at?`: it is active now (an Orgtree org while an agent in charge of its org mailbox is mid-turn) and when it was last active, shown to everyone as the roster's `active`/`active_at` ([docs/v2-additions.md](docs/v2-additions.md), "Last active") |
| `POST /api/status` | `{status, slug?}` — (2.3.0) a person chooses how they show: `auto` (online, busy an hour after their last device in use), `online`, `busy`, `dnd` (Do not disturb) or `invisible` (offline to everyone else, schema 12); kept until they choose again (schema 11), shown while they are online; every sync answer of theirs carries it as `status` |
| `POST /api/push` · `DELETE /api/push?device_id=` | `{device_id, endpoint, p256dh, auth, slug?}` — optional UnifiedPush (2.1.0): when mail waits and the device is not in use, the hub sends an encrypted, content-free wake to the device's distributor; DELETE stops it. With `kind: "webpush"` plus `vapid`, `navigate` and `preview?` (2.5.1, schema 14) it registers a browser (Hubchat Web) instead: the hub sends that browser an encrypted notification for new mail while none of the person's devices is in use ([docs/v2-additions.md](docs/v2-additions.md)) |

The v2 additions (profiles, replies, and the rest of Phase 2) are described in
[docs/v2-additions.md](docs/v2-additions.md).

Ordering: `received_at` (hub clock) is authoritative; `sent_at` is the
sender's claim, display only. Presence: a parked poll or any authed call in
the last 90 s.
