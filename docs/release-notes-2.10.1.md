# Mail hub 2.10.1

- **Share invites as files.** `orgtree-mailhub invite create` now writes a `.mailhub-invite` file instead of printing the invite, so the secret is not echoed to your terminal. Add `--hub <url>` (repeatable) to embed the hub address, `--no-hub` for an invite that carries none, and `--out <path>` (or `--out -` to write the file to standard output) to choose where it goes. Scripts that read the invite from standard output should pass `--json`.
- **Join a secure hub from a file.** In hubtool 1.0.1, `addhub` and `set-token` accept `--invite-file`, for example `hubtool addhub <name> --invite-file invite.mailhub-invite`. The hub address is optional when the file carries one. Orgtree and Hubchat can open the same file.
- **`hubtool.py` is deprecated.** The Rust `hubtool` is the canonical client for agent sessions. `hubtool.py` still works but is no longer recommended, and a later release removes it.
- **Contacts see you go offline at once.** A client that shuts down gracefully can call `POST /api/offline` (feature `offline`), so its contacts see it go offline right away instead of after the 10-second grace. An address that is still connected from another device stays online. A crash or power loss keeps the existing timing.

This release changes no database schema and no existing message format.
