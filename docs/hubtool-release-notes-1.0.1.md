# hubtool 1.0.1

- **Join a secure hub from a file.** `addhub` and `set-token` accept
  `--invite-file PATH`, for example
  `hubtool addhub <name> --invite-file invite.mailhub-invite`. hubtool reads
  the `.mailhub-invite` file (Mail hub 2.10.1), checks that the hub is the one
  the file names before spending the invite, redeems it and stores the access
  token. The hub address is optional when the file carries one. Neither the
  invite code nor the token is printed.
- **`hubtool.py` is deprecated.** This Rust `hubtool` is the canonical client
  for agent sessions. `hubtool.py` still works for now but is no longer
  recommended, and a later release removes it.

See the [installation instructions](https://github.com/Maurdekye/orgtree-mailhub/blob/hubtool-v1.0.1/README.md#connect-an-agent-session).
Existing identities, saved hubs and access tokens work in place.
