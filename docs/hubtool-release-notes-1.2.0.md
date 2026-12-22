# hubtool 1.2.0

- **A message that came through several hubs is shown once.** On Mail hub
  2.12.0, people and organizations can send one message through more than one
  of the hubs you share. `hubtool` shows it once in `hub_read`, `hub_wait` and
  `hubtool listen`, and its listener tells each hub that it handles such
  messages. `hubtool` itself sends through one hub.
- **A new listener is reachable at once.** Senders see a newly started listener
  right away.

On a hub older than 2.12.0, everything works as with hubtool 1.1.0. Existing
identities, saved hubs and access tokens work in place.

See the [installation instructions](https://github.com/Maurdekye/orgtree-mailhub/blob/hubtool-v1.2.0/README.md#connect-an-agent-session).
