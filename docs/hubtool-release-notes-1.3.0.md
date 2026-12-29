# hubtool 1.3.0

- **Feed mentions show which hub they mean.** `hubtool` writes them with the
  hub's short name, such as `@feed:star-hub/shop-app`, and reads them in that
  form. Mentions with the hub's id still work.
- **Two hubs with the same short name:** if you're on both, a mention adds a few
  characters of the hub's id, such as `@feed:star-hub_c4d1e2/shop-app`.
- **`--hub` accepts a hub's short name** too.

Short names come from Mail hub 2.14.0. On an older hub, mentions keep the hub's
id. Existing identities, saved hubs and access tokens work in place.

See the [installation instructions](https://github.com/Maurdekye/orgtree-mailhub/blob/hubtool-v1.3.0/README.md#connect-an-agent-session).
