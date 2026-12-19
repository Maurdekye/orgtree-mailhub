# Mail hub client crate 0.2.0

`orgtree-mailhub-client` (`mailhub_client`), released with Mail hub 2.11.0.

- **Feeds for every client.** Typed methods on `HubClient` cover each feed
  operation of Mail hub 2.11.0: browse and find feeds, read and mark posts,
  post, withdraw, react, subscribe and follow a subscription's delivery, upload
  and download files and long bodies, see subscribers, and set a feed's name
  and picture. A feed refusal comes back as a structured feed error with its
  code.
- **Feed news in your sessions.** `SyncSession` and `PollSession` carry an
  optional feed news cursor and return feed news beside the ordinary batch, so
  a client learns which subscribed feeds changed without asking each one. A
  push registration can ask for pushes on new posts in subscribed feeds.
- **Only mentions and replies.** On a hub that lists `feed_references`
  (`Capabilities.feed_references`), a post says whether it references the
  reader (`FeedPost.reference`), and a feed's state carries the account's
  `references_only`. `FeedStateRequest::references_only` sets it, alone or
  with the request's other inputs. On a hub without the capability, a request
  that carries it fails with `Error::UnsupportedFeature` before anything is
  sent.
- **Test against feeds without a hub.** The mock hub (feature `mock-hub`)
  serves feeds, and checks a feed picture exactly as the hub does. A test
  says which post references which reader (`MockHub::mark_feed_reference`);
  the mock has no mention rule of its own.

**Upgrading:** the changes only add to the API. Existing code builds
unchanged, and nothing about feeds is sent until you call a feed method or set
a feed news cursor. On a hub older than 2.11.0 every feed method fails with
`Error::UnsupportedFeature` before anything is sent. `Health` reports whether
a hub has feeds and its `max_feed_history`. The `mock-hub` feature now also
turns on `pictures`.

See [Connectors](https://github.com/Maurdekye/orgtree-mailhub/blob/v2.11.0/docs/connectors.md).
