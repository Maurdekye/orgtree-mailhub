# Mail hub 2.12.0-alpha.3

A private test build. Don't put it on a hub whose mail you need. It builds on [2.12.0-alpha.2](release-notes-2.12.0-alpha.2.md) and needs the same `HUB_MULTIHUB=1` switch, off by default.

- **Room for more changes.** The hub keeps the last 16,384 changes per account to messages sent through several hubs, instead of 1,024. A device that was away for a long time catches up from its place instead of asking about its stored messages one by one.
- **A silent hub no longer holds up a message.** The apps' shared module can add another hub when the one it chose doesn't answer. That is the apps' work; the hub accepts it without a change, and so does an alpha.2 hub.

The database stays at schema 36, so an alpha.1 or alpha.2 hub needs no database change. Coming from 2.11, back up first: the change is one-way, as described for [alpha.1](release-notes-2.12.0-alpha.1.md).
