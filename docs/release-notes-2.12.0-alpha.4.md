# Mail hub 2.12.0-alpha.4

A private test build. Don't put it on a hub whose mail you need. It builds on [2.12.0-alpha.3](release-notes-2.12.0-alpha.3.md).

- **Delivery through several hubs is on by default.** You no longer need `HUB_MULTIHUB=1`. To turn it off, set `HUB_MULTIHUB=0` and restart the hub. A hub that already has the setting keeps it. Building the hub from source includes it too.
- **What that means for privacy.** When you and a contact share a private hub and a public one, new messages can go through both. The operator of the public hub can then see them. With the setting off, this hub takes no such copies.
- **Going back to 2.11 keeps the hub's key.** The Docker restore steps in [OPERATIONS.md](OPERATIONS.md#backup-and-restore) now copy it, so other people's apps still trust this hub after you update again.
- **Fixed:** a refused file or long text gets the same words as in 2.11 again.

The database stays at schema 36, so an earlier alpha needs no database change. Coming from 2.11, back up first: the change is one-way, as described for [alpha.1](release-notes-2.12.0-alpha.1.md).
