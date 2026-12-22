# Mail hub 2.12.0-alpha.4

A private test build. Don't put it on a hub whose mail you need. It builds on [2.12.0-alpha.3](release-notes-2.12.0-alpha.3.md).

- **Delivery through several hubs is on by default.** You no longer need `HUB_MULTIHUB=1`. To turn it off, set `HUB_MULTIHUB=0` and restart the hub. A hub that already has the setting keeps it. Building the hub from source includes it too.
- **What that means for privacy.** When you and a contact share a private hub and a public one, new messages can go through both. The operator of the public hub can then see them. With the setting off, this hub takes no such copies.
- **A closed device no longer misses messages.** If your phone used a different hub than your open PC, a message sent while it was closed could be lost for it. Hubs now also tell senders which closed devices used them in the last 30 days, and each of those hubs gets a copy. The apps need an update for this too.
- **Update Hubchat on every device.** Until then, an older one that uses several hubs may show some messages twice.
- **What contacts' apps can tell.** The list doesn't say whether you're online, and going Invisible looks the same as closing your apps. When you add a new device, your contacts' apps are told there's one more, even while you're Invisible. They don't show it.
- **Going back to 2.11 keeps the hub's key.** The Docker restore steps in [OPERATIONS.md](OPERATIONS.md#backup-and-restore) now copy it, so other people's apps still trust this hub after you update again.
- **Fixed:** a refused file or long text gets the same words as in 2.11 again.

This version takes the database to schema 37. That can't be undone: alpha.1 to alpha.3 and 2.11 refuse it afterwards. Back up first, as described for [alpha.1](release-notes-2.12.0-alpha.1.md).
