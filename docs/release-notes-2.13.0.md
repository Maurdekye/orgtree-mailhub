# Mail hub 2.13.0

Draft, not published.

- **Every hub now carries messages sent through several hubs.** Whether to send a message that way is up to the app, so a hub has no setting for it any more. A hub that had it off offers it after the update. Its mail, devices and addresses stay as they are.
- **`HUB_MULTIHUB` is ignored.** A hub that still has it starts normally with any value and says so once in its log. You can leave it where it is.
- **Who can see your messages.** When you and a contact share a private hub and a public one, messages can go through both, and the public hub's operator can see them. To rule that out, leave the public hub in your app. Choosing a priority hub isn't enough, because other hubs can still be added for devices it doesn't reach.
- **A hub says how long it has been running** (`listening_ms`), so an app that has just started knows sooner which hubs a message has to go through.

There is nothing to set, and the database stays at schema 37. Going back to 2.12.x works with the same database, but that version reads `HUB_MULTIHUB` again: with `0` the hub stops offering this.

Coming from 2.11.0 or older, first read [the notes for 2.12.0](release-notes-2.12.0.md) and make the backup they describe.
