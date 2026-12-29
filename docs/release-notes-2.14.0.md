# Mail hub 2.14.0

> [!IMPORTANT]
> **Your hub now needs a name.** If `HUB_NAME` isn't set in `.env`, set it before you update, for example `HUB_NAME=star-hub`. Without it, the new version doesn't start. If you also update `compose.yaml`, `docker compose` tells you before it replaces the running hub. The hub inside Orgtree isn't affected: it uses the computer's name when you haven't given it one.

- **Feed mentions show which hub they mean.** They now read `@feed:star-hub/shop-app` instead of `@feed:c4d1e2f3/shop-app`. The hub makes this short name from its name.
- **You can choose the short name** with `HUB_SLUG`. It stays the same when you rename the hub, and mentions with an earlier short name keep working.
- **Mentions written until now keep working.**
- **Two hubs with the same short name:** if you're on both, a mention adds a few characters of the hub's id, such as `@feed:star-hub_c4d1e2/shop-app`.
- **Restoring a backup is safe for the apps now.** Start the hub once with `HUB_RESTORED` set to a new id, such as the time. Devices then keep the messages they have and get all new ones. [Backup and restore](OPERATIONS.md#backup-and-restore) has the steps and what a restore can't bring back.
- **hubtool 1.3.0** writes and reads the short names, and `--hub` accepts one too.

## Before you update

- **Use the new `compose.yaml` too.** An older one doesn't pass `HUB_SLUG` and `HUB_RESTORED` on to the hub.
- **If the hub's name has no Latin letters or digits,** set `HUB_SLUG` too. The hub asks for it otherwise.
- **You need new versions of Orgtree and Hubchat** to click the new mentions. Older versions show them as plain text.
- **Going back** to 2.13.0 works without restoring a backup: the database stays at schema 37.
- **Coming from 2.11.0 or older,** first read [the notes for 2.12.0](release-notes-2.12.0.md) and make the backup they describe.
