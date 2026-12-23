# Mail hub 2.12.2

- **The hub no longer stands still when many messages arrive at once.** By default from about 32 at the same moment, it could stop answering for up to 30 seconds at a time, the health check included, and some messages were refused. Mail hub 2.6.0 to 2.12.1 are affected.
- **The health check answers when the hub is busy.** When all database connections are in use, `/healthz` now answers within about a second with `database_busy: true`. That answer leaves out `orgs`, `queued` and `translation`.

There is nothing to set, and the database stays at schema 37. Coming from 2.11.0 or older, first read [the notes for 2.12.0](release-notes-2.12.0.md) and make the backup they describe.
