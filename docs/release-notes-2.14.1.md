# Mail hub 2.14.1

- **New `orgtree-mailhub restored ID` command.** Runs the same counter update as `HUB_RESTORED` on a restored backup without starting the server or upgrading the database, so a host rolling back to an older hub version (such as Orgtree's live backups) can prepare the database before starting that hub. It runs once per restore id and refuses a running hub, a database from before 2.14.0, or a newer schema.

There is nothing to set, and the database stays at schema 37. Coming from 2.13.0 or older, first read [the notes for 2.14.0](release-notes-2.14.0.md).
