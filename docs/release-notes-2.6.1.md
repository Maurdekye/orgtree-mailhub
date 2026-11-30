# Mail hub 2.6.1

- **Forward attachments already stored on the hub.** A supported client can forward a file without downloading and uploading it again. This uses the same access checks as downloading the original.
- **Keep profile edits across devices.** The hub keeps the newest change to each profile field, so an older device coming online does not overwrite newer edits.

## Before you upgrade

The first start upgrades the database to schema 18. Older hubs cannot open the upgraded database. Take the backup described in [Operations: Upgrades](https://github.com/Maurdekye/orgtree-mailhub/blob/v2.6.1/docs/OPERATIONS.md#upgrades) before starting the new version. Clients that do not support attachment copying continue to upload forwarded files as before.
