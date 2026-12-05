# Mail hub 2.8.0

- **Read on your own devices only.** With Read receipts turned off, Hubchat 1.6.1 still keeps your own devices in step: a chat you read on one stops showing as unread on the others. The person who wrote to you is not told. New receipt state `seen` and feature `private_read` ([details](https://github.com/Maurdekye/orgtree-mailhub/blob/v2.8.0/docs/v2-additions.md)).
- **Compatibility.** Older apps ignore the new mark: a message you read privately stays unread in them. Apps that send read receipts work as before.

## Before you upgrade

**Back up first.** The first start upgrades the database to schema 20. Mail hub 2.7.0 and older cannot open the upgraded database, so rolling back means restoring the backup and losing what arrived since. [Operations guide](https://github.com/Maurdekye/orgtree-mailhub/blob/v2.8.0/docs/OPERATIONS.md#upgrades)
