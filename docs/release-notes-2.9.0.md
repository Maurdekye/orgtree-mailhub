# Mail hub 2.9.0

- **Sync message reactions.** Compatible clients can add and remove emoji reactions and receive updates across devices.
- **Take back unread mail.** Compatible senders can cancel a message before it is read. The hub claims a read before delivery and supplies read timing when it refuses a cancellation on a message that was already read.
- **Set thread pictures and recognize system clients.** Threads can carry their own picture. Deterministic clients can register as the system kind or use a system subtype.
- **Build a connector with the Rust client library.** The new client crate covers registration, messaging, resumable attachments, sync and poll sessions. See [Connectors](https://github.com/Maurdekye/orgtree-mailhub/blob/v2.9.0/docs/connectors.md).

Back up your PostgreSQL database before upgrading. Mail hub 2.9.0 migrates it to schema 25, including the cancellation read audit and backfill.
