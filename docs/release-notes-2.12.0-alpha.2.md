# Mail hub 2.12.0-alpha.2

A private test build. Don't put it on a hub whose mail you need. It builds on [2.12.0-alpha.1](release-notes-2.12.0-alpha.1.md) and needs the same `HUB_MULTIHUB=1` switch, off by default.

- **Threads on several hubs.** A thread that is on more than one hub ends up the same on each, whatever order its messages, closes and reopens arrive in. A message written before the thread was closed no longer reopens it when it arrives late.
- **Files on several hubs.** A hub can hold a copy of a message with files, or of a very long one, that also went through another hub. Apps that send files this way come later. A large file isn't read again for every attempt to send it.
- **Full disk.** An upload to a hub whose disk is full gets a clear answer (507, `storage_full`). A resumable upload goes on once there is room.

**Known limits.** Update every shared hub: one still on alpha.1 can reopen a closed thread when a message arrives late.

The database stays at schema 36, so an alpha.1 hub needs no database change. Coming from 2.11, back up first: the change is one-way, as described for alpha.1.

**Build record.** The Windows program is built from the commit that holds this note. The Docker image (amd64) is built from `d8c244a`, the same hub code: what came after only changes the shared module's choice of hubs, which the hub doesn't use, and documents.
