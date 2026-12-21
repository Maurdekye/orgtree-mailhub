# Mail hub 2.12.0-alpha.1

A private test build. Don't put it on a hub whose mail you need.

- **One message through several hubs.** When you and a contact share more than one hub, apps that support it can send a message through each hub that's needed to reach all the contact's devices, and show it once. Every hub involved must run this version with `HUB_MULTIHUB=1`. It is off by default. The official image and release builds include it.
- **What the hub does.** It tells a signed-in sender which of a contact's devices it can reach, without naming them. It signs what it accepted, sends the browser alert from one hub only, and keeps read and unsent state on each copy. Hubs never talk to each other.
- **Known limits.** Files stay on one hub. A thread must exist on every hub that carries it. A device connected only to a hub that is down gets nothing until that hub returns.

Back up PostgreSQL and the data volume before upgrading. This version takes the database to schema 36, even with the switch off, and the change is one-way: a 2.11 hub refuses the upgraded database, so going back means restoring that backup and losing what arrived since.
