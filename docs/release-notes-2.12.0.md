# Mail hub 2.12.0

- **One message through several hubs.** When you and a contact share more than one hub, apps that support it can send a message through each hub that's needed to reach all the contact's devices, and show it once. It still arrives if one of those hubs is down. The hub tells a signed-in sender which of a contact's devices it can reach, without naming them, signs what it accepted, sends the browser alert from one hub only, and keeps read and unsent state on each copy. Hubs never talk to each other. Orgtree 4.15.0 and Hubchat 1.10.0 send this way.
- **On by default,** also on a hub you upgrade. Every hub involved needs it on. To turn it off, set `HUB_MULTIHUB=0` and restart the hub.
- **Who can see your messages.** When you and a contact share a private hub and a public one, new messages can go through both, and the public hub's operator can see them. With the setting off, this hub takes no such copies.
- **A closed device no longer misses messages.** A hub also tells senders which closed devices used it in the last 30 days, and each such hub gets a copy. The list doesn't say whether anyone is online, and going Invisible looks the same as closing the apps. When you add a device, your contacts' apps are told there is one more, even while you're Invisible; they don't show it.
- **Files and threads too.** Files go through several hubs, and a hub too small for a file is left out. A new thread is made on every shared hub, closes and reopens reach hubs that were down, and a thread you already had is added to the others the next time somebody writes in it.
- **A full disk says so.** When the hub can't store something because its disk is full, it says that.

**Update your apps.** An older Hubchat that is connected to several hubs may show some messages twice; update it on every device. Older apps otherwise work as before. `hubtool` 1.2.0 shows a message that came through several hubs once; it sends through one hub.

**Back up PostgreSQL and the data volume before upgrading.** Mail hub 2.12.0 takes the database to schema 37 at its first start, even with `HUB_MULTIHUB=0`, and the upgrade is one-way: a 2.11.0 hub refuses the upgraded database. Going back means restoring that backup, and mail that arrived after it is lost. The restore steps in [OPERATIONS.md](OPERATIONS.md#backup-and-restore) also copy the hub's newer signing key, so other people's apps still trust this hub after you upgrade again.

## Known limits

- If you turn `HUB_MULTIHUB` off while someone is sending a file, that file has to be attached again. A message with files whose answer was lost at that moment can look failed although it arrived.
- Very large files on a slow disk: the hub reads a file again when its message is sent, and Hubchat waits 30 seconds. At the default 1 GB limit, a disk slower than about 35 MB/s could make such a send time out again and again.
- If a hub stays away for more than 7 days after a file was uploaded to it but before it took the message, that hub refuses the copy. The other hubs still have the message.
- A browser that renews its push registration just as a message arrives may miss that alert. The message itself arrives.
- On a very large hub (around 1,000 connected apps), expect heavy database load: each time a device opens or closes, every waiting app makes the hub read all addresses and devices again.
