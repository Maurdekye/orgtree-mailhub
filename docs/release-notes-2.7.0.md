# Mail hub 2.7.0

- **Named threads.** Hubchat 1.6.0 and Orgtree 4.9.0 can create, close and reopen a named side conversation. Messages and typing activity stay in the thread where they happen.
- **Compatibility.** Older clients still receive mail in the main conversation view. Messages sent by those clients go to the main conversation.

## Before you upgrade

The first start upgrades the database to schema 19. Older mail hubs cannot open the upgraded database. Take a backup before upgrading so you can restore it if you need to roll back. [Operations guide](https://github.com/Maurdekye/orgtree-mailhub/blob/v2.7.0/docs/OPERATIONS.md#upgrades)

## Release verification

The sync suite returned HTTP 500 once during verification. It passed three isolated repeats and a repeat of the original two-test target. The cause was not identified.
