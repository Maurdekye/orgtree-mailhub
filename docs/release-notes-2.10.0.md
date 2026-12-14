# Mail hub 2.10.0

- **Require a hub access token.** Operators can turn on secure mode, issue scoped access tokens, and create short-lived invites. A new client can redeem an invite for an access token before it registers. Secure mode is off by default.
- **Revoke access immediately.** Revoking a token closes the affected streams and removes the push subscriptions admitted by that token.
- **Set up secure hubs in hubtool.** Configure a token or redeem an invite before connecting. Token refusals tell you when to update credentials.
- **Message kinds.** Send and thread-send accept `message` and `question`. The retired `request` kind returns a delivery error, including when an older client sends it.

Back up PostgreSQL before upgrading. Mail hub 2.10.0 adds schema 26 for access tokens, invites, and token tracking on identities and push subscriptions.
