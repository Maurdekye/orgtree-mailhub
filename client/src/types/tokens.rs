//! Wire DTOs for Mail hub 2.10.0 (`secure_hubs`) invite redemption.

use crate::auth::Secret;

/// Fresh `member` hub access token returned once by `POST /api/tokens/redeem`.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RedeemedToken {
    pub id: String,
    pub token: Secret,
    pub token_hint: String,
    pub label: String,
    pub kind: String,
    pub expires_at: Option<String>,
}

impl std::fmt::Debug for RedeemedToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedeemedToken")
            .field("id", &self.id)
            .field("token", &self.token)
            .field("token_hint", &self.token_hint)
            .field("label", &self.label)
            .field("kind", &self.kind)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}
