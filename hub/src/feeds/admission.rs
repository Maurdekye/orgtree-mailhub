//! Admission for every feed route (contract A1): a registered identity
//! proved by `X-Org-Auth`; `slug` selects the caller when the header proves
//! several; `hub_id`, in the same place as `slug`, must name this hub and is
//! checked before anything is written. On a secure hub the member token is
//! checked before routing (`api::dispatch`), as for every `/api/*` route;
//! a parked answer (sync, poll: piece A2) checks it again itself.
//!
//! For GET and binary upload the selector is in the query; for JSON POST it
//! is in the object.

use std::sync::Arc;

use http::StatusCode;
use serde_json::{Map, Value};

use super::error::{Conflict, FeedError};
use crate::api::{mail, ApiError, Hub, Req};
use crate::auth;

/// The authenticated caller of a feed route: its address and the owner
/// fingerprint it proved (feed state, receipts and staged files are that
/// owner's alone).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Account {
    pub slug: String,
    pub fp: String,
}

/// The callers the header's pairs prove, or 401 `identity_required`. It
/// takes the pairs, not the request: `Req` is not `Sync`, so no `&Req` may be
/// held across an await of a handler.
async fn callers(hub: &Arc<Hub>, pairs: Vec<auth::Pair>) -> Result<Vec<auth::Caller>, ApiError> {
    if pairs.is_empty() {
        return Err(FeedError::new(StatusCode::UNAUTHORIZED, "a registered identity is required (X-Org-Auth)").into());
    }
    let c = hub.db.get().await?;
    let found = auth::authenticate_callers(&c, &pairs).await?;
    if found.is_empty() {
        return Err(FeedError::new(StatusCode::UNAUTHORIZED, "no valid org credentials").into());
    }
    Ok(found)
}

/// The one caller `asked` names (or the only one proved).
fn select(found: Vec<auth::Caller>, asked: Option<&Value>) -> Result<Account, FeedError> {
    let pick = |c: &auth::Caller| Account { slug: c.slug.clone(), fp: c.fingerprint.clone() };
    match asked {
        Some(Value::String(s)) => match found.iter().find(|c| &c.slug == s) {
            Some(c) => Ok(pick(c)),
            None => Err(FeedError::new(StatusCode::UNAUTHORIZED, "no valid credentials for that address")),
        },
        None | Some(Value::Null) => {
            let mut distinct: Vec<&auth::Caller> = Vec::new();
            for c in &found {
                if !distinct.iter().any(|d| d.slug == c.slug) {
                    distinct.push(c);
                }
            }
            if distinct.len() != 1 {
                return Err(FeedError::invalid("several addresses signed in: name the one to use (slug)"));
            }
            Ok(pick(distinct[0]))
        }
        Some(_) => Err(FeedError::invalid("slug must be a string")),
    }
}

/// `hub_id` must be this hub's: missing or not a string is 422, another
/// hub's is 409 `hub`.
fn check_hub(hub: &Hub, given: Option<&Value>) -> Result<(), FeedError> {
    match given {
        Some(Value::String(h)) if h == &hub.hub_id => Ok(()),
        Some(Value::String(_)) => Err(FeedError::conflict(Conflict::Hub, "hub_id names another hub")),
        None | Some(Value::Null) => Err(FeedError::invalid("hub_id is required")),
        Some(_) => Err(FeedError::invalid("hub_id must be a string")),
    }
}

/// A JSON POST: the body (an object), its caller, its hub checked. The
/// selector keys `slug` and `hub_id` are removed from the returned object so
/// the operation sees only its own fields.
pub async fn admit_post(hub: &Arc<Hub>, req: &mut Req) -> Result<(Account, Map<String, Value>), ApiError> {
    let found = callers(hub, auth::pairs(req.auth_header())).await?;
    let mut body = req.json_object_strict().await.map_err(super::error::reshape)?;
    let me = select(found, body.get("slug"))?;
    check_hub(hub, body.get("hub_id"))?;
    body.remove("slug");
    body.remove("hub_id");
    Ok((me, body))
}

/// A GET (or binary upload): the caller and the hub from the query. The
/// request is read before the returned future starts, so it holds no `&Req`.
pub fn admit_query<'h>(hub: &'h Arc<Hub>, req: &Req) -> impl std::future::Future<Output = Result<Account, ApiError>> + Send + 'h {
    let asked = req.query("slug").map(|s| Value::String(s.to_string()));
    let given = req.query("hub_id").map(|s| Value::String(s.to_string()));
    let pairs = auth::pairs(req.auth_header());
    async move {
        let found = callers(hub, pairs).await?;
        let me = select(found, asked.as_ref())?;
        check_hub(hub, given.as_ref())?;
        Ok(me)
    }
}

/// After a feed call: the caller was active (presence and the roster's
/// last_seen), as every authenticated v2 call records.
pub async fn seen(hub: &Arc<Hub>, me: &Account) -> Result<(), ApiError> {
    let c = hub.db.get().await?;
    mail::mark_seen(hub, &c, std::slice::from_ref(&me.slug)).await
}
