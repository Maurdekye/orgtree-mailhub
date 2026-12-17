//! The feed routes (feature `feeds`, v2.11.0; docs/v2-additions.md "Feeds";
//! `crate::feeds` holds the shared rules). One file per operation group,
//! each owned by one piece of the feeds work:
//!
//! - A1 core: `list.rs` (GET /api/feeds), `resolve.rs`, `send.rs`,
//!   `read.rs`, `mark_read.rs`, `read_state.rs`
//! - A2 subscriptions and delivery: `subscribe.rs`, `state.rs`,
//!   `subscribers.rs`, `delivery.rs`
//! - A3 extras: `name.rs`, `remove.rs`, `reactions.rs`, `files.rs` (upload
//!   and download), `picture.rs`, `body.rs`
//!
//! Every route is registered here, so no piece touches the router. Feed
//! routes answer every refusal in the feed envelope (`crate::feeds::error`),
//! a wrong method included.

pub mod body;
pub mod delivery;
pub mod files;
pub mod list;
pub mod mark_read;
pub mod name;
pub mod picture;
pub mod reactions;
pub mod read;
pub mod read_state;
pub mod remove;
pub mod resolve;
pub mod send;
pub mod state;
pub mod subscribe;
pub mod subscribers;

use std::sync::Arc;

use http::{header, HeaderValue, Method, StatusCode};

use super::{ApiResult, Hub, Req};
use crate::feeds::error::{reshape, FeedError};

/// The feed paths (the method is checked in `handle`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedPath {
    List,
    Resolve,
    Name,
    Send,
    Read,
    Subscribers,
    Subscribe,
    State,
    Delivery,
    MarkRead,
    Remove,
    Reactions,
    Files,
    /// `/api/feeds/files/{id}`
    File,
    Picture,
    Body,
    ReadState,
}

/// The feed path `path` names, if any.
pub fn path(path: &str) -> Option<FeedPath> {
    use FeedPath::*;
    Some(match path {
        "/api/feeds" => List,
        "/api/feeds/resolve" => Resolve,
        "/api/feeds/name" => Name,
        "/api/feeds/send" => Send,
        "/api/feeds/read" => Read,
        "/api/feeds/subscribers" => Subscribers,
        "/api/feeds/subscribe" => Subscribe,
        "/api/feeds/state" => State,
        "/api/feeds/delivery" => Delivery,
        "/api/feeds/mark_read" => MarkRead,
        "/api/feeds/remove" => Remove,
        "/api/feeds/reactions" => Reactions,
        "/api/feeds/files" => Files,
        "/api/feeds/picture" => Picture,
        "/api/feeds/body" => Body,
        "/api/feeds/read_state" => ReadState,
        p => {
            let id = p.strip_prefix("/api/feeds/files/")?;
            if id.is_empty() || id.contains('/') {
                return None;
            }
            File
        }
    })
}

/// The methods a feed path takes, as the `Allow` header writes them.
fn allowed(p: FeedPath) -> &'static str {
    use FeedPath::*;
    match p {
        List | Resolve | Subscribers | File | Body | ReadState => "GET",
        Picture => "GET, POST",
        Name | Send | Read | Subscribe | State | Delivery | MarkRead | Remove | Reactions | Files => "POST",
    }
}

/// The file id of `/api/feeds/files/{id}`.
pub fn file_id(req: &Req) -> String {
    req.path.strip_prefix("/api/feeds/files/").unwrap_or_default().to_string()
}

pub async fn handle(hub: &Arc<Hub>, p: FeedPath, req: &mut Req) -> ApiResult {
    use FeedPath::*;
    let get = req.method == Method::GET;
    let post = req.method == Method::POST;
    let out = match p {
        List if get => list::list(hub, req).await,
        Resolve if get => resolve::resolve(hub, req).await,
        Name if post => name::set_name(hub, req).await,
        Send if post => send::send(hub, req).await,
        Read if post => read::read(hub, req).await,
        Subscribers if get => subscribers::subscribers(hub, req).await,
        Subscribe if post => subscribe::subscribe(hub, req).await,
        State if post => state::set_state(hub, req).await,
        Delivery if post => delivery::delivery(hub, req).await,
        MarkRead if post => mark_read::mark_read(hub, req).await,
        Remove if post => remove::remove(hub, req).await,
        Reactions if post => reactions::react(hub, req).await,
        Files if post => files::upload(hub, req).await,
        File if get => files::download(hub, req).await,
        Picture if get => picture::get(hub, req).await,
        Picture if post => picture::set(hub, req).await,
        Body if get => body::body(hub, req).await,
        ReadState if get => read_state::read_state(hub, req).await,
        _ => {
            let body = FeedError::new(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed").body();
            let mut resp = super::json(StatusCode::METHOD_NOT_ALLOWED, &body);
            resp.headers_mut().insert(header::ALLOW, HeaderValue::from_static(allowed(p)));
            return Ok(resp);
        }
    };
    out.map_err(reshape)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_contract_path_is_routed() {
        assert_eq!(path("/api/feeds"), Some(FeedPath::List));
        assert_eq!(path("/api/feeds/read"), Some(FeedPath::Read));
        assert_eq!(path("/api/feeds/mark_read"), Some(FeedPath::MarkRead));
        assert_eq!(path("/api/feeds/files/f12"), Some(FeedPath::File));
        assert_eq!(path("/api/feeds/files/"), None);
        assert_eq!(path("/api/feeds/files/a/b"), None);
        assert_eq!(path("/api/feeds/other"), None);
        assert_eq!(path("/api/feedsx"), None);
        assert_eq!(allowed(FeedPath::Picture), "GET, POST");
    }
}
