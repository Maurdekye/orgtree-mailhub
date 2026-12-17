//! The per-reader view (design 4.4; contract A2): blocks and lockdown filter
//! each reader's own view and change nobody's access. A reader does not see
//! what comes from someone it blocked or who blocked it, and under its own
//! lockdown it sees only the senders on its list. Its own contributions it
//! always sees. Nothing here hides anything from anyone else, and a filtered
//! sender can still read and post.
//!
//! Built from the memory mirrors (`hub.blocks`, `hub.lockdown`), which serve
//! the views (AGENTS.md: the database decides sends, the mirrors the views).
//! The same snapshot gives the scope token a cursor carries, so a cursor
//! made under one view is refused (409 `scope`) under another.

use sha2::{Digest, Sha256};

use crate::api::Hub;

/// What one reader sees.
#[derive(Clone, Debug)]
pub struct View {
    pub me: String,
    /// addresses filtered out by a block either way, sorted
    hidden: Vec<String>,
    /// under the reader's lockdown: the addresses it may see besides itself
    /// (sorted); None when it is not in lockdown
    allow: Option<Vec<String>>,
}

impl View {
    pub fn of(hub: &Hub, me: &str) -> View {
        let mut hidden: Vec<String> = hub.blocks.of(me).iter().cloned().collect();
        hidden.extend(hub.blocks.by(me).iter().cloned());
        hidden.retain(|h| h != me);
        hidden.sort();
        hidden.dedup();
        let allow = hub.lockdown.of(me).map(|l| (*l.allow).clone());
        View { me: me.to_string(), hidden, allow }
    }

    /// A view that filters nothing (operator commands, tests).
    pub fn unfiltered(me: &str) -> View {
        View { me: me.to_string(), hidden: Vec::new(), allow: None }
    }

    /// Does this reader see what `addr` wrote or set?
    pub fn sees(&self, addr: &str) -> bool {
        if addr == self.me {
            return true;
        }
        if self.hidden.binary_search_by(|h| h.as_str().cmp(addr)).is_ok() {
            return false;
        }
        match &self.allow {
            None => true,
            Some(a) => a.binary_search_by(|x| x.as_str().cmp(addr)).is_ok(),
        }
    }

    /// The SQL filter on an author column `col` with this view's parameters
    /// at `$hidden` and `$allow` (text[]): `col` is the reader, or neither
    /// hidden nor (under lockdown) unlisted. `allow` binds NULL when the
    /// reader is not in lockdown.
    pub fn sql(col: &str, me: usize, hidden: usize, allow: usize) -> String {
        format!("({col} = ${me} OR ({col} <> ALL(${hidden}::text[]) AND (${allow}::text[] IS NULL OR {col} = ANY(${allow}::text[]))))")
    }

    pub fn hidden(&self) -> &Vec<String> {
        &self.hidden
    }

    pub fn allow(&self) -> Option<&Vec<String>> {
        self.allow.as_ref()
    }

    /// The scope token: changes exactly when what this reader sees changes.
    pub fn scope(&self) -> String {
        let mut h = Sha256::new();
        h.update(b"orgtree-feed-view-v1\0");
        for x in &self.hidden {
            h.update(x.as_bytes());
            h.update(b"\0");
        }
        match &self.allow {
            None => h.update(b"\x01open"),
            Some(a) => {
                h.update(b"\x01lockdown\0");
                for x in a {
                    h.update(x.as_bytes());
                    h.update(b"\0");
                }
            }
        }
        hex::encode(&h.finalize()[..8])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sees_itself_and_filters_blocks_and_lockdown() {
        let v = View { me: "me".into(), hidden: vec!["bad".into()], allow: None };
        assert!(v.sees("me") && v.sees("x") && !v.sees("bad"));
        let v = View { me: "me".into(), hidden: vec![], allow: Some(vec!["ok".into()]) };
        assert!(v.sees("me") && v.sees("ok") && !v.sees("x"));
        let a = View { me: "me".into(), hidden: vec![], allow: None };
        let b = View { me: "me".into(), hidden: vec![], allow: Some(vec![]) };
        assert_ne!(a.scope(), b.scope());
        assert_eq!(a.scope(), View::unfiltered("me").scope());
    }
}
