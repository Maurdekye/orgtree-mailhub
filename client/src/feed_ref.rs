//! Feed mentions, `@feed:<hub>/<slug>`, and the hub's short name in them (2.14.0; the feeds
//! contract's K18 as replaced on 2026-12-29).
//!
//! The hub part is the hub's short name (`star-hub`), or that name with the first digits of the
//! hub's id when two of the writer's hubs share it (`star-hub_c4d1e2`), or the digits alone: the
//! form of every mention written before short names, and of a hub that announces none.
//!
//! A mention with digits is decided by the id. One with the name alone is decided by the names
//! the reader's hubs announce, and in someone else's text only on a hub the writer is on too
//! ([`Writer`]): another hub may have the same name. Pinned by the feeds team's shared fixture
//! (`hubtool/tests/feed-mention-fixture.json`).

use crate::types::valid_feed_id;

/// The longest short name a hub can have.
pub const HUB_SLUG_MAX: usize = 32;

fn hex(s: &str) -> bool {
    s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Whether `s` can be a hub's short name: lowercase letters and digits in groups joined by single
/// hyphens, 1 to 32 characters, and not 8 or more characters that are all hex digits (those are
/// the start of an id).
pub fn valid_hub_slug(s: &str) -> bool {
    s.len() <= HUB_SLUG_MAX && valid_feed_id(s) && !(s.len() >= 8 && hex(s))
}

/// The hub part of a mention, as written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HubPart {
    /// 8 to 32 digits of the hub's id.
    Id(String),
    /// The hub's short name, with 6 to 32 digits of its id when the writer needed them.
    Name { slug: String, id: Option<String> },
}

impl HubPart {
    pub fn parse(s: &str) -> Option<HubPart> {
        if (8..=32).contains(&s.len()) && hex(s) {
            return Some(HubPart::Id(s.into()));
        }
        let (slug, id) = match s.split_once('_') {
            Some((slug, id)) if (6..=32).contains(&id.len()) && hex(id) => (slug, Some(id.to_string())),
            Some(_) => return None,
            None => (s, None),
        };
        valid_hub_slug(slug).then(|| HubPart::Name { slug: slug.into(), id })
    }
}

impl std::fmt::Display for HubPart {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HubPart::Id(id) => f.write_str(id),
            HubPart::Name { slug, id: None } => f.write_str(slug),
            HubPart::Name { slug, id: Some(id) } => write!(f, "{slug}_{id}"),
        }
    }
}

/// `@feed:<hub>/<slug>` or `@feed:<slug>`, the whole string: the hub part (`None`: the bare form)
/// and the feed's slug. Grammar only.
pub fn parse_feed_mention(s: &str) -> Option<(Option<HubPart>, &str)> {
    let rest = s.strip_prefix("@feed:")?;
    let (hub, slug) = match rest.split_once('/') {
        Some((hub, slug)) => (Some(HubPart::parse(hub)?), slug),
        None => (None, rest),
    };
    valid_feed_id(slug).then_some((hub, slug))
}

/// A hub as mentions need it, from its `/healthz` ([`crate::Health`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HubName {
    /// The hub's id, in any case, with or without hyphens.
    pub hub_id: String,
    /// Its short name; `None` for a hub that announces none.
    pub slug: Option<String>,
    /// Its earlier short names.
    pub former: Vec<String>,
    /// Its names aren't known: it can't be asked now, and none are kept from before. It counts as
    /// possibly having any name. (An app keeps the last names it knew of each hub.)
    pub unknown: bool,
}

impl HubName {
    fn id(&self) -> String {
        self.hub_id.chars().filter(|c| *c != '-').flat_map(char::to_lowercase).collect()
    }
    fn goes_by(&self, name: &str) -> bool {
        self.slug.as_deref() == Some(name) || self.former.iter().any(|f| f == name)
    }
}

/// The hub part a writer puts in a mention of a feed on `hub`, given ALL the hubs it is connected
/// to (`mine`, which may hold `hub` itself, also twice).
pub fn hub_part(hub: &HubName, mine: &[HubName]) -> HubPart {
    let id = hub.id();
    let digits = |from: usize, others: &[String]| {
        let mut n = from;
        while n < id.len().min(32) && others.iter().any(|o| o.get(..n) == id.get(..n)) {
            n += 4;
        }
        id.get(..n.min(32)).unwrap_or(&id).to_string()
    };
    let others = mine.iter().filter(|h| h.id() != id);
    match hub.slug.as_deref().filter(|s| valid_hub_slug(s)) {
        None => HubPart::Id(digits(8, &others.map(HubName::id).collect::<Vec<_>>())),
        Some(slug) => {
            let same: Vec<String> = others.filter(|h| h.unknown || h.goes_by(slug)).map(HubName::id).collect();
            HubPart::Name { slug: slug.into(), id: (!same.is_empty()).then(|| digits(6, &same)) }
        }
    }
}

/// The mention of the feed `slug` on `hub`, written by someone connected to `mine`.
pub fn feed_mention(hub: &HubName, mine: &[HubName], slug: &str) -> String {
    format!("@feed:{}/{slug}", hub_part(hub, mine))
}

/// Who wrote the text a mention is in.
#[derive(Clone, Copy, Debug)]
pub enum Writer<'a> {
    /// The reader itself, or its own org.
    Me,
    /// Someone else: the reader's hubs (indices into `hubs`) where the writer is known to be, and
    /// the hub that carried the text. For forwarded text the writer is the original author, and
    /// the hub that carried the forward doesn't count.
    Other(&'a [usize]),
}

/// Why a mention names none of the reader's hubs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HubMiss {
    /// Not on a hub the reader is connected to.
    NoHub,
    /// It fits these hubs (indices into `hubs`), one entry per hub.
    Ambiguous(Vec<usize>),
    /// The reader has a hub with this name, but the writer isn't known there: it may be another
    /// hub with the same name.
    Unproven(Vec<usize>),
    /// The names of these hubs aren't known, and one of them may be the one that is meant.
    Unsure(Vec<usize>),
}

impl HubMiss {
    /// The shared fixture's words.
    pub fn reason(&self) -> &'static str {
        match self {
            HubMiss::NoHub => "not on a hub you're connected to",
            HubMiss::Ambiguous(_) => "matches more than one of your hubs",
            HubMiss::Unproven(_) => "you're on a hub with this name, but the writer isn't, so this may be a different one",
            HubMiss::Unsure(_) => "one of your hubs can't be asked for its name now, and it may be the one that is meant",
        }
    }
}

/// Which of the reader's `hubs` a hub part names, as an index. Give all of
/// them, also one whose names aren't known ([`HubName::unknown`]): it may be the one that is meant. One hub saved under two addresses
/// is one hub: its first entry.
pub fn resolve_hub(part: &HubPart, hubs: &[HubName], writer: Writer<'_>) -> Result<usize, HubMiss> {
    let pick = |fits: &dyn Fn(&HubName) -> bool| {
        let (mut ids, mut out) = (Vec::new(), Vec::new());
        for (i, h) in hubs.iter().enumerate().filter(|(_, h)| fits(h)) {
            let id = h.id();
            if !id.is_empty() && !ids.contains(&id) {
                ids.push(id);
                out.push(i);
            }
        }
        out
    };
    let one = |hits: Vec<usize>| match hits[..] {
        [] => Err(HubMiss::NoHub),
        [i] => Ok(i),
        _ => Err(HubMiss::Ambiguous(hits)),
    };
    let slug = match part {
        HubPart::Id(d) | HubPart::Name { id: Some(d), .. } => return one(pick(&|h| h.id().starts_with(d.as_str()))),
        HubPart::Name { slug, id: None } => slug,
    };
    let named = pick(&|h| !h.unknown && h.goes_by(slug));
    // one saved under two addresses, known through the other, is known
    let unknown = |i: &usize| hubs[*i].unknown && !hubs.iter().any(|h| !h.unknown && !h.hub_id.is_empty() && h.id() == hubs[*i].id());
    let Writer::Other(on) = writer else {
        let unsure: Vec<usize> = (0..hubs.len()).filter(unknown).collect();
        return if named.len() < 2 && !unsure.is_empty() { Err(HubMiss::Unsure(unsure)) } else { one(named) };
    };
    // the writer adds digits when two of its own hubs share a name, so on the one hub with this
    // name that it is on, the name alone means that hub, whatever the unknown ones are called
    let there: Vec<usize> = named.iter().copied().filter(|&i| on.iter().any(|&o| hubs.get(o).is_some_and(|h| h.id() == hubs[i].id()))).collect();
    if there.is_empty() {
        let unsure: Vec<usize> = on.iter().copied().filter(|&i| i < hubs.len()).filter(unknown).collect();
        if !unsure.is_empty() {
            return Err(HubMiss::Unsure(unsure));
        }
        if !named.is_empty() {
            return Err(HubMiss::Unproven(named));
        }
    }
    one(there)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value as V;

    fn fixture() -> V {
        serde_json::from_str(include_str!("../../hubtool/tests/feed-mention-fixture.json")).unwrap()
    }
    fn hub(fx: &V, key: &str) -> HubName {
        let n = &fx["_names"][key];
        HubName {
            hub_id: fx["_hubs"][key].as_str().unwrap_or(key).into(),
            slug: n["slug"].as_str().map(Into::into),
            former: n["former"].as_array().into_iter().flatten().map(|v| v.as_str().unwrap().into()).collect(),
            unknown: false,
        }
    }
    /// The row's `hubs`; those in `unknown` with their id only.
    fn hubs(fx: &V, row: &V) -> Vec<HubName> {
        let unknown = keys(&row["unknown"]);
        let known = |k: &str| if unknown.contains(&k) { HubName { hub_id: hub(fx, k).hub_id, unknown: true, ..Default::default() } } else { hub(fx, k) };
        keys(&row["hubs"]).into_iter().map(known).collect()
    }
    fn keys(v: &V) -> Vec<&str> {
        v.as_array().into_iter().flatten().map(|h| h.as_str().unwrap()).collect()
    }

    #[test]
    fn fixture_names_and_parse() {
        let fx = fixture();
        for (s, ok) in fx["hub_slug"].as_object().unwrap() {
            assert_eq!(valid_hub_slug(s), ok.as_bool().unwrap(), "{s:?}");
        }
        let mut n = 0;
        for (text, want) in fx["parse"].as_object().unwrap() {
            let got = parse_feed_mention(text);
            match want {
                V::Null => assert!(got.is_none(), "{text} must not parse"),
                w => {
                    let (part, slug) = got.unwrap_or_else(|| panic!("{text} must parse"));
                    assert_eq!((part.map(|p| p.to_string()).as_deref(), Some(slug)), (w["hub"].as_str(), w["id"].as_str()), "{text}");
                }
            }
            n += 1;
        }
        assert!(n >= 60, "{n}");
    }

    #[test]
    fn fixture_write() {
        let fx = fixture();
        let rows = fx["write"].as_array().unwrap();
        for row in rows {
            let mine = hubs(&fx, row);
            let got = feed_mention(&hub(&fx, row["hub"].as_str().unwrap()), &mine, row["slug"].as_str().unwrap());
            assert_eq!(got, row["mention"].as_str().unwrap(), "{row}");
        }
        assert!(rows.len() >= 27, "{}", rows.len());
    }

    #[test]
    fn a_hub_known_through_its_other_address_is_known() {
        let fx = fixture();
        let f = hub(&fx, "F");
        let twin = HubName { hub_id: f.hub_id.to_uppercase(), unknown: true, ..Default::default() };
        let part = HubPart::parse("star-hub").unwrap();
        assert_eq!(resolve_hub(&part, &[twin.clone(), f.clone()], Writer::Me), Ok(1));
        assert_eq!(hub_part(&f, &[twin, f.clone()]), part);
        // no id either: a hub that never answered
        let silent = HubName { unknown: true, ..Default::default() };
        assert_eq!(resolve_hub(&part, &[f.clone(), silent.clone()], Writer::Me), Err(HubMiss::Unsure(vec![1])));
        assert_eq!(hub_part(&f, &[f.clone(), silent]).to_string(), "star-hub_c4d1e2");
    }

    #[test]
    fn fixture_resolve() {
        let fx = fixture();
        let mut n = 0;
        for row in fx["resolve"].as_array().unwrap() {
            let (Some(part), _) = parse_feed_mention(row["mention"].as_str().unwrap()).unwrap() else { continue };
            let names = keys(&row["hubs"]);
            let hubs = hubs(&fx, row);
            let on: Vec<usize> = (0..names.len())
                .filter(|&i| keys(&row["writer"]).contains(&names[i]) || row["via"].as_str() == Some(names[i]))
                .collect();
            let who = if row["writer"].is_null() { Writer::Me } else { Writer::Other(&on) };
            let got = resolve_hub(&part, &hubs, who);
            match row["result"]["error"].as_str() {
                None => assert_eq!(got.map(|i| names[i]), Ok(row["result"]["hub"].as_str().unwrap()), "{row}"),
                Some(e) => {
                    let miss = got.unwrap_err();
                    let word = match &miss {
                        HubMiss::NoHub => "no_hub",
                        HubMiss::Ambiguous(_) => "ambiguous",
                        HubMiss::Unproven(_) => "unproven",
                        HubMiss::Unsure(_) => "unsure",
                    };
                    assert_eq!(word, e, "{row}");
                    assert_eq!(miss.reason(), fx["_reasons"][e].as_str().unwrap());
                }
            }
            n += 1;
        }
        assert!(n >= 46, "{n}");
    }
}
