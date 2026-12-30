//! The hub's short name (v2.14.0): what feed mentions call the hub, `@feed:star-hub/shop-app`,
//! instead of the first digits of its id. `/healthz` announces it as `slug`, and the names the
//! hub had before as `former_slugs`, so mentions written with one keep working.
//!
//! It is kept in `hub_meta` and does not follow a change of `HUB_NAME`: the operator changes it
//! with `HUB_SLUG`. The hub that Orgtree runs may have no name from its user; Orgtree then
//! passes the computer's (`HUB_NAME_FROM=computer`) and what to use when a name gives no short
//! name (`HUB_SLUG_FALLBACK`). A short name made from either is provisional: the first name the
//! user gives replaces it.

use anyhow::{bail, Result};
use serde_json::{json, Value};
use unicode_normalization::UnicodeNormalization;

use crate::config::Config;
use crate::db::{self, Db};

/// The longest short name.
pub const MAX: usize = 32;
/// How many earlier short names a hub remembers.
const FORMER: usize = 10;
pub(crate) const KEY: &str = "hub_slug";

/// The short name and what is known of it, as `hub_meta` keeps it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HubSlug {
    pub slug: String,
    /// earlier ones, the latest first
    pub former: Vec<String>,
    /// made from the computer's name or the fallback: the first given name replaces it
    pub provisional: bool,
}

impl HubSlug {
    fn read(v: &Value) -> Option<HubSlug> {
        Some(HubSlug {
            slug: v["slug"].as_str()?.into(),
            former: v["former"].as_array().into_iter().flatten().filter_map(|f| f.as_str().map(Into::into)).collect(),
            provisional: v["provisional"].as_bool().unwrap_or(false),
        })
    }
}

/// 8 or more characters that are all hex digits read as the start of a hub's id.
fn like_an_id(s: &str) -> bool {
    s.len() >= 8 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Lowercase letters and digits in groups joined by single hyphens, 1 to 32 characters, and not
/// like the start of an id. The same rule as the client library's `valid_hub_slug`.
pub fn valid(s: &str) -> bool {
    s.len() <= MAX && !like_an_id(s) && s.split('-').all(|g| !g.is_empty() && g.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit()))
}

/// The short name a display name gives: `Café am Markt` is `cafe-am-markt`. `None` when it holds
/// no Latin letter or digit.
pub fn from_name(name: &str) -> Option<String> {
    let mut s = String::new();
    for c in name.nfkd().flat_map(|c| c.to_lowercase()) {
        let plain = match c {
            'a'..='z' | '0'..='9' => {
                s.push(c);
                continue;
            }
            'ß' => "ss",
            'æ' => "ae",
            'œ' => "oe",
            'ø' => "o",
            'đ' | 'ð' => "d",
            'ł' => "l",
            'þ' => "th",
            'ı' => "i",
            // an apostrophe or an accent ends no word: `Nick's hub` is `nicks-hub`
            '\'' | '’' | '\u{300}'..='\u{36f}' => continue,
            _ => {
                if !s.is_empty() && !s.ends_with('-') {
                    s.push('-');
                }
                continue;
            }
        };
        s.push_str(plain);
    }
    let cut = |s: &str| s[..s.len().min(MAX)].trim_end_matches('-').to_string();
    let mut s = s.trim_end_matches('-').to_string();
    if s.is_empty() {
        return None;
    }
    s = cut(&s);
    if like_an_id(&s) {
        s = cut(&format!("hub-{s}"));
    }
    Some(s)
}

/// The short name this start has, given the one kept from before. An error is why a standalone
/// hub can't start.
pub fn decide(cfg: &Config, kept: Option<HubSlug>) -> Result<HubSlug> {
    let set = cfg.hub_slug.as_deref().filter(|s| valid(s));
    // a container's name is random digits, and says nothing to anyone
    let named = from_name(&cfg.hub_name).filter(|_| cfg.hub_name_given).filter(|s| !(cfg.hub_name_from_computer && s.starts_with("hub-") && like_an_id(&s[4..])));
    let (slug, provisional) = match (set, &kept, named) {
        (Some(s), _, _) => (s.to_string(), false),
        (None, Some(k), Some(n)) if k.provisional && !cfg.hub_name_from_computer => (n, false),
        (None, Some(k), _) => (k.slug.clone(), k.provisional),
        (None, None, Some(n)) => (n, cfg.hub_name_from_computer),
        (None, None, None) => match cfg.hub_slug_fallback.as_deref().filter(|s| valid(s)) {
            Some(f) => (f.to_string(), true),
            None => bail!("this hub needs a short name, and HUB_NAME ({:?}) has no Latin letter or digit to make one from: set HUB_SLUG, for example HUB_SLUG=star-hub", cfg.hub_name),
        },
    };
    let mut former = Vec::new();
    if let Some(k) = kept {
        former = std::iter::once(k.slug).chain(k.former).filter(|s| *s != slug).collect();
        former.truncate(FORMER);
    }
    Ok(HubSlug { slug, former, provisional })
}

/// Before the server touches the database: a standalone hub needs a name (v2.14.0).
pub fn require_name(cfg: &Config) -> Result<()> {
    if !cfg.hub_name_given {
        bail!("HUB_NAME is not set: give this hub a name, for example HUB_NAME=star-hub (with docker compose: in .env)");
    }
    if let Some(s) = cfg.hub_slug.as_deref().filter(|s| !valid(s)) {
        tracing::warn!(HUB_SLUG = s, "HUB_SLUG is ignored: a short name is 1 to {MAX} lowercase letters and digits in groups joined by single hyphens, and not 8 or more hex digits alone");
    }
    Ok(())
}

/// The short name of this start, before the schema is brought up to date: a hub that can't start
/// must not have upgraded its database.
pub async fn read(cfg: &Config, db: &Db) -> Result<HubSlug> {
    let c = db.get().await?;
    let there = db::query_opt(&c, "SELECT 1 FROM pg_tables WHERE schemaname = $1 AND tablename = 'hub_meta'", &[&db::SCHEMA]).await?.is_some();
    let kept = match there {
        true => db::query_opt(&c, "SELECT v FROM hub_meta WHERE k = $1", &[&KEY]).await?.and_then(|r| HubSlug::read(&r.get(0))),
        false => None,
    };
    decide(cfg, kept)
}

pub async fn keep(db: &Db, slug: &HubSlug) -> Result<()> {
    let c = db.get().await?;
    db::execute(&c, "INSERT INTO hub_meta (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = excluded.v WHERE hub_meta.v <> excluded.v", &[&KEY, &json!({ "slug": slug.slug, "former": slug.former, "provisional": slug.provisional })]).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(vars: &[(&str, &str)]) -> Config {
        let mut m: std::collections::HashMap<String, String> = vars.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        m.insert("HUB_DATABASE_URL".into(), "postgres://u@h/d".into());
        Config::from_vars(&m).unwrap()
    }
    fn kept(slug: &str, former: &[&str], provisional: bool) -> Option<HubSlug> {
        Some(HubSlug { slug: slug.into(), former: former.iter().map(|s| s.to_string()).collect(), provisional })
    }
    const ORGTREE: &[(&str, &str)] = &[("HUB_NAME", "NICK-PC"), ("HUB_NAME_FROM", "computer"), ("HUB_SLUG_FALLBACK", "mail-hub")];

    #[test]
    fn same_rule_as_the_shared_fixture() {
        let fx: serde_json::Value = serde_json::from_str(include_str!("../../hubtool/tests/feed-mention-fixture.json")).unwrap();
        for (s, ok) in fx["hub_slug"].as_object().unwrap() {
            assert_eq!(valid(s), ok.as_bool().unwrap(), "{s:?}");
        }
    }

    #[test]
    fn names_become_short_names() {
        for (name, want) in [
            ("star-hub", "star-hub"),
            ("  Star  Hub! ", "star-hub"),
            ("Nick's hub", "nicks-hub"),
            ("Café am Markt", "cafe-am-markt"),
            ("Straße Øst", "strasse-ost"),
            ("ＡＢＣ hub", "abc-hub"),
            ("Neoja — 事務所 2", "neoja-2"),
            ("deadbeef", "hub-deadbeef"),
            ("20261229", "hub-20261229"),
            ("a name that is far too long for a short one", "a-name-that-is-far-too-long-for"),
        ] {
            let got = from_name(name).unwrap();
            assert_eq!(got, want, "{name:?}");
            assert!(valid(&got), "{got}");
        }
        for name in ["", " ", "事務所", "!!!"] {
            assert_eq!(from_name(name), None, "{name:?}");
        }
        assert!(valid(&from_name(&"f".repeat(80)).unwrap()));
    }

    #[test]
    fn a_standalone_hub_needs_a_name() {
        for none in [&[][..], &[("HUB_NAME", " ")], &[("HUB_SLUG", "star-hub")]] {
            assert!(require_name(&cfg(none)).unwrap_err().to_string().starts_with("HUB_NAME is not set"));
        }
        require_name(&cfg(&[("HUB_NAME", "Star")])).unwrap();
        let foreign = &[("HUB_NAME", "事務所")];
        assert!(decide(&cfg(foreign), None).unwrap_err().to_string().contains("set HUB_SLUG"));
        assert!(decide(&cfg(&[foreign[0], ("HUB_SLUG", "Bad Name")]), None).is_err());
        assert_eq!(decide(&cfg(&[foreign[0], ("HUB_SLUG", "office")]), None).unwrap().slug, "office");
        assert_eq!(decide(&cfg(foreign), kept("office", &[], false)).unwrap().slug, "office", "the kept one is enough");
    }

    #[test]
    fn a_new_name_keeps_the_short_name_and_hub_slug_changes_it() {
        let first = decide(&cfg(&[("HUB_NAME", "Star Hub")]), None).unwrap();
        assert_eq!(first, kept("star-hub", &[], false).unwrap());
        let renamed = decide(&cfg(&[("HUB_NAME", "Galaxy")]), Some(first)).unwrap();
        assert_eq!(renamed.slug, "star-hub");
        let set = decide(&cfg(&[("HUB_NAME", "Galaxy"), ("HUB_SLUG", " galaxy ")]), Some(renamed)).unwrap();
        assert_eq!(set, kept("galaxy", &["star-hub"], false).unwrap());
        assert_eq!(decide(&cfg(&[("HUB_NAME", "Galaxy")]), Some(set.clone())).unwrap(), set, "it stays when HUB_SLUG goes");
        let back = decide(&cfg(&[("HUB_NAME", "Galaxy"), ("HUB_SLUG", "star-hub")]), Some(set)).unwrap();
        assert_eq!(back, kept("star-hub", &["galaxy"], false).unwrap());
        let many: Vec<String> = (0..12).map(|i| format!("n{i}")).collect();
        let full = HubSlug { slug: "a".into(), former: many, provisional: false };
        assert_eq!(decide(&cfg(&[("HUB_NAME", "x"), ("HUB_SLUG", "b")]), Some(full)).unwrap().former.len(), FORMER);
    }

    #[test]
    fn the_hub_orgtree_runs_always_gets_one() {
        let pc = decide(&cfg(ORGTREE), None).unwrap();
        assert_eq!(pc, kept("nick-pc", &[], true).unwrap());
        let mut other = ORGTREE.to_vec();
        other[0].1 = "NEW-PC";
        assert_eq!(decide(&cfg(&other), Some(pc.clone())).unwrap(), pc, "a renamed computer changes nothing");
        let typed = decide(&cfg(&[("HUB_NAME", "Office"), ORGTREE[2]]), Some(pc)).unwrap();
        assert_eq!(typed, kept("office", &["nick-pc"], false).unwrap());
        assert_eq!(decide(&cfg(ORGTREE), Some(typed.clone())).unwrap(), typed, "clearing the name keeps it");
        for name in ["事務所", "3f2b1c9d8e7a"] {
            other[0].1 = name;
            let got = decide(&cfg(&other), None).unwrap();
            assert_eq!(got, kept("mail-hub", &[], true).unwrap(), "{name}");
            require_name(&cfg(&other)).unwrap();
        }
        // a name typed by the user that gives none is no reason to fail either
        assert_eq!(decide(&cfg(&[("HUB_NAME", "事務所"), ORGTREE[2]]), None).unwrap(), kept("mail-hub", &[], true).unwrap());
        assert_eq!(decide(&cfg(&[("HUB_NAME", "Office"), ORGTREE[2]]), kept("mail-hub", &[], true)).unwrap(), kept("office", &["mail-hub"], false).unwrap());
    }
}
