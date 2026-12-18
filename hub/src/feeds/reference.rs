//! Whether a post is a reference for a reader (5b; clarifications K56,
//! K57): it isn't the reader's own post (address AND owner) and it mentions
//! the reader's address or replies to a post the reader wrote. One rule for
//! every path: `is_reference` in Rust, `sql` for the queries that can't call
//! it (the fan-out, the check before a push is sent). The mentions and the
//! parent's author are worked out once, at send, and kept on the post
//! (`feed_posts.mentions`, `reply_to_slug`, `reply_to_fp`; migration 0028).
//!
//! The mention rule is Orgtree's (K57), so both products decide alike; the
//! shared cases are `tests/fixtures/reference-fixture.json`, a copy of the
//! feeds design's `reference-fixture.json` (owner: the Orgtree engine seat;
//! a change goes through the feeds lead).

use super::admission::Account;
use super::posts::PostRow;

/// Distinct addresses of one post that count (K57 point 5).
pub const MAX_MENTIONS: usize = 100;

/// Orgtree's code rule (K57 point 1).
pub fn strip_code(text: &str) -> String {
    text.to_string()
}

/// The addresses `text` mentions (K57 points 2 to 6).
pub fn mentions(_text: &str) -> Vec<String> {
    Vec::new()
}

/// THE Rust test: whether `post` is a reference for `me`.
pub fn is_reference(_post: &PostRow, _me: &Account) -> bool {
    false
}

/// THE SQL test, the same three conditions as `is_reference`.
pub fn sql(_p: &str, _slug: &str, _fp: &str) -> String {
    "false".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use serde_json::Value;

    const FIXTURE: &str = include_str!("../../tests/fixtures/reference-fixture.json");

    fn me() -> Account {
        Account { slug: "lee.0b93f2".into(), fp: "fp-reader".into() }
    }

    fn post(from: (&str, &str), text: &str, reply_author: Option<(&str, &str)>) -> PostRow {
        PostRow {
            seq: 7,
            id: "p7".into(),
            from: from.0.into(),
            from_fp: from.1.into(),
            at: Utc::now(),
            body: text.into(),
            body_bytes: None,
            reply_to: reply_author.map(|_| "p3".to_string()),
            mentions: mentions(text),
            reply_author: reply_author.map(|(s, f)| (s.to_string(), f.to_string())),
        }
    }

    #[test]
    fn the_shared_mention_cases() {
        let f: Value = serde_json::from_str(FIXTURE).unwrap();
        let cases = f["mention"].as_array().unwrap();
        assert!(cases.len() >= 44, "the fixture holds {} mention cases", cases.len());
        let mut wrong = Vec::new();
        for c in cases {
            let text = c["text"].as_str().unwrap();
            let reader = c["reader"].as_str().unwrap();
            let want = c["mentions"].as_bool().unwrap();
            if mentions(text).iter().any(|a| a == reader) != want {
                wrong.push(format!("{text:?} for {reader}: want {want} ({})", c["why"].as_str().unwrap_or("")));
            }
        }
        assert!(wrong.is_empty(), "{} of {} mention cases decided wrong:\n{}", wrong.len(), cases.len(), wrong.join("\n"));
    }

    #[test]
    fn the_shared_reply_cases_the_hub_can_decide() {
        let f: Value = serde_json::from_str(FIXTURE).unwrap();
        let me = me();
        let mut ran = 0;
        for c in f["reply"].as_array().unwrap() {
            if c["orgtree_only"].as_bool() == Some(true) {
                continue;
            }
            ran += 1;
            let ours = c["ours"].as_bool() == Some(true);
            let from = if ours { (me.slug.as_str(), me.fp.as_str()) } else { ("other.1", "fp-other") };
            let parent = match c["parent"].as_str() {
                Some("sent") => Some((me.slug.as_str(), me.fp.as_str())),
                Some("other") => Some(("someone.2", "fp-someone")),
                None => None,
                Some(p) => panic!("a reply case the hub can't map: parent {p}"),
            };
            let p = post(from, c["text"].as_str().unwrap_or(""), parent);
            assert_eq!(is_reference(&p, &me), c["reference"].as_bool().unwrap(), "{}", c["case"]);
        }
        assert_eq!(ran, 6, "the reply cases not marked orgtree_only");
    }

    #[test]
    fn at_most_one_hundred_distinct_addresses_in_text_order() {
        let text: String = (0..105).map(|i| format!("@net:a{i}.x ")).collect::<String>() + "@net:A3.X";
        let m = mentions(&text);
        assert_eq!(m.len(), MAX_MENTIONS);
        assert_eq!(m[0], "a0.x");
        assert_eq!(m[99], "a99.x");
        assert_eq!(mentions("@net:B.2 @net:a.1 @net:b.2"), vec!["b.2", "a.1"], "lowercased, distinct, in order");
    }

    #[test]
    fn own_means_address_and_owner() {
        let me = me();
        let text = "hi @net:lee.0b93f2";
        assert!(!is_reference(&post(("lee.0b93f2", "fp-reader"), text, None), &me), "its own post");
        assert!(is_reference(&post(("lee.0b93f2", "fp-old-owner"), text, None), &me), "the address's earlier owner mentioning it");
        assert!(!is_reference(&post(("other.1", "fp-other"), "a reply", Some(("lee.0b93f2", "fp-old-owner"))), &me), "a reply to the earlier owner's post");
        assert!(is_reference(&post(("other.1", "fp-other"), "a reply", Some(("lee.0b93f2", "fp-reader"))), &me));
        assert!(is_reference(&post(("other.1", "fp-other"), "@NET:Lee.0b93f2", None), &me), "a mention matches by address alone");
        assert!(!is_reference(&post(("other.1", "fp-other"), "`@net:lee.0b93f2`", None), &me), "not inside code");
    }

    #[test]
    fn the_sql_test_names_the_same_conditions() {
        assert_eq!(
            sql("p", "$2", "$3"),
            "(NOT (p.from_slug = $2 AND p.from_fp = $3) AND ($2 = ANY (p.mentions) OR (p.reply_to_slug = $2 AND p.reply_to_fp = $3)))"
        );
    }

    #[test]
    fn code_becomes_blank_and_spans_one_space() {
        assert_eq!(strip_code("a\n```\n@x\n```\nb"), "a\n\n\n\nb\n");
        assert_eq!(strip_code("a`b`c"), "a c\n");
        assert_eq!(strip_code("a<code>b</code>c"), "a c\n");
    }
}
