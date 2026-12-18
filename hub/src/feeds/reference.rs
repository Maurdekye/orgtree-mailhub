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

/// Orgtree's code rule (K57 point 1), ported as it is from
/// `strip_markdown_code` (`engine/rs/orgtree-engine/src/runtime/convo.rs`):
/// fences of ``` or ~~~ (closed or not) and blocks indented by four spaces
/// or a tab after a blank line become empty lines; `<pre>` and `<code>`
/// blocks and inline spans between equal runs of backticks become one
/// space, so nothing is glued together.
pub fn strip_code(src: &str) -> String {
    if src.is_empty() {
        return String::new();
    }
    // 1. lines: fenced blocks (``` or ~~~) and indented blocks after a blank line
    let mut lines_out = String::with_capacity(src.len());
    let mut in_fence: Option<(char, usize)> = None;
    let mut prev_blank = true;
    let mut in_indented_code = false;
    for raw_line in src.split('\n') {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let trimmed_start = line.trim_start_matches(' ');
        let leading_spaces = line.len() - trimmed_start.len();
        if let Some((fch, flen)) = in_fence {
            if leading_spaces <= 3 {
                let run = trimmed_start.chars().take_while(|&c| c == fch).count();
                if run >= flen && trimmed_start[run..].trim().is_empty() {
                    in_fence = None;
                }
            }
            lines_out.push('\n');
            continue;
        }
        if leading_spaces <= 3 {
            if let Some(fch @ ('`' | '~')) = trimmed_start.chars().next() {
                let run = trimmed_start.chars().take_while(|&c| c == fch).count();
                if run >= 3 && (fch != '`' || !trimmed_start[run..].contains('`')) {
                    in_fence = Some((fch, run));
                    prev_blank = false;
                    in_indented_code = false;
                    lines_out.push('\n');
                    continue;
                }
            }
        }
        let is_blank = line.trim().is_empty();
        let is_indented = line.starts_with("    ") || line.starts_with('\t');
        if is_indented && (prev_blank || in_indented_code) {
            in_indented_code = true;
            lines_out.push('\n');
            continue;
        }
        if is_blank {
            prev_blank = true;
        } else {
            prev_blank = false;
            in_indented_code = false;
        }
        lines_out.push_str(line);
        lines_out.push('\n');
    }
    // 2. <pre>...</pre> and <code>...</code> blocks (any letter case)
    let mut html_stripped = lines_out;
    for tag in ["pre", "code"] {
        let open_pat = format!("<{tag}");
        let close_pat = format!("</{tag}>");
        loop {
            let lower = html_stripped.to_ascii_lowercase();
            let Some(start) = lower.find(&open_pat) else { break };
            let after_open = start + open_pat.len();
            let valid_tag = lower[after_open..].chars().next().is_some_and(|c| c == '>' || c.is_ascii_whitespace());
            if !valid_tag {
                html_stripped.replace_range(start..after_open, " ");
                continue;
            }
            if let Some(rel_end) = lower[after_open..].find(&close_pat) {
                let end = after_open + rel_end + close_pat.len();
                html_stripped.replace_range(start..end, " ");
            } else {
                break;
            }
        }
    }
    // 3. inline spans between equal runs of backticks
    let bytes = html_stripped.as_bytes();
    let mut out = String::with_capacity(html_stripped.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'`' {
            let mut run = 1;
            while i + run < bytes.len() && bytes[i + run] == b'`' {
                run += 1;
            }
            let mut j = i + run;
            let mut closed = None;
            while j < bytes.len() {
                if bytes[j] == b'`' {
                    let mut k = 1;
                    while j + k < bytes.len() && bytes[j + k] == b'`' {
                        k += 1;
                    }
                    if k == run {
                        closed = Some(j + k);
                        break;
                    }
                    j += k;
                } else {
                    j += 1;
                }
            }
            if let Some(next_i) = closed {
                out.push(' ');
                i = next_i;
                continue;
            }
            for _ in 0..run {
                out.push('`');
            }
            i += run;
            continue;
        }
        let ch = html_stripped[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// The addresses `text` mentions (K57 points 2 to 6), lowercased, distinct,
/// in order of first mention, at most `MAX_MENTIONS`. Ported from Orgtree's
/// `addresses()` (`domain/hub_feed_intake/reference.rs`): code goes first; a
/// mention starts at the start of the text or after any character but an
/// ASCII letter, a digit or one of `_ . % + - @`; the token is `@`, `net:`
/// in any letter case, then `[A-Za-z0-9]((\.|[_-]+)?[A-Za-z0-9])*` as long
/// as it goes.
pub fn mentions(text: &str) -> Vec<String> {
    let t = strip_code(text);
    let b = t.as_bytes();
    let alnum = |c: u8| c.is_ascii_alphanumeric();
    let mut out: Vec<String> = Vec::new();
    let mut i = 0;
    while i < b.len() && out.len() < MAX_MENTIONS {
        if b[i] != b'@' {
            i += 1;
            continue;
        }
        let at = i;
        i += 1;
        // where a mention may start (point 2)
        if at > 0 && (alnum(b[at - 1]) || b"_.%+-@".contains(&b[at - 1])) {
            continue;
        }
        if b.len() < at + 5 || !b[at + 1..at + 5].eq_ignore_ascii_case(b"net:") {
            continue;
        }
        // the token (point 3): letters and digits, joined by a single `.` or a run of `_`/`-`
        let start = at + 5;
        let mut p = start;
        if p >= b.len() || !alnum(b[p]) {
            continue;
        }
        loop {
            while p < b.len() && alnum(b[p]) {
                p += 1;
            }
            if p + 1 < b.len() && b[p] == b'.' && alnum(b[p + 1]) {
                p += 1;
                continue;
            }
            let mut q = p;
            while q < b.len() && (b[q] == b'_' || b[q] == b'-') {
                q += 1;
            }
            if q > p && q < b.len() && alnum(b[q]) {
                p = q;
                continue;
            }
            break;
        }
        // only ASCII bytes were taken, so these are char boundaries
        let token = t[start..p].to_ascii_lowercase();
        if !out.contains(&token) {
            out.push(token);
        }
        i = p;
    }
    out
}

/// THE Rust test: whether `post` is a reference for `me`. Not its own post
/// (address AND owner, as `marks::own`), and a mention of `me`'s address (by
/// address alone: on a reused address a mention reaches the new owner) or a
/// reply to a post `me` wrote (address AND owner).
pub fn is_reference(post: &PostRow, me: &Account) -> bool {
    if super::marks::own(me, &post.from, &post.from_fp) {
        return false;
    }
    post.mentions.iter().any(|m| *m == me.slug) || post.reply_author.as_ref().is_some_and(|(s, f)| *s == me.slug && *f == me.fp)
}

/// THE SQL test, for the queries that can't call `is_reference` (the
/// fan-out, the check before a push is sent): the same three conditions.
/// `p` is the `feed_posts` alias; `slug` and `fp` are SQL expressions of
/// the reader's address and owner (placeholders or columns).
pub fn sql(p: &str, slug: &str, fp: &str) -> String {
    format!("(NOT ({p}.from_slug = {slug} AND {p}.from_fp = {fp}) AND ({slug} = ANY ({p}.mentions) OR ({p}.reply_to_slug = {slug} AND {p}.reply_to_fp = {fp})))")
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
