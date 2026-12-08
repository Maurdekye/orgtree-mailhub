//! Plain message reactions (feature `reactions`, v2.9.0, schema 22).
//!
//! The hub stores and syncs mutable `(message_n, actor_slug, emoji)` rows with
//! zero first-reaction semantics and zero synthetic messages. Clients infer
//! first reaction and notification policy locally.
//!
//! Includes the shared pure-Rust Unicode emoji validator and canonicalizer
//! (UTS #51, zero external crates) mirrored identically in Hubchat and Orgtree.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use deadpool_postgres::GenericClient;
use http::StatusCode;
use serde_json::{json, Value};

use crate::api::ApiResult;
use crate::{clock, db};

/// Max distinct emojis one message may hold.
pub const MAX_PER_MESSAGE: i64 = 20;
/// Max emojis one actor may place on a single message.
pub const MAX_PER_ACTOR: i64 = 10;
/// Changed messages one reaction sync/poll page carries at most.
pub const NEWS_BATCH: usize = 500;
/// Rolling-window reaction write rate limit per address.
pub const RATE_MAX: usize = 60;
pub const RATE_WINDOW: Duration = Duration::from_secs(60);

/// Max UTF-8 bytes and Unicode scalar values allowed in one emoji reaction.
pub const MAX_EMOJI_BYTES: usize = 64;
pub const MAX_EMOJI_SCALARS: usize = 32;

/// In-memory per-address sliding-window rate limiter (60 writes / 60s).
#[derive(Default)]
pub struct RateLimiter {
    hits: Mutex<HashMap<String, VecDeque<Instant>>>,
}

impl RateLimiter {
    /// Record one reaction write for `slug`, or return `Err(retry_after_secs)`
    /// when `RATE_MAX` writes already happened within `RATE_WINDOW`.
    pub fn check_and_record(&self, slug: &str, now: Instant) -> Result<(), i64> {
        let mut map = self.hits.lock().unwrap_or_else(|e| e.into_inner());
        let cutoff = now.checked_sub(RATE_WINDOW);
        let q = map.entry(slug.to_string()).or_default();
        if let Some(cut) = cutoff {
            while q.front().is_some_and(|t| *t <= cut) {
                q.pop_front();
            }
        }
        if q.len() >= RATE_MAX {
            let wait = q
                .front()
                .map(|oldest| {
                    let elapsed = now.saturating_duration_since(*oldest);
                    RATE_WINDOW.saturating_sub(elapsed).as_secs() as i64 + 1
                })
                .unwrap_or(1)
                .max(1);
            return Err(wait);
        }
        q.push_back(now);
        // Opportunistically prune empty/expired peers when map grows large.
        if map.len() > 2048 {
            if let Some(cut) = cutoff {
                map.retain(|_, v| {
                    while v.front().is_some_and(|t| *t <= cut) {
                        v.pop_front();
                    }
                    !v.is_empty()
                });
            }
        }
        Ok(())
    }
}

// ------------------------------------------------ Unicode emoji validation

const VS15: char = '\u{FE0E}';
const VS16: char = '\u{FE0F}';
const ZWJ: char = '\u{200D}';
const KEYCAP: char = '\u{20E3}';
const BLACK_FLAG: char = '\u{1F3F4}';
const CANCEL_TAG: char = '\u{E007F}';

fn is_regional_indicator(c: char) -> bool {
    matches!(c as u32, 0x1F1E6..=0x1F1FF)
}

fn is_skin_tone(c: char) -> bool {
    matches!(c as u32, 0x1F3FB..=0x1F3FF)
}

fn is_keycap_base(c: char) -> bool {
    matches!(c, '0'..='9' | '#' | '*')
}

fn is_tag_spec(c: char) -> bool {
    matches!(c as u32, 0xE0020..=0xE007E)
}

/// Unicode 16.0 UTS #51 `Emoji_Presentation=Yes` (default emoji presentation;
/// canonical form omits `U+FE0F`).
fn is_emoji_presentation(c: char) -> bool {
    matches!(
        c as u32,
        0x231A..=0x231B
        | 0x23E9..=0x23EC
        | 0x23F0
        | 0x23F3
        | 0x25FD..=0x25FE
        | 0x2614..=0x2615
        | 0x2648..=0x2653
        | 0x267F
        | 0x2693
        | 0x26A1
        | 0x26AA..=0x26AB
        | 0x26BD..=0x26BE
        | 0x26C4..=0x26C5
        | 0x26CE
        | 0x26D4
        | 0x26EA
        | 0x26F2..=0x26F3
        | 0x26F5
        | 0x26FA
        | 0x26FD
        | 0x2705
        | 0x270A..=0x270B
        | 0x2728
        | 0x274C
        | 0x274E
        | 0x2753..=0x2755
        | 0x2757
        | 0x2795..=0x2797
        | 0x27B0
        | 0x27BF
        | 0x2B1B..=0x2B1C
        | 0x2B50
        | 0x2B55
        | 0x1F004
        | 0x1F0CF
        | 0x1F18E
        | 0x1F191..=0x1F19A
        | 0x1F201
        | 0x1F21A
        | 0x1F22F
        | 0x1F232..=0x1F236
        | 0x1F238..=0x1F23A
        | 0x1F250..=0x1F251
        | 0x1F300..=0x1F320
        | 0x1F32D..=0x1F335
        | 0x1F337..=0x1F37C
        | 0x1F37E..=0x1F393
        | 0x1F3A0..=0x1F3CA
        | 0x1F3CF..=0x1F3D3
        | 0x1F3E0..=0x1F3F0
        | 0x1F3F4
        | 0x1F3F8..=0x1F3FA
        | 0x1F400..=0x1F43E
        | 0x1F440
        | 0x1F442..=0x1F4FC
        | 0x1F4FF..=0x1F53D
        | 0x1F54B..=0x1F54E
        | 0x1F550..=0x1F567
        | 0x1F57A
        | 0x1F595..=0x1F596
        | 0x1F5A4
        | 0x1F5FB..=0x1F64F
        | 0x1F680..=0x1F6C5
        | 0x1F6CC
        | 0x1F6D0..=0x1F6D2
        | 0x1F6D5..=0x1F6D7
        | 0x1F6DC..=0x1F6DF
        | 0x1F6EB..=0x1F6EC
        | 0x1F6F4..=0x1F6FC
        | 0x1F7E0..=0x1F7EB
        | 0x1F7F0
        | 0x1F90C..=0x1F93A
        | 0x1F93C..=0x1F945
        | 0x1F947..=0x1F9FF
        | 0x1FA70..=0x1FA7C
        | 0x1FA80..=0x1FA89
        | 0x1FA8F..=0x1FAC6
        | 0x1FACE..=0x1FADC
        | 0x1FADF..=0x1FAE9
        | 0x1FAF0..=0x1FAF8
    )
}

/// Unicode 16.0 UTS #51 `Emoji=Yes` with `Emoji_Presentation=No` (text-default
/// emoji; excludes ASCII keycap bases `[0-9#*]` and Regional Indicators).
/// Canonical form appends `U+FE0F` unless followed by a skin-tone modifier.
fn is_text_default_emoji(c: char) -> bool {
    matches!(
        c as u32,
        0x00A9
        | 0x00AE
        | 0x203C
        | 0x2049
        | 0x2122
        | 0x2139
        | 0x2194..=0x2199
        | 0x21A9..=0x21AA
        | 0x2328
        | 0x23CF
        | 0x23ED..=0x23EF
        | 0x23F1..=0x23F2
        | 0x23F8..=0x23FA
        | 0x24C2
        | 0x25AA..=0x25AB
        | 0x25B6
        | 0x25C0
        | 0x25FB..=0x25FC
        | 0x2600..=0x2604
        | 0x260E
        | 0x2611
        | 0x2618
        | 0x261D
        | 0x2620
        | 0x2622..=0x2623
        | 0x2626
        | 0x262A
        | 0x262E..=0x262F
        | 0x2638..=0x263A
        | 0x2640
        | 0x2642
        | 0x265F
        | 0x2660
        | 0x2663
        | 0x2665..=0x2666
        | 0x2668
        | 0x267B
        | 0x267E
        | 0x2692
        | 0x2694..=0x2697
        | 0x2699
        | 0x269B..=0x269C
        | 0x26A0
        | 0x26A7
        | 0x26B0..=0x26B1
        | 0x26C8
        | 0x26CF
        | 0x26D1
        | 0x26D3
        | 0x26E9
        | 0x26F0..=0x26F1
        | 0x26F4
        | 0x26F7..=0x26F9
        | 0x2702
        | 0x2708..=0x2709
        | 0x270C..=0x270D
        | 0x270F
        | 0x2712
        | 0x2714
        | 0x2716
        | 0x271D
        | 0x2721
        | 0x2733..=0x2734
        | 0x2744
        | 0x2747
        | 0x2763..=0x2764
        | 0x27A1
        | 0x2934..=0x2935
        | 0x2B05..=0x2B07
        | 0x3030
        | 0x303D
        | 0x3297
        | 0x3299
        | 0x1F170..=0x1F171
        | 0x1F17E..=0x1F17F
        | 0x1F202
        | 0x1F237
        | 0x1F321
        | 0x1F324..=0x1F32C
        | 0x1F336
        | 0x1F37D
        | 0x1F396..=0x1F397
        | 0x1F399..=0x1F39B
        | 0x1F39E..=0x1F39F
        | 0x1F3CB..=0x1F3CE
        | 0x1F3D4..=0x1F3DF
        | 0x1F3F3
        | 0x1F3F5
        | 0x1F3F7
        | 0x1F43F
        | 0x1F441
        | 0x1F4FD
        | 0x1F549..=0x1F54A
        | 0x1F56F..=0x1F570
        | 0x1F573..=0x1F579
        | 0x1F587
        | 0x1F58A..=0x1F58D
        | 0x1F590
        | 0x1F5A5
        | 0x1F5A8
        | 0x1F5B1..=0x1F5B2
        | 0x1F5BC
        | 0x1F5C2..=0x1F5C4
        | 0x1F5D1..=0x1F5D3
        | 0x1F5DC..=0x1F5DE
        | 0x1F5E1
        | 0x1F5E3
        | 0x1F5E8
        | 0x1F5EF
        | 0x1F5F3
        | 0x1F5FA
        | 0x1F6CB
        | 0x1F6CD..=0x1F6CF
        | 0x1F6E0..=0x1F6E5
        | 0x1F6E9
        | 0x1F6F0
        | 0x1F6F3
    )
}

fn is_emoji_base(c: char) -> bool {
    is_emoji_presentation(c) || is_text_default_emoji(c)
}

fn is_forbidden(c: char) -> bool {
    let u = c as u32;
    c.is_whitespace()
        || u <= 0x1F
        || (0x7F..=0x9F).contains(&u)
        || matches!(u, 0x061C | 0x200C | 0x200E | 0x200F | 0x202A..=0x202E | 0x2066..=0x2069 | 0xFEFF)
        || (0xFDD0..=0xFDEF).contains(&u)
        || (u & 0xFFFE) == 0xFFFE
}

/// Validate and canonicalize one single Unicode emoji grapheme cluster.
/// Mirrors Hubchat core and Orgtree engine 1:1 (Section 4.1).
pub fn canonical_emoji(raw: &str) -> Result<String, &'static str> {
    const ERR: &str = "emoji must be a single valid Unicode emoji";
    if raw.is_empty() || raw.len() > MAX_EMOJI_BYTES {
        return Err(ERR);
    }
    let chars: Vec<char> = raw.chars().collect();
    if chars.len() > MAX_EMOJI_SCALARS || chars.iter().any(|&c| is_forbidden(c)) {
        return Err(ERR);
    }

    // 1. Keycap sequence: [0-9#*] [FE0F|FE0E]? U+20E3 -> <base> + FE0F + 20E3
    match chars.as_slice() {
        [base, KEYCAP] if is_keycap_base(*base) => {
            return Ok(format!("{base}{VS16}{KEYCAP}"));
        }
        [base, VS16 | VS15, KEYCAP] if is_keycap_base(*base) => {
            return Ok(format!("{base}{VS16}{KEYCAP}"));
        }
        _ => {}
    }

    // 2. Flag sequence: exactly 2 Regional Indicators
    if chars.len() == 2 && is_regional_indicator(chars[0]) && is_regional_indicator(chars[1]) {
        return Ok(raw.to_string());
    }

    // 3. Tag sequence (subdivision flags): U+1F3F4 + 1..=30 tag_spec + U+E007F
    if chars.len() >= 3 && chars[0] == BLACK_FLAG && *chars.last().unwrap() == CANCEL_TAG {
        if chars[1..chars.len() - 1].iter().all(|&c| is_tag_spec(c)) {
            return Ok(raw.to_string());
        }
        return Err(ERR);
    }

    // 4. ZWJ sequence (or single emoji element): elem (U+200D elem)*
    if chars[0] == ZWJ || *chars.last().unwrap() == ZWJ {
        return Err(ERR);
    }
    let mut out = String::with_capacity(raw.len() + 4);
    for (idx, part) in chars.split(|&c| c == ZWJ).enumerate() {
        if part.is_empty() {
            return Err(ERR);
        }
        let (base, tone) = match part {
            [b] if is_emoji_base(*b) => (*b, None),
            [b, VS16 | VS15] if is_emoji_base(*b) => (*b, None),
            [b, t] if is_emoji_base(*b) && is_skin_tone(*t) => (*b, Some(*t)),
            [b, VS16 | VS15, t] if is_emoji_base(*b) && is_skin_tone(*t) => (*b, Some(*t)),
            _ => return Err(ERR),
        };
        if idx > 0 {
            out.push(ZWJ);
        }
        out.push(base);
        if let Some(t) = tone {
            // Skin tone modifier already implies emoji presentation: drop VS16/VS15.
            out.push(t);
        } else if is_text_default_emoji(base) {
            out.push(VS16);
        }
    }
    if out.len() > MAX_EMOJI_BYTES || out.chars().count() > MAX_EMOJI_SCALARS {
        return Err(ERR);
    }
    Ok(out)
}

// ------------------------------------------------ cursors, log & reads

/// A position in an address's reaction log (`<seq>`; opaque to clients).
/// An empty string is the beginning.
pub fn parse_cursor(v: &Value) -> ApiResult<i64> {
    let bad = || crate::api::refuse(StatusCode::UNPROCESSABLE_ENTITY, "reactions is not a reaction cursor from this hub");
    match v {
        Value::String(s) if s.is_empty() => Ok(0),
        Value::String(s) if s.len() <= 18 && s.bytes().all(|b| b.is_ascii_digit()) => s.parse::<i64>().or_else(|_| bad()),
        _ => bad(),
    }
}

/// Reaction news for one address after its cursor (`reactions` field in sync/poll).
#[derive(Debug)]
pub struct News {
    pub cursor: i64,
    pub changes: Vec<Value>,
    pub more: bool,
    pub reset: bool,
}

impl News {
    pub fn any(&self) -> bool {
        !self.changes.is_empty() || self.more || self.reset
    }

    pub fn json(&self) -> Value {
        let mut v = json!({
            "cursor": self.cursor.to_string(),
            "changes": self.changes,
            "more": self.more,
        });
        if self.reset {
            v["reset"] = json!(true);
        }
        v
    }
}

/// Current `reaction_seq` head for `slug` (0 if never written).
pub async fn head(c: &impl GenericClient, slug: &str) -> Result<i64, tokio_postgres::Error> {
    Ok(db::query_one(
        c,
        "SELECT COALESCE((SELECT reaction_seq FROM mailbox_heads WHERE slug = $1), 0)",
        &[&slug],
    )
    .await?
    .get(0))
}

fn reaction_json(by: String, emoji: String, at: DateTime<Utc>) -> Value {
    json!({
        "by": by,
        "emoji": emoji,
        "at": clock::iso(at),
    })
}

/// Current sorted reaction snapshot for one message (`at ASC, actor_slug ASC, emoji ASC`).
pub async fn list_for_message(c: &impl GenericClient, message_n: i64) -> Result<Vec<Value>, tokio_postgres::Error> {
    let rows = db::query(
        c,
        "SELECT actor_slug, emoji, at FROM message_reactions
          WHERE message_n = $1
          ORDER BY at ASC, actor_slug ASC, emoji ASC",
        &[&message_n],
    )
    .await?;
    Ok(rows.into_iter().map(|r| reaction_json(r.get(0), r.get(1), r.get(2))).collect())
}

/// Batched reaction snapshot lookup for many `message_n`s in one query (zero N+1).
pub async fn for_messages(c: &impl GenericClient, ns: &[i64]) -> Result<HashMap<i64, Vec<Value>>, tokio_postgres::Error> {
    if ns.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = db::query(
        c,
        "SELECT message_n, actor_slug, emoji, at FROM message_reactions
          WHERE message_n = ANY($1)
          ORDER BY message_n, at ASC, actor_slug ASC, emoji ASC",
        &[&ns],
    )
    .await?;
    let mut map: HashMap<i64, Vec<Value>> = HashMap::new();
    for r in rows {
        let mn: i64 = r.get(0);
        map.entry(mn).or_default().push(reaction_json(r.get(1), r.get(2), r.get(3)));
    }
    Ok(map)
}

/// Append `(slug, message_n, message_id, owner_fp)` entries to `reaction_log`,
/// moving an existing `(slug, message_n)` row to the end of `reaction_seq` so
/// rapid toggling coalesces to the final snapshot. Call LAST in a transaction
/// (after `sync::lock_heads` on the union of slugs in sorted order).
#[tracing::instrument(level = "debug", skip(tx, entries), fields(count = entries.len()), err(level = "debug", Debug))]
pub async fn log_changes(
    tx: &impl GenericClient,
    mut entries: Vec<(String, i64, String, String)>,
) -> Result<(), tokio_postgres::Error> {
    entries.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
    entries.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1);
    let mut rest = entries.as_slice();
    while let Some((slug, _, _, _)) = rest.first() {
        let k = rest.iter().take_while(|e| &e.0 == slug).count();
        let ns: Vec<i64> = rest[..k].iter().map(|e| e.1).collect();
        let mids: Vec<&str> = rest[..k].iter().map(|e| e.2.as_str()).collect();
        let fps: Vec<&str> = rest[..k].iter().map(|e| e.3.as_str()).collect();
        db::execute(
            tx,
            "WITH head AS (
                INSERT INTO mailbox_heads (slug, seq, thread_seq, reaction_seq) VALUES ($1, 0, 0, $4)
                ON CONFLICT (slug) DO UPDATE SET reaction_seq = mailbox_heads.reaction_seq + EXCLUDED.reaction_seq
                RETURNING reaction_seq)
             INSERT INTO reaction_log (slug, seq, message_n, message_id, owner_fp)
             SELECT $1, (SELECT reaction_seq FROM head) - $4 + u.ord, u.n, u.mid, u.fp
               FROM unnest($2::bigint[], $3::text[], $5::text[]) WITH ORDINALITY AS u(n, mid, fp, ord)
             ON CONFLICT (slug, message_n) DO UPDATE SET seq = EXCLUDED.seq, message_id = EXCLUDED.message_id, owner_fp = EXCLUDED.owner_fp",
            &[slug, &ns, &mids, &(k as i64), &fps],
        )
        .await?;
        rest = &rest[k..];
    }
    Ok(())
}

/// Address takeover cleanup: wipe `reaction_log` rows belonging to any prior
/// owner of `slug` inside the registering transaction (matching `threads::owner_changed`).
pub async fn owner_changed(tx: &impl GenericClient, slug: &str, fp: &str) -> Result<(), tokio_postgres::Error> {
    db::execute(tx, "DELETE FROM reaction_log WHERE slug = $1 AND owner_fp IS DISTINCT FROM $2", &[&slug, &fp]).await?;
    Ok(())
}

/// Every message of `(slug, viewer_fp)` whose reactions changed after `after`,
/// once each, with its full current reaction snapshot.
pub async fn news(c: &impl GenericClient, slug: &str, viewer_fp: &str, after: i64) -> Result<News, tokio_postgres::Error> {
    let cur_head = head(c, slug).await?;
    let reset = after > cur_head;
    let from = if reset { 0 } else { after };
    let rows = db::query(
        c,
        &format!(
            "SELECT l.seq, l.message_n, l.message_id
               FROM reaction_log l
              WHERE l.slug = $1 AND l.seq > $2 AND l.owner_fp = $3
              ORDER BY l.seq LIMIT {}",
            NEWS_BATCH + 1
        ),
        &[&slug, &from, &viewer_fp],
    )
    .await?;
    let more = rows.len() > NEWS_BATCH;
    let page = &rows[..rows.len().min(NEWS_BATCH)];
    let mut cursor = from;
    let ns: Vec<i64> = page.iter().map(|r| r.get(1)).collect();
    let mut rx_map = for_messages(c, &ns).await?;
    let mut changes = Vec::with_capacity(page.len());
    for r in page {
        cursor = r.get(0);
        let mn: i64 = r.get(1);
        let mid: String = r.get(2);
        let reactions = rx_map.remove(&mn).unwrap_or_default();
        changes.push(json!({
            "message_id": mid,
            "reactions": reactions,
        }));
    }
    Ok(News { cursor, changes, more, reset })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_emoji_canonicalization_vectors() {
        let valid: &[(&str, &str)] = &[
            ("\u{1F44D}", "\u{1F44D}"),                                     // 👍
            ("\u{1F44D}\u{FE0F}", "\u{1F44D}"),                             // 👍️ -> 👍
            ("\u{2764}", "\u{2764}\u{FE0F}"),                               // ❤ -> ❤️
            ("\u{2764}\u{FE0E}", "\u{2764}\u{FE0F}"),                       // ❤︎ -> ❤️
            ("\u{2764}\u{FE0F}", "\u{2764}\u{FE0F}"),                       // ❤️
            ("\u{2611}", "\u{2611}\u{FE0F}"),                               // ☑ -> ☑️
            ("\u{2600}", "\u{2600}\u{FE0F}"),                               // ☀ -> ☀️
            ("1\u{20E3}", "1\u{FE0F}\u{20E3}"),                             // 1⃣ -> 1️⃣
            ("1\u{FE0F}\u{20E3}", "1\u{FE0F}\u{20E3}"),                     // 1️⃣
            ("#\u{20E3}", "#\u{FE0F}\u{20E3}"),                             // #⃣ -> #️⃣
            ("*\u{FE0E}\u{20E3}", "*\u{FE0F}\u{20E3}"),                     // *︎⃣ -> *️⃣
            ("\u{1F44D}\u{1F3FD}", "\u{1F44D}\u{1F3FD}"),                   // 👍🏽
            ("\u{261D}\u{FE0F}\u{1F3FD}", "\u{261D}\u{1F3FD}"),             // ☝️🏽 -> ☝🏽
            ("\u{1F1FA}\u{1F1F8}", "\u{1F1FA}\u{1F1F8}"),                   // 🇺🇸
            ("\u{1F469}\u{200D}\u{1F4BB}", "\u{1F469}\u{200D}\u{1F4BB}"),   // 👩‍💻
            ("\u{2764}\u{200D}\u{1F525}", "\u{2764}\u{FE0F}\u{200D}\u{1F525}"), // ❤️‍🔥
            ("\u{1F468}\u{200D}\u{2695}", "\u{1F468}\u{200D}\u{2695}\u{FE0F}"), // 👨‍⚕️
            ("\u{1F3F4}\u{E0067}\u{E0062}\u{E0073}\u{E0063}\u{E0074}\u{E007F}",
             "\u{1F3F4}\u{E0067}\u{E0062}\u{E0073}\u{E0063}\u{E0074}\u{E007F}"), // 🏴󠁧󠁢󠁳󠁣󠁴󠁿
            ("\u{1F602}", "\u{1F602}"),                                     // 😂
            ("\u{1F62E}", "\u{1F62E}"),                                     // 😮
            ("\u{1F622}", "\u{1F622}"),                                     // 😢
            ("\u{1F440}", "\u{1F440}"),                                     // 👀
            ("\u{2705}", "\u{2705}"),                                       // ✅
        ];
        for (raw, expected) in valid {
            assert_eq!(canonical_emoji(raw).as_deref(), Ok(*expected), "raw={raw:?}");
        }

        let invalid: &[&str] = &[
            "",
            " ",
            " \u{1F44D}",
            "\u{1F44D} ",
            "a",
            "1",
            "*",
            "hello",
            "\u{1F44D}\u{1F602}",
            "\u{1F440}\u{1F440}",
            "\u{1F1FA}\u{1F1F8}\u{1F1EC}\u{1F1E7}",
            "\u{1F1FA}",
            "\u{1F3FD}",
            "\u{1F44D}\u{1F3FD}\u{1F3FD}",
            "\u{FE0F}",
            "\u{200D}",
            "\u{1F44D}\u{200D}",
            "\u{200D}\u{1F44D}",
            "\u{1F44D}\u{200D}\u{200D}\u{1F602}",
            "a\u{FE0F}",
            "\u{1F44D}\u{202E}",
            "\u{1F44D}\n",
            "\u{1F44D}\u{200C}\u{1F602}",
            "\u{1F3F4}\u{E007F}",
        ];
        for bad in invalid {
            assert!(canonical_emoji(bad).is_err(), "expected error for {bad:?}");
        }
    }

    #[test]
    fn reaction_cursors() {
        assert_eq!(parse_cursor(&json!("")).ok(), Some(0));
        assert_eq!(parse_cursor(&json!("0")).ok(), Some(0));
        assert_eq!(parse_cursor(&json!("42")).ok(), Some(42));
        for bad in [json!("x"), json!("-1"), json!(5), Value::Null, json!("9".repeat(19))] {
            assert!(parse_cursor(&bad).is_err(), "{bad}");
        }
    }
}
