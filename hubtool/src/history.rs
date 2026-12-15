use super::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
type Key = (i64, String);
fn key(m: &V) -> Key {
    let raw = s(m, "received_at").trim();
    let ms = chrono::DateTime::parse_from_rfc3339(raw)
        .or_else(|_| chrono::DateTime::parse_from_str(raw, "%Y-%m-%dT%H:%M:%S%.f%z"))
        .or_else(|_| chrono::DateTime::parse_from_rfc3339(&format!("{raw}Z")))
        .map_or(0, |d| d.timestamp_millis());
    (ms, s(m, "id").into())
}
fn gist(text: &str, cap: usize) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.chars().count() <= cap {
        flat
    } else {
        flat.chars().take(cap - 1).collect::<String>() + "…"
    }
}
fn show(m: &V, me: &str, page: &HashMap<String, V>) -> (V, usize) {
    let body = s(m, "body");
    let preview = gist(body, 500);
    let mut spent = preview.chars().count();
    let mut row = json!({"id":m["id"],"at":m["received_at"],"direction":if m["from"]==me{"sent"}else{"received"},"from":m["from"],"to":m["to"],"preview":preview});
    for k in ["thread", "kind"] {
        if !s(m, k).is_empty() {
            row[k] = m[k].clone()
        }
    }
    if m["body_bytes"].is_null() {
        row["chars"] = json!(body.chars().count())
    } else {
        row["bytes"] = m["body_bytes"].clone()
    }
    if !m["body_bytes"].is_null()
        || body
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .chars()
            .count()
            > 500
    {
        row["cut"] = json!(true)
    }
    row["state"] = json!(["read", "delivered", "fetched"]
        .into_iter()
        .find(|k| !m[format!("{k}_at")].is_null())
        .unwrap_or("queued"));
    let rid = s(m, "reply_to");
    if !rid.is_empty() {
        let mut quote = json!({"id":rid});
        if let Some(src) = page.get(rid) {
            let text = gist(s(src, "body"), 120);
            spent += text.chars().count();
            quote["from"] = src["from"].clone();
            quote["gist"] = json!(text)
        }
        row["reply_to"] = quote;
    }
    let files = list(m, "attachments");
    if !files.is_empty() {
        row["attachments"] = V::Array(
            files
                .iter()
                .map(|f| json!({"name":f["name"],"id":f["id"]}))
                .collect(),
        )
    }
    (row, spent)
}
struct Scope<'a> {
    peer: &'a str,
    thread: &'a str,
    main: bool,
    limit: usize,
}
impl Scope<'_> {
    fn tag(&self) -> String {
        let mut scope = self.peer.to_string();
        if !self.thread.is_empty() {
            scope += &format!("\nthread:{}", self.thread)
        } else if self.main {
            scope += "\nmain"
        }
        format!("{:x}", Sha256::digest(scope))[..8].to_string()
    }
    fn asked(&self) -> String {
        let mut msg = format!("peer={}", self.peer);
        if !self.thread.is_empty() {
            msg += &format!(", thread={}", self.thread)
        } else if self.main {
            msg += ", main=true"
        }
        msg
    }
    fn cursor(&self, raw: &str) -> Result<(Option<Key>, BTreeSet<String>)> {
        if raw.is_empty() {
            return Ok(Default::default());
        }
        let digits = |v: &str| !v.is_empty() && v.bytes().all(|c| c.is_ascii_digit());
        if raw
            .split_once('-')
            .is_some_and(|(a, b)| digits(a) && digits(b))
        {
            bail!("that cursor comes from an older hubtool, which read one hub only: call hub_history again without a cursor")
        }
        let parts: Vec<_> = raw.split(':').collect();
        ensure!(parts.len()>=4&&parts[0]=="h1"&&parts[2].len()<=15&&digits(parts[2])&&parts[3..].iter().all(|v|!v.is_empty()),"cursor must be the next_cursor of an earlier hub_history answer, unchanged (omit it for the newest page)");
        ensure!(parts[1]==self.tag(),"that cursor belongs to another conversation: pass the next_cursor of a hub_history answer for {}, or no cursor for the newest page",self.asked());
        let mut ids = parts[3..].iter().map(|v| {
            percent_encoding::percent_decode_str(v)
                .decode_utf8_lossy()
                .into_owned()
        });
        Ok((
            Some((parts[2].parse()?, ids.next().unwrap())),
            ids.collect(),
        ))
    }
}
fn encode(v: &str) -> String {
    const ESC: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'.')
        .remove(b'_')
        .remove(b'~');
    percent_encoding::utf8_percent_encode(v, ESC).to_string()
}
fn missing(why: &mut V, h: &str, e: Failure, lost: &str) -> String {
    if e.status == 404 {
        why[h] = json!(format!(
            "{h} keeps no history: hub_history needs mail hub v2.0 or later"
        ));
        format!(" {h} keeps no history (that needs mail hub v2.0 or later), so {lost} not here.")
    } else {
        why[h] = json!(e.detail);
        format!(" {h} did not answer ({e}), so {lost} missing: ask again later.")
    }
}
impl App {
    async fn side(
        &self,
        p: &Profile,
        h: &str,
        scope: &Scope<'_>,
        edge: &Option<Key>,
        passed: &BTreeSet<String>,
    ) -> Result<(Vec<V>, bool), Failure> {
        let mut got = vec![];
        let mut before = edge
            .as_ref()
            .map(|k| format!("{}-0", k.0 + 1))
            .unwrap_or_default();
        let filter = if !scope.thread.is_empty() {
            ("thread", scope.thread)
        } else if scope.main {
            ("main", "1")
        } else {
            ("threads", "1")
        };
        let mut times = vec![];
        for _ in 0..5 {
            let path = query(
                "/api/history",
                &[
                    ("with", scope.peer),
                    filter,
                    ("limit", &(scope.limit + 1).to_string()),
                    ("before", &before),
                ],
            );
            let out = self.get(p, h, &path).await?;
            for m in list(&out, "messages") {
                let k = key(m);
                if edge.as_ref().is_some_and(|e| &k >= e) {
                    continue;
                }
                if !passed.contains(&k.1) {
                    times.push(k.0)
                }
                got.push(m.clone())
            }
            before = s(&out, "before").into();
            if before.is_empty()
                || times.len() > scope.limit && times.last().unwrap() < &times[scope.limit - 1]
            {
                break;
            }
        }
        Ok((got, !before.is_empty()))
    }
    pub async fn history(&self, p: &Profile, a: &V) -> Result<V> {
        let n = if a["limit"].is_null() || a["limit"] == "" {
            20
        } else {
            let Some(x) = a["limit"]
                .as_f64()
                .or_else(|| s(a, "limit").trim().parse().ok())
                .filter(|x| x.is_finite())
            else {
                bail!("limit must be a number")
            };
            x.clamp(1., 100.) as usize
        };
        let peer = s(a, "peer").trim();
        let thread = s(a, "thread").trim();
        let raw = s(a, "cursor").trim();
        let Some(main) = flag(&a["main"]) else {
            bail!("main must be true or false")
        };
        ensure!(thread.is_empty()||!main,"give thread or main, not both: thread pages one thread, main the mail that is in no thread");
        if !thread.is_empty() {
            threads::check(thread)?
        }
        let scoped = main || !thread.is_empty();
        if peer.is_empty() {
            ensure!(
                !scoped,
                "thread and main narrow one conversation: give peer, the address it is with"
            );
            return self.conversations(p).await;
        }
        let scope = Scope {
            peer,
            thread,
            main,
            limit: n,
        };
        let (edge, passed) = scope.cursor(raw)?;
        let mut copies = HashMap::new();
        let mut oldest = HashMap::<String, Key>::new();
        let mut read = vec![];
        let mut old = vec![];
        let mut absent = vec![];
        let mut why = json!({});
        let mut gone = String::new();
        let mut more = false;
        for h in p.local() {
            if scoped {
                match self.has(p, h, "threads").await {
                    Ok(false) => {
                        old.push(h);
                        continue;
                    }
                    Err(e) => {
                        gone += &missing(&mut why, h, e.into(), "mail that went through it is");
                        continue;
                    }
                    _ => {}
                }
            }
            match self.side(p, h, &scope, &edge, &passed).await {
                Err(e)
                    if !thread.is_empty()
                        && e.status == 422
                        && e.body.get("unknown_thread").is_some() =>
                {
                    absent.push(h)
                }
                Err(e) => gone += &missing(&mut why, h, e, "mail that went through it is"),
                Ok((rows, has_more)) => {
                    if !thread.is_empty() && rows.iter().any(|m| s(m, "thread") != thread) {
                        old.push(h);
                        continue;
                    }
                    read.push(h);
                    more |= has_more;
                    for m in rows {
                        let k = key(&m);
                        let id = k.1.clone();
                        let min = oldest.entry(id.clone()).or_insert(k.clone());
                        if k < *min {
                            *min = k.clone()
                        }
                        if !passed.contains(&id) && copies.get(&id).is_none_or(|prev| key(prev) < k)
                        {
                            copies.insert(id, m);
                        }
                    }
                }
            }
        }
        let partial = why != json!({}) || main && !old.is_empty();
        for h in old {
            let msg = threads::older(h);
            let elsewhere=format!("all your mail with {peer} there is in the main conversation, and hub_history without main shows it");
            why[h] = if main {
                json!(format!("{msg}: {elsewhere}"))
            } else {
                json!(msg)
            };
            gone += &format!(
                " {msg}, so it was not asked: {}.",
                if main {
                    &elsewhere
                } else {
                    "it holds no mail in a thread"
                }
            );
        }
        if read.is_empty() {
            let mut msg = refusals(&why);
            if !absent.is_empty() {
                let on = if p.many() {
                    format!(" on {}", absent.join(", "))
                } else {
                    String::new()
                };
                if !msg.is_empty() {
                    msg = format!("; {msg}")
                }
                msg=format!("there is no thread named '{thread}' with {peer}{on}: hub_threads lists your threads, and with action=create makes one{msg}")
            }
            bail!("{msg}")
        }
        let mut keys: Vec<_> = copies.values().map(key).collect();
        keys.sort_by(|a, b| b.cmp(a));
        let mut rows = vec![];
        let mut spent = 0;
        for (_, id) in keys.iter().take(n) {
            let (row, cost) = show(&copies[id], p.id.slug(), &copies);
            if !rows.is_empty() && spent + cost > 16000 {
                break;
            }
            rows.push(row);
            spent += cost
        }
        let count = rows.len();
        let conv = if main {
            format!("{peer} in the main conversation")
        } else if scoped {
            format!("{peer} in thread {thread}")
        } else {
            peer.into()
        };
        let mut note = if count > 0 {
            format!("{count} messages with {conv}, oldest to newest.")
        } else if raw.is_empty() {
            format!("You have no mail with {conv}.")
        } else {
            format!("No older mail with {conv}.")
        };
        if count < n.min(keys.len()) {
            note += " This page stopped there to stay within 16000 characters of previews."
        }
        let has_more = count > 0 && (count < keys.len() || more);
        let mut next = V::Null;
        if has_more {
            let end = &keys[count - 1];
            let mut cursor = format!("h1:{}:{}:{}", scope.tag(), end.0, encode(&end.1));
            for id in keys[..count]
                .iter()
                .map(|k| &k.1)
                .chain(passed.iter())
                .filter(|i| oldest.get(*i).is_none_or(|k| k < end))
                .take(20)
            {
                cursor.push(':');
                cursor += &encode(id)
            }
            note+=&format!(" Older mail with {conv} exists: hub_history with {} and cursor={cursor} gives the page before these.",scope.asked());
            next = json!(cursor)
        } else if count > 0 {
            note += &if partial {
                format!(" The hubs that answered hold no older mail with {conv}.")
            } else {
                format!(" This is the start of your mail with {conv}.")
            }
        }
        note += &gone;
        if !scoped && rows.iter().any(|r| !s(r, "thread").is_empty()) {
            note+=" A message marked thread is in that thread, a side conversation with a name: answer it there (hub_send with thread). hub_history with thread pages one thread, with main=true the mail in none."
        }
        if rows.iter().any(|r| r["cut"] == true) {
            note+=" Previews stop at 500 characters; a message marked cut is longer: hub_message with its id gives the whole text."
        }
        rows.reverse();
        let mut out =
            json!({"peer":peer,"messages":rows,"has_more":has_more,"next_cursor":next,"note":note});
        if main {
            out["main"] = json!(true)
        } else if scoped {
            out["thread"] = json!(thread)
        }
        if p.many() {
            out["hubs"] = json!(read)
        }
        if why != json!({}) {
            out["errors"] = why
        }
        Ok(out)
    }
    async fn conversations(&self, p: &Profile) -> Result<V> {
        let mut rows = HashMap::new();
        let mut why = json!({});
        let mut gone = String::new();
        for h in p.local() {
            let v = match self.get(p, h, "/api/conversations").await {
                Ok(v) => v,
                Err(e) => {
                    gone += &missing(&mut why, h, e, "conversations held only there are");
                    continue;
                }
            };
            for c in list(&v, "conversations") {
                let who = s(c, "with");
                if who.is_empty() {
                    continue;
                }
                let last = &c["last"];
                let (pos, row) = rows
                    .entry(who.to_string())
                    .or_insert_with(|| ((-1, String::new()), json!({"with":who,"unread":0})));
                row["unread"] =
                    json!(row["unread"].as_u64().unwrap_or(0) + c["unread"].as_u64().unwrap_or(0));
                if p.many() {
                    row.as_object_mut()
                        .unwrap()
                        .entry("hubs")
                        .or_insert(json!([]))
                        .as_array_mut()
                        .unwrap()
                        .push(json!(h))
                }
                let k = key(last);
                if k > *pos {
                    *pos = k;
                    row["last_at"] = last["received_at"].clone();
                    row["last_from"] = last["from"].clone();
                    row["last"] = json!(gist(s(last, "body"), 120))
                }
            }
        }
        if rows.is_empty() && why != json!({}) {
            bail!("{}", refusals(&why))
        }
        let mut rows: Vec<_> = rows.into_values().collect();
        rows.sort_by(|a, b| b.0.cmp(&a.0));
        let mut out = json!({"conversations":rows.iter().take(20).map(|(_,v)|v).collect::<Vec<_>>(),"note":format!("hub_history with peer set to one of these addresses recalls that conversation.{gone}")});
        if rows.len() > 20 {
            out["more"] = json!(format!(
                "{} older conversations are not shown",
                rows.len() - 20
            ))
        }
        if why != json!({}) {
            out["errors"] = why
        }
        Ok(out)
    }
    pub async fn recall(&self, p: &Profile) -> String {
        let mut note="before you reply to anyone after a compaction or a restart, recall your conversation with them: hub_history with peer=<their address>".to_string();
        if let Ok(v) = self.conversations(p).await {
            let peers = list(&v, "conversations")
                .iter()
                .take(6)
                .map(|r| s(r, "with"))
                .collect::<Vec<_>>();
            if !peers.is_empty() {
                note += "; your most recent correspondents, newest first: ";
                note += &peers.join(", ")
            }
        }
        note
    }
    pub async fn message(&self, p: &Profile, id: &str) -> Result<V> {
        ensure!(
            !id.is_empty(),
            "id is required: a message id from hub_history"
        );
        let mut errors = vec![];
        for h in p.local() {
            let result = async {
                Ok::<_, anyhow::Error>(
                    self.client(p, h)?
                        .message_body(id, None, 64 * 1024 * 1024)
                        .await?,
                )
            }
            .await;
            match result {
                Ok(text) => {
                    let n = text.chars().count();
                    let mut out = json!({"id":id,"chars":n,"body":text.chars().take(100000).collect::<String>()});
                    if n > 100000 {
                        out["cut"] = json!(true);
                        out["note"] = json!(format!(
                            "the text is {n} characters; this shows the first 100000"
                        ))
                    }
                    return Ok(p.tag(out, "hub", h));
                }
                Err(e) => errors.push(format!("{h}: {e}")),
            }
        }
        Ok(error(errors.join("; ")))
    }
}
