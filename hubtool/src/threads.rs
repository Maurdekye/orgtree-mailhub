use super::*;
pub fn check(t: &str) -> Result<()> {
    ensure!(t.len()<=64 && t.split('-').all(|part|!part.is_empty()&&part.bytes().all(|c|c.is_ascii_lowercase()||c.is_ascii_digit())),
        "'{t}' is not a thread's name: 1 to 64 characters, lowercase letters and digits in groups joined by single hyphens (like release-notes)");
    Ok(())
}
pub fn older(h: &str) -> String {
    format!("{h} is older than mail hub 2.7.0 and has no threads")
}
fn guards(p: &Profile, a: &V, send: bool) -> Result<V> {
    let r = s(a, if send { "thread_ref" } else { "ref" }).trim();
    let h = s(a, "hub").trim();
    let rev = if send { &V::Null } else { &a["rev"] };
    ensure!(
        rev.is_null() || rev.is_u64(),
        "rev is the thread's revision, a whole number, as the list of hub_threads gives it"
    );
    if !send && !a["refs"].is_null() {
        ensure!(r.is_empty()&&rev.is_null()&&h.is_empty(),"give either refs (the list's map, one entry per hub) or ref and rev with hub, not both");
        let Some(refs) = a["refs"].as_object().filter(|v| !v.is_empty()) else {
            bail!("refs is the map the list of hub_threads gives for a thread on several hubs: {{hub: {{\"ref\": …, \"rev\": …}}}}")
        };
        for (h, g) in refs {
            ensure!(
                p.hubs.contains(h),
                "refs names '{h}', which is not one of your hubs"
            );
            ensure!(
                !s(g, "ref").is_empty() && (g["rev"].is_null() || g["rev"].is_u64()),
                "refs['{h}'] must be {{\"ref\": <the id the list gave>, \"rev\": <its revision>}}"
            );
        }
        return Ok(a["refs"].clone());
    }
    if r.is_empty() && rev.is_null() {
        ensure!(
            h.is_empty(),
            "hub goes with {}: the hub that listed them",
            if send { "thread_ref" } else { "ref (and rev)" }
        );
        return Ok(json!({}));
    }
    let hub = if h.is_empty() {
        if p.many() {
            if send {
                bail!("thread_ref is one hub's own: say which with hub (the `hub` the list gave), as hub_send's hub")
            }
            bail!("ref and rev are one hub's own: say which with hub (the `hub` the list gave), or pass the list's `refs` whole")
        }
        &p.hubs[0]
    } else {
        ensure!(
            p.hubs.iter().any(|x| x == h),
            "'{h}' is not one of your hubs"
        );
        h
    };
    Ok(json!({(hub):{"ref":r,"rev":rev}}))
}
impl App {
    pub async fn react(&self, p: &Profile, a: &V) -> Result<V> {
        let Some(remove) = flag(&a["remove"]) else {
            bail!("remove must be true or false")
        };
        let mid = s(a, "message_id").trim();
        let emoji = s(a, "emoji").trim();
        ensure!(!mid.is_empty(), "message_id is required");
        ensure!(!emoji.is_empty(), "emoji is required");
        let via = s(a, "hub").trim().trim_end_matches('/');
        let op = if remove { "remove" } else { "add" };
        let mut old = vec![];
        let mut errors = json!({});
        for h in p.local() {
            if !via.is_empty() && h != via && h != norm(via) {
                continue;
            }
            let result = match self.has(p, h, "reactions").await {
                Ok(false) => {
                    old.push(h);
                    continue;
                }
                Err(e) => Err(e.into()),
                Ok(true) => {
                    self.post(
                        p,
                        h,
                        "/api/reactions",
                        &json!({"message_id":mid,"emoji":emoji,"op":op}),
                    )
                    .await
                }
            };
            match result{
                Ok(v)=>return Ok(p.tag(json!({"ok":v["ok"]!=false,"message_id":v["message_id"].as_str().unwrap_or(mid),"op":op,"changed":v["changed"]==true,"reactions":list(&v,"reactions")}),"hub",h)),
                Err(e) if e.status==404=>errors[h]=json!(e.detail),
                Err(e)=>return Ok(p.tag(error(e),"hub",h))
            }
        }
        if errors != json!({}) {
            let mut msg = refusals(&errors);
            for h in old {
                msg += &format!("; {h} has no reactions (older hub)")
            }
            bail!("{msg}")
        }
        ensure!(!old.is_empty(), "'{}' is not one of your hubs", s(a, "hub"));
        Ok(error(
            old.iter()
                .map(|h| format!("{h} needs an update for reactions (mail hub 2.9.0 or later)"))
                .collect::<Vec<_>>()
                .join("; "),
        ))
    }
    pub async fn send(&self, p: &Profile, a: &V) -> Result<V> {
        let t = s(a, "thread").trim();
        if t.is_empty() {
            ensure!(
                s(a, "thread_ref").trim().is_empty() && s(a, "hub").trim().is_empty(),
                "thread_ref and hub name a thread: give `thread` (its name) too. Nothing was sent"
            );
        } else {
            check(t)?
        }
        let to = s(a, "to");
        let mut body = json!({"id":MessageId::random(),"to":to,"body":s(a,"body"),"sent_at":now()});
        let guard = guards(p, a, true)?;
        if !t.is_empty() {
            body["thread_id"] = json!(t)
        }
        if guard != json!({}) {
            body["thread_ref"] = json!(s(a, "thread_ref").trim())
        }
        let only = guard.as_object().unwrap().keys().next().map(String::as_str);
        self.route(p, to, t, body, false, only).await
    }
    // Retry only a definitive missing route/thread. Never route a refusal
    // around a block or send a threaded message through the plain route.
    async fn route(
        &self,
        p: &Profile,
        to: &str,
        t: &str,
        body: V,
        create: bool,
        only: Option<&str>,
    ) -> Result<V> {
        let mut old = vec![];
        let mut unknown = vec![];
        let path = if create {
            "/api/threads"
        } else if t.is_empty() {
            "/api/send"
        } else {
            "/api/threads/send"
        };
        for h in p.local() {
            if let Some(target) = only {
                if h != target {
                    continue;
                }
            } else if p.many() {
                let roster = if t.is_empty() {
                    "/api/roster"
                } else {
                    "/api/roster?client_kinds=1"
                };
                if !self
                    .get(p, h, roster)
                    .await
                    .is_ok_and(|v| list(&v, "roster").iter().any(|r| r["slug"] == to))
                {
                    continue;
                }
            }
            let result = match self.post(p, h, path, &body).await {
                Ok(v) if create => {
                    json!({"created":true,"thread":t,"with":to,"state":v["thread"]["state"].as_str().unwrap_or("open")})
                }
                Ok(mut v) => {
                    if !t.is_empty() && v["thread"].is_null() {
                        v["thread"] = json!(t)
                    }
                    v
                }
                Err(e) if !t.is_empty() && e.status == 404 => {
                    old.push(older(h));
                    continue;
                }
                Err(e) if create && e.status == 409 && e.body["thread"].is_object() => {
                    let closed = e.body["thread"]["state"] == "closed";
                    let tip = if closed {
                        "closed: hub_threads with action=reopen opens it again, and so does a message sent into it (hub_send with thread)"
                    } else {
                        "open: write into it with hub_send's thread, or choose another name"
                    };
                    json!({"exists":true,"thread":t,"with":to,"state":if closed{"closed"}else{"open"},"note":format!("a thread named {t} with {to} is already there, {tip}")})
                }
                Err(e)
                    if !create
                        && !t.is_empty()
                        && e.status == 422
                        && e.body.get("unknown_thread").is_some() =>
                {
                    unknown.push(h);
                    continue;
                }
                Err(e) => error(e),
            };
            return Ok(p.tag(result, "via", h));
        }
        if old.is_empty() && unknown.is_empty() {
            bail!("no hub on this identity's list knows '{to}' — searched: {}. Check hub_list for the right slug, or addhub the hub it lives on",p.local().join(", "))
        }
        if create {
            bail!("{}: nothing was made", old.join("; "))
        }
        let plain = format!("hub_send without thread writes to {to} in the main conversation");
        if unknown.is_empty() {
            bail!("{}, so nothing was sent: a message for a thread is never sent as a plain one. {plain}",old.join("; "))
        }
        let on = if p.many() {
            format!(" on {}", unknown.join(", "))
        } else {
            String::new()
        };
        let suffix = old.iter().map(|h| format!(". {h}")).collect::<String>();
        bail!("there is no thread named '{t}' with {to}{on}, so nothing was sent: a message for a thread is never sent outside it. hub_threads lists your threads, and with action=create makes this one; {plain}{suffix}")
    }
    pub async fn threads(&self, p: &Profile, a: &V) -> Result<V> {
        let action = s(a, "action").trim().to_lowercase();
        let peer = s(a, "peer").trim();
        let t = s(a, "thread").trim();
        ensure!(
            matches!(action.as_str(), "" | "list" | "create" | "close" | "reopen"),
            "unknown action '{action}': list, create, close or reopen"
        );
        if !t.is_empty() {
            check(t)?
        }
        if action.is_empty() || action == "list" {
            return self.thread_list(p, peer, t, a).await;
        }
        ensure!(
            !t.is_empty() && !peer.is_empty(),
            "action={action} needs peer (the other address) and thread (the thread's name)"
        );
        if action == "create" {
            return self
                .route(
                    p,
                    peer,
                    t,
                    json!({"with":peer,"thread":t,"op":MessageId::random()}),
                    true,
                    None,
                )
                .await;
        }
        let guards = guards(p, a, false)?;
        let state = if action == "close" { "closed" } else { "open" };
        let mut per = json!({});
        let mut errors = json!({});
        let mut skipped = json!({});
        let mut kept = vec![];
        let mut changed = false;
        let mut unknown = false;
        for h in p.local() {
            let g = &guards[h];
            if guards != json!({}) && g.is_null() {
                per[h] = json!({"skipped":"not named: the thread's id and revision given are another hub's"});
                skipped[h] = per[h]["skipped"].clone();
                continue;
            }
            let mut req = json!({"with":peer,"thread":t,"state":state});
            if !g["rev"].is_null() {
                req["if_rev"] = g["rev"].clone()
            }
            if !s(g, "ref").is_empty() {
                req["thread_ref"] = g["ref"].clone()
            }
            per[h] = match self.post(p, h, "/api/threads/state", &req).await {
                Ok(v) => {
                    changed = true;
                    json!({"state":v["thread"]["state"].as_str().unwrap_or(state)})
                }
                Err(e) if e.status == 409 => {
                    kept.push(h);
                    json!({"kept":e.body["thread"]["state"].as_str().unwrap_or("changed"),"note":format!("changed since revision {}: nothing was changed there",g["rev"])})
                }
                Err(e) if matches!(e.status, 404 | 422) => {
                    skipped[h] = if e.status == 404 {
                        json!("no threads (older than mail hub 2.7.0)")
                    } else if e.body.get("unknown_thread").is_some() {
                        unknown = true;
                        json!(format!("no thread named {t} with {peer} there"))
                    } else {
                        json!(e.detail)
                    };
                    json!({"skipped":skipped[h]})
                }
                Err(e) => {
                    errors[h] = json!(e.detail);
                    error(e)
                }
            }
        }
        let mut out = if changed {
            let mut out = json!({"thread":t,"with":peer,"state":state});
            let missed = errors
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .chain(kept)
                .collect::<Vec<_>>();
            if !missed.is_empty() {
                out["note"] = json!(format!(
                    "not changed on {}: `hubs` says what each hub answered",
                    missed.join(", ")
                ))
            }
            out
        } else if !kept.is_empty() {
            let mut states = kept.iter().map(|h| s(&per[*h], "kept")).collect::<Vec<_>>();
            states.sort();
            states.dedup();
            error(format!("thread '{t}' with {peer} changed since the revision given (it is {} now), so nothing was changed: hub_threads lists it as it is; ask again with its `rev` if you still want it {state}",states.join(", ")))
        } else if errors != json!({}) {
            error(refusals(&errors))
        } else if unknown {
            error(format!("there is no thread named '{t}' with {peer}: hub_threads lists your threads, and with action=create makes one"))
        } else {
            error(refusals(&skipped))
        };
        if p.many() {
            out["hubs"] = per
        }
        Ok(out)
    }
    async fn thread_list(&self, p: &Profile, peer: &str, only: &str, a: &V) -> Result<V> {
        let state = s(a, "state").trim().to_lowercase();
        ensure!(
            matches!(state.as_str(), "" | "all" | "open" | "closed"),
            "state must be open, closed or all"
        );
        let filter = if state == "all" { "" } else { &state };
        let q = s(a, "q").trim();
        let mut found = BTreeMap::new();
        let mut cut = false;
        let mut old = vec![];
        let mut errors = json!({});
        for h in p.local() {
            match self.has(p, h, "threads").await {
                Ok(false) => {
                    old.push(h);
                    continue;
                }
                Err(e) => {
                    errors[h] = json!(e.to_string());
                    continue;
                }
                _ => {}
            }
            let mut after = String::new();
            let mut count = 0;
            loop {
                let path = query(
                    "/api/threads",
                    &[
                        ("with", peer),
                        ("state", if p.many() { "" } else { filter }),
                        ("q", if q.is_empty() { only } else { q }),
                        ("after", &after),
                        ("limit", "100"),
                    ],
                );
                let v = match self.get(p, h, &path).await {
                    Ok(v) => v,
                    Err(e) => {
                        errors[h] = json!(e.detail);
                        break;
                    }
                };
                let page = list(&v, "threads");
                for t in page {
                    let who = s(t, "with");
                    let thread = s(t, "thread");
                    if who.is_empty() || thread.is_empty() {
                        continue;
                    }
                    let row=found.entry((who.to_owned(),thread.to_owned())).or_insert_with(||json!({"with":who,"thread":thread,"state":"closed","unread":0,"refs":{}}));
                    if !row["refs"][h].is_null() {
                        continue;
                    }
                    row["refs"][h] = json!({"ref":t["id"].as_str().map(str::to_owned).unwrap_or_else(||t["id"].to_string()),"rev":t["rev"]});
                    row["unread"] = json!(
                        row["unread"].as_u64().unwrap_or(0) + t["unread"].as_u64().unwrap_or(0)
                    );
                    if t["state"] == "open" {
                        row["state"] = json!("open")
                    }
                }
                count += page.len();
                after = s(&v, "after").into();
                if after.is_empty() || page.is_empty() {
                    break;
                }
                if count >= 500 {
                    cut = true;
                    break;
                }
            }
        }
        if found.is_empty() && errors != json!({}) {
            bail!("{}", refusals(&errors))
        }
        let mut rows = vec![];
        for mut row in found.into_values() {
            if !only.is_empty() && row["thread"] != only
                || !filter.is_empty() && row["state"] != filter
            {
                continue;
            }
            if rows.len() == 500 {
                cut = true;
                break;
            }
            let refs = row.as_object_mut().unwrap().remove("refs").unwrap();
            let map = refs.as_object().unwrap();
            if map.len() == 1 {
                let (h, g) = map.iter().next().unwrap();
                if p.many() {
                    row["hub"] = json!(h)
                }
                row["ref"] = g["ref"].clone();
                row["rev"] = g["rev"].clone();
            } else {
                row["hubs"] = json!(map.keys().collect::<Vec<_>>());
                row["refs"] = refs
            }
            rows.push(row);
        }
        let who = if peer.is_empty() {
            String::new()
        } else {
            format!(" with {peer}")
        };
        let mut note = if !rows.is_empty() {
            format!("{} thread{}{who}. hub_send with thread writes into one, and hub_history with peer and thread recalls it.",rows.len(),if rows.len()==1{""}else{"s"})
        } else if !q.is_empty() || !only.is_empty() || !filter.is_empty() {
            format!("No thread{who} matches.")
        } else {
            format!("You have no threads{who}.")
        };
        for h in old {
            note += &format!(" {}.", older(h))
        }
        for h in errors.as_object().unwrap().keys() {
            note += &format!(
                " {h} did not answer ({}), so its threads are missing: ask again later.",
                s(&errors, h)
            )
        }
        let mut out = json!({"threads":rows,"note":note});
        if cut {
            out["more"]=json!("the list is not whole: at most 500 threads are read from a hub and listed. Narrow it with peer or q")
        }
        if errors != json!({}) {
            out["errors"] = errors
        }
        Ok(out)
    }
}
