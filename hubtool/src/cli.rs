use super::*;
pub fn output(v: V) -> u8 {
    println!("{v}");
    u8::from(!v["error"].is_null())
}
pub fn usage(msg: &str) -> u8 {
    println!("usage: hubtool {msg}");
    2
}
fn invalid(msg: &str) -> u8 {
    println!("{}", error(msg));
    2
}
pub const HELP:&str="[listen|register|unregister|send|react|feed|list|fetch|history|message|threads|thread|hubs|addhub|drophub|set-token|defaulthub|preapprove] …  (no verb = MCP server on stdio)";
fn arg(a: &[String], i: usize) -> &str {
    a.get(i).map_or("", String::as_str)
}
fn parse(a: &[String]) -> Option<(&'static str, V)> {
    let (x, y) = (arg(a, 2), arg(a, 3));
    let verb = arg(a, 0);
    match verb {
        "register" | "list" | "unregister" | "fetch" | "message" | "history" | "threads"
            if a.len() >= 2 =>
        {
            match verb {
                "register" => Some(("hub_register", json!({"name":a[1]}))),
                "list" => Some(("hub_list", json!({}))),
                "unregister" => Some(("hub_unregister", json!({}))),
                "fetch" if a.len() >= 3 => Some(("hub_fetch", json!({"id":x,"dir":y}))),
                "message" if a.len() >= 3 => Some(("hub_message", json!({"id":x}))),
                "history" => Some(("hub_history", json!({"peer":x,"cursor":y}))),
                "threads" => Some(("hub_threads", json!({"peer":x}))),
                _ => None,
            }
        }
        "hubs" => Some(("hub_hubs", json!({}))),
        "thread"
            if a.len() >= 5
                && matches!(x, "create" | "close" | "reopen")
                && (a.len() == 5 || x != "create") =>
        {
            let mut args = json!({"action":x,"peer":y,"thread":a[4]});
            for pair in a[5..].chunks(2) {
                if pair.len() != 2 || !matches!(pair[0].as_str(), "--ref" | "--rev" | "--hub") {
                    return None;
                }
                let k = &pair[0][2..];
                if !args[k].is_null() {
                    return None;
                }
                args[k] = if k == "rev" {
                    if !pair[1].bytes().all(|c| c.is_ascii_digit()) {
                        return None;
                    }
                    json!(pair[1].parse::<u64>().ok()?)
                } else {
                    json!(pair[1])
                };
            }
            Some(("hub_threads", args))
        }
        "send" if a.len() >= 4 => {
            let mut args = json!({"to":x});
            let mut i = 3;
            if y == "--thread" {
                args["thread"] = json!(a.get(4)?.trim());
                i = 5;
                if arg(a, i) == "--ref" && a.len() > i + 1 {
                    args["thread_ref"] = json!(a[i + 1].trim());
                    i += 2;
                    if arg(a, i) == "--hub" && a.len() > i + 1 {
                        args["hub"] = json!(a[i + 1].trim());
                        i += 2
                    }
                }
            }
            if i >= a.len() {
                return None;
            }
            args["body"] = json!(a[i..].join(" "));
            Some(("hub_send", args))
        }
        "react" if a.len() >= 4 => {
            let mut args = json!({"message_id":x,"emoji":y});
            let mut i = 4;
            while i < a.len() {
                match arg(a, i) {
                    "--remove" if args["remove"].is_null() => args["remove"] = json!(true),
                    "--hub" if args["hub"].is_null() => {
                        i += 1;
                        args["hub"] = json!(a.get(i)?)
                    }
                    _ => return None,
                }
                i += 1
            }
            Some(("hub_react", args))
        }
        _ => None,
    }
}
impl App {
    async fn default_hub(&self, addr: &str) -> Result<V> {
        let mut out = json!({});
        if addr == "--clear" {
            self.store
                .db
                .execute("DELETE FROM settings WHERE key='default_hub'", [])?;
            out["cleared"] = json!(true)
        } else if !addr.is_empty() {
            let h = norm(addr);
            if let Err(e) = store::validate(&h) {
                bail!("'{addr}' is not a hub address: {e}. Use host, host:port, http://host:port or https://host")
            }
            self.store.db.execute(
                "INSERT OR REPLACE INTO settings VALUES('default_hub',?)",
                [h],
            )?;
        }
        let (h, url, stored) = self.store.defaults()?;
        out["default_hub"] = json!(h);
        out["source"] = json!(if !url.is_empty() {
            "MAILHUB_URL"
        } else if !stored.is_empty() {
            "stored"
        } else {
            "built-in"
        });
        if !url.is_empty() && !stored.is_empty() && url != stored {
            out["note"]=json!(format!("MAILHUB_URL={url} is set in this environment and wins over the stored default {stored}"))
        }
        let probe = async {
            let c = HubClient::builder(&h)?
                .request_timeout(Duration::from_secs(5))
                .build()?;
            c.set_access_token(self.store.token(&self.current, &h)?);
            Ok::<_, anyhow::Error>(c.healthz().await?)
        }
        .await;
        out["reachable"] = json!(probe.is_ok());
        match probe{
            Ok(v)=>{if !v.name.is_empty(){out["hub_name"]=json!(v.name)}if let Some(version)=v.version{out["hub_version"]=json!(version)}}
            Err(e)=>out["warning"]=json!(format!("{h} did not answer as a mail hub just now ({e}); the setting stands and hubtool uses it once the hub answers"))
        }
        Ok(out)
    }
    async fn token(&self, a: &[String]) -> Result<u8> {
        let verb = &a[0];
        let set = verb == "set-token";
        let drop = verb == "drophub";
        if !drop && a.iter().skip(2).any(|x| x == "--invite-file") {
            return match (a.len(), arg(a, 2), arg(a, 3)) {
                (4, "--invite-file", p) if !set => self.invite_file(a, None, p).await,
                (5, h, "--invite-file") => self.invite_file(a, Some(h), &a[4]).await,
                _ => Ok(usage(if set {
                    "set-token <name> <address> --invite-file PATH"
                } else {
                    "addhub <name> [<address>] --invite-file PATH"
                })),
            };
        }
        if !(3..=4).contains(&a.len()) || drop && a.len() > 3 {
            return Ok(usage(match verb.as_str() {
                "set-token" => {
                    "set-token <name> <address> [--invite-file PATH | --token-stdin | --invite-stdin | --clear]"
                }
                "addhub" => "addhub <name> <address> [--invite-file PATH | --token-stdin | --invite-stdin]",
                _ => "drophub <name> <address>",
            }));
        }
        let n = name(&a[1]);
        let h = norm(&a[2]);
        let opt = arg(a, 3);
        if set || a.len() == 4 {
            if let Err(e) = store::validate(&h) {
                return Ok(invalid(&format!("bad hub address '{}': {e}", a[2])));
            }
            let mut out = json!({"stored":true,"name":n,"hub":h});
            let secret = match opt {
                "--clear" if set => {
                    self.store.set_token(&n, &h, None)?;
                    return Ok(output(json!({"cleared":true,"name":n,"hub":h})));
                }
                "--invite-stdin" | "--token-stdin" => {
                    let mut line = String::new();
                    io::stdin().read_line(&mut line)?;
                    line.trim().to_owned()
                }
                "" if set && io::stdin().is_terminal() => {
                    rpassword::prompt_password(format!("Access token for {h}: "))?
                        .trim()
                        .into()
                }
                "" if set => {
                    println!(
                        "non-interactive stdin: pass --invite-file PATH, --token-stdin, --invite-stdin, or --clear"
                    );
                    return Ok(2);
                }
                _ => {
                    println!(
                        "refusing raw token/argument on command line; use {}",
                        if set {
                            "--invite-file PATH, --token-stdin, --invite-stdin, --clear, or interactive prompt"
                        } else {
                            "--invite-file PATH, --token-stdin, or --invite-stdin"
                        }
                    );
                    return Ok(2);
                }
            };
            if secret.is_empty() {
                return Ok(invalid(if !set {
                    "empty token/invite on stdin"
                } else if opt == "--invite-stdin" {
                    "empty invite code on stdin"
                } else {
                    "empty access token"
                }));
            }
            let token = if opt == "--invite-stdin" {
                let client = HubClient::builder(&h)?
                    .request_timeout(Duration::from_secs(15))
                    .build()?;
                match client
                    .redeem_invite(&secret, Some(&format!("hubtool:{n}")))
                    .await
                {
                    Ok(v) => {
                        out["id"] = json!(v.id);
                        out["kind"] = json!(v.kind);
                        out["expires_at"] = json!(v.expires_at);
                        v.token
                    }
                    Err(mailhub_client::Error::HubToken(e)) => {
                        return Ok(output(json!({"error":e.detail,"code":e.code})))
                    }
                    Err(e) => return Err(e.into()),
                }
            } else {
                Secret::new(secret)?
            };
            let raw = token.expose_secret();
            self.store.set_token(&n, &h, Some(raw))?;
            out["token_hint"] = json!(raw
                .chars()
                .take(9.min(raw.len().saturating_sub(1)))
                .collect::<String>());
            if set {
                return Ok(output(out));
            }
        }
        let Some(p) = self.store.identity(&n, false)? else {
            bail!("no identity named '{n}' — register first")
        };
        Ok(output(
            self.edit(
                &p,
                if drop { "" } else { &a[2] },
                if drop { &a[2] } else { "" },
            )
            .await?,
        ))
    }
    /// `addhub <name> [<address>] --invite-file PATH` and
    /// `set-token <name> <address> --invite-file PATH`: read a `.mailhub-invite`
    /// (or legacy 2.10.0 admin JSON), pick the first healthy hub (the explicit
    /// address, else the file's list), refuse a hub_id mismatch or a hub without
    /// secure_hubs before spending the invite, redeem it and store the token.
    /// Neither the invite code nor the token is ever printed.
    async fn invite_file(&self, a: &[String], addr: Option<&str>, path: &str) -> Result<u8> {
        let set = a[0] == "set-token";
        let n = name(&a[1]);
        let profile = if set {
            None
        } else {
            match self.store.identity(&n, false)? {
                Some(p) => Some(p),
                None => return Ok(output(error(format!("no identity named '{n}' — register first")))),
            }
        };
        let file = match read_invite_file(path) {
            Ok(f) => f,
            Err(e) => return Ok(invalid(&format!("invalid invite file: {e}"))),
        };
        let candidates = match addr {
            Some(raw) => {
                let h = norm(raw);
                if let Err(e) = store::validate(&h) {
                    return Ok(invalid(&format!("bad hub address '{raw}': {e}")));
                }
                vec![h]
            }
            None if file.hubs.is_empty() => {
                return Ok(invalid(
                    "invite file has no hub address; pass <address> explicitly",
                ))
            }
            None => file.hubs.iter().map(|h| norm(h)).collect(),
        };
        let mut chosen = None;
        let mut last = String::from("no hub reachable");
        for h in candidates {
            let client = match HubClient::builder(&h).and_then(|b| b.request_timeout(Duration::from_secs(15)).build()) {
                Ok(c) => c,
                Err(e) => {
                    last = format!("{h}: {e}");
                    continue;
                }
            };
            let caps = match client.refresh_capabilities().await {
                Ok(c) if c.health.ok => c,
                Ok(_) => {
                    last = format!("{h}: not a healthy Mail hub");
                    continue;
                }
                Err(e) => {
                    last = format!("{h}: {e}");
                    continue;
                }
            };
            if !caps.secure_hubs {
                return Ok(output(error(format!(
                    "{h} does not support secure-hub invites (needs Mail hub 2.10.0+)"
                ))));
            }
            let actual = caps.health.hub_id.as_deref().map(str::trim).unwrap_or("");
            if let Some(want) = file.hub_id.as_deref() {
                if !actual.is_empty() && actual != want {
                    return Ok(output(json!({
                        "error": format!("{h} is a different hub (hub_id mismatch); invite was not spent"),
                        "code": "hub_id_mismatch",
                    })));
                }
            }
            chosen = Some((h, client));
            break;
        }
        let Some((h, client)) = chosen else {
            return Ok(output(error(format!("could not reach hub: {last}"))));
        };
        let v = match client
            .redeem_invite(file.invite.expose_secret(), Some(&format!("hubtool:{n}")))
            .await
        {
            Ok(v) => v,
            Err(mailhub_client::Error::HubToken(e)) => {
                return Ok(output(json!({"error":e.detail,"code":e.code})))
            }
            Err(e) => return Ok(output(error(e))),
        };
        let raw = v.token.expose_secret();
        if raw.is_empty() {
            return Ok(output(error("hub did not return a token")));
        }
        self.store.set_token(&n, &h, Some(raw))?;
        let hint: String = raw.chars().take(9.min(raw.len().saturating_sub(1))).collect();
        let Some(p) = profile else {
            return Ok(output(json!({
                "stored": true, "name": n, "hub": h, "id": v.id, "kind": v.kind,
                "expires_at": v.expires_at, "token_hint": hint,
            })));
        };
        Ok(output(self.edit(&p, &h, "").await?))
    }
    pub async fn cli(&mut self, a: &[String]) -> Result<u8> {
        let verb = &a[0];
        let n = self.active(arg(a, 1));
        match verb.as_str() {
            "defaulthub" => return Ok(output(self.default_hub(arg(a, 1)).await?)),
            "addhub" | "drophub" | "set-token" => return self.token(a).await,
            "feed" => {
                if a.len() < 3 {
                    return Ok(usage(feeds::USAGE));
                }
                let args = match feeds::parse_cli(a) {
                    Ok(v) => v,
                    Err(e) => {
                        println!("{}", error(e));
                        return Ok(usage(feeds::USAGE));
                    }
                };
                let Some(p) = self.store.identity(&n, false)? else {
                    let names = self.store.known()?;
                    bail!("no identity named '{}' — known: {}; register first", a[1], if names.is_empty() { "none" } else { &names })
                };
                self.current = n.clone();
                let mut out = self.feed(&p, &args, true).await?;
                if let Some(h) = out.as_object_mut().and_then(|o| o.remove("hint")) {
                    if let Some(h) = h.as_str() {
                        eprintln!("{h}");
                    }
                }
                return Ok(output(out));
            }
            // Private installer helpers avoid requiring Python or jq to parse JSON.
            "--installer-default" => {
                let stored = self.store.defaults()?.2;
                println!(
                    "{}",
                    if stored.is_empty() {
                        store::LOCAL
                    } else {
                        &stored
                    }
                );
                return Ok(0);
            }
            "--installer-field" => {
                let v: V = serde_json::from_reader(io::stdin()).unwrap_or_default();
                match &v[arg(a, 1)] {
                    V::Bool(true) => println!("yes"),
                    V::String(v) => println!("{v}"),
                    _ => {}
                }
                return Ok(0);
            }
            "listen" => {
                if let Some(p) = self.store.identity(&n, false)? {
                    return self.listen(&p).await;
                }
                let names = self.store.known()?;
                println!("{} — {}. Register first (hub_register / hubtool register <name>), then listen with that exact name.",if n.is_empty(){"no identity name given".into()}else{format!("no identity named '{n}' on this machine")},if names.is_empty(){"none registered yet".into()}else{format!("known names: {names}")});
                return Ok(0);
            }
            _ => {}
        }
        let Some((tool, args)) = parse(a) else {
            return Ok(usage(match verb.as_str(){
            "register"=>"register <name>","list"=>"list <name>","unregister"=>"unregister <name>","fetch"=>"fetch <name> <attachment-id> [dir]",
            "history"=>"history <name> [<peer-slug> [<cursor>]]","message"=>"message <name> <message-id>","threads"=>"threads <name> [<peer-slug>]",
            "thread"=>"thread <name> create|close|reopen <peer-slug> <thread> [--ref <ref>] [--rev <rev>] [--hub <hub>] (close and reopen only; --hub: the hub that listed them)",
            "send"=>"send <name> <to-slug> [--thread <thread>] [--ref <ref> [--hub <hub>]] <message…> (--ref: with --thread; sent through one hub, also when you share several)",
            "react"=>"react <name> <message-id> <emoji> [--remove] [--hub <hub>]",_=>HELP
        }));
        };
        self.current = n.clone();
        if verb != "register" {
            let Some(p) = self.store.identity(&n, false)? else {
                if verb == "hubs" {
                    bail!("no such identity")
                }
                if verb == "fetch" {
                    bail!("no identity named '{}'", a[1])
                }
                let names = self.store.known()?;
                let known = if names.is_empty() { "none" } else { &names };
                if verb == "unregister" {
                    bail!("no identity named '{n}' — known: {known}")
                }
                bail!(
                    "no identity named '{}' — known: {known}; register first",
                    a[1]
                )
            };
            if verb == "send" {
                if args.get("thread").is_some() {
                    threads::check(s(&args, "thread"))?
                }
                let _ = self.register(&p).await;
            }
        }
        let out = self.dispatch(tool, &args).await?;
        if verb == "list" {
            for row in out.as_array().into_iter().flatten() {
                let status = if row["online"] == true {
                    "online".into()
                } else {
                    format!("last seen {}", row["last_seen"].as_str().unwrap_or("None"))
                };
                let via = list(row, "hubs")
                    .iter()
                    .filter_map(V::as_str)
                    .collect::<Vec<_>>()
                    .join(", ");
                println!(
                    "{}  [{}]  {status}{}",
                    s(row, "slug"),
                    row["kind"]
                        .as_str()
                        .filter(|k| !k.is_empty())
                        .unwrap_or("agent/org"),
                    if via.is_empty() {
                        String::new()
                    } else {
                        format!("  on {via}")
                    }
                );
            }
            Ok(0)
        } else {
            Ok(output(out))
        }
    }
}

/// Read at most one byte past the size cap, so a huge file is refused unread.
fn read_invite_file(path: &str) -> Result<mailhub_client::InviteFile> {
    use std::io::Read;
    let mut bytes = Vec::new();
    fs::File::open(path)
        .map_err(|e| anyhow::anyhow!("cannot open {path}: {e}"))?
        .take(mailhub_client::INVITE_FILE_MAX_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    Ok(mailhub_client::InviteFile::parse_bytes(&bytes)?)
}
