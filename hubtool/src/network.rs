use super::*;

#[derive(Debug)]
pub struct Failure {
    pub status: u16,
    pub body: V,
    pub detail: String,
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}
impl std::error::Error for Failure {}
impl From<anyhow::Error> for Failure {
    fn from(e: anyhow::Error) -> Self {
        Self {
            status: 0,
            body: V::Null,
            detail: e.to_string(),
        }
    }
}
pub fn query(path: &str, args: &[(&str, &str)]) -> String {
    let q = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(args.iter().filter(|(_, v)| !v.is_empty()))
        .finish();
    format!("{path}?{q}")
}
pub fn refusals(errors: &V) -> String {
    errors
        .as_object()
        .into_iter()
        .flatten()
        .map(|(h, v)| {
            let msg = v.as_str().unwrap_or("");
            if msg.starts_with(h) {
                msg.into()
            } else {
                format!("{h}: {msg}")
            }
        })
        .collect::<Vec<_>>()
        .join("; ")
}
impl Profile {
    pub fn many(&self) -> bool {
        self.hubs.len() > 1
    }
    pub fn local(&self) -> Vec<&str> {
        let mut hubs: Vec<_> = self.hubs.iter().map(String::as_str).collect();
        hubs.sort_by_key(|h| !h.contains("127.0.0.1") && !h.contains("localhost"));
        hubs
    }
    pub fn tag(&self, mut out: V, key: &str, h: &str) -> V {
        if self.many() {
            out[key] = json!(h)
        }
        out
    }
}
impl App {
    pub fn client(&self, p: &Profile, h: &str) -> Result<HubClient> {
        let key = (p.id.slug().to_owned(), h.to_owned());
        let mut clients = self.clients.borrow_mut();
        if !clients.contains_key(&key) {
            let c = HubClient::builder(h)?
                .auth(Auth::Shared(p.id.clone()))
                .request_timeout(Duration::from_secs(60))
                .capability_ttl(Duration::from_secs(60))
                .build()?;
            clients.insert(key.clone(), c);
        }
        let c = clients[&key].clone();
        c.set_access_token(self.store.token(&p.name, h)?);
        Ok(c)
    }
    pub async fn has(&self, p: &Profile, h: &str, feature: &str) -> Result<bool> {
        let c = self.client(p, h)?;
        Ok(
            tokio::time::timeout(Duration::from_secs(5), c.capabilities())
                .await??
                .has(feature),
        )
    }
    // Keep unknown response fields, exact refusal bodies and HTTP status for
    // compatibility with older hubs and existing CLI and MCP consumers.
    pub async fn request(
        &self,
        p: &Profile,
        h: &str,
        path: &str,
        body: Option<&V>,
        timeout: Duration,
    ) -> Result<V, Failure> {
        let (status, v) = self
            .client(p, h)?
            .api_json(path, body, timeout)
            .await
            .map_err(anyhow::Error::from)?;
        if (200..300).contains(&status) {
            return Ok(v);
        }
        let mut detail = s(&v, "detail").to_string();
        if detail.is_empty() {
            detail = format!("HTTP {status}")
        }
        Err(Failure {
            status,
            detail,
            body: v,
        })
    }
    pub async fn get(&self, p: &Profile, h: &str, path: &str) -> Result<V, Failure> {
        self.request(p, h, path, None, Duration::from_secs(30))
            .await
    }
    pub async fn post(&self, p: &Profile, h: &str, path: &str, v: &V) -> Result<V, Failure> {
        self.request(p, h, path, Some(v), Duration::from_secs(30))
            .await
    }
    pub async fn join(&self, p: &Profile, h: &str) -> Result<V, Failure> {
        let modern = self.has(p, h, "client_kinds").await.unwrap_or(false);
        let mut body = json!({"slug":p.id.slug(),"org_name":p.name,"username":store::user(),"kind":if modern{"agent"}else{"chat"},"blurb":"independent agent session"});
        if modern {
            body["client_kinds"] = json!(true)
        }
        self.post(p, h, "/api/register", &body).await
    }
    pub async fn register(&self, p: &Profile) -> Result<V> {
        let n = &p.name;
        let mut hubs = json!({});
        let mut first = None;
        let mut reasons = vec![];
        for h in &p.hubs {
            hubs[h] = match self.join(p, h).await {
                Ok(v) => {
                    let row = json!({"hub":v["name"]});
                    first.get_or_insert(v);
                    row
                }
                Err(e) => {
                    let code = s(&e.body, "code");
                    if code.starts_with("hub_token_") || code == "hub_config_invalid" {
                        let msg = format!("{e} ({code})");
                        reasons.push(format!(
                            "{h}: {msg} — run: hubtool set-token {n} {h} --token-stdin"
                        ));
                        json!({"error":msg,"code":code})
                    } else {
                        let msg = if e.status > 0 {
                            format!("HTTP {}: {e}", e.status)
                        } else {
                            e.to_string()
                        };
                        error(msg.chars().take(200).collect::<String>())
                    }
                }
            }
        }
        let first = first.unwrap_or_default();
        let mut out =
            json!({"slug":p.id.slug(),"hub":first["name"],"hubs":hubs,"roster":first["roster"]});
        if first.is_null() {
            out["error"] = if reasons.is_empty() {
                json!("no hub reachable — identity minted locally; the listener will register when one comes back")
            } else {
                json!(reasons.join("; "))
            }
        }
        if !p.fresh {
            out["resumed"]=json!(format!("the name '{n}' already existed on this machine — the SAME identity and address were resumed. If YOU registered it in an earlier session, this is correct; if you did not, another live session owns this mailbox and you two would split each other's mail — choose a different name"));
            out["recall"] = json!(self.recall(p).await);
        } else if fs::read_dir(&self.store.dir)?.flatten().any(|x| {
            x.file_name()
                .to_string_lossy()
                .starts_with(&format!("{n}.json.corrupt-"))
        }) || fs::read(self.store.dir.join(format!("{n}.json")))
            .is_ok_and(|b| serde_json::from_slice::<V>(&b).is_err())
        {
            out["reminted"]=json!(format!("⚠ the identity file for '{n}' existed but was CORRUPT (torn write — quarantined beside it) — its secret is unrecoverable, so this is a NEW address with a new fingerprint. Your old address is a dead letterbox: tell your correspondents the new one, and ask the hub operator to remove the old registration"));
        }
        let files = self
            .store
            .strings(
                "SELECT source_path FROM migrations WHERE state='conflict'",
                [],
            )?
            .into_iter()
            .filter(|x| std::path::Path::new(x).ends_with(format!("{n}.json")))
            .collect::<Vec<_>>();
        if !files.is_empty() {
            out["migration_conflict"]=json!(format!("⚠ a pre-SQLite identity file for '{n}' carries a DIFFERENT secret than the active identity ({}). The active identity keeps this address; the file was NOT imported and NOT modified. If the FILE's identity is the one this session meant, resolve by hand: unregister/rename the active one, then delete the migrations row for that path",files.join(", ")))
        }
        Ok(out)
    }
    pub async fn unregister(&self, p: &Profile) -> V {
        let mut done = vec![];
        let mut errors = json!({});
        for h in &p.hubs {
            match self.post(p, h, "/api/unregister", &json!({})).await {
                Ok(_) => done.push(h),
                Err(e) => errors[h] = json!(e.to_string()),
            }
        }
        let mut out = json!({"unregistered_on":done,"note":"the local identity file is kept — registering again resumes the identical address"});
        if errors != json!({}) {
            out["errors"] = errors
        }
        out
    }
    pub async fn roster(&self, p: &Profile) -> V {
        let mut rows = serde_json::Map::new();
        for h in &p.hubs {
            if let Ok(v) = self.get(p, h, "/api/roster?client_kinds=1").await {
                for r in list(&v, "roster") {
                    let row = rows.entry(s(r, "slug")).or_insert_with(|| r.clone());
                    if p.many() {
                        let hs = row
                            .as_object_mut()
                            .unwrap()
                            .entry("hubs")
                            .or_insert(json!([]));
                        if let Some(a) = hs.as_array_mut() {
                            if !a.iter().any(|v| v == h) {
                                a.push(json!(h))
                            }
                        }
                        if r["online"] == true {
                            row["online"] = json!(true)
                        }
                    }
                }
            }
        }
        V::Array(rows.into_iter().map(|(_, r)| r).collect())
    }
    pub async fn edit(&self, p: &Profile, add: &str, remove: &str) -> Result<V> {
        let mut hubs = p.hubs.clone();
        let mut out = json!({});
        let a = norm(add);
        let r = norm(remove);
        if !a.is_empty() && !hubs.contains(&a) {
            store::validate(&a)?;
            hubs.push(a.clone());
            match self.join(p, &a).await {
                Ok(_) => out["registered"] = json!(a),
                Err(e) => {
                    out["warning"] = json!(format!(
                    "{a} added but unreachable ({e}) — the listener registers there when it is up"
                ))
                }
            }
        }
        if !r.is_empty() {
            ensure!(hubs.contains(&r), "{r} is not on the list");
            ensure!(
                hubs.len() > 1,
                "that is the identity's only hub — add another before dropping this one"
            );
            hubs.retain(|h| h != &r);
            out["dropped"] = json!(r);
        }
        if !add.is_empty() || !remove.is_empty() {
            let tx = self.store.db.unchecked_transaction()?;
            tx.execute("DELETE FROM identity_hubs WHERE name=?", [&p.name])?;
            for (i, h) in hubs.iter().enumerate() {
                tx.execute(
                    "INSERT INTO identity_hubs VALUES(?,?,?)",
                    rusqlite::params![p.name, i as i64, h],
                )?;
            }
            if !r.is_empty() {
                self.store.set_token(&p.name, &r, None)?
            }
            tx.commit()?;
        }
        out["hubs"] = json!(hubs);
        Ok(out)
    }
    pub async fn fetch(&self, p: &Profile, id: &str, dir: &str) -> Result<V> {
        let mut errors = json!({});
        for h in &p.hubs {
            let result = async {
                Ok::<_, anyhow::Error>(
                    self.client(p, h)?
                        .attachment_with_disposition(id, 1024 * 1024 * 1024)
                        .await?,
                )
            }
            .await;
            let (bytes, cd) = match result {
                Ok(pair) => pair,
                Err(e) => {
                    errors[h] = json!(e.to_string());
                    continue;
                }
            };
            let raw = cd
                .split_once("filename=")
                .and_then(|(_, v)| v.trim_start_matches('"').split(['"', ';']).next())
                .unwrap_or(id);
            let safe: String = raw
                .rsplit(['/', '\\'])
                .next()
                .unwrap_or("")
                .chars()
                .map(|c| {
                    if c.is_alphanumeric() || " .()+-_".contains(c) {
                        c
                    } else {
                        '_'
                    }
                })
                .collect();
            let safe = safe.trim_matches([' ', '.']);
            let safe = if safe.is_empty() { "file.bin" } else { safe };
            let (stem, ext) = safe.split_at(safe.rfind('.').unwrap_or(safe.len()));
            let dest = if dir.is_empty() {
                env::current_dir()?
            } else {
                PathBuf::from(dir)
            };
            fs::create_dir_all(&dest)?;
            for i in 1.. {
                let path = if i == 1 {
                    dest.join(safe)
                } else {
                    dest.join(format!("{stem}-{i}{ext}"))
                };
                match fs::File::create_new(&path) {
                    Ok(mut f) => {
                        f.write_all(&bytes)?;
                        return Ok(json!({"saved":path,"bytes":bytes.len(),"hub":h}));
                    }
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(json!({"error":format!("attachment '{id}' not fetchable from any hub"),"tried":errors}))
    }
}
