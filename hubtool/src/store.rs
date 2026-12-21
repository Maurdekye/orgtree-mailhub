use super::*;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use sha2::{Digest, Sha256};

pub struct Store {
    pub db: Connection,
    pub dir: PathBuf,
}

pub fn home() -> PathBuf {
    env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" })
        .map(PathBuf::from)
        .or_else(std::env::home_dir)
        .expect("no home directory")
}
pub fn user() -> String {
    ["LOGNAME", "USER", "LNAME", "USERNAME"]
        .iter()
        .find_map(|k| env::var(k).ok().filter(|s| !s.is_empty()))
        .unwrap_or("user".into())
}
fn clean(raw: &str) -> String {
    let mut out = String::new();
    let mut gap = false;
    for c in raw.to_lowercase().chars() {
        if c.is_ascii_alphanumeric() || c == '-' {
            if gap {
                out.push('-');
                gap = false;
            }
            out.push(c);
        } else {
            gap = true
        }
    }
    out.trim_matches('-').into()
}
fn owner() -> String {
    let s = clean(&user());
    if s.is_empty() {
        "user".into()
    } else {
        s
    }
}
pub fn name(raw: &str) -> String {
    let mut s = clean(raw);
    s.truncate(120usize.saturating_sub(owner().len()).max(1));
    s.trim_matches('-').into()
}
pub fn now() -> String {
    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
}
pub const LOCAL: &str = "http://127.0.0.1:7370";
pub fn norm(addr: &str) -> String {
    let a = addr.trim().trim_end_matches('/');
    if a.is_empty() {
        return String::new();
    }
    let mut addr = if a.contains("://") {
        a.into()
    } else {
        format!("http://{a}")
    };
    if let Some(rest) = addr.strip_prefix("http://") {
        let host = rest.split('/').next().unwrap();
        if !host
            .trim_end_matches(']')
            .rsplit(']')
            .next()
            .unwrap()
            .contains(':')
            && !host.is_empty()
        {
            addr.insert_str(7 + host.len(), ":7370")
        }
    }
    addr
}
pub fn validate(addr: &str) -> Result<()> {
    anyhow::ensure!(
        !addr.is_empty() && !addr.contains(char::is_whitespace),
        "it is empty or contains spaces"
    );
    anyhow::ensure!(
        !addr.contains(['?', '#']),
        "a hub address has no ?query or #fragment"
    );
    mailhub_client::HubAddress::parse(addr)?;
    Ok(())
}
fn insert_seen(db: &Connection, n: &str, h: &str, id: &str) -> Result<()> {
    db.execute("INSERT OR IGNORE INTO seen_ids(name,hub,seq,id) VALUES(?1,?2,COALESCE((SELECT MAX(seq)+1 FROM seen_ids WHERE name=?1 AND hub=?2),0),?3)",params![n,h,id])?;
    Ok(())
}
impl Store {
    pub fn open() -> Result<Self> {
        let dir = home().join(".orgtree").join("hub-clients");
        fs::create_dir_all(&dir)?;
        let path = dir.join("clients.sqlite3");
        #[cfg(unix)]
        {
            use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
            let f = fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .open(&path)?;
            let mode = f.metadata()?.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                eprintln!(
                    "[hubtool] warning: {} has permissive mode 0o{mode:o}; consider chmod 600",
                    path.display()
                )
            }
        }
        let db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(10))?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")?;
        db.execute_batch(include_str!("schema.sql"))?;
        crate::feed_listen::ensure_columns(&db)?;
        let mut store = Self { db, dir };
        store.migrate()?;
        Ok(store)
    }
    fn migrate(&mut self) -> Result<()> {
        let mut files: Vec<_> = fs::read_dir(&self.dir)?
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().is_some_and(|x| x == "json"))
            .collect();
        files.sort();
        let legacy = self.dir.parent().unwrap().join("hub-client.json");
        files.push(legacy.clone());
        for path in files {
            let Ok(raw) = fs::read(&path) else { continue };
            let digest = format!("{:x}", Sha256::digest(&raw));
            let source = path.to_string_lossy();
            let done = self
                .db
                .prepare("SELECT 1 FROM migrations WHERE source_path=? AND sha256=?")?
                .exists(params![source, digest])?;
            if done {
                continue;
            }
            let Ok(v) = serde_json::from_slice::<V>(&raw) else {
                continue;
            };
            let n = name(if path == legacy {
                s(&v, "name")
            } else {
                path.file_stem().and_then(|x| x.to_str()).unwrap_or("")
            });
            let uid = s(&v, "uid");
            if n.is_empty() || uid.is_empty() {
                continue;
            }
            let tx = self
                .db
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO identities VALUES(?,?,?,?)",
                params![n, uid, v["slug"].as_str(), now()],
            )?;
            let state = if !tx
                .prepare("SELECT 1 FROM identities WHERE name=? AND uid=?")?
                .exists(params![n, uid])?
            {
                "conflict"
            } else {
                for (i, h) in list(&v, "hubs").iter().filter_map(V::as_str).enumerate() {
                    tx.execute(
                        "INSERT OR IGNORE INTO identity_hubs VALUES(?,?,?)",
                        params![n, i as i64, h.trim_end_matches('/')],
                    )?;
                }
                if let Some(rings) = v["seen"].as_object().filter(|r| !r.is_empty()) {
                    for (h, ids) in rings {
                        for id in ids.as_array().into_iter().flatten().filter_map(V::as_str) {
                            insert_seen(&tx, &n, h.trim_end_matches('/'), id)?;
                        }
                    }
                } else {
                    let h = env::var("MAILHUB_URL").unwrap_or(LOCAL.into());
                    for id in list(&v, "seen_ids").iter().filter_map(V::as_str) {
                        insert_seen(&tx, &n, h.trim_end_matches('/'), id)?
                    }
                }
                if inserted == 1 {
                    "imported"
                } else {
                    "duplicate"
                }
            };
            tx.execute(
                "INSERT OR REPLACE INTO migrations VALUES(?,?,?,?)",
                params![source, digest, state, now()],
            )?;
            tx.commit()?;
        }
        Ok(())
    }
    pub fn strings(&self, sql: &str, args: impl rusqlite::Params) -> Result<Vec<String>> {
        let mut stmt = self.db.prepare(sql)?;
        let rows = stmt.query_map(args, |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
    pub fn known(&self) -> Result<String> {
        Ok(self
            .strings("SELECT name FROM identities ORDER BY name", [])?
            .join(", "))
    }
    pub fn defaults(&self) -> Result<(String, String, String)> {
        let url = env::var("MAILHUB_URL")
            .unwrap_or_default()
            .trim()
            .trim_end_matches('/')
            .to_owned();
        let stored = self
            .strings("SELECT value FROM settings WHERE key='default_hub'", [])?
            .pop()
            .unwrap_or_default()
            .trim_end_matches('/')
            .to_owned();
        let hub = if !url.is_empty() {
            url.clone()
        } else if !stored.is_empty() {
            stored.clone()
        } else {
            LOCAL.into()
        };
        Ok((hub, url, stored))
    }
    pub fn hubs(&self, n: &str) -> Result<Vec<String>> {
        let mut hubs = self.strings(
            "SELECT address FROM identity_hubs WHERE name=? ORDER BY position",
            [n],
        )?;
        if hubs.is_empty() {
            hubs.push(self.defaults()?.0)
        }
        Ok(hubs)
    }
    pub fn identity(&self, n: &str, mint: bool) -> Result<Option<Profile>> {
        if n.is_empty() {
            return Ok(None);
        }
        let mut fresh = false;
        if mint {
            fresh = self.db.execute(
                "INSERT OR IGNORE INTO identities(name,uid,created_at) VALUES(?,?,?)",
                params![n, Secret::generate().expose_secret(), now()],
            )? == 1;
        }
        let Some(uid) = self
            .db
            .query_row("SELECT uid FROM identities WHERE name=?", [n], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
        else {
            return Ok(None);
        };
        let fp = format!("{:x}", Sha256::digest(uid.as_bytes()));
        let slug = format!("{n}.{}.{}", owner(), &fp[..6]);
        let id = Identity::from_parts(&slug, uid)?;
        self.db.execute(
            "UPDATE identities SET slug=?1 WHERE name=?2 AND slug IS NOT ?1",
            params![slug, n],
        )?;
        Ok(Some(Profile {
            name: n.into(),
            id,
            hubs: self.hubs(n)?,
            fresh,
        }))
    }
    pub fn token(&self, n: &str, h: &str) -> Result<Option<Secret>> {
        let token=self.strings("SELECT token FROM hub_tokens WHERE name=?1 AND address IN (?2,?3) ORDER BY address=?2 DESC LIMIT 1",params![n,norm(h),h])?.pop().filter(|t|!t.trim().is_empty()).or_else(||env::var("MAILHUB_TOKEN").ok()).unwrap_or_default();
        Ok(if token.trim().is_empty() {
            None
        } else {
            Some(Secret::new(token.trim())?)
        })
    }
    pub fn set_token(&self, n: &str, h: &str, t: Option<&str>) -> Result<()> {
        if let Some(tok) = t {
            self.db.execute(
                "INSERT OR REPLACE INTO hub_tokens VALUES(?,?,?,?)",
                params![n, norm(h), tok, now()],
            )?;
        } else {
            self.db.execute(
                "DELETE FROM hub_tokens WHERE name=? AND address IN (?,?)",
                params![n, norm(h), h],
            )?;
        }
        Ok(())
    }
    /// Mark a batch handed over on this hub, and its copies as shown for every hub.
    pub fn seen(&self, n: &str, h: &str, ids: &[V]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let tx = self.db.unchecked_transaction()?;
        for m in ids {
            insert_seen(&tx, n, h, s(m, "id"))?;
            copies::record(&tx, n, m)?
        }
        tx.execute("DELETE FROM seen_ids WHERE name=?1 AND hub=?2 AND seq NOT IN (SELECT seq FROM seen_ids WHERE name=?1 AND hub=?2 ORDER BY seq DESC LIMIT 200)",[n,h])?;
        tx.commit()?;
        Ok(())
    }
}
