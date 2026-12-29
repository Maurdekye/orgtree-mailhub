//! Configuration: the v1 hub's `HUB_*` environment variables, unchanged, plus
//! the database the v2 hub keeps its records in.

use std::collections::HashMap;
use std::path::PathBuf;

use crate::wire::{py_int, py_strip};

pub const DEFAULT_PORT: u16 = 7370;
/// The API-only public listener (FR-10). Fixed in v1; `HUB_PUBLIC_PORT`
/// may move it, for hosts and tests that run several hubs.
pub const DEFAULT_PUBLIC_PORT: u16 = 7371;
pub const DEFAULT_MAX_FILE_BYTES: u64 = 1024 * 1024 * 1024;

#[derive(Clone)]
pub struct Config {
    pub hub_name: String,
    /// `HUB_NAME` holds a name (false: `hub_name` is this machine's, and the server won't start).
    pub hub_name_given: bool,
    /// Orgtree passed the computer's name, because its user gave the hub none (`HUB_NAME_FROM=computer`).
    pub hub_name_from_computer: bool,
    /// Someone chose the name. Only such a name goes into invite files and delivery facts.
    pub hub_name_explicit: bool,
    /// `HUB_SLUG`: the hub's short name, as set (`crate::slug`).
    pub hub_slug: Option<String>,
    /// `HUB_RESTORED`: the id of the restore this database comes from (`crate::restored`).
    pub restored: Option<String>,
    /// `HUB_SLUG_FALLBACK`: the short name when the name gives none (Orgtree sets it).
    pub hub_slug_fallback: Option<String>,
    pub port: u16,
    pub bind: String,
    pub public: bool,
    pub public_bind: String,
    pub public_port: u16,
    /// `HUB_PUBLIC_ADVERTISE`: where clients reach the door when that is not
    /// where it listens (Docker's port mapping, a tunnel); /healthz shows it
    /// beside the listener's own address (v2.0.2)
    pub public_advertise: Option<String>,
    pub data_dir: PathBuf,
    /// days mail and files are kept (`HUB_RETENTION_DAYS`); None, the v2
    /// default, keeps them until their owners delete them (G4)
    pub retention_days: Option<i64>,
    /// days a silent address stays on the roster (`HUB_ORG_RETENTION_DAYS`);
    /// None, the v2 default, keeps it until it unregisters or the operator
    /// removes it (G9)
    pub org_retention_days: Option<i64>,
    /// the startup default for one attachment upload (`HUB_MAX_FILE_BYTES`)
    pub max_file_bytes: u64,
    /// the embedding host's live override (`HUB_RUNTIME_CONFIG_FILE`)
    pub runtime_config_file: Option<PathBuf>,
    /// PostgreSQL connection string (URL or key=value). May hold a
    /// password: never logged, never serialized.
    database_url: String,
    /// `HUB_DATABASE_PASSWORD`: the password kept out of the URL (no
    /// percent-encoding, and a host can pass it apart from the address)
    database_password: Option<String>,
    pub pool_size: usize,
    pub verbose: bool,
    /// import `<data>/hub.sqlite3` on startup when the database is empty
    pub import_sqlite: bool,
    /// Explicit operator permission for private distributor hosts/networks.
    pub push_allow: Vec<crate::push::Allowed>,
    /// `HUB_PUSH_CONTACT`: the contact a push service is given with each
    /// browser push (the `sub` of its signature).
    pub push_contact: String,
    /// `HUB_WEB_ORIGINS`: the web pages a browser lets call this hub (Hubchat
    /// Web). The runtime file's `web_origins` wins over it: read the list as it
    /// stands through `crate::web::origins`, never from here.
    pub web_origins: crate::web::Origins,
    /// `HUB_TRANSLATE_KEY_FILE`: the translation provider's API key (its
    /// first line), read at each use; the key itself is never held, logged or
    /// shown (v2.4.0)
    pub translate_key_file: Option<PathBuf>,
    /// where translations are asked for: Anthropic's Messages API. Only the
    /// test feature `translate-test` may move it (`HUB_TRANSLATE_URL`).
    pub translate_url: String,
    /// `HUB_STREAM_MAX`: how many WebSocket streams may be open at once;
    /// 0 turns the stream off (v2.5.0)
    pub stream_max: usize,
    /// The environment still has `HUB_MULTIHUB`, the switch of 2.12.x. Its
    /// value is never read: multi-hub delivery is always served. Only for the
    /// line `server::serve` logs about it.
    pub old_multihub_setting: bool,
    /// the stream's timers (`HUB_STREAM_TIMERS_MS` moves them in tests only)
    pub stream_timers: StreamTimers,
    /// `HUB_THREADS_PER_PAIR`: how many threads two addresses keep between
    /// them, open and closed together (v2.7.0). 500 unless the operator
    /// raises it; never less.
    pub threads_per_pair: i64,
    /// `HUB_SECURE`: require a hub access token on every non-health request
    /// (v2.10.0, off by default). Runtime file `"secure"` overrides it.
    pub secure: bool,
    /// Reconciliation cadence in milliseconds for `tokens::watch_loop` (5000 ms
    /// default; overridable in debug/test builds via `HUB_TOKEN_RECONCILE_MS`).
    pub token_reconcile_ms: u64,
    /// `HUB_MAX_FEED_HISTORY`: the startup cap on the posts one feed read,
    /// subscribe or send-with-unread returns (v2.11.0, 256 unless the
    /// operator changes it). The runtime file's `max_feed_history` wins: read
    /// the cap through `crate::feeds::limits::max_feed_history`.
    pub max_feed_history: u32,
}

/// The WebSocket stream's timers (spec section 7.1).
#[derive(Clone, Copy, Debug)]
pub struct StreamTimers {
    /// no hello this long after the 101: closed 4408
    pub hello: std::time::Duration,
    /// the hub pings this often
    pub ping: std::time::Duration,
    /// nothing at all from the client this long: dropped
    pub pong: std::time::Duration,
    /// a welcomed stream with no request this long: closed 4408
    pub idle: std::time::Duration,
    /// writing one answer may take this long
    pub write: std::time::Duration,
}

impl Default for StreamTimers {
    fn default() -> Self {
        let s = std::time::Duration::from_secs;
        StreamTimers { hello: s(10), ping: s(25), pong: s(60), idle: s(120), write: s(30) }
    }
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("hub_name", &self.hub_name)
            .field("port", &self.port)
            .field("bind", &self.bind)
            .field("public", &self.public)
            .field("public_bind", &self.public_bind)
            .field("public_port", &self.public_port)
            .field("public_advertise", &self.public_advertise)
            .field("data_dir", &self.data_dir)
            .field("retention_days", &self.retention_days)
            .field("org_retention_days", &self.org_retention_days)
            .field("max_file_bytes", &self.max_file_bytes)
            .field("runtime_config_file", &self.runtime_config_file)
            .field("database_url", &"*****")
            .field("pool_size", &self.pool_size)
            .field("verbose", &self.verbose)
            .field("import_sqlite", &self.import_sqlite)
            .field("push_allow", &self.push_allow)
            .field("push_contact", &self.push_contact)
            .field("web_origins", &self.web_origins)
            .field("translate_key_file", &self.translate_key_file)
            .field("translate_url", &self.translate_url)
            .field("stream_max", &self.stream_max)
            .field("old_multihub_setting", &self.old_multihub_setting)
            .field("threads_per_pair", &self.threads_per_pair)
            .field("secure", &self.secure)
            .field("max_feed_history", &self.max_feed_history)
            .finish()
    }
}

impl Config {
    pub fn from_env() -> anyhow::Result<Config> {
        Self::from_vars(&std::env::vars().collect())
    }

    /// The same rules as v1's module-level reads (`int(...)`, `.strip()`,
    /// `or default`), applied to an explicit variable map.
    pub fn from_vars(vars: &HashMap<String, String>) -> anyhow::Result<Config> {
        let get = |k: &str| vars.get(k).map(String::as_str);
        let int = |k: &str, default: i128| -> anyhow::Result<i128> {
            match get(k) {
                None => Ok(default),
                Some(v) => py_int(v).ok_or_else(|| anyhow::anyhow!("{k} must be an integer, got {v:?}")),
            }
        };
        let stripped_or = |k: &str, default: &str| -> String {
            let v = py_strip(get(k).unwrap_or("")).to_string();
            if v.is_empty() {
                default.to_string()
            } else {
                v
            }
        };
        let port = int("HUB_PORT", DEFAULT_PORT as i128)?;
        let port = u16::try_from(port).map_err(|_| anyhow::anyhow!("HUB_PORT must be a port number, got {port}"))?;
        let public_port = int("HUB_PUBLIC_PORT", DEFAULT_PUBLIC_PORT as i128)?;
        let public_port =
            u16::try_from(public_port).map_err(|_| anyhow::anyhow!("HUB_PUBLIC_PORT must be a port number, got {public_port}"))?;
        let max_file_bytes = int("HUB_MAX_FILE_BYTES", DEFAULT_MAX_FILE_BYTES as i128)?;
        if max_file_bytes <= 0 {
            anyhow::bail!("HUB_MAX_FILE_BYTES must be a positive integer");
        }
        let clamp_days = |d: i128| d.clamp(-3_000_000, 3_000_000) as i64;
        let data_dir = match get("HUB_DATA") {
            None => PathBuf::from("/data"),
            Some("") => anyhow::bail!("HUB_DATA is set but empty"),
            Some(d) => PathBuf::from(d),
        };
        let database_url = get("HUB_DATABASE_URL").map(str::trim).unwrap_or("").to_string();
        if database_url.is_empty() {
            anyhow::bail!("HUB_DATABASE_URL is required (a PostgreSQL connection string)");
        }
        let pool_size = int("HUB_DB_POOL", 32)?.clamp(2, 1024) as usize;
        // v2.7.0: the operator can raise the 500 threads a pair keeps, not
        // lower it (user 2026-12-03, approved plan section 2.1)
        let threads_per_pair = match get("HUB_THREADS_PER_PAIR").map(py_strip) {
            None | Some("") => crate::threads::DEFAULT_PER_PAIR,
            Some(_) => {
                let n = int("HUB_THREADS_PER_PAIR", crate::threads::DEFAULT_PER_PAIR as i128)?;
                if n < crate::threads::DEFAULT_PER_PAIR as i128 || n > 1_000_000 {
                    anyhow::bail!("HUB_THREADS_PER_PAIR must be a whole number from {} to 1000000, got {n}", crate::threads::DEFAULT_PER_PAIR);
                }
                n as i64
            }
        };
        let flag = |k: &str, default: bool| match get(k).map(|v| py_strip(v).to_ascii_lowercase()) {
            None => default,
            Some(v) if v.is_empty() => default,
            Some(v) => !matches!(v.as_str(), "0" | "false" | "no" | "off"),
        };
        let secure = match get("HUB_SECURE").map(|v| py_strip(v).to_ascii_lowercase()) {
            None => false,
            Some(v) if v.is_empty() || matches!(v.as_str(), "0" | "false") => false,
            Some(v) if matches!(v.as_str(), "1" | "true") => true,
            Some(v) => anyhow::bail!("HUB_SECURE must be 0, 1, false, or true, got {v:?}"),
        };
        let token_reconcile_ms = token_reconcile_ms(get("HUB_TOKEN_RECONCILE_MS"));
        // v2.11.0: a positive whole number; anything else stops the start
        let max_feed_history = match get("HUB_MAX_FEED_HISTORY").map(py_strip) {
            None | Some("") => crate::feeds::limits::DEFAULT_MAX_FEED_HISTORY,
            Some(_) => {
                let n = int("HUB_MAX_FEED_HISTORY", 0)?;
                if n < 1 || n > u32::MAX as i128 {
                    anyhow::bail!("HUB_MAX_FEED_HISTORY must be a positive whole number, got {n}");
                }
                n as u32
            }
        };
        let raw_hub_name = py_strip(get("HUB_NAME").unwrap_or("")).to_string();
        let hub_name_given = !raw_hub_name.is_empty();
        let hub_name_from_computer = get("HUB_NAME_FROM").is_some_and(|v| py_strip(v) == "computer");
        let text = |k: &str| get(k).map(py_strip).filter(|v| !v.is_empty()).map(str::to_string);
        Ok(Config {
            hub_name: if hub_name_given { raw_hub_name } else { hostname() },
            hub_name_given,
            hub_name_from_computer,
            hub_name_explicit: hub_name_given && !hub_name_from_computer,
            hub_slug: text("HUB_SLUG"),
            hub_slug_fallback: text("HUB_SLUG_FALLBACK"),
            restored: crate::restored::parse(get("HUB_RESTORED").unwrap_or(""))?,
            port,
            bind: stripped_or("HUB_BIND", "0.0.0.0"),
            public: !py_strip(get("HUB_PUBLIC").unwrap_or("")).is_empty(),
            public_bind: stripped_or("HUB_PUBLIC_BIND", "0.0.0.0"),
            public_port,
            public_advertise: {
                let a = py_strip(get("HUB_PUBLIC_ADVERTISE").unwrap_or(""));
                if a.len() > 255 || !a.bytes().all(|b| b.is_ascii_graphic()) {
                    anyhow::bail!("HUB_PUBLIC_ADVERTISE must be one address clients can use, such as 100.64.1.2:7378 or https://hub.example.com (no spaces, at most 255 characters)");
                }
                (!a.is_empty()).then(|| a.to_string())
            },
            data_dir,
            retention_days: match get("HUB_RETENTION_DAYS").map(py_strip) {
                None | Some("") => None,
                Some(_) => Some(clamp_days(int("HUB_RETENTION_DAYS", 0)?)),
            },
            org_retention_days: match get("HUB_ORG_RETENTION_DAYS").map(py_strip) {
                None | Some("") => None,
                Some(_) => Some(clamp_days(int("HUB_ORG_RETENTION_DAYS", 0)?)),
            },
            max_file_bytes: u64::try_from(max_file_bytes).unwrap_or(u64::MAX),
            runtime_config_file: get("HUB_RUNTIME_CONFIG_FILE").filter(|v| !v.is_empty()).map(PathBuf::from),
            database_url,
            database_password: get("HUB_DATABASE_PASSWORD").filter(|p| !p.is_empty()).map(str::to_string),
            pool_size,
            verbose: flag("HUB_LOG_VERBOSE", false),
            import_sqlite: flag("HUB_IMPORT_SQLITE", true),
            push_allow: crate::push::parse_allowlist(get("HUB_PUSH_ALLOW").unwrap_or(""))?,
            push_contact: crate::webpush::contact(get("HUB_PUSH_CONTACT").unwrap_or(""))?,
            web_origins: crate::web::from_env(get("HUB_WEB_ORIGINS").unwrap_or(""))?,
            translate_key_file: get("HUB_TRANSLATE_KEY_FILE").filter(|v| !v.is_empty()).map(PathBuf::from),
            translate_url: match get("HUB_TRANSLATE_URL") {
                Some(u) if cfg!(feature = "translate-test") && !u.is_empty() => u.to_string(),
                _ => crate::translate::ANTHROPIC_URL.to_string(),
            },
            stream_max: usize::try_from(int("HUB_STREAM_MAX", 1000)?.clamp(0, 1_000_000)).unwrap_or(1000),
            stream_timers: stream_timers(get("HUB_STREAM_TIMERS_MS")),
            // an older compose file passes an empty value when nothing is set
            old_multihub_setting: get("HUB_MULTIHUB").is_some_and(|v| !py_strip(v).is_empty()),
            threads_per_pair,
            secure,
            token_reconcile_ms,
            max_feed_history,
        })
    }

    #[doc(hidden)]
    pub fn database_url(&self) -> &str {
        &self.database_url
    }

    #[doc(hidden)]
    pub fn database_password(&self) -> Option<&str> {
        self.database_password.as_deref()
    }

    pub fn blob_dir(&self) -> PathBuf {
        self.data_dir.join("blobs")
    }

    /// Resumable uploads in progress (kept across restarts, unlike the
    /// partial files of whole-file uploads in `blobs/`).
    pub fn uploads_dir(&self) -> PathBuf {
        self.data_dir.join("uploads")
    }

    pub fn sqlite_path(&self) -> PathBuf {
        self.data_dir.join("hub.sqlite3")
    }
}

/// The stream's timers: the defaults, or in a test build the five
/// milliseconds `HUB_STREAM_TIMERS_MS=hello,ping,pong,idle,write` give.
fn stream_timers(test_override: Option<&str>) -> StreamTimers {
    #[cfg(feature = "test-clock")]
    if let Some(v) = test_override {
        let ms: Vec<u64> = v.split(',').filter_map(|p| p.trim().parse().ok()).collect();
        if let [hello, ping, pong, idle, write] = ms[..] {
            let m = std::time::Duration::from_millis;
            return StreamTimers { hello: m(hello), ping: m(ping), pong: m(pong), idle: m(idle), write: m(write) };
        }
    }
    let _ = test_override;
    StreamTimers::default()
}

fn token_reconcile_ms(test_override: Option<&str>) -> u64 {
    #[cfg(any(debug_assertions, feature = "test-clock"))]
    if let Some(v) = test_override {
        if let Ok(ms) = v.trim().parse::<u64>() {
            return ms.clamp(50, 60_000);
        }
    }
    let _ = test_override;
    5000
}

/// `socket.gethostname()`: what the operator commands call the hub when `HUB_NAME` is unset.
pub fn hostname() -> String {
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::SystemInformation::{ComputerNamePhysicalDnsHostname, GetComputerNameExW};
        let mut len: u32 = 0;
        // first call reports the size needed
        unsafe { GetComputerNameExW(ComputerNamePhysicalDnsHostname, std::ptr::null_mut(), &mut len) };
        if len > 0 {
            let mut buf = vec![0u16; len as usize];
            if unsafe { GetComputerNameExW(ComputerNamePhysicalDnsHostname, buf.as_mut_ptr(), &mut len) } != 0 {
                return String::from_utf16_lossy(&buf[..len as usize]);
            }
        }
        std::env::var("COMPUTERNAME").unwrap_or_else(|_| "localhost".into())
    }
    #[cfg(unix)]
    {
        let mut buf = [0u8; 256];
        let rc = unsafe { libc::gethostname(buf.as_mut_ptr() as *mut libc::c_char, buf.len()) };
        if rc == 0 {
            let end = buf.iter().position(|b| *b == 0).unwrap_or(buf.len());
            return String::from_utf8_lossy(&buf[..end]).into_owned();
        }
        "localhost".into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vars(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        let mut m: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        m.entry("HUB_DATABASE_URL".into()).or_insert_with(|| "postgres://x@localhost/y".into());
        m
    }

    #[test]
    fn defaults() {
        let c = Config::from_vars(&vars(&[])).unwrap();
        assert_eq!(c.port, 7370);
        assert_eq!(c.bind, "0.0.0.0");
        assert!(!c.public);
        assert_eq!(c.public_port, 7371);
        assert_eq!(c.data_dir, PathBuf::from("/data"));
        assert_eq!(c.retention_days, None, "v2 keeps mail until it is deleted (G4)");
        assert_eq!(c.org_retention_days, None, "v2 lists an address until it leaves (G9)");
        assert_eq!(c.max_file_bytes, 1024 * 1024 * 1024);
        assert!(c.runtime_config_file.is_none());
        assert!(!c.hub_name.is_empty());
        assert_eq!(c.threads_per_pair, 500, "v2.7.0: threads kept per pair");
        assert!(!c.secure, "v2.10.0: secure hubs are off by default");
        assert_eq!(c.token_reconcile_ms, 5000);
    }

    #[test]
    fn secure_flag_is_strict() {
        for off in ["", " ", "0", "false", "FALSE"] {
            assert!(!Config::from_vars(&vars(&[("HUB_SECURE", off)])).unwrap().secure, "{off:?}");
        }
        for on in ["1", "true", "TRUE", " 1 "] {
            assert!(Config::from_vars(&vars(&[("HUB_SECURE", on)])).unwrap().secure, "{on:?}");
        }
        for bad in ["yes", "no", "on", "off", "2", "maybe"] {
            assert!(Config::from_vars(&vars(&[("HUB_SECURE", bad)])).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn the_thread_limit_is_raised_never_lowered() {
        assert_eq!(Config::from_vars(&vars(&[("HUB_THREADS_PER_PAIR", " 2000 ")])).unwrap().threads_per_pair, 2000);
        assert_eq!(Config::from_vars(&vars(&[("HUB_THREADS_PER_PAIR", "500")])).unwrap().threads_per_pair, 500);
        assert_eq!(Config::from_vars(&vars(&[("HUB_THREADS_PER_PAIR", "  ")])).unwrap().threads_per_pair, 500);
        for bad in ["499", "0", "-1", "many", "1000001"] {
            assert!(Config::from_vars(&vars(&[("HUB_THREADS_PER_PAIR", bad)])).is_err(), "{bad}");
        }
    }

    #[test]
    fn overrides_and_refusals() {
        let c = Config::from_vars(&vars(&[("HUB_MAX_FILE_BYTES", "12345"), ("HUB_NAME", "  office "), ("HUB_PUBLIC", " 1 "), ("HUB_BIND", " ")]))
            .unwrap();
        assert_eq!(c.max_file_bytes, 12345);
        assert_eq!(c.hub_name, "office");
        assert!(c.public);
        assert_eq!(c.bind, "0.0.0.0");
        assert_eq!(c.public_advertise, None);
        let a = Config::from_vars(&vars(&[("HUB_PUBLIC_ADVERTISE", " 100.64.1.2:7378 ")])).unwrap();
        assert_eq!(a.public_advertise.as_deref(), Some("100.64.1.2:7378"));
        assert_eq!(Config::from_vars(&vars(&[("HUB_PUBLIC_ADVERTISE", "  ")])).unwrap().public_advertise, None);
        assert!(Config::from_vars(&vars(&[("HUB_PUBLIC_ADVERTISE", "two words")])).is_err());
        assert!(Config::from_vars(&vars(&[("HUB_PUBLIC_ADVERTISE", &"h".repeat(256))])).is_err());
        assert!(Config::from_vars(&vars(&[("HUB_MAX_FILE_BYTES", "0")])).is_err());
        assert!(Config::from_vars(&vars(&[("HUB_MAX_FILE_BYTES", "-1")])).is_err());
        assert!(Config::from_vars(&vars(&[("HUB_RETENTION_DAYS", "abc")])).is_err());
        assert_eq!(Config::from_vars(&vars(&[("HUB_RETENTION_DAYS", " 30 ")])).unwrap().retention_days, Some(30));
        assert_eq!(Config::from_vars(&vars(&[("HUB_RETENTION_DAYS", "  ")])).unwrap().retention_days, None);
        let mut no_db = vars(&[]);
        no_db.remove("HUB_DATABASE_URL");
        assert!(Config::from_vars(&no_db).is_err());
        assert!(!format!("{:?}", Config::from_vars(&vars(&[("HUB_DATABASE_URL", "postgres://u:hunter2@h/d")])).unwrap())
            .contains("hunter2"));
    }
}
