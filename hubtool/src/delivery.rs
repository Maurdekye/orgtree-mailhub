use super::*;
use futures_util::{stream::FuturesUnordered, StreamExt};

#[derive(Default)]
pub struct Stream {
    cursor: String,
    retry: Vec<V>,
}
fn line(m: &V, via: Option<&str>) -> String {
    let mut out = format!("[hub mail from {}", s(m, "from"));
    if !s(m, "thread").is_empty() {
        out += &format!(" in thread {}", s(m, "thread"))
    }
    out += &format!(" at {}", s(m, "received_at"));
    if let Some(h) = via {
        out += &format!(" via {h}")
    }
    out += "] ";
    out += &s(m, "body").replace('\n', "\n  ");
    let files = list(m, "attachments");
    if !files.is_empty() {
        out += "\n  [attached: ";
        out += &files
            .iter()
            .map(|a| format!("{} (id {})", s(a, "name"), s(a, "id")))
            .collect::<Vec<_>>()
            .join(", ");
        out += " — download: hubtool fetch <your-name> <id> [dir], or the hub_fetch tool]";
    }
    out
}
#[cfg(windows)]
fn alive(pid: u32) -> bool {
    use windows_sys::Win32::{
        Foundation::{CloseHandle, STILL_ACTIVE},
        System::Threading::{GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION},
    };
    // OpenProcess can succeed after exit while a parent holds a handle.
    // SAFETY: the query writes to a valid u32 and we close our handle once.
    unsafe {
        let handle = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
        if handle.is_null() {
            return false;
        }
        let mut code = 0;
        let running = GetExitCodeProcess(handle, &mut code) != 0 && code == STILL_ACTIVE as u32;
        CloseHandle(handle);
        running
    }
}
#[cfg(unix)]
fn alive(pid: u32) -> bool {
    if pid == 0 || pid > i32::MAX as u32 {
        return false;
    }
    // SAFETY: signal zero only queries existence and permission.
    if unsafe { libc::kill(pid as i32, 0) } != 0 {
        return io::Error::last_os_error().kind() == io::ErrorKind::PermissionDenied;
    }
    // A zombie still has a PID. Linux stat's state follows the last ')' of
    // the command name. Keep the existence check if procfs is unavailable.
    #[cfg(target_os = "linux")]
    if let Ok(stat) = fs::read(format!("/proc/{pid}/stat")) {
        if let Some(end) = stat.iter().rposition(|&b| b == b')') {
            return !matches!(stat.get(end + 2), Some(b'Z' | b'X' | b'x'));
        }
    }
    true
}

enum Marker {
    Held(fs::File),
    Busy(u32),
}

fn claim_marker(path: &std::path::Path) -> io::Result<Marker> {
    let mut options = fs::OpenOptions::new();
    options.create(true).read(true).write(true).truncate(false);
    #[cfg(windows)]
    {
        // Windows byte-range locks also block the legacy Python PID reader.
        // Allow other readers while keeping writers out for this handle's lifetime.
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_SHARE_READ: u32 = 1;
        options.share_mode(FILE_SHARE_READ);
    }
    let holder =
        || -> io::Result<u32> { Ok(fs::read_to_string(path)?.trim().parse().unwrap_or(0)) };
    let mut lock = match options.open(path) {
        Ok(file) => file,
        #[cfg(windows)]
        Err(e)
            if e.raw_os_error()
                == Some(windows_sys::Win32::Foundation::ERROR_SHARING_VIOLATION as i32) =>
        {
            return Ok(Marker::Busy(holder()?))
        }
        Err(e) => return Err(e),
    };
    #[cfg(not(windows))]
    match lock.try_lock() {
        Ok(()) => {}
        Err(fs::TryLockError::WouldBlock) => return Ok(Marker::Busy(holder()?)),
        Err(fs::TryLockError::Error(e)) => return Err(e),
    }
    // A legacy listener closes the file immediately after writing its PID.
    let pid = holder()?;
    if pid > 0 && pid != std::process::id() && alive(pid) {
        return Ok(Marker::Busy(pid));
    }
    lock.set_len(0)?;
    write!(lock, "{}", std::process::id())?;
    lock.flush()?;

    Ok(Marker::Held(lock))
}

#[test]
fn marker_is_readable_by_legacy_listener_and_excludes_second_writer() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("bot.json.listening");
    let Marker::Held(_guard) = claim_marker(&path).unwrap() else {
        panic!("expected to own a new marker");
    };
    let me = std::process::id();
    assert_eq!(fs::read_to_string(&path).unwrap(), me.to_string());
    assert!(matches!(claim_marker(&path).unwrap(), Marker::Busy(pid) if pid == me));
}

#[cfg(any(windows, target_os = "linux"))]
#[test]
fn exited_listener_does_not_block_marker_takeover() {
    use std::process::{Command, Stdio};

    assert!(alive(std::process::id()));
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("bot.json.listening");
    // A legacy listener writes its PID and immediately closes the marker.
    // Run only test discovery in the child, with no network or user state.
    let mut child = Command::new(env::current_exe().unwrap())
        .arg("--list")
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let pid = child.id();
    fs::write(&path, pid.to_string()).unwrap();
    #[cfg(windows)]
    {
        // Keep the process handle open even after the child exits.
        assert!(child.wait().unwrap().success());
        assert!(matches!(claim_marker(&path).unwrap(), Marker::Held(_)));
        drop(child);
    }
    #[cfg(target_os = "linux")]
    {
        // Observe the exit without reaping the zombie until after the check.
        let mut info = std::mem::MaybeUninit::uninit();
        // SAFETY: waitid writes to valid siginfo_t storage for our own child.
        let rc = unsafe {
            libc::waitid(
                libc::P_PID,
                pid,
                info.as_mut_ptr(),
                libc::WEXITED | libc::WNOWAIT,
            )
        };
        let result = claim_marker(&path);
        assert!(child.wait().unwrap().success());
        assert_eq!(rc, 0);
        assert!(matches!(result.unwrap(), Marker::Held(_)));
    }
}

impl App {
    async fn poll(
        &self,
        p: &Profile,
        h: &str,
        wait: f64,
        stream: &mut Stream,
    ) -> Result<V, Failure> {
        let start = Instant::now();
        let mut left = wait;
        let mut ask = true;
        loop {
            let body = if ask {
                json!({"threads":{(p.id.slug()):stream.cursor}})
            } else {
                json!({})
            };
            let path = format!("/api/poll?wait={left}");
            let out = match self
                .request(
                    p,
                    h,
                    &path,
                    Some(&body),
                    Duration::from_secs_f64(left + 10.),
                )
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    if ask && e.status == 422 {
                        stream.cursor.clear()
                    }
                    return Err(e);
                }
            };
            let mine = &out["threads"][p.id.slug()];
            if !ask || !mine.is_object() {
                return Ok(out);
            }
            let next = mine["cursor"].as_str();
            ask = next.is_some_and(|v| v != stream.cursor);
            if ask {
                stream.cursor = s(mine, "cursor").into()
            }
            left = ((wait - start.elapsed().as_secs_f64()) * 1000.).round() / 1000.;
            if left <= 0.
                || !list(&out, "messages").is_empty()
                || (list(mine, "changes").is_empty()
                    && mine["more"] != true
                    && mine["reset"] != true)
            {
                return Ok(out);
            }
        }
    }
    async fn deliver(
        &self,
        p: &Profile,
        h: &str,
        wait: f64,
        listen: bool,
        many: bool,
        stream: &mut Stream,
    ) -> Result<Vec<V>, Failure> {
        let batch = self.poll(p, h, wait, stream).await?;
        let msgs = list(&batch, "messages");
        let seen = self.store.strings(
            "SELECT id FROM seen_ids WHERE name=? AND hub=?",
            [&p.name, h],
        )?;
        let fresh: Vec<_> = msgs
            .iter()
            .filter(|m| !seen.iter().any(|id| m["id"] == *id))
            .cloned()
            .collect();
        // Flush the complete batch before marking, acknowledging or receipting it.
        if listen {
            let mut out = io::stdout().lock();
            for m in &fresh {
                writeln!(out, "{}", line(m, many.then_some(h))).map_err(anyhow::Error::from)?
            }
            out.flush().map_err(anyhow::Error::from)?;
        }
        self.store.seen(&p.name, h, &fresh)?;
        let ids: Vec<_> = msgs.iter().map(|m| s(m, "id")).collect();
        if !ids.is_empty() {
            let _ = self.client(p, h)?.ack(&ids).await;
        }
        for m in &fresh {
            if !s(m, "id").is_empty() {
                stream
                    .retry
                    .push(json!({"id":m["id"],"state":if listen{"delivered"}else{"read"}}))
            }
        }
        if !stream.retry.is_empty() {
            if self
                .post(p, h, "/api/receipts", &json!({"receipts":stream.retry}))
                .await
                .is_ok()
            {
                stream.retry.clear()
            } else {
                stream.retry.drain(..stream.retry.len().saturating_sub(200));
            }
        }
        Ok(fresh)
    }
    pub async fn read(&self, p: &Profile, wait: f64) -> V {
        let per = if wait == 0. {
            0.
        } else {
            (wait / p.hubs.len() as f64).max(1.)
        };
        let mut rows = vec![];
        for h in &p.hubs {
            let key = (p.id.slug().to_owned(), h.clone());
            let mut stream = self.streams.borrow_mut().remove(&key).unwrap_or_default();
            let result = self.deliver(p, h, per, false, p.many(), &mut stream).await;
            self.streams.borrow_mut().insert(key, stream);
            if let Ok(fresh) = result {
                for m in fresh {
                    let mut row =
                        json!({"from":m["from"],"body":m["body"],"received_at":m["received_at"]});
                    if !s(&m, "thread").is_empty() {
                        row["thread"] = m["thread"].clone()
                    }
                    rows.push(p.tag(row, "hub", h));
                }
            }
            if wait > 0. && !rows.is_empty() {
                break;
            }
        }
        json!({"messages":rows})
    }
    async fn pump(&self, p: &Profile, h: String) -> String {
        let mut stream = Stream::default();
        let mut registered = false;
        let mut last = String::new();
        while let Ok(hubs) = self.store.hubs(&p.name) {
            if !hubs.contains(&h) {
                break;
            }
            let result = async {
                if !registered {
                    self.clients
                        .borrow_mut()
                        .remove(&(p.id.slug().into(), h.clone()));
                    self.join(p, &h).await?;
                    registered = true;
                    last.clear();
                }
                self.deliver(p, &h, 25., true, hubs.len() > 1, &mut stream)
                    .await
            }
            .await;
            if let Err(e) = result {
                registered = false;
                let code = s(&e.body, "code");
                let secure = e.status == 403 && code.starts_with("hub_token_");
                if secure && code != last {
                    eprintln!(
                        "[hubtool] {h}: {e} ({code}) — run: hubtool set-token {} {h} --token-stdin",
                        p.name
                    );
                    last = code.into();
                }
                tokio::time::sleep(Duration::from_secs(if secure { 60 } else { 5 })).await;
            }
        }
        h
    }
    pub async fn listen(&self, p: &Profile) -> Result<u8> {
        let path = self.store.dir.join(format!("{}.json.listening", p.name));
        let _guard = match claim_marker(&path)? {
            Marker::Held(file) => file,
            Marker::Busy(pid) => {
                println!("another live listener (pid {pid}) already listens as {} — two listeners on one name split the mailbox at random. If that session is yours and dead, delete {}",p.id.slug(),path.display());
                return Ok(0);
            }
        };
        println!("listening as {} on {} …", p.id.slug(), p.hubs.join(", "));
        io::stdout().flush()?;
        let mut pumps = FuturesUnordered::new();
        let mut running = HashSet::new();
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        loop {
            tokio::select! {
                _=tick.tick()=>for h in self.store.hubs(&p.name)?{if running.insert(h.clone()){pumps.push(self.pump(p,h))}},
                Some(h)=pumps.next(),if !pumps.is_empty()=>{running.remove(&h);}
            }
        }
    }
}
#[test]
fn listener_format() {
    let m = json!({"from":"peer","received_at":"now","body":"✓\nnext","thread_id":"opaque"});
    assert_eq!(line(&m, None), "[hub mail from peer at now] ✓\n  next");
    let m = json!({"from":"peer","received_at":"now","body":"text","thread":"topic"});
    assert_eq!(
        line(&m, Some("local")),
        "[hub mail from peer in thread topic at now via local] text"
    );
}
