//! Attachment bytes on disk (`<HUB_DATA>/blobs/<id>`, the v1 layout, so an
//! existing data folder's files are used in place) and the upload limit.

use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::config::Config;

/// `db.blob_path`: ids are server-minted hex; anything else is reduced to
/// its alphanumerics. v1 joined an id that reduced to nothing onto the
/// directory itself (a recorded gap); here that id has no path at all.
pub fn blob_path(dir: &Path, id: &str) -> Option<PathBuf> {
    let safe: String = id.chars().filter(|c| c.is_alphanumeric()).collect();
    (!safe.is_empty()).then(|| dir.join(safe))
}

/// Why the limit could not be read: v1 answered 503 rather than silently
/// widening it.
#[derive(Debug)]
pub struct InvalidLimit;

/// The current upload limit: the embedding host's runtime file when it is
/// configured and present, the startup default otherwise. Read once per
/// upload (and per /healthz), so a change never alters an upload already in
/// flight.
#[tracing::instrument(level = "debug", skip_all, ret(level = "debug"))]
pub fn attachment_limit(cfg: &Config) -> Result<u64, InvalidLimit> {
    let Some(path) = &cfg.runtime_config_file else { return Ok(cfg.max_file_bytes) };
    let text = match std::fs::read(path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(cfg.max_file_bytes),
        Err(_) => return Err(InvalidLimit),
    };
    let v: Value = serde_json::from_slice(&text).map_err(|_| InvalidLimit)?;
    let Value::Object(obj) = &v else { return Err(InvalidLimit) };
    // `type(limit) is int and limit > 0`: a JSON integer, not 1e3, not true;
    // omitted key falls back to cfg.max_file_bytes so runtime files setting
    // only `secure` or `web_origins` stay valid.
    match obj.get("max_attachment_bytes") {
        None => Ok(cfg.max_file_bytes),
        Some(Value::Number(n)) if !n.is_f64() => match n.as_u64() {
            Some(l) if l > 0 => Ok(l),
            _ => Err(InvalidLimit),
        },
        _ => Err(InvalidLimit),
    }
}

/// Remove partial uploads a killed hub left behind (no upload can be in
/// flight before the listeners open).
pub fn clean_partials(dir: &Path) -> usize {
    let Ok(rd) = std::fs::read_dir(dir) else { return 0 };
    let mut n = 0;
    for e in rd.flatten() {
        let p = e.path();
        if p.extension().map(|x| x == "part").unwrap_or(false) && std::fs::remove_file(&p).is_ok() {
            n += 1;
        }
    }
    n
}

/// Deletes an upload's files unless it was committed (also on cancellation:
/// a client that hangs up mid-upload leaves nothing behind).
pub struct UploadFiles {
    pub partial: PathBuf,
    pub final_path: PathBuf,
    pub committed: bool,
}

impl Drop for UploadFiles {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.partial);
        if !self.committed {
            let _ = std::fs::remove_file(&self.final_path);
        }
    }
}

/// What the file system says of a file. `changed` is the time it keeps for
/// itself (ctime, NTFS ChangeTime): it moves on any write, rename or
/// back-dating, which `modified` alone would miss.
#[derive(Clone, PartialEq, Eq, Debug)]
struct Stamp {
    len: u64,
    modified: std::time::SystemTime,
    changed: std::time::SystemTime,
}

fn stamp(path: &Path) -> std::io::Result<Stamp> {
    use std::time::{Duration, UNIX_EPOCH};
    let file = std::fs::File::open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    #[cfg(unix)]
    let changed = {
        use std::os::unix::fs::MetadataExt;
        UNIX_EPOCH + Duration::new(meta.ctime().max(0) as u64, meta.ctime_nsec().clamp(0, 999_999_999) as u32)
    };
    #[cfg(windows)]
    let changed = {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{FileBasicInfo, GetFileInformationByHandleEx, FILE_BASIC_INFO};
        // 100 ns since 1601
        const EPOCH: i64 = 116_444_736_000_000_000;
        let mut info: FILE_BASIC_INFO = unsafe { std::mem::zeroed() };
        // SAFETY: an open file's handle, and a buffer of the size named
        let ok = unsafe {
            GetFileInformationByHandleEx(file.as_raw_handle(), FileBasicInfo, (&raw mut info).cast(), std::mem::size_of::<FILE_BASIC_INFO>() as u32)
        };
        if ok == 0 {
            return Err(std::io::Error::last_os_error());
        }
        UNIX_EPOCH + Duration::from_nanos((info.ChangeTime - EPOCH).max(0) as u64 * 100)
    };
    Ok(Stamp { len: meta.len(), modified: meta.modified()?, changed })
}

/// The SHA-256 of files read lately, so a repeated send doesn't read a large
/// file again. An entry counts only while the file's stamp is the same, for an
/// hour at most, in this process. Damage a file system never notices shows at
/// the next read, and to the recipient, who checks the bytes.
#[derive(Default)]
pub struct Checked {
    seen: std::sync::Mutex<std::collections::HashMap<String, (Stamp, String, std::time::Instant)>>,
    #[cfg(test)]
    reads: std::sync::atomic::AtomicUsize,
}

impl Checked {
    const KEEP: std::time::Duration = std::time::Duration::from_secs(3600);
    const MOST: usize = 4096;
    /// A file touched less than this before its check may change again within
    /// the same tick of the file system's clock: not remembered.
    const SETTLED: std::time::Duration = std::time::Duration::from_secs(2);

    /// None when the file isn't there, can't be read, or changed meanwhile.
    pub async fn sha256(&self, id: &str, path: &Path) -> anyhow::Result<Option<String>> {
        let look = || {
            let path = path.to_path_buf();
            async move { tokio::task::spawn_blocking(move || stamp(&path).ok()).await }
        };
        let began = std::time::SystemTime::now();
        let Some(before) = look().await? else { return Ok(None) };
        let known = {
            let seen = self.seen.lock().unwrap_or_else(|p| p.into_inner());
            seen.get(id).filter(|(s, _, at)| *s == before && at.elapsed() < Self::KEEP).map(|(_, hash, _)| hash.clone())
        };
        if known.is_some() {
            return Ok(known);
        }
        #[cfg(test)]
        self.reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let Ok(hash) = crate::api::transfers::sha256_file(path).await else { return Ok(None) };
        if look().await?.as_ref() != Some(&before) {
            return Ok(None);
        }
        let settled = began.duration_since(before.modified.max(before.changed)).is_ok_and(|age| age >= Self::SETTLED);
        let mut seen = self.seen.lock().unwrap_or_else(|p| p.into_inner());
        seen.remove(id);
        if settled {
            if seen.len() >= Self::MOST {
                seen.retain(|_, (_, _, at)| at.elapsed() < Self::KEEP);
                if seen.len() >= Self::MOST {
                    seen.clear();
                }
            }
            seen.insert(id.to_owned(), (before, hash.clone(), std::time::Instant::now()));
        }
        Ok(Some(hash))
    }
}

#[cfg(test)]
mod checked_tests {
    use super::*;
    use std::time::{Duration, SystemTime};

    #[tokio::test]
    async fn a_file_is_read_again_only_if_it_could_have_changed() {
        let dir = std::env::temp_dir().join(format!("orgtree-hub-checked-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("f");
        std::fs::write(&path, b"aaaa").unwrap();
        let c = Checked::default();
        let reads = || c.reads.load(std::sync::atomic::Ordering::Relaxed);
        let good = c.sha256("f", &path).await.unwrap().unwrap();
        // just written: checked, not yet remembered
        assert_eq!(c.sha256("f", &path).await.unwrap().as_ref(), Some(&good));
        assert_eq!(reads(), 2);
        tokio::time::sleep(Duration::from_millis(2200)).await;
        for _ in 0..3 {
            assert_eq!(c.sha256("f", &path).await.unwrap().as_ref(), Some(&good));
        }
        assert_eq!(reads(), 3, "read once, then remembered");

        // other bytes, same size, the date put back: in place, then as another file
        let date = std::fs::metadata(&path).unwrap().modified().unwrap();
        let back = |p: &Path| std::fs::File::options().write(true).open(p).unwrap().set_modified(date).unwrap();
        std::fs::write(&path, b"bbbb").unwrap();
        back(&path);
        assert_ne!(c.sha256("f", &path).await.unwrap(), Some(good.clone()));
        std::fs::write(&path, b"aaaa").unwrap();
        tokio::time::sleep(Duration::from_millis(2200)).await;
        assert_eq!(c.sha256("f", &path).await.unwrap().as_ref(), Some(&good));
        let date = std::fs::metadata(&path).unwrap().modified().unwrap();
        let other = dir.join("g");
        std::fs::write(&other, b"cccc").unwrap();
        std::fs::File::options().write(true).open(&other).unwrap().set_modified(date).unwrap();
        std::fs::rename(&other, &path).unwrap();
        assert_ne!(c.sha256("f", &path).await.unwrap(), Some(good.clone()));

        // a date in the future is never old enough to trust
        back(&path);
        std::fs::File::options().write(true).open(&path).unwrap().set_modified(SystemTime::now() + Duration::from_secs(600)).unwrap();
        let n = reads();
        c.sha256("f", &path).await.unwrap();
        c.sha256("f", &path).await.unwrap();
        assert_eq!(reads(), n + 2);
        std::fs::remove_file(&path).unwrap();
        assert_eq!(c.sha256("f", &path).await.unwrap(), None);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blob_path_stays_inside() {
        let dir = Path::new("/data/blobs");
        for evil in ["../../etc/passwd", "..\\..\\win.ini", "a/b", "%2e%2e", "....//....//x"] {
            let p = blob_path(dir, evil).unwrap();
            assert_eq!(p.parent(), Some(dir), "{evil}");
        }
        for empty in ["..", "///", "%%%", "-", "."] {
            assert!(blob_path(dir, empty).is_none(), "{empty}");
        }
    }
}
