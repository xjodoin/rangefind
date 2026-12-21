//! HTTP and offline graph/index reads. Restrict an index to its own origin
//! or filesystem subtree. A remote manifest must never open local files.
//!
//! Optionally caches immutable, content-addressed remote reads (pack ranges and
//! hashed `.bin.gz` / `.pack` / `.bin` objects) on disk with atomic writes,
//! oldest-mtime eviction, and fail-open behavior. Mutable manifests are never
//! cached.
use reqwest::{
    blocking::Client,
    header::{ACCEPT_ENCODING, CONTENT_RANGE, RANGE},
    StatusCode, Url,
};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime},
};

const MAX_BYTES: u64 = 64 * 1024 * 1024;
pub const DEFAULT_DISK_CACHE_BUDGET_BYTES: u64 = 32 * 1024 * 1024;
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn message(e: impl std::fmt::Display) -> String {
    e.to_string()
}

fn has_content_hash_segment(file_name: &str) -> bool {
    file_name.split('.').any(|seg| {
        seg.len() >= 16 && seg.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    })
}

/// Only cache immutable content-addressed objects (pack ranges, hashed
/// `.bin.gz` / `.pack` / `.bin` objects). Never cache mutable manifests.
fn is_immutable_cacheable(url: &Url, range: Option<(u64, u64)>) -> bool {
    let path = url.path();
    let file_name = path.rsplit('/').next().unwrap_or("").to_ascii_lowercase();
    if file_name.is_empty()
        || file_name.starts_with("manifest")
        || file_name.ends_with(".json")
        || file_name.ends_with(".json.gz")
    {
        return false;
    }
    if path.contains("/packs/") || file_name.ends_with(".bin.gz") || file_name.ends_with(".pack") {
        return true;
    }
    range.is_some() && file_name.ends_with(".bin") && has_content_hash_segment(&file_name)
}

#[derive(Clone)]
struct DiskCache {
    dir: PathBuf,
    budget_bytes: u64,
    write_lock: Arc<Mutex<()>>,
}

impl DiskCache {
    fn new(dir: impl AsRef<Path>, budget_bytes: u64) -> Self {
        Self {
            dir: dir.as_ref().to_path_buf(),
            budget_bytes,
            write_lock: Arc::new(Mutex::new(())),
        }
    }

    fn key_path(&self, url: &Url, range: Option<(u64, u64)>) -> PathBuf {
        let mut hasher = Sha256::new();
        hasher.update(url.origin().ascii_serialization().as_bytes());
        hasher.update([0u8]);
        hasher.update(url.path().as_bytes());
        hasher.update([0u8]);
        match range {
            Some((offset, len)) => {
                hasher.update([1u8]);
                hasher.update(offset.to_be_bytes());
                hasher.update(len.to_be_bytes());
            }
            None => {
                hasher.update([0u8]);
            }
        }
        let name = format!("{}.bin", hex::encode(hasher.finalize()));
        self.dir.join(name)
    }

    fn get(&self, url: &Url, range: Option<(u64, u64)>) -> Option<Vec<u8>> {
        let path = self.key_path(url, range);
        let bytes = fs::read(&path).ok()?;
        let expected_len = range.map(|(_, len)| len);
        let valid = match expected_len {
            Some(len) => bytes.len() as u64 == len,
            None => !bytes.is_empty() && bytes.len() as u64 <= MAX_BYTES,
        };
        if valid {
            Some(bytes)
        } else {
            let _ = fs::remove_file(&path);
            None
        }
    }

    fn put(&self, url: &Url, range: Option<(u64, u64)>, bytes: &[u8]) {
        if self.budget_bytes == 0 || bytes.is_empty() || bytes.len() as u64 > self.budget_bytes {
            return;
        }
        let Ok(_guard) = self.write_lock.lock() else {
            return;
        };
        if fs::create_dir_all(&self.dir).is_err() {
            return;
        }
        let target = self.key_path(url, range);
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp = self.dir.join(format!(
            "{}.{}.{}.tmp",
            target
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("entry"),
            std::process::id(),
            seq
        ));
        let written = (|| -> std::io::Result<()> {
            let mut file = File::create(&tmp)?;
            file.write_all(bytes)?;
            file.flush()?;
            drop(file);
            fs::rename(&tmp, &target)?;
            Ok(())
        })();
        if written.is_err() {
            let _ = fs::remove_file(&tmp);
            return;
        }
        self.evict_if_over_budget(&target);
    }

    fn evict_if_over_budget(&self, keep: &Path) {
        let Ok(entries) = fs::read_dir(&self.dir) else {
            return;
        };
        let mut total = 0u64;
        let mut files: Vec<(PathBuf, u64, SystemTime)> = Vec::new();
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("bin") {
                continue;
            }
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            if !meta.is_file() {
                continue;
            }
            let size = meta.len();
            let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            total = total.saturating_add(size);
            files.push((path, size, modified));
        }
        if total <= self.budget_bytes {
            return;
        }
        files.sort_by_key(|(_, _, modified)| *modified);
        for (path, size, _) in &files {
            if total <= self.budget_bytes {
                break;
            }
            if path == keep {
                continue;
            }
            if fs::remove_file(path).is_ok() {
                total = total.saturating_sub(*size);
            }
        }
        if total > self.budget_bytes {
            let _ = fs::remove_file(keep);
        }
    }
}

#[derive(Clone)]
pub struct Source {
    pub base: Url,
    client: Option<Client>,
    disk_cache: Option<DiskCache>,
}
impl Source {
    pub fn new(base: &str) -> Result<Self, String> {
        let mut url = if Path::new(base).is_absolute() {
            Url::from_directory_path(base).map_err(|_| "Invalid directory")?
        } else {
            Url::parse(base).map_err(message)?
        };
        if !url.path().ends_with('/') {
            url.path_segments_mut()
                .map_err(|_| "Invalid path")?
                .push("");
        }
        let client = match url.scheme() {
            "file" => {
                let path = url
                    .to_file_path()
                    .map_err(|_| "Invalid local path")?
                    .canonicalize()
                    .map_err(message)?;
                if !path.is_dir() {
                    return Err("Expected an index directory".into());
                }
                url = Url::from_directory_path(path).map_err(|_| "Invalid directory")?;
                None
            }
            "http" | "https" => Some(
                Client::builder()
                    .connect_timeout(Duration::from_secs(5))
                    .timeout(Duration::from_secs(15))
                    .redirect(reqwest::redirect::Policy::none())
                    .pool_max_idle_per_host(6)
                    .build()
                    .map_err(message)?,
            ),
            _ => return Err("Expected an HTTP(S) URL or an absolute path".into()),
        };
        Ok(Self {
            base: url,
            client,
            disk_cache: None,
        })
    }

    /// Attach a bounded persistent disk cache for immutable content-addressed
    /// remote reads. Mutable manifests are never cached, and disk I/O failures
    /// always fail open.
    pub fn with_disk_cache(mut self, dir: impl AsRef<Path>, budget_bytes: u64) -> Self {
        if self.client.is_some() && !dir.as_ref().as_os_str().is_empty() {
            self.disk_cache = Some(DiskCache::new(dir, budget_bytes));
        }
        self
    }

    pub fn read(&self, path: &str, range: Option<(u64, u64)>) -> Result<Vec<u8>, String> {
        let url = self.base.join(path).map_err(message)?;
        let limit = range.map_or(MAX_BYTES, |(_, len)| len);
        if limit > MAX_BYTES || limit == 0 {
            return Err("Invalid read length".into());
        }
        let mut bytes = Vec::new();
        if let Some(client) = &self.client {
            if url.origin() != self.base.origin() {
                return Err("Index URL changed origin".into());
            }
            let cacheable = self.disk_cache.is_some() && is_immutable_cacheable(&url, range);
            if cacheable {
                if let Some(cached) = self.disk_cache.as_ref().and_then(|c| c.get(&url, range)) {
                    return Ok(cached);
                }
            }
            let mut req = client.get(url.clone());
            let expected = if let Some((offset, len)) = range {
                let end = offset.checked_add(len - 1).ok_or("Invalid offset")?;
                let span = format!("{offset}-{end}");
                req = req
                    .header(RANGE, format!("bytes={span}"))
                    .header(ACCEPT_ENCODING, "identity");
                Some(format!("bytes {span}/"))
            } else {
                None
            };
            let res = req.send().map_err(|e| e.without_url().to_string())?;
            if res.status() == StatusCode::NOT_FOUND {
                return Err("missing".into());
            }
            if let Some(prefix) = expected {
                if res.status() != StatusCode::PARTIAL_CONTENT
                    || !res
                        .headers()
                        .get(CONTENT_RANGE)
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|s| s.starts_with(&prefix))
                {
                    return Err(format!("Invalid Range response ({})", res.status()));
                }
            } else if res.status() != StatusCode::OK {
                return Err(format!("HTTP {}", res.status()));
            }
            // Keep validated small pack reads inside the shared range cache.
            // Geometric growth can round a 1.1 MiB read up to the entire
            // 2 MiB cache before metadata. Allow one byte for the size check.
            if range.is_some() && limit <= 2 * 1024 * 1024 && res.content_length() == Some(limit) {
                bytes.reserve_exact(limit as usize + 1);
            }
            res.take(limit + 1)
                .read_to_end(&mut bytes)
                .map_err(message)?;
            if bytes.len() as u64 > limit || range.is_some() && bytes.len() as u64 != limit {
                return Err("Unexpected read size".into());
            }
            if cacheable {
                if let Some(cache) = &self.disk_cache {
                    cache.put(&url, range, &bytes);
                }
            }
            return Ok(bytes);
        } else {
            let file = url
                .to_file_path()
                .map_err(|_| "Invalid local path")?
                .canonicalize()
                .map_err(|e| {
                    if e.kind() == std::io::ErrorKind::NotFound {
                        "missing".to_owned()
                    } else {
                        message(e)
                    }
                })?;
            if !file.starts_with(self.base.to_file_path().map_err(|_| "Invalid directory")?)
                || !file.is_file()
            {
                return Err("Invalid index file".into());
            }
            let mut input = File::open(file).map_err(message)?;
            if let Some((offset, _)) = range {
                input.seek(SeekFrom::Start(offset)).map_err(message)?;
            }
            input
                .take(if range.is_some() { limit } else { limit + 1 })
                .read_to_end(&mut bytes)
                .map_err(message)?;
        }
        if bytes.len() as u64 > limit || range.is_some() && bytes.len() as u64 != limit {
            return Err("Unexpected read size".into());
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::io::{BufRead, BufReader};
    use std::net::TcpListener;
    use std::thread;

    fn start_mock_server(
        files: HashMap<String, Vec<u8>>,
    ) -> (String, Arc<Mutex<HashMap<String, usize>>>, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let counts: Arc<Mutex<HashMap<String, usize>>> = Arc::new(Mutex::new(HashMap::new()));
        let counts_bg = counts.clone();
        let handle = thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut request_line = String::new();
                if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
                    continue;
                }
                let path = request_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("/")
                    .to_string();
                let mut range_header: Option<String> = None;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" || line == "\n"
                    {
                        break;
                    }
                    let lower = line.to_ascii_lowercase();
                    if let Some(val) = lower.strip_prefix("range:") {
                        range_header = Some(val.trim().to_string());
                    }
                }
                if path == "/__stop" {
                    let mut s = stream;
                    let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                    break;
                }
                *counts_bg.lock().unwrap().entry(path.clone()).or_insert(0) += 1;
                let mut s = stream;
                let Some(body) = files.get(&path) else {
                    let _ = s.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                    continue;
                };
                if let Some(range) = range_header.and_then(|h| h.strip_prefix("bytes=").map(str::to_string)) {
                    let (start_s, end_s) = range.split_once('-').unwrap();
                    let start: usize = start_s.parse().unwrap();
                    let end: usize = end_s.parse().unwrap();
                    let slice = &body[start..=end];
                    let header = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len(),
                        slice.len()
                    );
                    let _ = s.write_all(header.as_bytes());
                    let _ = s.write_all(slice);
                } else {
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = s.write_all(header.as_bytes());
                    let _ = s.write_all(body);
                }
            }
        });
        (format!("http://{addr}/"), counts, handle)
    }

    fn stop_mock_server(base: &str) {
        let _ = Client::new().get(format!("{base}__stop")).send();
    }

    fn temp_cache_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "rf-mobile-disk-cache-{name}-{}-{}",
            std::process::id(),
            TMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn disk_cache_persists_immutable_reads_and_skips_manifests() {
        let mut files = HashMap::new();
        files.insert("/manifest.json".into(), br#"{"v":1}"#.to_vec());
        files.insert("/manifest.min.json".into(), br#"{"v":1}"#.to_vec());
        files.insert(
            "/docs/packs/0000.0123456789abcdef01234567.bin.gz".into(),
            b"0123456789abcdefghijklmnopqrstuvwxyz".to_vec(),
        );
        files.insert(
            "/terms/directory-root.abcdef0123456789abcdef01.bin.gz".into(),
            b"immutable-root-bytes".to_vec(),
        );
        let (base, counts, server) = start_mock_server(files);
        let cache_dir = temp_cache_dir("persist");

        // First client session populates immutable entries only.
        let s1 = Source::new(&base)
            .unwrap()
            .with_disk_cache(&cache_dir, DEFAULT_DISK_CACHE_BUDGET_BYTES);
        assert_eq!(s1.read("manifest.json", None).unwrap(), b"{\"v\":1}");
        assert_eq!(s1.read("manifest.min.json", None).unwrap(), b"{\"v\":1}");
        assert_eq!(
            s1.read("docs/packs/0000.0123456789abcdef01234567.bin.gz", Some((4, 8)))
                .unwrap(),
            b"456789ab"
        );
        assert_eq!(
            s1.read("terms/directory-root.abcdef0123456789abcdef01.bin.gz", None)
                .unwrap(),
            b"immutable-root-bytes"
        );

        // Second client session (simulating app restart) hits HTTP only for manifests.
        let s2 = Source::new(&base)
            .unwrap()
            .with_disk_cache(&cache_dir, DEFAULT_DISK_CACHE_BUDGET_BYTES);
        assert_eq!(s2.read("manifest.json", None).unwrap(), b"{\"v\":1}");
        assert_eq!(s2.read("manifest.min.json", None).unwrap(), b"{\"v\":1}");
        assert_eq!(
            s2.read("docs/packs/0000.0123456789abcdef01234567.bin.gz", Some((4, 8)))
                .unwrap(),
            b"456789ab"
        );
        assert_eq!(
            s2.read("terms/directory-root.abcdef0123456789abcdef01.bin.gz", None)
                .unwrap(),
            b"immutable-root-bytes"
        );

        let hits = counts.lock().unwrap().clone();
        assert_eq!(hits.get("/manifest.json"), Some(&2));
        assert_eq!(hits.get("/manifest.min.json"), Some(&2));
        assert_eq!(
            hits.get("/docs/packs/0000.0123456789abcdef01234567.bin.gz"),
            Some(&1)
        );
        assert_eq!(
            hits.get("/terms/directory-root.abcdef0123456789abcdef01.bin.gz"),
            Some(&1)
        );

        stop_mock_server(&base);
        let _ = server.join();
        let _ = fs::remove_dir_all(&cache_dir);
    }

    #[test]
    fn disk_cache_evicts_oldest_mtime_to_respect_budget() {
        let mut files = HashMap::new();
        files.insert("/packs/a.bin.gz".into(), vec![b'a'; 100]);
        files.insert("/packs/b.bin.gz".into(), vec![b'b'; 100]);
        files.insert("/packs/c.bin.gz".into(), vec![b'c'; 100]);
        let (base, counts, server) = start_mock_server(files);
        let cache_dir = temp_cache_dir("evict");

        let s1 = Source::new(&base).unwrap().with_disk_cache(&cache_dir, 220);
        assert_eq!(s1.read("packs/a.bin.gz", Some((0, 100))).unwrap().len(), 100);
        thread::sleep(Duration::from_millis(50));
        assert_eq!(s1.read("packs/b.bin.gz", Some((0, 100))).unwrap().len(), 100);
        thread::sleep(Duration::from_millis(50));
        assert_eq!(s1.read("packs/c.bin.gz", Some((0, 100))).unwrap().len(), 100);

        let total_bytes: u64 = fs::read_dir(&cache_dir)
            .unwrap()
            .flatten()
            .filter_map(|e| e.metadata().ok().map(|m| m.len()))
            .sum();
        assert!(total_bytes <= 220, "cache exceeded budget: {total_bytes} > 220");

        // `b` and `c` should still be cached; `a` was evicted and must re-fetch.
        let s2 = Source::new(&base).unwrap().with_disk_cache(&cache_dir, 220);
        assert_eq!(s2.read("packs/b.bin.gz", Some((0, 100))).unwrap().len(), 100);
        assert_eq!(s2.read("packs/c.bin.gz", Some((0, 100))).unwrap().len(), 100);
        assert_eq!(s2.read("packs/a.bin.gz", Some((0, 100))).unwrap().len(), 100);

        let hits = counts.lock().unwrap().clone();
        assert_eq!(hits.get("/packs/b.bin.gz"), Some(&1));
        assert_eq!(hits.get("/packs/c.bin.gz"), Some(&1));
        assert_eq!(hits.get("/packs/a.bin.gz"), Some(&2));

        stop_mock_server(&base);
        let _ = server.join();
        let _ = fs::remove_dir_all(&cache_dir);
    }

    #[test]
    fn disk_cache_fails_open_when_dir_is_unwritable() {
        let mut files = HashMap::new();
        files.insert("/packs/x.bin.gz".into(), b"hello-world".to_vec());
        let (base, _counts, server) = start_mock_server(files);
        let bad_path = temp_cache_dir("not-a-dir");
        fs::write(&bad_path, b"file-blocking-dir").unwrap();

        let source = Source::new(&base)
            .unwrap()
            .with_disk_cache(&bad_path, DEFAULT_DISK_CACHE_BUDGET_BYTES);
        assert_eq!(
            source.read("packs/x.bin.gz", Some((0, 11))).unwrap(),
            b"hello-world"
        );

        stop_mock_server(&base);
        let _ = server.join();
        let _ = fs::remove_file(&bad_path);
    }
}
