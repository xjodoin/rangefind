//! Async HTTP/2 and offline graph/index reads. Restrict an index to its own
//! origin or filesystem subtree. A remote manifest must never open local files.
//!
//! Uses one shared Tokio runtime, one HTTP/2-capable client pool, single-flight
//! request deduplication with cancellation, cached local file handles, and an
//! in-memory LRU `DiskCache` with throttled background eviction.
use reqwest::{
    header::{ACCEPT_ENCODING, CONTENT_RANGE, RANGE},
    Client, StatusCode, Url,
};
use rustc_hash::FxHashMap;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::{Duration, SystemTime},
};
use tokio::{runtime::Runtime, sync::Notify};

const MAX_BYTES: u64 = 64 * 1024 * 1024;
const MAX_LOCAL_OPEN_FILES: usize = 32;
pub const DEFAULT_DISK_CACHE_BUDGET_BYTES: u64 = 32 * 1024 * 1024;
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Shared multi-threaded Tokio runtime driving HTTP/2 range coalescing,
/// overlay wave prefetching, and background cache eviction.
pub(crate) fn runtime() -> &'static Runtime {
    static RT: OnceLock<Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("rfm-io")
            .enable_all()
            .build()
            .expect("create shared tokio runtime")
    })
}

fn shared_http_client() -> Result<Client, String> {
    static CLIENT: OnceLock<Result<Client, String>> = OnceLock::new();
    CLIENT
        .get_or_init(|| {
            let _enter = runtime().enter();
            Client::builder()
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(15))
                .redirect(reqwest::redirect::Policy::none())
                .pool_max_idle_per_host(8)
                .http2_adaptive_window(true)
                .tcp_nodelay(true)
                .build()
                .map_err(message)
        })
        .clone()
}

pub(crate) fn block_on<F: std::future::Future>(fut: F) -> F::Output {
    if tokio::runtime::Handle::try_current().is_ok() {
        tokio::task::block_in_place(|| runtime().block_on(fut))
    } else {
        runtime().block_on(fut)
    }
}

/// Cooperative cancellation token shared across ABI v2 requests, HTTP/2
/// flights, search polling, and routing Dijkstra loops.
#[derive(Clone, Default)]
pub(crate) struct CancelToken(Arc<CancelState>);

#[derive(Default)]
struct CancelState {
    cancelled: AtomicBool,
    notify: Notify,
}

impl CancelToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.0.cancelled.store(true, Ordering::Release);
        self.0.notify.notify_waiters();
    }

    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.0.cancelled.load(Ordering::Acquire)
    }

    pub async fn cancelled(&self) {
        loop {
            let notified = self.0.notify.notified();
            if self.is_cancelled() {
                return;
            }
            notified.await;
            if self.is_cancelled() {
                return;
            }
        }
    }
}

pub(crate) const CANCELLED_ERR: &str = "Request cancelled";

fn message(e: impl std::fmt::Display) -> String {
    e.to_string()
}

fn has_content_hash_segment(file_name: &str) -> bool {
    file_name.split('.').any(|seg| {
        seg.len() >= 16
            && seg
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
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

fn key_hash(url: &Url, range: Option<(u64, u64)>) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(url.origin().ascii_serialization().as_bytes());
    hasher.update([0u8]);
    hasher.update(url.path().as_bytes());
    hasher.update([0u8]);
    hasher.update(url.query().unwrap_or("").as_bytes());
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
    hasher.finalize().into()
}

struct DiskEntry {
    size: u64,
    tick: u64,
}

#[derive(Default)]
struct DiskState {
    hydrated: bool,
    tick: u64,
    total_bytes: u64,
    entries: FxHashMap<[u8; 32], DiskEntry>,
    order: BTreeMap<u64, [u8; 32]>,
    pending_removals: Vec<PathBuf>,
}

impl DiskState {
    fn touch(&mut self, key: [u8; 32]) {
        if let Some(entry) = self.entries.get_mut(&key) {
            let old = entry.tick;
            self.order.remove(&old);
            self.tick = self.tick.wrapping_add(1);
            entry.tick = self.tick;
            self.order.insert(self.tick, key);
        }
    }

    fn insert(&mut self, key: [u8; 32], size: u64) {
        if let Some(prev) = self.entries.remove(&key) {
            self.order.remove(&prev.tick);
            self.total_bytes = self.total_bytes.saturating_sub(prev.size);
        }
        self.tick = self.tick.wrapping_add(1);
        let tick = self.tick;
        self.entries.insert(key, DiskEntry { size, tick });
        self.order.insert(tick, key);
        self.total_bytes = self.total_bytes.saturating_add(size);
    }

    fn remove(&mut self, key: &[u8; 32]) -> Option<u64> {
        let entry = self.entries.remove(key)?;
        self.order.remove(&entry.tick);
        self.total_bytes = self.total_bytes.saturating_sub(entry.size);
        Some(entry.size)
    }

    fn hydrate(&mut self, dir: &Path) {
        if self.hydrated {
            return;
        }
        self.hydrated = true;
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        let mut found: Vec<([u8; 32], u64, SystemTime)> = Vec::new();
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("bin") {
                continue;
            }
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            if stem.len() != 64 {
                continue;
            }
            let Ok(raw_key) = hex::decode(stem) else {
                continue;
            };
            let Ok(key) = <[u8; 32]>::try_from(raw_key.as_slice()) else {
                continue;
            };
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            if !meta.is_file() {
                continue;
            }
            let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            found.push((key, meta.len(), modified));
        }
        found.sort_by_key(|(_, _, m)| *m);
        for (key, size, _) in found {
            self.insert(key, size);
        }
    }
}

struct DiskCacheInner {
    dir: PathBuf,
    budget_bytes: u64,
    state: Mutex<DiskState>,
    evict_running: AtomicBool,
    evict_done: Notify,
}

#[derive(Clone)]
pub(crate) struct DiskCache(Arc<DiskCacheInner>);

impl DiskCache {
    pub fn new(dir: impl AsRef<Path>, budget_bytes: u64) -> Self {
        Self(Arc::new(DiskCacheInner {
            dir: dir.as_ref().to_path_buf(),
            budget_bytes,
            state: Mutex::new(DiskState::default()),
            evict_running: AtomicBool::new(false),
            evict_done: Notify::new(),
        }))
    }

    #[inline]
    fn key_path(&self, key: &[u8; 32]) -> PathBuf {
        self.0.dir.join(format!("{}.bin", hex::encode(key)))
    }

    fn get(&self, url: &Url, range: Option<(u64, u64)>) -> Option<Vec<u8>> {
        if self.0.budget_bytes == 0 {
            return None;
        }
        let key = key_hash(url, range);
        {
            let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
            state.hydrate(&self.0.dir);
            if !state.entries.contains_key(&key) {
                return None;
            }
            state.touch(key);
        }
        let path = self.key_path(&key);
        let Ok(bytes) = fs::read(&path) else {
            let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
            state.remove(&key);
            return None;
        };
        let expected_len = range.map(|(_, len)| len);
        let valid = match expected_len {
            Some(len) => bytes.len() as u64 == len,
            None => !bytes.is_empty() && bytes.len() as u64 <= MAX_BYTES,
        };
        if valid {
            Some(bytes)
        } else {
            let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
            state.remove(&key);
            let _ = fs::remove_file(&path);
            None
        }
    }

    fn put(&self, url: &Url, range: Option<(u64, u64)>, bytes: &[u8]) {
        let size = bytes.len() as u64;
        if self.0.budget_bytes == 0 || size == 0 || size > self.0.budget_bytes {
            return;
        }
        if fs::create_dir_all(&self.0.dir).is_err() {
            return;
        }
        let key = key_hash(url, range);
        let target = self.key_path(&key);
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp = self.0.dir.join(format!(
            "{}.{}.{}.tmp",
            hex::encode(&key[..8]),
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
        let should_spawn = {
            let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
            state.hydrate(&self.0.dir);
            state.insert(key, size);
            let mut evicted = 0usize;
            while state.total_bytes > self.0.budget_bytes {
                let Some((&oldest_tick, &oldest_key)) = state.order.iter().next() else {
                    break;
                };
                if oldest_key == key && state.order.len() > 1 {
                    // Should not happen since `key` was just inserted with newest tick.
                    break;
                }
                state.order.remove(&oldest_tick);
                if let Some(entry) = state.entries.remove(&oldest_key) {
                    state.total_bytes = state.total_bytes.saturating_sub(entry.size);
                    state.pending_removals.push(self.key_path(&oldest_key));
                    evicted += 1;
                }
                if oldest_key == key {
                    break;
                }
            }
            evicted > 0 && !self.0.evict_running.swap(true, Ordering::AcqRel)
        };
        if should_spawn {
            let inner = self.0.clone();
            runtime().spawn_blocking(move || loop {
                let batch = {
                    let mut state = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                    if state.pending_removals.is_empty() {
                        inner.evict_running.store(false, Ordering::Release);
                        inner.evict_done.notify_waiters();
                        return;
                    }
                    std::mem::take(&mut state.pending_removals)
                };
                for path in batch {
                    let _ = fs::remove_file(path);
                }
            });
        }
    }

    #[cfg(test)]
    async fn drain_evictions(&self) {
        loop {
            let notified = self.0.evict_done.notified();
            let idle = !self.0.evict_running.load(Ordering::Acquire)
                && self
                    .0
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .pending_removals
                    .is_empty();
            if idle {
                return;
            }
            notified.await;
        }
    }
}

struct LocalFileEntry {
    file: Arc<File>,
    tick: u64,
}

#[derive(Default)]
struct LocalFiles {
    tick: u64,
    entries: FxHashMap<String, LocalFileEntry>,
    order: BTreeMap<u64, String>,
}

impl LocalFiles {
    fn get(&mut self, key: &str) -> Option<Arc<File>> {
        let entry = self.entries.get_mut(key)?;
        self.order.remove(&entry.tick);
        self.tick = self.tick.wrapping_add(1);
        entry.tick = self.tick;
        self.order.insert(self.tick, key.to_owned());
        Some(entry.file.clone())
    }

    fn insert(&mut self, key: String, file: Arc<File>) {
        if let Some(old) = self.entries.remove(&key) {
            self.order.remove(&old.tick);
        }
        while self.entries.len() >= MAX_LOCAL_OPEN_FILES {
            let Some((&oldest_tick, oldest_key)) = self.order.iter().next() else {
                break;
            };
            let k = oldest_key.clone();
            self.order.remove(&oldest_tick);
            self.entries.remove(&k);
        }
        self.tick = self.tick.wrapping_add(1);
        self.order.insert(self.tick, key.clone());
        self.entries.insert(
            key,
            LocalFileEntry {
                file,
                tick: self.tick,
            },
        );
    }
}

type FlightKey = (String, Option<(u64, u64)>);

struct Flight {
    waiters: AtomicUsize,
    done: AtomicBool,
    notify: Notify,
    result: Mutex<Option<Result<Vec<u8>, String>>>,
    abort: Mutex<Option<tokio::task::AbortHandle>>,
}

struct FlightGuard {
    inflight: Arc<Mutex<FxHashMap<FlightKey, Arc<Flight>>>>,
    key: FlightKey,
    flight: Arc<Flight>,
}

impl Drop for FlightGuard {
    fn drop(&mut self) {
        if self.flight.waiters.fetch_sub(1, Ordering::AcqRel) == 1
            && !self.flight.done.load(Ordering::Acquire)
        {
            let mut map = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
            if map
                .get(&self.key)
                .is_some_and(|existing| Arc::ptr_eq(existing, &self.flight))
            {
                map.remove(&self.key);
            }
            drop(map);
            if let Some(handle) = self.flight.abort.lock().unwrap_or_else(|e| e.into_inner()).take()
            {
                handle.abort();
            }
        }
    }
}

#[derive(Clone)]
pub struct Source {
    pub base: Url,
    client: Option<Client>,
    base_dir: Option<PathBuf>,
    local_files: Arc<Mutex<LocalFiles>>,
    disk_cache: Option<DiskCache>,
    inflight: Arc<Mutex<FxHashMap<FlightKey, Arc<Flight>>>>,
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
        let (client, base_dir) = match url.scheme() {
            "file" => {
                let path = url
                    .to_file_path()
                    .map_err(|_| "Invalid local path")?
                    .canonicalize()
                    .map_err(message)?;
                if !path.is_dir() {
                    return Err("Expected an index directory".into());
                }
                url = Url::from_directory_path(&path).map_err(|_| "Invalid directory")?;
                (None, Some(path))
            }
            "http" | "https" => (Some(shared_http_client()?), None),
            _ => return Err("Expected an HTTP(S) URL or an absolute path".into()),
        };
        Ok(Self {
            base: url,
            client,
            base_dir,
            local_files: Arc::new(Mutex::new(LocalFiles::default())),
            disk_cache: None,
            inflight: Arc::new(Mutex::new(FxHashMap::default())),
        })
    }

    /// Attach a bounded persistent LRU disk cache for immutable
    /// content-addressed remote reads. Mutable manifests are never cached, and
    /// disk I/O failures always fail open.
    pub fn with_disk_cache(mut self, dir: impl AsRef<Path>, budget_bytes: u64) -> Self {
        if self.client.is_some() && !dir.as_ref().as_os_str().is_empty() {
            self.disk_cache = Some(DiskCache::new(dir, budget_bytes));
        }
        self
    }

    #[allow(dead_code)]
    pub(crate) fn with_shared_disk_cache(mut self, cache: Option<DiskCache>) -> Self {
        if self.client.is_some() {
            self.disk_cache = cache;
        }
        self
    }

    #[allow(dead_code)]
    pub(crate) fn disk_cache(&self) -> Option<&DiskCache> {
        self.disk_cache.as_ref()
    }

    pub fn is_remote(&self) -> bool {
        self.client.is_some()
    }

    pub fn read(&self, path: &str, range: Option<(u64, u64)>) -> Result<Vec<u8>, String> {
        block_on(self.read_async_inner(path, range, false, None))
    }

    pub fn read_immutable(&self, path: &str, range: Option<(u64, u64)>) -> Result<Vec<u8>, String> {
        block_on(self.read_async_inner(path, range, true, None))
    }

    pub async fn read_async(
        &self,
        path: &str,
        range: Option<(u64, u64)>,
        cancel: Option<&CancelToken>,
    ) -> Result<Vec<u8>, String> {
        self.read_async_inner(path, range, false, cancel).await
    }

    pub async fn read_immutable_async(
        &self,
        path: &str,
        range: Option<(u64, u64)>,
        cancel: Option<&CancelToken>,
    ) -> Result<Vec<u8>, String> {
        self.read_async_inner(path, range, true, cancel).await
    }

    async fn read_async_inner(
        &self,
        path: &str,
        range: Option<(u64, u64)>,
        force_cacheable: bool,
        cancel: Option<&CancelToken>,
    ) -> Result<Vec<u8>, String> {
        if cancel.is_some_and(CancelToken::is_cancelled) {
            return Err(CANCELLED_ERR.into());
        }
        let url = self.base.join(path).map_err(message)?;
        let limit = range.map_or(MAX_BYTES, |(_, len)| len);
        if limit > MAX_BYTES || limit == 0 {
            return Err("Invalid read length".into());
        }
        if let Some(client) = &self.client {
            if url.origin() != self.base.origin() {
                return Err("Index URL changed origin".into());
            }
            let cacheable =
                self.disk_cache.is_some() && (force_cacheable || is_immutable_cacheable(&url, range));
            if cacheable {
                if let Some(cache) = &self.disk_cache {
                    let cached = cache.get(&url, range);
                    if let Some(bytes) = cached {
                        return Ok(bytes);
                    }
                }
            }
            self.fetch_single_flight(client.clone(), url, range, limit, cacheable, cancel)
                .await
        } else {
            self.read_local(url, range, limit)
        }
    }

    async fn fetch_single_flight(
        &self,
        client: Client,
        url: Url,
        range: Option<(u64, u64)>,
        limit: u64,
        cacheable: bool,
        cancel: Option<&CancelToken>,
    ) -> Result<Vec<u8>, String> {
        let key: FlightKey = (url.as_str().to_owned(), range);
        let (flight, leader) = {
            let mut map = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = map.get(&key) {
                existing.waiters.fetch_add(1, Ordering::AcqRel);
                (existing.clone(), false)
            } else {
                let flight = Arc::new(Flight {
                    waiters: AtomicUsize::new(1),
                    done: AtomicBool::new(false),
                    notify: Notify::new(),
                    result: Mutex::new(None),
                    abort: Mutex::new(None),
                });
                map.insert(key.clone(), flight.clone());
                (flight, true)
            }
        };
        let _guard = FlightGuard {
            inflight: self.inflight.clone(),
            key: key.clone(),
            flight: flight.clone(),
        };
        if leader {
            let inflight = self.inflight.clone();
            let flight_bg = flight.clone();
            let key_bg = key.clone();
            let cache = if cacheable {
                self.disk_cache.clone()
            } else {
                None
            };
            let handle = runtime().spawn(async move {
                let res = fetch_http(client, &url, range, limit).await;
                if let (Ok(bytes), Some(cache)) = (&res, cache) {
                    cache.put(&url, range, bytes);
                }
                {
                    let mut map = inflight.lock().unwrap_or_else(|e| e.into_inner());
                    if map
                        .get(&key_bg)
                        .is_some_and(|existing| Arc::ptr_eq(existing, &flight_bg))
                    {
                        map.remove(&key_bg);
                    }
                }
                *flight_bg.result.lock().unwrap_or_else(|e| e.into_inner()) = Some(res);
                flight_bg.done.store(true, Ordering::Release);
                flight_bg.notify.notify_waiters();
            });
            *flight.abort.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle.abort_handle());
        }
        loop {
            let notified = flight.notify.notified();
            if flight.done.load(Ordering::Acquire) {
                break;
            }
            if let Some(token) = cancel {
                tokio::select! {
                    biased;
                    () = token.cancelled() => return Err(CANCELLED_ERR.into()),
                    () = notified => {}
                }
            } else {
                notified.await;
            }
        }
        let mut slot = flight.result.lock().unwrap_or_else(|e| e.into_inner());
        if flight.waiters.load(Ordering::Acquire) == 1 {
            slot.take().unwrap_or_else(|| Err("Read failed".into()))
        } else {
            slot.clone().unwrap_or_else(|| Err("Read failed".into()))
        }
    }

    fn read_local(&self, url: Url, range: Option<(u64, u64)>, limit: u64) -> Result<Vec<u8>, String> {
        let base_dir = self.base_dir.as_ref().ok_or("Invalid directory")?;
        let key = url.path().to_owned();
        let file = {
            let mut cache = self.local_files.lock().unwrap_or_else(|e| e.into_inner());
            cache.get(&key)
        };
        let file = match file {
            Some(f) => f,
            None => {
                let canonical = url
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
                if !canonical.starts_with(base_dir) || !canonical.is_file() {
                    return Err("Invalid index file".into());
                }
                let opened = Arc::new(File::open(&canonical).map_err(message)?);
                let mut cache = self.local_files.lock().unwrap_or_else(|e| e.into_inner());
                cache.insert(key, opened.clone());
                opened
            }
        };
        read_file_slice(&file, range, limit)
    }
}

#[cfg(unix)]
fn read_file_slice(file: &File, range: Option<(u64, u64)>, limit: u64) -> Result<Vec<u8>, String> {
    use std::os::unix::fs::FileExt;
    let target_len = if let Some((_, len)) = range {
        len as usize
    } else {
        let meta_len = file.metadata().map_err(message)?.len();
        if meta_len > limit {
            return Err("Unexpected read size".into());
        }
        meta_len as usize
    };
    let mut bytes = vec![0u8; target_len];
    let mut offset = range.map_or(0, |(off, _)| off);
    let mut filled = 0usize;
    while filled < target_len {
        match file.read_at(&mut bytes[filled..], offset) {
            Ok(0) => break,
            Ok(n) => {
                filled += n;
                offset = offset.saturating_add(n as u64);
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(message(e)),
        }
    }
    bytes.truncate(filled);
    if range.is_none() {
        let mut extra = [0u8; 1];
        if matches!(file.read_at(&mut extra, offset), Ok(n) if n > 0) {
            return Err("Unexpected read size".into());
        }
    }
    if bytes.len() as u64 > limit || (range.is_some() && bytes.len() as u64 != limit) {
        return Err("Unexpected read size".into());
    }
    Ok(bytes)
}

#[cfg(not(unix))]
fn read_file_slice(file: &File, range: Option<(u64, u64)>, limit: u64) -> Result<Vec<u8>, String> {
    use std::io::{Read, Seek, SeekFrom};
    let mut input = file.try_clone().map_err(message)?;
    if let Some((offset, _)) = range {
        input.seek(SeekFrom::Start(offset)).map_err(message)?;
    }
    let mut bytes = Vec::new();
    input
        .take(if range.is_some() { limit } else { limit + 1 })
        .read_to_end(&mut bytes)
        .map_err(message)?;
    if bytes.len() as u64 > limit || (range.is_some() && bytes.len() as u64 != limit) {
        return Err("Unexpected read size".into());
    }
    Ok(bytes)
}

async fn fetch_http(
    client: Client,
    url: &Url,
    range: Option<(u64, u64)>,
    limit: u64,
) -> Result<Vec<u8>, String> {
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
    let mut res = req
        .send()
        .await
        .map_err(|e| e.without_url().to_string())?;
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
    let mut bytes = Vec::new();
    // Keep validated small pack reads inside the shared range cache without
    // geometric over-allocation rounding a 1.1 MiB read up to 2 MiB.
    if range.is_some() && limit <= 2 * 1024 * 1024 && res.content_length() == Some(limit) {
        bytes.reserve_exact(limit as usize);
    }
    while let Some(chunk) = res.chunk().await.map_err(message)? {
        if (bytes.len() as u64).saturating_add(chunk.len() as u64) > limit {
            return Err("Unexpected read size".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() as u64 > limit || (range.is_some() && bytes.len() as u64 != limit) {
        return Err("Unexpected read size".into());
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::io::{BufRead, BufReader, Write};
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
                    if reader.read_line(&mut line).unwrap_or(0) == 0
                        || line == "\r\n"
                        || line == "\n"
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
                    let _ = s.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                    break;
                }
                *counts_bg.lock().unwrap().entry(path.clone()).or_insert(0) += 1;
                let mut s = stream;
                let Some(body) = files.get(&path) else {
                    let _ = s.write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                    continue;
                };
                if let Some(range) =
                    range_header.and_then(|h| h.strip_prefix("bytes=").map(str::to_string))
                {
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
        let url = format!("{base}__stop");
        let _ = block_on(async move { shared_http_client().unwrap().get(url).send().await });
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
        files.insert("/packs/q.bin.gz?v=1".into(), b"version-1".to_vec());
        files.insert("/packs/q.bin.gz?v=2".into(), b"version-2".to_vec());
        let (base, counts, server) = start_mock_server(files);
        let cache_dir = temp_cache_dir("persist");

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
        assert_eq!(s1.read("packs/q.bin.gz?v=1", None).unwrap(), b"version-1");
        assert_eq!(s1.read("packs/q.bin.gz?v=2", None).unwrap(), b"version-2");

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
        assert_eq!(s2.read("packs/q.bin.gz?v=1", None).unwrap(), b"version-1");
        assert_eq!(s2.read("packs/q.bin.gz?v=2", None).unwrap(), b"version-2");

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
        assert_eq!(hits.get("/packs/q.bin.gz?v=1"), Some(&1));
        assert_eq!(hits.get("/packs/q.bin.gz?v=2"), Some(&1));

        stop_mock_server(&base);
        let _ = server.join();
        let _ = fs::remove_dir_all(&cache_dir);
    }

    #[test]
    fn disk_cache_evicts_lru_to_respect_budget() {
        let mut files = HashMap::new();
        files.insert("/packs/a.bin.gz".into(), vec![b'a'; 100]);
        files.insert("/packs/b.bin.gz".into(), vec![b'b'; 100]);
        files.insert("/packs/c.bin.gz".into(), vec![b'c'; 100]);
        let (base, counts, server) = start_mock_server(files);
        let cache_dir = temp_cache_dir("evict");

        let s1 = Source::new(&base).unwrap().with_disk_cache(&cache_dir, 220);
        assert_eq!(s1.read("packs/a.bin.gz", Some((0, 100))).unwrap().len(), 100);
        assert_eq!(s1.read("packs/b.bin.gz", Some((0, 100))).unwrap().len(), 100);
        // Touch `a` so `b` becomes least-recently-used.
        assert_eq!(s1.read("packs/a.bin.gz", Some((0, 100))).unwrap().len(), 100);
        assert_eq!(s1.read("packs/c.bin.gz", Some((0, 100))).unwrap().len(), 100);
        block_on(s1.disk_cache().unwrap().drain_evictions());

        let total_bytes: u64 = fs::read_dir(&cache_dir)
            .unwrap()
            .flatten()
            .filter_map(|e| e.metadata().ok().map(|m| m.len()))
            .sum();
        assert!(total_bytes <= 220, "cache exceeded budget: {total_bytes} > 220");

        // `a` and `c` remain cached; `b` (LRU) was evicted and must re-fetch.
        assert_eq!(s1.read("packs/a.bin.gz", Some((0, 100))).unwrap().len(), 100);
        assert_eq!(s1.read("packs/c.bin.gz", Some((0, 100))).unwrap().len(), 100);
        assert_eq!(s1.read("packs/b.bin.gz", Some((0, 100))).unwrap().len(), 100);

        let hits = counts.lock().unwrap().clone();
        assert_eq!(hits.get("/packs/a.bin.gz"), Some(&1));
        assert_eq!(hits.get("/packs/c.bin.gz"), Some(&1));
        assert_eq!(hits.get("/packs/b.bin.gz"), Some(&2));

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

    #[test]
    fn single_flight_deduplicates_concurrent_fetches() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_bg = hits.clone();
        let server = thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut req = String::new();
                let _ = reader.read_line(&mut req);
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                }
                if req.contains("/__stop") {
                    let mut s = stream;
                    let _ = s.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                    break;
                }
                hits_bg.fetch_add(1, Ordering::Relaxed);
                thread::sleep(Duration::from_millis(60));
                let mut s = stream;
                let _ = s.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello",
                );
            }
        });
        let base = format!("http://{addr}/");
        let source = Source::new(&base).unwrap();
        let results = block_on(async {
            futures::future::join_all((0..8).map(|_| source.read_async("item.bin", None, None)))
                .await
        });
        for r in results {
            assert_eq!(r.unwrap(), b"hello");
        }
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        stop_mock_server(&base);
        let _ = server.join();
    }
}
