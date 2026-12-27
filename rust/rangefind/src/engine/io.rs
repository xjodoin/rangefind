//! Fetch primitives shared by every lane (`fetch`, `fetchRange`, `fetchRanges`,
//! `readRangeGroups`, `inflateObject`) with:
//! - Transparent Zstd (`0x28 B5 2F FD`) + gzip (`0x1F 0x8B`) detection
//! - Reusable cached `zstd::zstd_safe::DCtx` (supports custom per-corpus dicts)
//! - Pre-allocation to `pointer.logical_length`
//! - `FxHashMap` batching in `read_range_groups` (fixes O(B^2) linear scans).

use std::cell::RefCell;
use std::io::Read;
use std::rc::Rc;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::error::{Error, Result};
use crate::pointer::{group_ranges, Pointer, RangeGroup, RangePlan};
use crate::rt::{try_join_all, Promise};
use crate::transport::{url_origin, ByteRange, FetchRequest, FetchResponse, Transport};
use crate::util::bytes::Bytes;

use super::range_cache::{RangeCache, DEFAULT_BYTES};
use super::trace::Trace;

pub const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];
pub const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];

#[inline]
pub fn is_zstd(bytes: &[u8]) -> bool {
    bytes.len() >= 4 && bytes[..4] == ZSTD_MAGIC
}

#[inline]
pub fn is_gzip(bytes: &[u8]) -> bool {
    bytes.len() >= 2 && bytes[..2] == GZIP_MAGIC
}

/// Reusable Zstd decompression context with optional loaded dictionary (avoids
/// recreating `ZSTD_DCtx` and reparsing dictionaries on every batch!).
#[cfg(feature = "zstd-pages")]
pub struct CachedZstdDecoder {
    dctx: RefCell<zstd::zstd_safe::DCtx<'static>>,
    dict_id: RefCell<Option<String>>,
}

#[cfg(feature = "zstd-pages")]
impl Default for CachedZstdDecoder {
    fn default() -> Self {
        Self {
            dctx: RefCell::new(zstd::zstd_safe::DCtx::create()),
            dict_id: RefCell::new(None),
        }
    }
}

#[cfg(feature = "zstd-pages")]
impl CachedZstdDecoder {
    /// Ensure `dict_id` (with bytes `dict_bytes`) is loaded once into the DCtx.
    pub fn load_dictionary_if_needed(&self, dict_id: &str, dict_bytes: &[u8]) -> Result<()> {
        if self.dict_id.borrow().as_deref() == Some(dict_id) {
            return Ok(());
        }
        self.dctx
            .borrow_mut()
            .load_dictionary(dict_bytes)
            .map_err(|code| Error::new(format!("Rangefind failed to load zstd dictionary {dict_id} (code {code}).")))?;
        *self.dict_id.borrow_mut() = Some(dict_id.to_owned());
        Ok(())
    }

    pub fn reset_no_dict(&self) {
        if self.dict_id.borrow().is_some() {
            let _ = self.dctx.borrow_mut().disable_dictionary();
            *self.dict_id.borrow_mut() = None;
        }
    }

    pub fn decompress(&self, compressed: &[u8], expected_len: Option<usize>, limit: u64) -> Result<Bytes> {
        let frame_size = zstd::zstd_safe::get_frame_content_size(compressed).ok().flatten();
        let target_len = match (expected_len, frame_size) {
            (Some(e), Some(f)) if e as u64 != f => {
                return Err(Error::new("Rangefind zstd frame length mismatch."));
            }
            (Some(e), _) => e,
            (None, Some(f)) => usize::try_from(f).map_err(|_| Error::new("Rangefind zstd frame too large."))?,
            (None, None) => {
                // Unknown content size: fall back to streaming decoder bounded by `limit`.
                return decompress_zstd_streaming(compressed, limit);
            }
        };
        if target_len as u64 > limit {
            return Err(Error::new(format!(
                "Rangefind refused to inflate a zstd object beyond {limit} bytes."
            )));
        }
        let mut out = vec![0u8; target_len];
        let written = self
            .dctx
            .borrow_mut()
            .decompress(&mut out, compressed)
            .map_err(|code| Error::new(format!("Rangefind zstd decompress failed (code {code}).")))?;
        if written != target_len {
            out.truncate(written);
        }
        Ok(Bytes::new(out))
    }

    pub fn decompress_with_dict(
        &self,
        compressed: &[u8],
        dict_id: &str,
        dict_bytes: &[u8],
        expected_len: usize,
        limit: u64,
    ) -> Result<Bytes> {
        if expected_len as u64 > limit {
            return Err(Error::new(format!("Rangefind refused to inflate a zstd object beyond {limit} bytes.")));
        }
        self.load_dictionary_if_needed(dict_id, dict_bytes)?;
        self.decompress(compressed, Some(expected_len), limit)
    }
}

#[cfg(feature = "zstd-pages")]
fn decompress_zstd_streaming(compressed: &[u8], limit: u64) -> Result<Bytes> {
    let decoder = zstd::stream::read::Decoder::new(compressed)
        .map_err(|e| Error::new(format!("Rangefind zstd stream init failed: {e}")))?;
    let mut out = Vec::new();
    decoder
        .take(limit.saturating_add(1))
        .read_to_end(&mut out)
        .map_err(|e| Error::new(format!("Rangefind zstd stream failed: {e}")))?;
    if out.len() as u64 > limit {
        return Err(Error::new(format!("Rangefind refused to inflate a zstd object beyond {limit} bytes.")));
    }
    Ok(Bytes::new(out))
}

pub struct Io {
    pub transport: Rc<dyn Transport>,
    pub(super) merged_ranges: RangeCache,
    pub multi_range: bool,
    pub multi_range_max_ranges: usize,
    multi_range_unsupported: RefCell<FxHashSet<String>>,
    pub trace: Rc<Trace>,
    pub max_inflate_bytes: u64,
    pub cache_budget: Rc<crate::budget::CacheBudget>,
    #[cfg(feature = "zstd-pages")]
    pub zstd_decoder: CachedZstdDecoder,
    #[cfg(feature = "zstd-pages")]
    pub zstd_raw_decoder: CachedZstdDecoder,
}

impl Io {
    pub fn new(transport: Rc<dyn Transport>, multi_range: bool, multi_range_max_ranges: usize, trace: Rc<Trace>) -> Self {
        let cache_budget = crate::budget::CacheBudget::unbounded();
        Io {
            transport,
            merged_ranges: RangeCache::new(&cache_budget, DEFAULT_BYTES),
            multi_range,
            multi_range_max_ranges: multi_range_max_ranges.clamp(2, 64),
            multi_range_unsupported: RefCell::new(FxHashSet::default()),
            trace,
            max_inflate_bytes: DEFAULT_MAX_INFLATE_BYTES,
            cache_budget,
            #[cfg(feature = "zstd-pages")]
            zstd_decoder: CachedZstdDecoder::default(),
            #[cfg(feature = "zstd-pages")]
            zstd_raw_decoder: CachedZstdDecoder::default(),
        }
    }

    pub fn with_cache_budget(mut self, bytes: usize) -> Self {
        self.cache_budget = crate::budget::CacheBudget::new(bytes);
        self.with_range_cache(DEFAULT_BYTES)
    }

    pub fn with_range_cache(mut self, bytes: usize) -> Self {
        self.merged_ranges = RangeCache::new(&self.cache_budget, bytes);
        self
    }

    pub fn with_max_inflate_bytes(mut self, limit: u64) -> Self {
        self.max_inflate_bytes = limit.max(1);
        self
    }

    /// Inflate gzip or Zstd using the cached `DCtx` under this I/O layer's cap.
    pub fn inflate(&self, compressed: &[u8]) -> Result<Bytes> {
        #[cfg(feature = "zstd-pages")]
        if is_zstd(compressed) {
            return self.zstd_raw_decoder.decompress(compressed, None, self.max_inflate_bytes);
        }
        inflate_limited(compressed, self.max_inflate_bytes)
    }

    pub async fn fetch_optional(&self, url: &str) -> Result<Option<Bytes>> {
        self.trace.request(url, 0);
        match self.transport.fetch(FetchRequest { url: url.to_string(), ranges: Vec::new() }).await? {
            FetchResponse::Missing => Ok(None),
            FetchResponse::Ok(mut parts) => {
                let bytes = parts.pop().unwrap_or_else(Bytes::empty);
                self.trace.bytes(url, bytes.len());
                Ok(Some(bytes))
            }
        }
    }

    pub async fn fetch(&self, url: &str) -> Result<Bytes> {
        match self.fetch_optional(url).await? {
            Some(bytes) => Ok(bytes),
            None => Err(Error::new(format!("Unable to fetch {url}"))),
        }
    }

    pub async fn fetch_json_optional(&self, url: &str) -> Result<Option<serde_json::Value>> {
        match self.fetch_optional(url).await? {
            None => Ok(None),
            Some(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        }
    }

    pub async fn fetch_gzip(&self, url: &str) -> Result<Bytes> {
        let compressed = self.fetch(url).await?;
        self.inflate(&compressed)
    }

    /// `.gz` / `.zst` manifests are inflated; others are parsed as-is.
    pub async fn fetch_manifest_json(&self, url: &str) -> Result<Option<serde_json::Value>> {
        let Some(raw) = self.fetch_optional(url).await? else { return Ok(None) };
        let bytes = if url.ends_with(".gz") || url.ends_with(".zst") || is_zstd(&raw) || is_gzip(&raw) {
            self.inflate(&raw)?
        } else {
            raw
        };
        Ok(Some(serde_json::from_slice(&bytes)?))
    }

    pub async fn fetch_range(&self, url: &str, offset: u64, length: u64) -> Result<Bytes> {
        let mut parts = self.fetch_ranges_raw(url, vec![ByteRange { offset, length }]).await?;
        Ok(parts.pop().unwrap_or_else(Bytes::empty))
    }

    async fn fetch_ranges_raw(&self, url: &str, ranges: Vec<ByteRange>) -> Result<Vec<Bytes>> {
        self.trace.request(url, ranges.len());
        let count = ranges.len();
        match self.transport.fetch(FetchRequest { url: url.to_string(), ranges }).await? {
            FetchResponse::Missing => Err(Error::new(format!("Range request failed for {url}"))),
            FetchResponse::Ok(parts) => {
                if parts.len() != count {
                    return Err(Error::new(format!("Range request failed for {url}")));
                }
                for part in &parts {
                    self.trace.bytes(url, part.len());
                }
                Ok(parts)
            }
        }
    }

    pub async fn fetch_ranges(&self, url: &str, ranges: Vec<ByteRange>) -> Result<Vec<Bytes>> {
        if ranges.len() <= 1 || !self.multi_range || self.multi_range_unsupported.borrow().contains(url_origin(url)) {
            if ranges.len() == 1 {
                return self.fetch_ranges_raw(url, ranges).await;
            }
            let futures = ranges.into_iter().map(|range| self.fetch_range(url, range.offset, range.length));
            return try_join_all(futures).await;
        }
        let mut out = Vec::with_capacity(ranges.len());
        for chunk in ranges.chunks(self.multi_range_max_ranges) {
            match self.fetch_ranges_raw(url, chunk.to_vec()).await {
                Ok(parts) => out.extend(parts),
                Err(_) => {
                    self.multi_range_unsupported.borrow_mut().insert(url_origin(url).to_string());
                    let futures = chunk.iter().map(|range| self.fetch_range(url, range.offset, range.length));
                    out.extend(try_join_all(futures).await?);
                }
            }
        }
        Ok(out)
    }

    pub async fn read_range_groups<T, U, R>(&self, groups: Vec<RangeGroup<T>>, url_for: U, read: R) -> Result<()>
    where
        U: Fn(&RangeGroup<T>) -> String,
        R: Fn(&RangeGroup<T>, Bytes) -> Result<()>,
    {
        if groups.is_empty() {
            return Ok(());
        }
        let mut batches: Vec<(String, Vec<RangeGroup<T>>)> = Vec::new();
        let mut batch_index: FxHashMap<String, usize> = FxHashMap::default();
        for group in groups {
            let url = url_for(&group);
            if let Some(&idx) = batch_index.get(&url) {
                batches[idx].1.push(group);
            } else {
                let idx = batches.len();
                batch_index.insert(url.clone(), idx);
                batches.push((url, vec![group]));
            }
        }
        let read = &read;
        let futures = batches.into_iter().map(|(url, batch)| async move {
            let mut parts = Vec::with_capacity(batch.len());
            for group in batch {
                self.merged_ranges.partition(&url, group, &mut parts);
            }
            let missing = parts
                .iter()
                .filter(|(_, hit)| hit.is_none())
                .map(|(group, _)| ByteRange { offset: group.start, length: group.end - group.start })
                .collect();
            let mut fetched = self.fetch_ranges(&url, missing).await?.into_iter();
            let mut first_error = None;
            for (group, hit) in parts {
                let from_cache = hit.is_some();
                let buffer = hit.or_else(|| fetched.next()).ok_or_else(|| Error::new(format!("Missing range for {url}")))?;
                if buffer.len() as u64 != group.end - group.start {
                    return Err(Error::new(format!("Incorrect range length for {url}")));
                }
                if let Err(error) = read(&group, buffer.clone()) {
                    self.merged_ranges.invalidate(&url);
                    first_error.get_or_insert(error);
                } else if !from_cache && group.items.len() > 1 && first_error.is_none() {
                    let exact = group.items.iter().fold(0u64, |n, (pointer, _)| n.saturating_add(pointer.length));
                    if exact < group.end - group.start {
                        self.merged_ranges.store(&url, group.start, group.end, buffer);
                    }
                }
            }
            match first_error {
                Some(error) => Err(error),
                None => Ok(()),
            }
        });
        try_join_all(futures).await.map(|_| ())
    }
}

pub const DEFAULT_MAX_INFLATE_BYTES: u64 = 512 << 20;

pub fn inflate(compressed: &[u8]) -> Result<Bytes> {
    inflate_limited(compressed, DEFAULT_MAX_INFLATE_BYTES)
}

/// Transparently inflate Zstd (`0x28 B5 2F FD`) or gzip (`0x1F 0x8B`), refusing
/// outputs larger than `limit` bytes.
pub fn inflate_limited(compressed: &[u8], limit: u64) -> Result<Bytes> {
    inflate_limited_hint(compressed, limit, None)
}

pub fn inflate_limited_hint(compressed: &[u8], limit: u64, logical_hint: Option<u64>) -> Result<Bytes> {
    #[cfg(feature = "zstd-pages")]
    if is_zstd(compressed) {
        if let Some(frame_size) = zstd::zstd_safe::get_frame_content_size(compressed).ok().flatten() {
            if frame_size > limit {
                return Err(Error::new(format!(
                    "Rangefind refused to inflate a zstd object beyond {limit} bytes."
                )));
            }
            let target = frame_size as usize;
            let mut dctx = zstd::zstd_safe::DCtx::create();
            let mut out = vec![0u8; target];
            let written = dctx
                .decompress(&mut out, compressed)
                .map_err(|code| Error::new(format!("Rangefind could not inflate a zstd object (code {code}).")))?;
            out.truncate(written);
            return Ok(Bytes::new(out));
        }
        return decompress_zstd_streaming(compressed, limit);
    }
    let decoder = flate2::read::MultiGzDecoder::new(compressed);
    let hint = logical_hint
        .map(|h| h.min(limit))
        .unwrap_or_else(|| (compressed.len() as u64).saturating_mul(4).min(limit));
    let mut out = Vec::with_capacity(usize::try_from(hint).unwrap_or(0));
    decoder
        .take(limit.saturating_add(1))
        .read_to_end(&mut out)
        .map_err(|error| Error::new(format!("Rangefind could not inflate a compressed object: {error}")))?;
    if out.len() as u64 > limit {
        return Err(Error::new(format!(
            "Rangefind refused to inflate a compressed object beyond {limit} bytes (raise the maxInflateBytes option if the index really holds objects this large)."
        )));
    }
    Ok(Bytes::new(out))
}

pub fn group_item_bytes(group_buffer: &Bytes, group_start: u64, pointer: &Pointer) -> Bytes {
    let start = usize::try_from(pointer.offset.saturating_sub(group_start)).unwrap_or(usize::MAX);
    let length = usize::try_from(pointer.length).unwrap_or(usize::MAX);
    group_buffer.slice(start, start.saturating_add(length))
}

/// Verify checksum (inline XXH3-64 or SHA-256) and transparently inflate Zstd
/// or gzip, pre-allocating to `pointer.logical_length`.
pub fn inflate_object(compressed: &Bytes, pointer: &Pointer, label: &str, verify: bool) -> Result<Bytes> {
    if verify {
        crate::codec::verify_pointer(compressed, pointer, label)?;
    }
    let limit = match pointer.logical_length {
        Some(logical) => logical.saturating_mul(4).saturating_add(1 << 20).min(DEFAULT_MAX_INFLATE_BYTES),
        None => DEFAULT_MAX_INFLATE_BYTES,
    };
    inflate_limited_hint(compressed, limit, pointer.logical_length)
}

pub fn plan_groups<T>(items: Vec<(Pointer, T)>, plan: &RangePlan) -> Vec<RangeGroup<T>> {
    group_ranges(items, plan)
}

pub fn reject_all<T: Clone>(promises: impl IntoIterator<Item = Promise<T>>, error: &Error) {
    for promise in promises {
        promise.reject(error.clone());
    }
}
