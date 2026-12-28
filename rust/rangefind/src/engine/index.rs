//! Single-index engine state with:
//! - Pre-registered `u16` field IDs (`doc_value_cache` keyed by `(u16, bool, u32)`)
//! - O(1) hash-indexed LRU for `query_plan_cache` / `seen_query_plans`
//! - Pre-parsed `base_url` fast-path resolution
//! - Cached `PageLayout` for primary and extra doc pages
//! - Progressive soft-OR `min_should_match_for`.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use rustc_hash::FxHashMap;
use serde_json::Value;

use crate::analysis::Analyzer;
use crate::budget::CacheBudget;
use crate::codec::directory::{DirectoryPage, DirectoryRoot};
use crate::codec::doc_values::{Codes, DocValueChunk, DocValuesMeta};
use crate::codec::filter_bitmap::FilterBitmap;
use crate::codec::postings::{PostingManifest, PostingSegment};
use crate::codec::sort_tree::{DocValueSortDirectory, SortPage};
use crate::error::{Error, Result};
use crate::pointer::Pointer;
use crate::rt::{Promise, PromiseCache, PromiseSlot, Runtime};
use crate::util::json::{path, to_number, truthy};

use super::docs::PageLayout;
use super::io::Io;
use super::options::EngineOptions;

/// O(1) hash-indexed LRU map with bounded capacity (zero unsafe, zero linear scans).
pub struct LruMap<V> {
    cap: usize,
    map: FxHashMap<String, usize>,
    nodes: Vec<Option<LruEntry<V>>>,
    free: Vec<usize>,
    head: usize,
    tail: usize,
    len: usize,
}

struct LruEntry<V> {
    key: String,
    value: V,
    prev: usize,
    next: usize,
}

const NONE: usize = usize::MAX;

impl<V> LruMap<V> {
    pub fn new() -> Self {
        Self { cap: 0, map: FxHashMap::default(), nodes: Vec::new(), free: Vec::new(), head: NONE, tail: NONE, len: 0 }
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self { cap, ..Self::new() }
    }

    fn unlink(&mut self, idx: usize) {
        let (prev, next) = match self.nodes[idx].as_ref() {
            Some(n) => (n.prev, n.next),
            None => return,
        };
        if prev != NONE {
            if let Some(p) = self.nodes[prev].as_mut() { p.next = next; }
        } else {
            self.head = next;
        }
        if next != NONE {
            if let Some(n) = self.nodes[next].as_mut() { n.prev = prev; }
        } else {
            self.tail = prev;
        }
        if let Some(n) = self.nodes[idx].as_mut() {
            n.prev = NONE;
            n.next = NONE;
        }
    }

    fn link_tail(&mut self, idx: usize) {
        if let Some(n) = self.nodes[idx].as_mut() {
            n.prev = self.tail;
            n.next = NONE;
        }
        if self.tail != NONE {
            if let Some(t) = self.nodes[self.tail].as_mut() { t.next = idx; }
        } else {
            self.head = idx;
        }
        self.tail = idx;
    }

    pub fn get_cloned(&mut self, key: &str) -> Option<V>
    where
        V: Clone,
    {
        let &idx = self.map.get(key)?;
        if self.tail != idx {
            self.unlink(idx);
            self.link_tail(idx);
        }
        self.nodes[idx].as_ref().map(|n| n.value.clone())
    }

    pub fn insert(&mut self, key: String, value: V, max_len: usize) {
        let cap = if max_len > 0 { max_len } else { self.cap };
        if cap == 0 { return; }
        if let Some(&idx) = self.map.get(&key) {
            if let Some(n) = self.nodes[idx].as_mut() {
                n.value = value;
            }
            if self.tail != idx {
                self.unlink(idx);
                self.link_tail(idx);
            }
            return;
        }
        let idx = if let Some(slot) = self.free.pop() {
            self.nodes[slot] = Some(LruEntry { key: key.clone(), value, prev: NONE, next: NONE });
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(Some(LruEntry { key: key.clone(), value, prev: NONE, next: NONE }));
            slot
        };
        self.link_tail(idx);
        self.map.insert(key, idx);
        self.len += 1;
        while self.len > cap && self.head != NONE {
            let old = self.head;
            self.unlink(old);
            if let Some(node) = self.nodes[old].take() {
                self.map.remove(&node.key);
            }
            self.free.push(old);
            self.len -= 1;
        }
    }

    pub fn remove(&mut self, key: &str) -> Option<V> {
        let idx = self.map.remove(key)?;
        self.unlink(idx);
        let node = self.nodes[idx].take()?;
        self.free.push(idx);
        self.len = self.len.saturating_sub(1);
        Some(node.value)
    }

    pub fn remove_if(&mut self, key: &str, pred: impl FnOnce(&V) -> bool) {
        let Some(&idx) = self.map.get(key) else { return };
        let matches = self.nodes[idx].as_ref().is_some_and(|n| pred(&n.value));
        if matches {
            let _ = self.remove(key);
        }
    }
}

/// A paged range directory (`createDirectoryState`).
pub struct DirectoryState {
    pub root_path: String,
    pub pages_path: String,
    pub pack_table: Vec<String>,
    pub root: PromiseSlot<Rc<DirectoryRoot>>,
    pub pages: PromiseCache<String, Rc<DirectoryPage>>,
}

impl DirectoryState {
    pub fn from_manifest(directory: &Value) -> Result<Rc<DirectoryState>> {
        Self::from_manifest_with_pages(directory, PromiseCache::new())
    }

    pub fn budgeted(directory: &Value, budget: &Rc<CacheBudget>, name: &'static str) -> Result<Rc<DirectoryState>> {
        Self::from_manifest_with_pages(directory, PromiseCache::budgeted(budget, name))
    }

    fn from_manifest_with_pages(directory: &Value, page_cache: PromiseCache<String, Rc<DirectoryPage>>) -> Result<Rc<DirectoryState>> {
        let root = directory.get("root").and_then(Value::as_str);
        let pages = directory.get("pages").and_then(Value::as_str);
        let (Some(root), Some(pages)) = (root, pages) else {
            return Err(Error::new("Rangefind index is missing a range directory."));
        };
        let table = directory.get("pack_table").or_else(|| directory.get("packs"));
        let pack_table = table
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .map(|item| match item {
                        Value::String(text) => text.clone(),
                        other => other.get("file").and_then(Value::as_str).unwrap_or("").to_string(),
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(Rc::new(DirectoryState {
            root_path: root.to_string(),
            pages_path: pages.to_string(),
            pack_table,
            root: PromiseSlot::default(),
            pages: page_cache,
        }))
    }

    pub fn optional_budgeted(directory: &Value, budget: &Rc<CacheBudget>, name: &'static str) -> Option<Rc<DirectoryState>> {
        if directory.is_null() {
            return None;
        }
        DirectoryState::budgeted(directory, budget, name).ok()
    }

    pub fn optional(directory: &Value) -> Option<Rc<DirectoryState>> {
        if directory.is_null() {
            return None;
        }
        DirectoryState::from_manifest(directory).ok()
    }

    pub fn page_path(&self, file: &str) -> String {
        let mut base = self.pages_path.clone();
        if !base.ends_with('/') {
            base.push('/');
        }
        base.push_str(file);
        base
    }
}

#[derive(Clone)]
pub struct TermHit {
    pub term: String,
    pub shard_name: Rc<str>,
    pub shard: Rc<PostingSegment>,
    pub entry: Rc<crate::codec::postings::TermEntry>,
}

pub struct ManifestInfo {
    pub total: usize,
    pub base_shard_depth: usize,
    pub max_shard_depth: usize,
    pub number_fields: HashMap<String, Value>,
    pub boolean_fields: HashSet<String>,
}

pub struct IndexEngine {
    pub manifest: RefCell<Value>,
    pub info: ManifestInfo,
    pub base_url: String,
    /// Pre-parsed base URL prefix ending in `/` for zero-parse relative joins.
    base_dir_prefix: Option<String>,
    pub options: EngineOptions,
    pub io: Rc<Io>,
    pub runtime: Runtime,
    pub analyzer: Rc<Analyzer>,
    pub verify_checksums: bool,
    pub posting_manifest: RefCell<Rc<PostingManifest>>,
    pub term_directory: Rc<DirectoryState>,
    pub query_bundle_directory: Option<Rc<DirectoryState>>,
    pub authority_directory: Option<Rc<DirectoryState>>,
    pub facet_directory: RefCell<Option<Rc<DirectoryState>>>,
    pub block_filter_fields: RefCell<HashSet<String>>,
    pub block_filter_indices: RefCell<FxHashMap<String, usize>>,
    pub facet_summary_uint32: Cell<bool>,
    pub top_k_block_budget: usize,

    /// Stable `String -> u16` field registry so `doc_value_cache` uses zero-alloc `(u16, bool, u32)` keys!
    field_ids: RefCell<FxHashMap<String, u16>>,
    /// Cached doc-page layouts (avoids re-parsing manifest segments per query).
    pub(super) primary_page_layout: RefCell<Option<Rc<PageLayout>>>,
    pub(super) extra_page_layout: RefCell<Option<Rc<PageLayout>>>,
    /// Optional custom per-corpus Zstd dictionary loaded once from manifest/pack.
    #[cfg(feature = "zstd-pages")]
    pub(super) custom_zstd_dict: RefCell<Option<(String, Rc<Vec<u8>>)>>,

    // Lazy manifests.
    pub full_manifest_loaded: Cell<bool>,
    pub full_manifest: PromiseSlot<bool>,
    pub doc_values: RefCell<Option<Rc<DocValuesMeta>>>,
    pub doc_values_slot: PromiseSlot<Option<Rc<DocValuesMeta>>>,
    pub doc_value_sorted: RefCell<Option<Rc<Value>>>,
    pub doc_value_sorted_slot: PromiseSlot<Option<Rc<Value>>>,
    pub filter_bitmaps: RefCell<Option<Rc<Value>>>,
    pub filter_bitmaps_slot: PromiseSlot<Option<Rc<Value>>>,
    pub facet_dictionaries: RefCell<Option<Rc<Value>>>,
    pub facet_dictionaries_slot: PromiseSlot<Option<Rc<Value>>>,
    pub codes: PromiseSlot<Rc<Codes>>,
    pub segment_manifest: PromiseSlot<Option<Rc<Value>>>,

    // Object caches.
    pub shard_cache: PromiseCache<String, Rc<PostingSegment>>,
    pub external_blocks: PromiseCache<(u64, usize), Rc<Vec<i32>>>,
    pub external_block_bytes: PromiseCache<(u64, usize), crate::util::bytes::Bytes>,
    pub doc_pointer_cache: PromiseCache<usize, Pointer>,
    pub packed_doc_cache: PromiseCache<usize, Value>,
    #[cfg(feature = "spatial-pages")]
    pub(super) spatial_windows: PromiseCache<usize, crate::util::bytes::Bytes>,
    pub doc_page_pointer_cache: PromiseCache<usize, Pointer>,
    pub extra_page_pointer_cache: PromiseCache<usize, Pointer>,
    pub doc_page_cache: PromiseCache<usize, Rc<Vec<Value>>>,
    pub extra_page_cache: PromiseCache<usize, Rc<Vec<Value>>>,
    pub doc_page_raw_cache: PromiseCache<usize, crate::util::bytes::Bytes>,
    pub extra_page_raw_cache: PromiseCache<usize, crate::util::bytes::Bytes>,
    /// Keyed by `(field_id: u16, is_lookup: bool, chunk_index: u32)` — zero heap allocs!
    pub doc_value_cache: PromiseCache<(u16, bool, u32), Rc<DocValueChunk>>,
    pub doc_value_sort_directories: PromiseCache<String, Option<Rc<DocValueSortDirectory>>>,
    pub doc_value_sort_pages: PromiseCache<(String, usize), Rc<SortPage>>,
    pub filter_bitmap_cache: PromiseCache<(String, String), Option<Rc<FilterBitmap>>>,
    pub facet_dictionary_cache: PromiseCache<String, Rc<Vec<Value>>>,
    pub query_bundle_cache: PromiseCache<String, Option<Rc<crate::codec::query_bundle::QueryBundle>>>,

    // O(1) hash-indexed LRU query plan caches.
    pub query_plan_cache: RefCell<LruMap<Promise<Rc<crate::analysis::QueryPlan>>>>,
    pub seen_query_plans: RefCell<LruMap<()>>,

    pub extensions: RefCell<HashMap<&'static str, Rc<dyn std::any::Any>>>,
}

fn usize_or(value: &Value, fallback: usize) -> usize {
    let number = to_number(value);
    if truthy(value) && number.is_finite() && number >= 0.0 {
        number as usize
    } else {
        fallback
    }
}

fn precompute_base_dir_prefix(base_url: &str) -> Option<String> {
    if !base_url.contains("://") || base_url.contains('?') || base_url.contains('#') {
        return None;
    }
    let dir = if base_url.ends_with('/') {
        base_url.to_string()
    } else {
        let slash = base_url.rfind('/')?;
        base_url[..=slash].to_string()
    };
    Some(dir)
}

fn build_block_filter_indices(manifest: &Value) -> FxHashMap<String, usize> {
    let mut map = FxHashMap::default();
    if let Some(filters) = manifest.get("block_filters").and_then(Value::as_array) {
        for (i, f) in filters.iter().enumerate() {
            if let Some(name) = f.get("name").and_then(Value::as_str) {
                map.insert(name.to_owned(), i);
            }
        }
    }
    map
}

impl IndexEngine {
    pub fn new(manifest: Value, base_url: String, mut options: EngineOptions, io: Rc<Io>, runtime: Runtime) -> Result<Self> {
        if truthy(path(&manifest, &["docs", "pages", "pointers", "file"])) && !truthy(path(&manifest, &["docs", "pointers", "file"])) {
            let overrides = path(&options.raw, &["rangePlans"]);
            let defaults = super::options::RangePlans::default();
            if overrides.get("docPagePointers").is_none() && options.range_plans.doc_page_pointers == defaults.doc_page_pointers {
                options.range_plans.doc_page_pointers = crate::pointer::RangePlan::new(4096.0, 4096.0, f64::INFINITY);
            }
            if overrides.get("docPages").is_none() && options.range_plans.doc_pages == defaults.doc_pages {
                options.range_plans.doc_pages = crate::pointer::RangePlan::new(8192.0, 8192.0, f64::INFINITY);
            }
        }
        let analyzer = Rc::new(crate::analysis::analyzer_from_manifest(&manifest)?);
        let verify_checksums = options.verify_checksums
            && (truthy(path(&manifest, &["features", "checksummedObjects"])) || truthy(path(&manifest, &["object_store", "checksum"])));
        let term_directory = DirectoryState::budgeted(path(&manifest, &["directory"]), &io.cache_budget, "termDirectoryPages")?;
        let query_bundle_directory =
            DirectoryState::optional_budgeted(path(&manifest, &["query_bundles", "directory"]), &io.cache_budget, "bundleDirectoryPages");
        let authority_directory =
            DirectoryState::optional_budgeted(path(&manifest, &["authority", "directory"]), &io.cache_budget, "authorityDirectoryPages");
        let facet_directory = DirectoryState::optional(path(&manifest, &["facet_dictionaries", "directory"]));
        let total = usize_or(path(&manifest, &["total"]), 0);
        let base_shard_depth = usize_or(path(&manifest, &["stats", "base_shard_depth"]), 3);
        let max_shard_depth = usize_or(
            path(&manifest, &["stats", "max_shard_depth"]),
            usize_or(path(&manifest, &["stats", "base_shard_depth"]), 5),
        );
        let number_fields: HashMap<String, Value> = manifest
            .get("numbers")
            .and_then(Value::as_array)
            .map(|fields| {
                fields
                    .iter()
                    .filter_map(|field| field.get("name").and_then(Value::as_str).map(|name| (name.to_string(), field.clone())))
                    .collect()
            })
            .unwrap_or_default();
        let boolean_fields: HashSet<String> = manifest
            .get("booleans")
            .and_then(Value::as_array)
            .map(|fields| fields.iter().filter_map(|field| field.get("name").and_then(Value::as_str).map(str::to_string)).collect())
            .unwrap_or_default();
        let default_budget = if to_number(path(&manifest, &["total"])) >= 1_000_000.0 { 128 } else { 0 };
        let top_k_block_budget = options.top_k_block_budget.unwrap_or(default_budget);
        let doc_values = match manifest.get("doc_values") {
            Some(value) if value.is_object() => Some(Rc::new(crate::codec::doc_values::doc_values_meta_from_json(value))),
            _ => None,
        };
        let full_manifest_loaded = !truthy(path(&manifest, &["lazy_manifests", "full"]));
        let budget = io.cache_budget.clone();
        let base_dir_prefix = precompute_base_dir_prefix(&base_url);
        let bf_indices = build_block_filter_indices(&manifest);
        let engine = IndexEngine {
            info: ManifestInfo { total, base_shard_depth, max_shard_depth, number_fields, boolean_fields },
            posting_manifest: RefCell::new(Rc::new(PostingManifest::from_manifest(&manifest))),
            block_filter_fields: RefCell::new(block_filter_names(&manifest)),
            block_filter_indices: RefCell::new(bf_indices),
            facet_summary_uint32: Cell::new(path(&manifest, &["features", "facetSummaryUint32"]) == &Value::Bool(true)),
            doc_value_sorted: RefCell::new(manifest.get("doc_value_sorted").filter(|v| v.is_object()).cloned().map(Rc::new)),
            filter_bitmaps: RefCell::new(manifest.get("filter_bitmaps").filter(|v| v.is_object()).cloned().map(Rc::new)),
            facet_dictionaries: RefCell::new(manifest.get("facet_dictionaries").filter(|v| v.is_object()).cloned().map(Rc::new)),
            manifest: RefCell::new(manifest),
            base_url,
            base_dir_prefix,
            options,
            io,
            runtime,
            analyzer,
            verify_checksums,
            term_directory,
            query_bundle_directory,
            authority_directory,
            facet_directory: RefCell::new(facet_directory),
            top_k_block_budget,
            field_ids: RefCell::new(FxHashMap::default()),
            primary_page_layout: RefCell::new(None),
            extra_page_layout: RefCell::new(None),
            #[cfg(feature = "zstd-pages")]
            custom_zstd_dict: RefCell::new(None),
            full_manifest_loaded: Cell::new(full_manifest_loaded),
            full_manifest: PromiseSlot::default(),
            doc_values: RefCell::new(doc_values),
            doc_values_slot: PromiseSlot::default(),
            doc_value_sorted_slot: PromiseSlot::default(),
            filter_bitmaps_slot: PromiseSlot::default(),
            facet_dictionaries_slot: PromiseSlot::default(),
            codes: PromiseSlot::default(),
            segment_manifest: PromiseSlot::default(),
            shard_cache: PromiseCache::budgeted(&budget, "postingSegments"),
            external_blocks: PromiseCache::budgeted(&budget, "postingBlocks"),
            external_block_bytes: PromiseCache::budgeted(&budget, "postingBlockBytes"),
            doc_pointer_cache: PromiseCache::budgeted(&budget, "docPointers"),
            packed_doc_cache: PromiseCache::budgeted(&budget, "docs"),
            #[cfg(feature = "spatial-pages")]
            spatial_windows: PromiseCache::budgeted(&budget, "docSpatialWindows"),
            doc_page_pointer_cache: PromiseCache::budgeted(&budget, "docPagePointers"),
            extra_page_pointer_cache: PromiseCache::budgeted(&budget, "extraPagePointers"),
            doc_page_cache: PromiseCache::budgeted(&budget, "docPages"),
            extra_page_cache: PromiseCache::budgeted(&budget, "extraPages"),
            doc_page_raw_cache: PromiseCache::budgeted(&budget, "docPageRaw"),
            extra_page_raw_cache: PromiseCache::budgeted(&budget, "extraPageRaw"),
            doc_value_cache: PromiseCache::budgeted(&budget, "docValues"),
            doc_value_sort_directories: PromiseCache::budgeted(&budget, "docValueSortDirectories"),
            doc_value_sort_pages: PromiseCache::budgeted(&budget, "docValueSortPages"),
            filter_bitmap_cache: PromiseCache::budgeted(&budget, "filterBitmaps"),
            facet_dictionary_cache: PromiseCache::budgeted(&budget, "facetDictionaries"),
            query_bundle_cache: PromiseCache::budgeted(&budget, "queryBundles"),
            query_plan_cache: RefCell::new(LruMap::new()),
            seen_query_plans: RefCell::new(LruMap::new()),
            extensions: RefCell::new(HashMap::new()),
        };
        engine.register_known_fields();
        Ok(engine)
    }

    fn register_known_fields(&self) {
        for name in self.info.number_fields.keys() {
            let _ = self.field_id(name);
        }
        for name in &self.info.boolean_fields {
            let _ = self.field_id(name);
        }
        for name in self.block_filter_fields.borrow().iter() {
            let _ = self.field_id(name);
        }
        if let Some(dv) = self.doc_values_meta() {
            for field in &dv.fields {
                let _ = self.field_id(&field.name);
            }
        }
    }

    /// Return the stable `u16` ID for `field` (zero alloc on cache hits!).
    #[inline]
    pub fn field_id(&self, name: &str) -> u16 {
        if let Some(&id) = self.field_ids.borrow().get(name) {
            return id;
        }
        let mut map = self.field_ids.borrow_mut();
        if let Some(&id) = map.get(name) {
            return id;
        }
        let next = map.len().min(u16::MAX as usize) as u16;
        map.insert(name.to_owned(), next);
        next
    }

    /// Resolve the precomputed index of a `block_filters` field in O(1).
    #[inline]
    pub fn block_filter_index(&self, name: &str) -> Option<usize> {
        self.block_filter_indices.borrow().get(name).copied()
    }

    pub fn manifest_value(&self) -> Value {
        self.manifest.borrow().clone()
    }

    pub fn manifest_at(&self, keys: &[&str]) -> Value {
        path(&self.manifest.borrow(), keys).clone()
    }

    pub fn total(&self) -> usize {
        self.info.total
    }

    /// Fast-path URL join using the pre-parsed `base_url` prefix.
    #[inline]
    pub fn url(&self, relative: &str) -> String {
        if let Some(prefix) = &self.base_dir_prefix {
            if !relative.is_empty()
                && !relative.starts_with('/')
                && !relative.starts_with('.')
                && !relative.contains("://")
                && !relative.contains("..")
            {
                let mut out = String::with_capacity(prefix.len() + relative.len());
                out.push_str(prefix);
                out.push_str(relative);
                return out;
            }
        }
        crate::transport::resolve_url(&self.base_url, relative)
    }

    pub fn doc_values_meta(&self) -> Option<Rc<DocValuesMeta>> {
        self.doc_values.borrow().clone()
    }

    pub fn doc_value_sorted_meta(&self) -> Option<Rc<Value>> {
        self.doc_value_sorted.borrow().clone()
    }

    pub fn filter_bitmaps_meta(&self) -> Option<Rc<Value>> {
        self.filter_bitmaps.borrow().clone()
    }

    pub fn extension<T: 'static>(&self, key: &'static str) -> Option<Rc<T>> {
        self.extensions.borrow().get(key).cloned().and_then(|value| value.downcast::<T>().ok())
    }

    pub fn set_extension<T: 'static>(&self, key: &'static str, value: Rc<T>) {
        self.extensions.borrow_mut().insert(key, value);
    }

    pub fn cache_budget(&self) -> &Rc<crate::budget::CacheBudget> {
        &self.io.cache_budget
    }

    #[cfg(feature = "zstd-pages")]
    pub fn set_custom_zstd_dict(&self, dict_id: String, bytes: Vec<u8>) {
        *self.custom_zstd_dict.borrow_mut() = Some((dict_id, Rc::new(bytes)));
    }

    pub(crate) fn refresh_from_manifest(&self) -> Result<()> {
        let manifest = self.manifest.borrow();
        if let Some(value) = manifest.get("doc_values").filter(|v| v.is_object()) {
            *self.doc_values.borrow_mut() = Some(Rc::new(crate::codec::doc_values::doc_values_meta_from_json(value)));
        }
        *self.doc_value_sorted.borrow_mut() = manifest.get("doc_value_sorted").filter(|v| v.is_object()).cloned().map(Rc::new);
        *self.filter_bitmaps.borrow_mut() = manifest.get("filter_bitmaps").filter(|v| v.is_object()).cloned().map(Rc::new);
        let facet_dictionaries = manifest.get("facet_dictionaries").filter(|v| v.is_object()).cloned().map(Rc::new);
        *self.facet_directory.borrow_mut() =
            facet_dictionaries.as_ref().and_then(|meta| DirectoryState::optional(path(meta, &["directory"])));
        *self.facet_dictionaries.borrow_mut() = facet_dictionaries;
        *self.block_filter_fields.borrow_mut() = block_filter_names(&manifest);
        *self.block_filter_indices.borrow_mut() = build_block_filter_indices(&manifest);
        self.facet_summary_uint32.set(path(&manifest, &["features", "facetSummaryUint32"]) == &Value::Bool(true));
        *self.posting_manifest.borrow_mut() = Rc::new(PostingManifest::from_manifest(&manifest));
        *self.primary_page_layout.borrow_mut() = None;
        *self.extra_page_layout.borrow_mut() = None;
        drop(manifest);
        self.register_known_fields();
        Ok(())
    }
}

fn block_filter_names(manifest: &Value) -> HashSet<String> {
    manifest
        .get("block_filters")
        .and_then(Value::as_array)
        .map(|filters| filters.iter().filter_map(|f| f.get("name").and_then(Value::as_str).map(str::to_string)).collect())
        .unwrap_or_default()
}

pub(super) fn lexical_terms(base: &[String]) -> &[String] {
    match base.split_last() {
        Some((last, words)) if last.contains('_') => words,
        _ => base,
    }
}

pub(super) fn required_term_hits(base: &[String]) -> usize {
    min_should_match_for(lexical_terms(base).len())
}

/// Precision-first `minShouldMatchFor`:
/// - For `<= 4` terms, requires all base terms so short multi-word queries
///   (`"Radio France"`, `"static search"`) keep crisp precision and exact counts.
/// - For `> 4` terms, requires `count - count / 2` (50%+).
#[inline]
pub fn min_should_match_for(count: usize) -> usize {
    if count == 0 {
        0
    } else if count <= 4 {
        count
    } else {
        (count - count / 2).max(1)
    }
}
