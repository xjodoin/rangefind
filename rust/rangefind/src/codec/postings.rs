//! Posting segments (`rfsegpost-v6` legacy + **`rfsegpost-v7`** Rangefind 2.0)
//! and posting block codecs including **BP128** (`u32` delta bit-packing +
//! quantized `u16` impacts, zero `Vec<f64>` / `powi`!).
//!
//! `rfsegpost-v7` features:
//! - Front-coded UTF-8 term table + restart table + fixed-width entry offset
//!   index directly over `Bytes` (zero eager parsing of unused terms!).
//! - Doc-ID-ordered 128-doc blocks with BP128 delta-bitpacked `u32` doc IDs,
//!   quantized `u16` impacts, fixed block `max_impact`/`doc_min`/`doc_max`,
//!   superblock max bounds, optional `doc_ranges`, `impact_tiers`, and
//!   `block_filters`.
//! - Inline raw 8-byte `xxh3_64` checksums instead of 64-byte hex SHA-256 strings.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::rc::Rc;

use rustc_hash::FxHashMap;
use serde_json::Value;

use super::binary::{check_magic, POSTING_SEGMENT_MAGIC};
use super::{byte_at, default_pack_file, read_utf8, string_table};
use crate::error::{Error, Result};
use crate::pointer::{Checksum, Pointer};
use crate::util::bytes::{Bytes, Reader};
use crate::util::json;

pub const POSTING_SEGMENT_FORMAT: &str = "rfsegpost-v6";
pub const POSTING_SEGMENT_V7_FORMAT: &str = "rfsegpost-v7";
const POSTING_SEGMENT_FORMAT_VERSION: u64 = 6;
const POSTING_SEGMENT_V7_VERSION: u64 = 7;
pub const POSTING_BLOCK_V7_SIZE: usize = 128;
const V7_TERM_RESTART: usize = 16;

pub const POSTING_BLOCK_CODEC_PAIR_VARINT: &str = "pair-varint-v1";
pub const POSTING_BLOCK_CODEC_IMPACT_RUNS: &str = "impact-runs-v1";
pub const POSTING_BLOCK_CODEC_IMPACT_BITSET: &str = "impact-bitset-v1";
pub const POSTING_BLOCK_CODEC_PARTITIONED_DELTAS: &str = "partitioned-deltas-v1";
pub const POSTING_BLOCK_CODEC_BP128: &str = "bp128-v1";

/// Posting block codec (`block.codec`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum BlockCodec {
    #[default]
    PairVarint,
    ImpactRuns,
    ImpactBitset,
    PartitionedDeltas,
    Bp128,
}

impl BlockCodec {
    pub fn from_code(code: u64) -> BlockCodec {
        match code {
            1 => BlockCodec::ImpactRuns,
            2 => BlockCodec::ImpactBitset,
            3 => BlockCodec::PartitionedDeltas,
            4 => BlockCodec::Bp128,
            _ => BlockCodec::PairVarint,
        }
    }

    pub fn from_name(name: &str) -> BlockCodec {
        match name {
            POSTING_BLOCK_CODEC_IMPACT_RUNS => BlockCodec::ImpactRuns,
            POSTING_BLOCK_CODEC_IMPACT_BITSET => BlockCodec::ImpactBitset,
            POSTING_BLOCK_CODEC_PARTITIONED_DELTAS => BlockCodec::PartitionedDeltas,
            POSTING_BLOCK_CODEC_BP128 => BlockCodec::Bp128,
            _ => BlockCodec::PairVarint,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            BlockCodec::PairVarint => POSTING_BLOCK_CODEC_PAIR_VARINT,
            BlockCodec::ImpactRuns => POSTING_BLOCK_CODEC_IMPACT_RUNS,
            BlockCodec::ImpactBitset => POSTING_BLOCK_CODEC_IMPACT_BITSET,
            BlockCodec::PartitionedDeltas => POSTING_BLOCK_CODEC_PARTITIONED_DELTAS,
            BlockCodec::Bp128 => POSTING_BLOCK_CODEC_BP128,
        }
    }
}

// ---------------------------------------------------------------------------
// Block filter summaries
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub struct BlockFilterDef {
    pub name: String,
    pub kind: String,
    pub type_: String,
    pub words: usize,
}

impl BlockFilterDef {
    pub fn from_json(value: &Value) -> BlockFilterDef {
        BlockFilterDef {
            name: value.get("name").map(property_key).unwrap_or_else(|| "undefined".to_string()),
            kind: value.get("kind").and_then(Value::as_str).unwrap_or("").to_string(),
            type_: value.get("type").and_then(Value::as_str).unwrap_or("").to_string(),
            words: {
                let n = json::to_number(json::path(value, &["words"]));
                if n.is_finite() && n > 0.0 {
                    n.ceil() as usize
                } else {
                    0
                }
            },
        }
    }

    pub fn is_facet(&self) -> bool {
        self.kind == "facet"
    }

    pub fn is_number(&self) -> bool {
        self.kind == "number"
    }
}

pub(crate) fn property_key(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Null => "null".to_string(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => json::js_number_to_string(number.as_f64().unwrap_or(f64::NAN)),
        Value::Array(_) | Value::Object(_) => value.to_string(),
    }
}

pub fn block_filter_defs(manifest: &Value) -> Rc<[BlockFilterDef]> {
    match manifest.get("block_filters").and_then(Value::as_array) {
        Some(items) => items.iter().map(BlockFilterDef::from_json).collect(),
        None => Rc::from(Vec::new()),
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum FilterSummary {
    Facet { words: Vec<u64> },
    Number { min: Option<f64>, max: Option<f64> },
    Boolean { min: u64, max: u64 },
}

#[derive(Clone, Debug, PartialEq)]
pub struct BlockFilters {
    pub defs: Rc<[BlockFilterDef]>,
    pub values: Vec<FilterSummary>,
}

impl BlockFilters {
    pub fn empty() -> BlockFilters {
        BlockFilters { defs: Rc::from(Vec::new()), values: Vec::new() }
    }

    #[inline]
    pub fn get_idx(&self, idx: usize) -> Option<&FilterSummary> {
        self.values.get(idx)
    }

    pub fn get(&self, field: &str) -> Option<&FilterSummary> {
        (0..self.values.len()).rev().find(|&i| self.defs[i].name == field).map(|i| &self.values[i])
    }

    pub fn entries(&self) -> Vec<(&str, &FilterSummary)> {
        let mut out: Vec<(&str, &FilterSummary)> = Vec::new();
        for (i, value) in self.values.iter().enumerate() {
            let name = self.defs[i].name.as_str();
            match out.iter_mut().find(|(key, _)| *key == name) {
                Some(slot) => slot.1 = value,
                None => out.push((name, value)),
            }
        }
        out
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

pub(crate) fn data_view_error() -> Error {
    Error::new("Offset is outside the bounds of the DataView")
}

pub(crate) fn f64_view_at(bytes: &[u8], pos: usize) -> Result<f64> {
    if pos > bytes.len() {
        return Err(Error::new(format!("Start offset {pos} is outside the bounds of the buffer")));
    }
    if pos + 8 > bytes.len() {
        return Err(Error::new("Invalid DataView length 8"));
    }
    Ok(f64::from_le_bytes(bytes[pos..pos + 8].try_into().expect("8 bytes")))
}

pub(crate) fn read_f64_checked(reader: &mut Reader) -> Result<f64> {
    let value = f64_view_at(reader.bytes, reader.pos)?;
    reader.pos += 8;
    Ok(value)
}

pub fn read_block_filter_summary(reader: &mut Reader, defs: &Rc<[BlockFilterDef]>) -> Result<BlockFilters> {
    let mut values = Vec::with_capacity(defs.len());
    for def in defs.iter() {
        if def.is_facet() {
            let mut words = Vec::with_capacity(def.words);
            for _ in 0..def.words {
                words.push(reader.varint());
            }
            values.push(FilterSummary::Facet { words });
        } else if def.is_number() {
            let has_values = byte_at(reader.bytes, reader.pos) == Some(1);
            reader.pos += 1;
            if has_values {
                let min = read_f64_checked(reader)?;
                let max = read_f64_checked(reader)?;
                values.push(FilterSummary::Number { min: Some(min), max: Some(max) });
            } else {
                values.push(FilterSummary::Number { min: None, max: None });
            }
        } else {
            let min = reader.varint();
            let max = reader.varint();
            values.push(FilterSummary::Boolean { min, max });
        }
    }
    Ok(BlockFilters { defs: defs.clone(), values })
}

fn push_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn write_block_filter_summary(out: &mut Vec<u8>, defs: &[BlockFilterDef], values: &[FilterSummary]) {
    for (i, def) in defs.iter().enumerate() {
        match values.get(i) {
            Some(FilterSummary::Facet { words }) => {
                for w in 0..def.words {
                    push_varint(out, words.get(w).copied().unwrap_or(0));
                }
            }
            Some(FilterSummary::Number { min: Some(min), max: Some(max) }) => {
                out.push(1);
                out.extend_from_slice(&min.to_le_bytes());
                out.extend_from_slice(&max.to_le_bytes());
            }
            Some(FilterSummary::Number { .. }) => out.push(0),
            Some(FilterSummary::Boolean { min, max }) => {
                push_varint(out, *min);
                push_varint(out, *max);
            }
            None => {
                if def.is_facet() {
                    for _ in 0..def.words { out.push(0); }
                } else if def.is_number() {
                    out.push(0);
                } else {
                    out.push(0);
                    out.push(0);
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Segment structure
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub struct PostingManifest {
    pub block_filters: Rc<[BlockFilterDef]>,
    pub posting_block_packs: Vec<String>,
    pub object_pointers: bool,
}

impl Default for PostingManifest {
    fn default() -> Self {
        PostingManifest { block_filters: Rc::from(Vec::new()), posting_block_packs: Vec::new(), object_pointers: false }
    }
}

impl PostingManifest {
    pub fn from_manifest(manifest: &Value) -> PostingManifest {
        let store = json::path(manifest, &["object_store"]);
        let table = {
            let primary = json::path(store, &["pack_table", "postingBlocks"]);
            if json::truthy(primary) { primary } else { json::path(store, &["packs", "postingBlocks"]) }
        };
        let object_pointers = json::path(store, &["pointer_format"]).as_str() == Some("rfbp-v1")
            || json::truthy(json::path(manifest, &["features", "checksummedObjects"]));
        PostingManifest { block_filters: block_filter_defs(manifest), posting_block_packs: string_table(table), object_pointers }
    }

    fn block_pack(&self, index: u64) -> String {
        match self.posting_block_packs.get(index as usize) {
            Some(file) if !file.is_empty() => file.clone(),
            _ => default_pack_file(index),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DocRangeBound {
    pub index: i64,
    pub max_impact: i64,
    pub quantized_max_impact: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocRanges {
    pub range_size: i64,
    pub scale: i64,
    pub range_count: i64,
    pub quantization_bits: i64,
    pub ranges: Vec<DocRangeBound>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImpactTier {
    pub max_impact: i64,
    pub first: usize,
    pub count: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImpactTiers {
    pub blocks: Vec<i32>,
    pub tiers: Vec<ImpactTier>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PostingBlock {
    pub offset: usize,
    pub row_count: u64,
    pub max_impact: i64,
    pub max_impact_doc: i64,
    pub doc_min: i64,
    pub doc_max: i64,
    pub codec: BlockCodec,
    pub filters: BlockFilters,
    pub range: Option<Pointer>,
    pub doc_ranges: Option<Vec<DocRangeBound>>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Superblock {
    pub first_block: usize,
    pub block_count: usize,
    pub row_count: u64,
    pub max_impact: i64,
    pub max_impact_doc: i64,
    pub doc_min: i64,
    pub doc_max: i64,
    pub filters: BlockFilters,
}

#[derive(Debug)]
pub struct TermEntry {
    pub uid: u64,
    pub df: u64,
    pub count: u64,
    pub offset: usize,
    pub byte_length: usize,
    pub block_size: u64,
    pub external: bool,
    pub is_v7: bool,
    pub blocks: Vec<PostingBlock>,
    pub superblocks: Vec<Superblock>,
    pub doc_ranges: Option<DocRanges>,
    pub impact_tiers: Option<ImpactTiers>,
    pub block_postings: RefCell<HashMap<usize, Rc<Vec<i32>>>>,
    pub postings: RefCell<Option<Rc<Vec<i32>>>>,
}

impl TermEntry {
    pub fn format(&self) -> &'static str {
        if self.is_v7 { POSTING_SEGMENT_V7_FORMAT } else { POSTING_SEGMENT_FORMAT }
    }
}

#[derive(Debug)]
struct V7Index {
    term_count: usize,
    restart_count: usize,
    restart_table_pos: usize,
    entry_offsets_pos: usize,
    term_table_pos: usize,
    term_table_end: usize,
    meta_pos: usize,
    flags: u64,
    manifest: PostingManifest,
    parsed_cache: RefCell<FxHashMap<String, Rc<TermEntry>>>,
}

#[derive(Debug)]
pub struct PostingSegment {
    pub bytes: Bytes,
    pub data_start: usize,
    /// Terms in file order (populated eagerly for v6; empty on v7 unless materialized via `iter_all_terms`).
    pub terms: Vec<(String, Rc<TermEntry>)>,
    index: HashMap<String, usize>,
    v7: Option<V7Index>,
    pub decoded_bytes: Cell<usize>,
}

impl PostingSegment {
    pub fn format(&self) -> &'static str {
        if self.v7.is_some() { POSTING_SEGMENT_V7_FORMAT } else { POSTING_SEGMENT_FORMAT }
    }

    pub fn is_v7(&self) -> bool {
        self.v7.is_some()
    }

    pub fn term(&self, term: &str) -> Option<Rc<TermEntry>> {
        if let Some(v7) = &self.v7 {
            if let Some(cached) = v7.parsed_cache.borrow().get(term) {
                return Some(cached.clone());
            }
            let idx = find_term_v7(&self.bytes, v7, term)?;
            let entry = Rc::new(parse_term_entry_v7(&self.bytes, v7, idx).ok()?);
            v7.parsed_cache.borrow_mut().insert(term.to_owned(), entry.clone());
            return Some(entry);
        }
        self.index.get(term).map(|&i| self.terms[i].1.clone())
    }

    pub fn len(&self) -> usize {
        match &self.v7 {
            Some(v7) => v7.term_count,
            None => self.terms.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Materialize all `(term, entry)` pairs (used by shard-scan typo fallback).
    pub fn iter_all_terms(&self) -> Vec<(String, Rc<TermEntry>)> {
        let Some(v7) = &self.v7 else {
            return self.terms.clone();
        };
        let mut out = Vec::with_capacity(v7.term_count);
        let mut r = Reader::at(&self.bytes, v7.term_table_pos);
        let mut prev = Vec::<u8>::new();
        for idx in 0..v7.term_count {
            let prefix_len = if idx % V7_TERM_RESTART == 0 {
                let _ = r.varint_usize();
                0
            } else {
                r.varint_usize()
            };
            let suffix_len = r.varint_usize();
            let suffix = r.take(suffix_len);
            prev.truncate(prefix_len.min(prev.len()));
            prev.extend_from_slice(suffix);
            let term = String::from_utf8_lossy(&prev).into_owned();
            let cached = v7.parsed_cache.borrow().get(&term).cloned();
            if let Some(cached) = cached {
                out.push((term, cached));
            } else if let Ok(entry) = parse_term_entry_v7(&self.bytes, v7, idx) {
                let rc = Rc::new(entry);
                v7.parsed_cache.borrow_mut().insert(term.clone(), rc.clone());
                out.push((term, rc));
            }
        }
        out
    }

    pub fn note_decoded_rows(&self, rows: usize) {
        self.decoded_bytes.set(self.decoded_bytes.get() + rows * std::mem::size_of::<i32>() + 48);
    }
}

fn read_u32_le(bytes: &[u8], pos: usize) -> Result<u32> {
    let slice = bytes.get(pos..pos + 4).ok_or_else(data_view_error)?;
    Ok(u32::from_le_bytes(slice.try_into().unwrap()))
}

fn read_u64_le(bytes: &[u8], pos: usize) -> Result<u64> {
    let slice = bytes.get(pos..pos + 8).ok_or_else(data_view_error)?;
    Ok(u64::from_le_bytes(slice.try_into().unwrap()))
}

/// Binary-search the front-coded UTF-8 restart table directly over `Bytes`
/// with zero eager parsing of unused terms.
fn find_term_v7(bytes: &[u8], v7: &V7Index, target: &str) -> Option<usize> {
    if v7.term_count == 0 || v7.restart_count == 0 {
        return None;
    }
    let target_bytes = target.as_bytes();
    let restart_term = |ri: usize| -> Option<(usize, &[u8])> {
        let rel = read_u32_le(bytes, v7.restart_table_pos + ri * 4).ok()? as usize;
        let mut r = Reader::at(bytes, v7.term_table_pos + rel);
        let _prefix = r.varint_usize();
        let slen = r.varint_usize();
        Some((v7.term_table_pos + rel, r.take(slen)))
    };

    // Binary search for the rightmost restart block whose first term <= target.
    let (mut lo, mut hi) = (0usize, v7.restart_count);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let (_, head) = restart_term(mid)?;
        match head.cmp(target_bytes) {
            std::cmp::Ordering::Equal => return Some(mid * V7_TERM_RESTART),
            std::cmp::Ordering::Less => lo = mid + 1,
            std::cmp::Ordering::Greater => hi = mid,
        }
    }
    if lo == 0 {
        return None;
    }
    let block = lo - 1;
    let first_idx = block * V7_TERM_RESTART;
    let block_end = (first_idx + V7_TERM_RESTART).min(v7.term_count);
    let start_pos = v7.term_table_pos + read_u32_le(bytes, v7.restart_table_pos + block * 4).ok()? as usize;
    let mut r = Reader::at(bytes, start_pos);
    let mut buf = Vec::with_capacity(target_bytes.len().max(32));
    for idx in first_idx..block_end {
        if r.pos >= v7.term_table_end {
            break;
        }
        let prefix_len = if idx == first_idx {
            let _ = r.varint_usize();
            0
        } else {
            r.varint_usize()
        };
        let suffix_len = r.varint_usize();
        let suffix = r.take(suffix_len);
        buf.truncate(prefix_len.min(buf.len()));
        buf.extend_from_slice(suffix);
        match buf.as_slice().cmp(target_bytes) {
            std::cmp::Ordering::Equal => return Some(idx),
            std::cmp::Ordering::Greater => return None,
            std::cmp::Ordering::Less => {}
        }
    }
    None
}

fn parse_term_entry_v7(bytes: &[u8], v7: &V7Index, idx: usize) -> Result<TermEntry> {
    let rel_off = read_u32_le(bytes, v7.entry_offsets_pos + idx * 4)? as usize;
    let mut r = Reader::at(bytes, v7.meta_pos + rel_off);
    let df = r.u32_le() as u64;
    let count = r.u32_le() as u64;
    let data_rel_offset = r.u32_le() as usize;
    let byte_length = r.u32_le() as usize;
    let block_size = r.u16_le() as u64;
    let block_count = r.u32_le() as usize;
    let superblock_count = r.u16_le() as usize;
    let entry_flags = r.u8();
    let external = (entry_flags & 1) != 0;
    let has_doc_ranges = (entry_flags & 2) != 0;
    let has_tiers = (entry_flags & 4) != 0;
    let has_filters = (v7.flags & 2) != 0;
    let defs = &v7.manifest.block_filters;

    let mut blocks = Vec::with_capacity(block_count.min(1 << 20));
    for _ in 0..block_count {
        let (offset, range) = if external {
            let pack_index = r.u32_le() as u64;
            let ext_offset = read_u64_le(bytes, r.pos)?; r.pos += 8;
            let ext_length = r.u32_le() as u64;
            let logical_length = r.u32_le() as u64;
            let xxh3 = read_u64_le(bytes, r.pos)?; r.pos += 8;
            let mut pointer = Pointer::new(v7.manifest.block_pack(pack_index), ext_offset, ext_length);
            if logical_length > 0 { pointer.logical_length = Some(logical_length); }
            if xxh3 != 0 { pointer = pointer.with_xxh3(xxh3); }
            (0usize, Some(pointer))
        } else {
            (r.u32_le() as usize, None)
        };
        let row_count = r.u16_le() as u64;
        let max_impact = r.u16_le() as i64;
        let doc_min = r.u32_le() as i64;
        let doc_max = r.u32_le() as i64;
        let filters = if has_filters {
            read_block_filter_summary(&mut r, defs)?
        } else {
            BlockFilters::empty()
        };
        let doc_ranges = if has_doc_ranges {
            let rc = r.varint_usize();
            if rc > 0 {
                let mut bounds = Vec::with_capacity(rc.min(1 << 16));
                let mut prev = -1i64;
                for _ in 0..rc {
                    let index = prev + 1 + r.varint() as i64;
                    let q = r.varint() as i64;
                    bounds.push(DocRangeBound { index, max_impact: 0, quantized_max_impact: q });
                    prev = index;
                }
                Some(bounds)
            } else {
                None
            }
        } else {
            None
        };
        blocks.push(PostingBlock {
            offset,
            row_count,
            max_impact,
            max_impact_doc: doc_min,
            doc_min,
            doc_max,
            codec: BlockCodec::Bp128,
            filters,
            range,
            doc_ranges,
        });
    }

    let mut superblocks = Vec::with_capacity(superblock_count.min(1 << 16));
    for _ in 0..superblock_count {
        let first_block = r.u32_le() as usize;
        let sb_blocks = r.u16_le() as usize;
        let max_impact = r.u16_le() as i64;
        let doc_min = r.u32_le() as i64;
        let doc_max = r.u32_le() as i64;
        let filters = if has_filters {
            read_block_filter_summary(&mut r, defs)?
        } else {
            BlockFilters::empty()
        };
        superblocks.push(Superblock {
            first_block,
            block_count: sb_blocks,
            row_count: 0,
            max_impact,
            max_impact_doc: doc_min,
            doc_min,
            doc_max,
            filters,
        });
    }

    let doc_ranges = if has_doc_ranges {
        let range_size = r.varint() as i64;
        let scale = r.varint() as i64;
        let range_count = r.varint() as i64;
        let quantization_bits = r.varint() as i64;
        let rc = r.varint_usize();
        let mut ranges = Vec::with_capacity(rc.min(1 << 16));
        let mut prev = -1i64;
        for _ in 0..rc {
            let index = prev + 1 + r.varint() as i64;
            let q = r.varint() as i64;
            ranges.push(DocRangeBound { index, max_impact: scaled(q, scale), quantized_max_impact: q });
            prev = index;
        }
        for block in &mut blocks {
            if let Some(bounds) = block.doc_ranges.as_mut() {
                for b in bounds.iter_mut() {
                    b.max_impact = scaled(b.quantized_max_impact, scale);
                }
            }
        }
        Some(DocRanges { range_size, scale, range_count, quantization_bits, ranges })
    } else {
        None
    };

    let impact_tiers = if has_tiers {
        let tier_block_count = r.varint_usize();
        let tier_count = r.varint_usize();
        let mut tiers = Vec::with_capacity(tier_count.min(1 << 16));
        for _ in 0..tier_count {
            tiers.push(ImpactTier { max_impact: r.varint() as i64, first: r.varint_usize(), count: r.varint_usize() });
        }
        let mut tier_blocks = Vec::with_capacity(tier_block_count.min(1 << 20));
        for _ in 0..tier_block_count {
            tier_blocks.push(r.varint() as i32);
        }
        Some(ImpactTiers { blocks: tier_blocks, tiers })
    } else {
        None
    };

    Ok(TermEntry {
        uid: next_term_entry_uid(),
        df,
        count,
        offset: data_rel_offset,
        byte_length,
        block_size,
        external,
        is_v7: true,
        blocks,
        superblocks,
        doc_ranges,
        impact_tiers,
        block_postings: RefCell::new(HashMap::new()),
        postings: RefCell::new(None),
    })
}

/// Input term for [`encode_posting_segment_v7`] (must be sorted by `term` UTF-8 bytes).
#[derive(Clone, Debug)]
pub struct PostingTermV7Input {
    pub term: String,
    pub df: u32,
    pub docs: Vec<u32>,
    pub impacts: Vec<u16>,
    /// Optional per-block filter summaries aligned with `docs.chunks(128)`.
    pub block_filters: Vec<Vec<FilterSummary>>,
}

/// Encode a Rangefind 2.0 **`rfsegpost-v7`** segment (front-coded UTF-8 term
/// table + binary-searchable restart index + doc-ID-ordered BP128 blocks +
/// raw 8-byte `xxh3_64` block support). Terms are sorted automatically.
pub fn encode_posting_segment_v7(mut terms: Vec<PostingTermV7Input>, block_filter_defs: &[BlockFilterDef]) -> Result<Vec<u8>> {
    terms.sort_by(|a, b| a.term.as_bytes().cmp(b.term.as_bytes()));
    let term_count = terms.len();
    let has_filters = !block_filter_defs.is_empty();
    let flags: u64 = if has_filters { 2 } else { 0 };
    let restart_count = term_count.div_ceil(V7_TERM_RESTART);

    // 1. Build front-coded term table + restart table.
    let mut term_table = Vec::new();
    let mut restarts = Vec::with_capacity(restart_count);
    let mut prev = Vec::<u8>::new();
    for (i, t) in terms.iter().enumerate() {
        let tb = t.term.as_bytes();
        let prefix_len = if i % V7_TERM_RESTART == 0 {
            restarts.push(term_table.len() as u32);
            0
        } else {
            prev.iter().zip(tb).take_while(|(a, b)| a == b).count()
        };
        push_varint(&mut term_table, prefix_len as u64);
        push_varint(&mut term_table, (tb.len() - prefix_len) as u64);
        term_table.extend_from_slice(&tb[prefix_len..]);
        prev.clear();
        prev.extend_from_slice(tb);
    }

    // 2. Build metadata records and inline BP128 block payloads.
    let mut meta_buf = Vec::new();
    let mut data_buf = Vec::new();
    let mut entry_offsets = Vec::with_capacity(term_count);

    for t in &terms {
        if t.docs.len() != t.impacts.len() {
            return Err(Error::new(format!("Term {:?}: docs/impacts length mismatch.", t.term)));
        }
        // Ensure strictly increasing doc IDs inside blocks.
        for w in t.docs.windows(2) {
            if w[1] <= w[0] {
                return Err(Error::new(format!("Term {:?}: docs must be strictly increasing for rfsegpost-v7.", t.term)));
            }
        }
        entry_offsets.push(meta_buf.len() as u32);
        let term_data_start = data_buf.len();
        let chunk_count = t.docs.len().div_ceil(POSTING_BLOCK_V7_SIZE);
        let mut block_metas = Vec::with_capacity(chunk_count);
        for (bi, (doc_chunk, imp_chunk)) in t
            .docs
            .chunks(POSTING_BLOCK_V7_SIZE)
            .zip(t.impacts.chunks(POSTING_BLOCK_V7_SIZE))
            .enumerate()
        {
            let rel_off = (data_buf.len() - term_data_start) as u32;
            let (encoded, max_impact, doc_min, doc_max) = encode_bp128_block(doc_chunk, imp_chunk);
            data_buf.extend_from_slice(&encoded);
            let filters = t.block_filters.get(bi).map(Vec::as_slice).unwrap_or(&[]);
            block_metas.push((rel_off, doc_chunk.len() as u16, max_impact, doc_min, doc_max, filters));
        }
        let term_data_len = (data_buf.len() - term_data_start) as u32;
        meta_buf.extend_from_slice(&t.df.to_le_bytes());
        meta_buf.extend_from_slice(&(t.docs.len() as u32).to_le_bytes());
        meta_buf.extend_from_slice(&(term_data_start as u32).to_le_bytes());
        meta_buf.extend_from_slice(&term_data_len.to_le_bytes());
        meta_buf.extend_from_slice(&(POSTING_BLOCK_V7_SIZE as u16).to_le_bytes());
        meta_buf.extend_from_slice(&(block_metas.len() as u32).to_le_bytes());
        // Superblocks: 1 per 16 blocks when >= 16 blocks exist.
        let sb_count: u16 = if block_metas.len() >= 16 { block_metas.len().div_ceil(16) as u16 } else { 0 };
        meta_buf.extend_from_slice(&sb_count.to_le_bytes());
        meta_buf.push(0); // entry_flags: inline, no doc_ranges, no tiers

        for &(rel_off, rc, max_imp, dmin, dmax, filters) in &block_metas {
            meta_buf.extend_from_slice(&rel_off.to_le_bytes());
            meta_buf.extend_from_slice(&rc.to_le_bytes());
            meta_buf.extend_from_slice(&max_imp.to_le_bytes());
            meta_buf.extend_from_slice(&dmin.to_le_bytes());
            meta_buf.extend_from_slice(&dmax.to_le_bytes());
            if has_filters {
                write_block_filter_summary(&mut meta_buf, block_filter_defs, filters);
            }
        }
        if sb_count > 0 {
            for (sbi, chunk) in block_metas.chunks(16).enumerate() {
                let first = (sbi * 16) as u32;
                let max_imp = chunk.iter().map(|b| b.2).max().unwrap_or(0);
                let dmin = chunk.first().map(|b| b.3).unwrap_or(0);
                let dmax = chunk.last().map(|b| b.4).unwrap_or(0);
                meta_buf.extend_from_slice(&first.to_le_bytes());
                meta_buf.extend_from_slice(&(chunk.len() as u16).to_le_bytes());
                meta_buf.extend_from_slice(&max_imp.to_le_bytes());
                meta_buf.extend_from_slice(&dmin.to_le_bytes());
                meta_buf.extend_from_slice(&dmax.to_le_bytes());
                if has_filters {
                    // OR facet words / widen ranges across superblock.
                    let merged = merge_filter_summaries(block_filter_defs, chunk.iter().map(|b| b.5));
                    write_block_filter_summary(&mut meta_buf, block_filter_defs, &merged);
                }
            }
        }
    }

    // 3. Assemble final segment buffer.
    let mut header = Vec::with_capacity(64);
    header.extend_from_slice(POSTING_SEGMENT_MAGIC);
    push_varint(&mut header, POSTING_SEGMENT_V7_VERSION);
    push_varint(&mut header, flags);
    push_varint(&mut header, term_count as u64);
    push_varint(&mut header, block_filter_defs.len() as u64);
    let restart_table_pos = header.len() + 16;
    let entry_offsets_pos = restart_table_pos + restarts.len() * 4;
    let term_table_pos = entry_offsets_pos + entry_offsets.len() * 4;
    let meta_pos = term_table_pos + term_table.len();
    let data_pos = meta_pos + meta_buf.len();

    header.extend_from_slice(&(restart_count as u32).to_le_bytes());
    header.extend_from_slice(&(term_table.len() as u32).to_le_bytes());
    header.extend_from_slice(&(meta_pos as u32).to_le_bytes());
    header.extend_from_slice(&(data_pos as u32).to_le_bytes());

    let mut out = Vec::with_capacity(data_pos + data_buf.len());
    out.extend_from_slice(&header);
    for r in restarts { out.extend_from_slice(&r.to_le_bytes()); }
    for o in entry_offsets { out.extend_from_slice(&o.to_le_bytes()); }
    out.extend_from_slice(&term_table);
    out.extend_from_slice(&meta_buf);
    out.extend_from_slice(&data_buf);
    Ok(out)
}

fn merge_filter_summaries<'a>(defs: &[BlockFilterDef], rows: impl Iterator<Item = &'a [FilterSummary]>) -> Vec<FilterSummary> {
    let mut merged: Vec<FilterSummary> = defs
        .iter()
        .map(|d| {
            if d.is_facet() {
                FilterSummary::Facet { words: vec![0u64; d.words] }
            } else if d.is_number() {
                FilterSummary::Number { min: None, max: None }
            } else {
                FilterSummary::Boolean { min: u64::MAX, max: 0 }
            }
        })
        .collect();
    for row in rows {
        for (i, summary) in row.iter().enumerate() {
            if let Some(dst) = merged.get_mut(i) {
                match (dst, summary) {
                    (FilterSummary::Facet { words: dw }, FilterSummary::Facet { words: sw }) => {
                        for (a, b) in dw.iter_mut().zip(sw.iter()) {
                            *a |= *b;
                        }
                    }
                    (FilterSummary::Number { min: dmin, max: dmax }, FilterSummary::Number { min: Some(smin), max: Some(smax) }) => {
                        *dmin = Some(dmin.map_or(*smin, |v| v.min(*smin)));
                        *dmax = Some(dmax.map_or(*smax, |v| v.max(*smax)));
                    }
                    (FilterSummary::Boolean { min: dmin, max: dmax }, FilterSummary::Boolean { min: smin, max: smax }) => {
                        if *smax != 0 {
                            *dmin = (*dmin).min(*smin);
                            *dmax = (*dmax).max(*smax);
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    for m in &mut merged {
        if let FilterSummary::Boolean { min, max } = m {
            if *max == 0 { *min = 0; }
        }
    }
    merged
}

fn parse_posting_segment_v7(bytes: Bytes, manifest: &PostingManifest) -> Result<PostingSegment> {
    let mut r = Reader::at(&bytes, POSTING_SEGMENT_MAGIC.len() + 1); // skip version varint (7 < 128)
    let flags = r.varint();
    let term_count = r.varint_usize();
    let _bf_count = r.varint_usize();
    let restart_count = r.u32_le() as usize;
    let term_table_len = r.u32_le() as usize;
    let meta_pos = r.u32_le() as usize;
    let data_pos = r.u32_le() as usize;
    let restart_table_pos = r.pos;
    let entry_offsets_pos = restart_table_pos.saturating_add(restart_count.saturating_mul(4));
    let term_table_pos = entry_offsets_pos.saturating_add(term_count.saturating_mul(4));
    let term_table_end = term_table_pos.saturating_add(term_table_len);
    if term_table_end > meta_pos || meta_pos > data_pos || data_pos > bytes.len() {
        return Err(Error::new("Malformed Rangefind posting segment v7 offsets."));
    }
    let v7 = V7Index {
        term_count,
        restart_count,
        restart_table_pos,
        entry_offsets_pos,
        term_table_pos,
        term_table_end,
        meta_pos,
        flags,
        manifest: manifest.clone(),
        parsed_cache: RefCell::new(FxHashMap::default()),
    };
    Ok(PostingSegment {
        bytes,
        data_start: data_pos,
        terms: Vec::new(),
        index: HashMap::new(),
        v7: Some(v7),
        decoded_bytes: Cell::new(0),
    })
}

fn i64v(reader: &mut Reader) -> i64 {
    reader.varint() as i64
}

/// `parsePostingSegment(buffer, manifest)` — dispatches `rfsegpost-v6` and `rfsegpost-v7`.
pub fn parse_posting_segment(bytes: Bytes, manifest: &PostingManifest) -> Result<PostingSegment> {
    check_magic(&bytes, POSTING_SEGMENT_MAGIC, "Unsupported Rangefind posting segment")?;
    let mut r = Reader::at(&bytes, POSTING_SEGMENT_MAGIC.len());
    let version = r.varint();
    if version == POSTING_SEGMENT_V7_VERSION {
        return parse_posting_segment_v7(bytes, manifest);
    }
    if version != POSTING_SEGMENT_FORMAT_VERSION {
        return Err(Error::new("Unsupported Rangefind posting segment version"));
    }
    let data = bytes.clone();
    let mut r = Reader::at(&data, r.pos);
    let defs = &manifest.block_filters;
    let term_count = r.varint_usize();
    let mut terms: Vec<(String, Rc<TermEntry>)> = Vec::with_capacity(term_count.min(1 << 20));
    let mut index: HashMap<String, usize> = HashMap::with_capacity(term_count.min(1 << 20));
    for _ in 0..term_count {
        let term = read_utf8(&mut r);
        let df = r.varint();
        let count = r.varint();
        let offset = r.varint_usize();
        let byte_length = r.varint_usize();
        let block_size = r.varint();
        let block_count = r.varint_usize();
        let external = r.varint() == 1;
        let mut blocks = Vec::with_capacity(block_count.min(1 << 20));
        for _ in 0..block_count {
            let offset = r.varint_usize();
            let row_count = r.varint();
            let max_impact = i64v(&mut r);
            let max_impact_doc = i64v(&mut r);
            let doc_min = i64v(&mut r);
            let doc_max = i64v(&mut r);
            let codec = BlockCodec::from_code(r.varint());
            let filters = read_block_filter_summary(&mut r, defs)?;
            let range = if external {
                let pack_index = r.varint();
                let mut pointer = Pointer::new(manifest.block_pack(pack_index), 0, 0);
                pointer.offset = r.varint();
                pointer.length = r.varint();
                if manifest.object_pointers {
                    let logical_length = r.varint();
                    let algorithm = read_utf8(&mut r);
                    let value = read_utf8(&mut r);
                    pointer.logical_length = if logical_length != 0 { Some(logical_length) } else { None };
                    pointer.checksum = if value.is_empty() {
                        None
                    } else {
                        Some(Checksum {
                            algorithm: Rc::from(if algorithm.is_empty() { "sha256" } else { algorithm.as_str() }),
                            value: Rc::from(value.as_str()),
                        })
                    };
                }
                Some(pointer)
            } else {
                None
            };
            let range_count = r.varint_usize();
            let doc_ranges = if range_count > 0 {
                let mut ranges = Vec::with_capacity(range_count.min(1 << 20));
                let mut previous: i64 = -1;
                for _ in 0..range_count {
                    let index = previous + 1 + i64v(&mut r);
                    let quantized = i64v(&mut r);
                    ranges.push(DocRangeBound { index, max_impact: 0, quantized_max_impact: quantized });
                    previous = index;
                }
                Some(ranges)
            } else {
                None
            };
            blocks.push(PostingBlock {
                offset, row_count, max_impact, max_impact_doc, doc_min, doc_max, codec, filters, range, doc_ranges,
            });
        }
        let superblock_count = r.varint_usize();
        let mut superblocks = Vec::with_capacity(superblock_count.min(1 << 20));
        for _ in 0..superblock_count {
            let first_block = r.varint_usize();
            let block_count = r.varint_usize();
            let row_count = r.varint();
            let max_impact = i64v(&mut r);
            let max_impact_doc = i64v(&mut r);
            let doc_min = i64v(&mut r);
            let doc_max = i64v(&mut r);
            let filters = read_block_filter_summary(&mut r, defs)?;
            superblocks.push(Superblock { first_block, block_count, row_count, max_impact, max_impact_doc, doc_min, doc_max, filters });
        }
        let doc_ranges = if r.varint() == 1 {
            let range_size = i64v(&mut r);
            let scale = i64v(&mut r);
            let range_count = i64v(&mut r);
            let quantization_bits = i64v(&mut r);
            let count = r.varint_usize();
            let mut ranges = Vec::with_capacity(count.min(1 << 20));
            let mut previous: i64 = -1;
            for _ in 0..count {
                let index = previous + 1 + i64v(&mut r);
                let quantized = i64v(&mut r);
                ranges.push(DocRangeBound { index, max_impact: scaled(quantized, scale), quantized_max_impact: quantized });
                previous = index;
            }
            for block in blocks.iter_mut() {
                if let Some(bounds) = block.doc_ranges.as_mut() {
                    for bound in bounds.iter_mut() {
                        bound.max_impact = scaled(bound.quantized_max_impact, scale);
                    }
                }
            }
            Some(DocRanges { range_size, scale, range_count, quantization_bits, ranges })
        } else {
            for block in blocks.iter_mut() {
                block.doc_ranges = None;
            }
            None
        };
        let tier_block_count = r.varint_usize();
        let impact_tiers = if tier_block_count > 0 {
            let tier_count = r.varint_usize();
            let mut tiers = Vec::with_capacity(tier_count.min(1 << 20));
            for _ in 0..tier_count {
                let max_impact = i64v(&mut r);
                let first = r.varint_usize();
                let count = r.varint_usize();
                tiers.push(ImpactTier { max_impact, first, count });
            }
            let mut tier_blocks = Vec::with_capacity(tier_block_count.min(1 << 20));
            for _ in 0..tier_block_count {
                tier_blocks.push(r.varint() as i32);
            }
            Some(ImpactTiers { blocks: tier_blocks, tiers })
        } else {
            None
        };
        let entry = Rc::new(TermEntry {
            uid: next_term_entry_uid(),
            df, count, offset, byte_length, block_size, external, is_v7: false,
            blocks, superblocks, doc_ranges, impact_tiers,
            block_postings: RefCell::new(HashMap::new()),
            postings: RefCell::new(None),
        });
        match index.get(&term) {
            Some(&slot) => terms[slot].1 = entry,
            None => {
                index.insert(term.clone(), terms.len());
                terms.push((term, entry));
            }
        }
    }
    let data_start = r.pos;
    Ok(PostingSegment { bytes, data_start, terms, index, v7: None, decoded_bytes: Cell::new(0) })
}

pub fn next_term_entry_uid() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

fn scaled(quantized: i64, scale: i64) -> i64 {
    (quantized as f64 * scale as f64) as i64
}

// ---------------------------------------------------------------------------
// BP128 pure-u32 bit-packing (zero Vec<f64> / powi!)
// ---------------------------------------------------------------------------

#[inline]
fn bit_width_u32(val: u32) -> u8 {
    (32 - val.leading_zeros()) as u8
}

#[inline]
fn pack_u32_bits(values: &[u32], width: u8, out: &mut Vec<u8>) {
    if width == 0 || values.is_empty() {
        return;
    }
    let w = width as u32;
    let total_bits = values.len() * width as usize;
    let byte_len = total_bits.div_ceil(8);
    let start = out.len();
    out.resize(start + byte_len, 0);
    let dst = &mut out[start..start + byte_len];
    let mut bit_pos = 0usize;
    for &val in values {
        let mut remaining = w;
        let mut v = if w == 32 { val } else { val & ((1u32 << w) - 1) };
        while remaining > 0 {
            let byte_idx = bit_pos >> 3;
            let bit_off = (bit_pos & 7) as u32;
            let take = (8 - bit_off).min(remaining);
            dst[byte_idx] |= ((v & ((1u32 << take) - 1)) as u8) << bit_off;
            v >>= take;
            remaining -= take;
            bit_pos += take as usize;
        }
    }
}

#[inline]
fn unpack_u32_bits(source: &[u8], count: usize, width: u8, out: &mut [u32]) {
    if count == 0 {
        return;
    }
    if width == 0 {
        out[..count].fill(0);
        return;
    }
    let w = width as u32;
    let mut acc = 0u64;
    let mut bits_in = 0u32;
    let mut byte_idx = 0usize;
    let mask = if w == 32 { u32::MAX as u64 } else { (1u64 << w) - 1 };
    for slot in out.iter_mut().take(count) {
        while bits_in < w {
            let b = source.get(byte_idx).copied().unwrap_or(0) as u64;
            byte_idx += 1;
            acc |= b << bits_in;
            bits_in += 8;
        }
        *slot = (acc & mask) as u32;
        acc >>= w;
        bits_in -= w;
    }
}

/// Encode up to 128 strictly increasing doc IDs + `u16` impacts as BP128.
/// Returns `(encoded_bytes, max_impact, doc_min, doc_max)`.
pub fn encode_bp128_block(docs: &[u32], impacts: &[u16]) -> (Vec<u8>, u16, u32, u32) {
    debug_assert_eq!(docs.len(), impacts.len());
    debug_assert!(docs.len() <= POSTING_BLOCK_V7_SIZE);
    if docs.is_empty() {
        return (vec![0, 0], 0, 0, 0);
    }
    let doc_min = docs[0];
    let doc_max = *docs.last().unwrap();
    let max_impact = *impacts.iter().max().unwrap_or(&0);
    let mut deltas = [0u32; POSTING_BLOCK_V7_SIZE];
    let mut max_delta = 0u32;
    for i in 1..docs.len() {
        let d = (docs[i] - docs[i - 1]) - 1;
        deltas[i - 1] = d;
        max_delta |= d;
    }
    let doc_width = if docs.len() > 1 { bit_width_u32(max_delta) } else { 0 };
    let all_same_impact = impacts.iter().all(|&imp| imp == max_impact);
    let impact_width = if all_same_impact { 0 } else { bit_width_u32(max_impact as u32) };

    let d_bytes = (docs.len().saturating_sub(1) * doc_width as usize).div_ceil(8);
    let i_bytes = (docs.len() * impact_width as usize).div_ceil(8);
    let mut out = Vec::with_capacity(2 + d_bytes + i_bytes);
    out.push(doc_width);
    out.push(impact_width);
    pack_u32_bits(&deltas[..docs.len().saturating_sub(1)], doc_width, &mut out);
    if impact_width > 0 {
        let mut imp_u32 = [0u32; POSTING_BLOCK_V7_SIZE];
        for (i, &imp) in impacts.iter().enumerate() {
            imp_u32[i] = imp as u32;
        }
        pack_u32_bits(&imp_u32[..docs.len()], impact_width, &mut out);
    }
    (out, max_impact, doc_min, doc_max)
}

/// Zero-allocation BP128 block decode into stack arrays (hot path for BMW!).
#[inline]
pub fn decode_bp128_block(
    bytes: &[u8],
    row_count: usize,
    doc_min: u32,
    max_impact: u16,
    out_docs: &mut [u32; POSTING_BLOCK_V7_SIZE],
    out_impacts: &mut [u16; POSTING_BLOCK_V7_SIZE],
) {
    if row_count == 0 || bytes.len() < 2 {
        return;
    }
    let count = row_count.min(POSTING_BLOCK_V7_SIZE);
    let doc_width = bytes[0];
    let impact_width = bytes[1];
    let delta_count = count - 1;
    let delta_bytes = (delta_count * doc_width as usize).div_ceil(8);
    let delta_slice = bytes.get(2..2 + delta_bytes).unwrap_or(&[]);
    let mut deltas = [0u32; POSTING_BLOCK_V7_SIZE];
    unpack_u32_bits(delta_slice, delta_count, doc_width, &mut deltas);
    out_docs[0] = doc_min;
    let mut prev = doc_min;
    for i in 0..delta_count {
        prev = prev.wrapping_add(deltas[i]).wrapping_add(1);
        out_docs[i + 1] = prev;
    }
    if impact_width == 0 {
        out_impacts[..count].fill(max_impact);
    } else {
        let imp_start = 2 + delta_bytes;
        let imp_slice = bytes.get(imp_start..).unwrap_or(&[]);
        let mut imp_u32 = [0u32; POSTING_BLOCK_V7_SIZE];
        unpack_u32_bits(imp_slice, count, impact_width, &mut imp_u32);
        for i in 0..count {
            out_impacts[i] = imp_u32[i] as u16;
        }
    }
}

/// Pure `u32` (with `u64` fast shift for widths <= 64) replacement for the old
/// `Vec<f64>` + `powi` `read_packed_unsigned`.
fn read_packed_u32_into(source: &[u8], pos: &mut usize, count: usize, width: u64, byte_length: usize, out: &mut Vec<u32>) {
    let start = *pos;
    *pos = pos.saturating_add(byte_length);
    out.clear();
    if count == 0 {
        return;
    }
    if width == 0 {
        out.resize(count.min(1 << 24), 0);
        return;
    }
    let slice = source.get(start..).unwrap_or(&[]);
    out.resize(count.min(1 << 24), 0);
    if width <= 32 {
        unpack_u32_bits(slice, out.len(), width as u8, out);
    } else {
        // Fallback for rare >32-bit legacy widths: pure integer bit shifting (no powi!).
        let mut byte_idx = 0usize;
        let mut consumed = 0u32;
        let mut current = slice.get(byte_idx).copied().unwrap_or(0) as u64;
        byte_idx += 1;
        for slot in out.iter_mut() {
            let mut val = 0u64;
            let mut filled = 0u64;
            while filled < width {
                let avail = 8 - consumed;
                let take = avail.min((width - filled) as u32);
                let chunk = (current >> consumed) & ((1u64 << take) - 1);
                if filled < 64 {
                    val |= chunk << filled;
                }
                consumed += take;
                filled += take as u64;
                if consumed == 8 && filled < width {
                    current = slice.get(byte_idx).copied().unwrap_or(0) as u64;
                    byte_idx += 1;
                    consumed = 0;
                }
            }
            *slot = val as u32;
            if consumed == 8 {
                current = slice.get(byte_idx).copied().unwrap_or(0) as u64;
                byte_idx += 1;
                consumed = 0;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Block codecs (v6 + v7)
// ---------------------------------------------------------------------------

pub trait PostingTargets {
    fn target_count(&self) -> usize;
    fn has_doc(&self, doc: i64) -> bool;
    fn sorted_docs(&self) -> Vec<i64>;
    fn ordered_docs(&self) -> std::borrow::Cow<'_, [i64]> {
        self.sorted_docs().into()
    }
    fn ordered_docs_u32(&self) -> Vec<u32> {
        self.ordered_docs().iter().filter(|&&d| d >= 0 && d <= u32::MAX as i64).map(|&d| d as u32).collect()
    }
}

#[cfg(feature = "engine")]
pub(crate) struct BatchTargets<'a> {
    ids: &'a HashSet<i32>,
    ordered: std::cell::OnceCell<Vec<i64>>,
    ordered_u32: std::cell::OnceCell<Vec<u32>>,
}

#[cfg(feature = "engine")]
impl<'a> BatchTargets<'a> {
    pub(crate) fn new(ids: &'a HashSet<i32>) -> Self {
        Self { ids, ordered: std::cell::OnceCell::new(), ordered_u32: std::cell::OnceCell::new() }
    }
}

#[cfg(feature = "engine")]
impl PostingTargets for BatchTargets<'_> {
    fn target_count(&self) -> usize { self.ids.len() }
    fn has_doc(&self, doc: i64) -> bool { self.ids.has_doc(doc) }
    fn sorted_docs(&self) -> Vec<i64> { self.ordered_docs().into_owned() }
    fn ordered_docs(&self) -> std::borrow::Cow<'_, [i64]> {
        self.ordered.get_or_init(|| self.ids.sorted_docs()).as_slice().into()
    }
    fn ordered_docs_u32(&self) -> Vec<u32> {
        self.ordered_u32.get_or_init(|| {
            let mut docs: Vec<u32> = self.ids.iter().filter(|&&d| d >= 0).map(|&d| d as u32).collect();
            docs.sort_unstable();
            docs
        }).clone()
    }
}

macro_rules! posting_targets_for_set {
    ($set:ident, $t:ty) => {
        impl PostingTargets for $set<$t> {
            fn target_count(&self) -> usize { self.len() }
            fn has_doc(&self, doc: i64) -> bool {
                <$t>::try_from(doc).map(|value| self.contains(&value)).unwrap_or(false)
            }
            fn sorted_docs(&self) -> Vec<i64> {
                let mut docs: Vec<i64> = self.iter().map(|&doc| doc as i64).collect();
                docs.sort_unstable();
                docs
            }
        }
    };
}

posting_targets_for_set!(HashSet, i32);
posting_targets_for_set!(HashSet, u32);
posting_targets_for_set!(HashSet, i64);
posting_targets_for_set!(HashSet, usize);
posting_targets_for_set!(BTreeSet, i32);
posting_targets_for_set!(BTreeSet, u32);
posting_targets_for_set!(BTreeSet, i64);

#[inline]
fn wrap(value: i64) -> i32 {
    value as i32
}

fn decode_pair_varint(bytes: &[u8]) -> Vec<i32> {
    let mut r = Reader::new(bytes);
    let mut rows = Vec::with_capacity(bytes.len());
    while r.pos < bytes.len() {
        let doc = r.varint();
        let impact = r.varint();
        rows.push(doc as i32);
        rows.push(impact as i32);
    }
    rows
}

fn decode_impact_runs(bytes: &[u8]) -> Vec<i32> {
    let mut r = Reader::new(bytes);
    let mut rows = Vec::with_capacity(bytes.len() * 2);
    let groups = r.varint();
    for _ in 0..groups {
        let impact = r.varint() as i32;
        let count = r.varint();
        let mut previous: i64 = -1;
        for _ in 0..count {
            let doc = previous.wrapping_add(r.varint() as i64);
            rows.push(wrap(doc));
            rows.push(impact);
            previous = doc;
        }
    }
    rows
}

/// Fast `u64::trailing_zeros()` bitset decoder!
fn decode_impact_bitset(bytes: &[u8]) -> Vec<i32> {
    let mut r = Reader::new(bytes);
    let mut rows = Vec::new();
    let groups = r.varint();
    for _ in 0..groups {
        let impact = r.varint() as i32;
        let min_doc = r.varint() as i64;
        let span = r.varint();
        let byte_length = r.varint_usize();
        let start = r.pos;
        r.pos = r.pos.saturating_add(byte_length);
        let available_bytes = bytes.len().saturating_sub(start).min(byte_length);
        let slice = &bytes[start..start + available_bytes];
        let mut byte_idx = 0usize;
        while byte_idx + 8 <= slice.len() {
            let mut word = u64::from_le_bytes(slice[byte_idx..byte_idx + 8].try_into().unwrap());
            let bit_base = (byte_idx as u64) * 8;
            while word != 0 {
                let tz = word.trailing_zeros() as u64;
                let bit = bit_base + tz;
                if bit >= span {
                    break;
                }
                rows.push(wrap(min_doc + bit as i64));
                rows.push(impact);
                word &= word - 1;
            }
            byte_idx += 8;
        }
        while byte_idx < slice.len() {
            let mut b = slice[byte_idx];
            let bit_base = (byte_idx as u64) * 8;
            while b != 0 {
                let tz = b.trailing_zeros() as u64;
                let bit = bit_base + tz;
                if bit >= span {
                    break;
                }
                rows.push(wrap(min_doc + bit as i64));
                rows.push(impact);
                b &= b - 1;
            }
            byte_idx += 1;
        }
    }
    rows
}

fn decode_partitioned_deltas(bytes: &[u8]) -> Vec<i32> {
    let mut r = Reader::new(bytes);
    let mut rows = Vec::with_capacity(bytes.len() * 2);
    let mut deltas = Vec::new();
    let groups = r.varint();
    for _ in 0..groups {
        let impact = r.varint() as i32;
        let count = r.varint_usize();
        let mut doc = r.varint() as i64;
        let width = r.varint();
        let byte_length = r.varint_usize();
        rows.push(doc as i32);
        rows.push(impact);
        let mut pos = r.pos;
        read_packed_u32_into(bytes, &mut pos, count.saturating_sub(1), width, byte_length, &mut deltas);
        for &delta in &deltas {
            doc = doc.wrapping_add(delta as i64);
            rows.push(doc as i32);
            rows.push(impact);
        }
        r.pos = pos;
    }
    rows
}

/// `decodePostingBytes(bytes, block)`.
pub fn decode_posting_bytes(bytes: &[u8], codec: BlockCodec) -> Vec<i32> {
    match codec {
        BlockCodec::PartitionedDeltas => decode_partitioned_deltas(bytes),
        BlockCodec::ImpactBitset => decode_impact_bitset(bytes),
        BlockCodec::ImpactRuns => decode_impact_runs(bytes),
        BlockCodec::PairVarint | BlockCodec::Bp128 => decode_pair_varint(bytes),
    }
}

/// Decode a BP128 block into flat `[doc, impact, ...]` pairs.
pub fn decode_bp128_rows(bytes: &[u8], block: &PostingBlock) -> Vec<i32> {
    let mut docs = [0u32; POSTING_BLOCK_V7_SIZE];
    let mut imps = [0u16; POSTING_BLOCK_V7_SIZE];
    let rc = block.row_count as usize;
    decode_bp128_block(bytes, rc, block.doc_min as u32, block.max_impact as u16, &mut docs, &mut imps);
    let mut rows = Vec::with_capacity(rc * 2);
    for i in 0..rc {
        rows.push(docs[i] as i32);
        rows.push(imps[i] as i32);
    }
    rows
}

#[inline]
fn push_matched<T: PostingTargets + ?Sized>(rows: &mut Vec<i32>, targets: &T, doc: i64, impact: u64) {
    if targets.has_doc(doc) {
        rows.push(wrap(doc));
        rows.push(impact as i32);
    }
}

fn lookup_pair_varint<T: PostingTargets + ?Sized>(bytes: &[u8], targets: &T, max_target: u32) -> (Vec<i32>, usize) {
    let mut r = Reader::new(bytes);
    let mut rows = Vec::new();
    let mut scanned = 0;
    let mut monotonic = true;
    let mut prev = 0i64;
    while r.pos < bytes.len() {
        let doc = r.varint() as i64;
        let impact = r.varint();
        if scanned > 0 && doc < prev { monotonic = false; }
        prev = doc;
        scanned += 1;
        if monotonic && doc > max_target as i64 && scanned > 1 {
            // PairVarint may not always be doc-sorted in v6; keep full safety unless sorted.
            monotonic = false;
        }
        push_matched(&mut rows, targets, doc, impact);
    }
    (rows, scanned)
}

fn lookup_impact_runs<T: PostingTargets + ?Sized>(bytes: &[u8], targets: &T, max_target: i64) -> (Vec<i32>, usize) {
    let mut r = Reader::new(bytes);
    let mut rows = Vec::new();
    let mut scanned = 0;
    let groups = r.varint();
    for _ in 0..groups {
        let impact = r.varint();
        let count = r.varint();
        let mut previous: i64 = -1;
        for i in 0..count {
            let doc = previous.wrapping_add(r.varint() as i64);
            scanned += 1;
            if doc > max_target {
                // Skip remaining varints in this ascending run!
                for _ in (i + 1)..count { let _ = r.varint(); }
                break;
            }
            push_matched(&mut rows, targets, doc, impact);
            previous = doc;
        }
    }
    (rows, scanned)
}

fn lookup_impact_bitset<T: PostingTargets + ?Sized>(bytes: &[u8], targets: &T) -> (Vec<i32>, usize) {
    let target_docs = targets.ordered_docs_u32();
    let Some(&max_target) = target_docs.last() else {
        return (Vec::new(), 0);
    };
    let mut r = Reader::new(bytes);
    let mut rows = Vec::new();
    let mut scanned = 0;
    let groups = r.varint();
    for _ in 0..groups {
        let impact = r.varint();
        let min_doc = r.varint() as u32;
        let span = r.varint() as u32;
        let byte_length = r.varint_usize();
        let start = r.pos;
        r.pos = r.pos.saturating_add(byte_length);
        if min_doc > max_target || span == 0 {
            continue;
        }
        let max_doc = min_doc.saturating_add(span - 1);
        let first = target_docs.partition_point(|&doc| doc < min_doc);
        for &doc in &target_docs[first..] {
            if doc > max_doc {
                break;
            }
            scanned += 1;
            let bit = (doc - min_doc) as usize;
            let byte = bytes.get(start.saturating_add(bit >> 3)).copied().unwrap_or(0);
            if byte & (1u8 << (bit & 7)) != 0 {
                rows.push(doc as i32);
                rows.push(impact as i32);
            }
        }
    }
    (rows, scanned)
}

fn lookup_partitioned_deltas<T: PostingTargets + ?Sized>(bytes: &[u8], targets: &T, max_target: i64) -> (Vec<i32>, usize) {
    let mut r = Reader::new(bytes);
    let mut rows = Vec::new();
    let mut deltas = Vec::new();
    let mut scanned = 0;
    let groups = r.varint();
    for _ in 0..groups {
        let impact = r.varint();
        let count = r.varint_usize();
        let mut doc = r.varint() as i64;
        let width = r.varint();
        let byte_length = r.varint_usize();
        let mut pos = r.pos;
        if doc > max_target {
            r.pos = pos.saturating_add(byte_length);
            continue;
        }
        scanned += 1;
        push_matched(&mut rows, targets, doc, impact);
        read_packed_u32_into(bytes, &mut pos, count.saturating_sub(1), width, byte_length, &mut deltas);
        for &delta in &deltas {
            doc = doc.wrapping_add(delta as i64);
            if doc > max_target {
                break;
            }
            scanned += 1;
            push_matched(&mut rows, targets, doc, impact);
        }
        r.pos = pos;
    }
    (rows, scanned)
}

pub fn lookup_bp128<T: PostingTargets + ?Sized>(bytes: &[u8], block: &PostingBlock, targets: &T) -> (Vec<i32>, usize) {
    let target_docs = targets.ordered_docs_u32();
    let Some(&max_target) = target_docs.last() else {
        return (Vec::new(), 0);
    };
    let Some(&min_target) = target_docs.first() else {
        return (Vec::new(), 0);
    };
    if (block.doc_min as u32) > max_target || (block.doc_max as u32) < min_target {
        return (Vec::new(), 0);
    }
    let mut docs = [0u32; POSTING_BLOCK_V7_SIZE];
    let mut imps = [0u16; POSTING_BLOCK_V7_SIZE];
    let rc = block.row_count as usize;
    decode_bp128_block(bytes, rc, block.doc_min as u32, block.max_impact as u16, &mut docs, &mut imps);
    let mut rows = Vec::new();
    let mut scanned = 0;
    let first = target_docs.partition_point(|&d| d < docs[0]);
    let mut ti = first;
    let mut di = 0usize;
    while di < rc && ti < target_docs.len() {
        let d = docs[di];
        let t = target_docs[ti];
        if d > max_target {
            break;
        }
        scanned += 1;
        match d.cmp(&t) {
            std::cmp::Ordering::Less => di += 1,
            std::cmp::Ordering::Greater => ti += 1,
            std::cmp::Ordering::Equal => {
                rows.push(d as i32);
                rows.push(imps[di] as i32);
                di += 1;
                ti += 1;
            }
        }
    }
    (rows, scanned)
}

pub fn lookup_posting_bytes<T: PostingTargets + ?Sized>(bytes: &[u8], targets: &T, codec: BlockCodec) -> (Vec<i32>, usize) {
    if targets.target_count() == 0 {
        return (Vec::new(), 0);
    }
    let max_target = targets.ordered_docs().last().copied().unwrap_or(i64::MAX);
    match codec {
        BlockCodec::PartitionedDeltas => lookup_partitioned_deltas(bytes, targets, max_target),
        BlockCodec::ImpactBitset => lookup_impact_bitset(bytes, targets),
        BlockCodec::ImpactRuns => lookup_impact_runs(bytes, targets, max_target),
        BlockCodec::PairVarint | BlockCodec::Bp128 => lookup_pair_varint(bytes, targets, max_target.max(0) as u32),
    }
}

pub fn lookup_decoded_posting_rows<T: PostingTargets + ?Sized>(rows: &[i32], targets: &T) -> (Vec<i32>, usize) {
    let mut out = Vec::new();
    let mut scanned = 0;
    let mut i = 0;
    while i < rows.len() {
        scanned += 1;
        let doc = rows[i] as i64;
        if targets.has_doc(doc) {
            out.push(rows[i]);
            out.push(rows.get(i + 1).copied().unwrap_or(0));
        }
        i += 2;
    }
    (out, scanned)
}

const EXTERNAL_BLOCKS_ERROR: &str = "External posting blocks require async runtime loading.";

pub fn inline_block_bytes(segment: &PostingSegment, entry: &TermEntry, block_index: usize) -> Bytes {
    let block = &entry.blocks[block_index];
    let base = segment.data_start + entry.offset;
    let end = base + entry.blocks.get(block_index + 1).map(|next| next.offset).unwrap_or(entry.byte_length);
    let start = base + block.offset;
    segment.bytes.slice(start, end)
}

pub fn decode_posting_block(segment: &PostingSegment, entry: &TermEntry, block_index: usize) -> Result<Rc<Vec<i32>>> {
    if block_index >= entry.blocks.len() {
        return Ok(Rc::new(Vec::new()));
    }
    if entry.external {
        return Err(Error::new(EXTERNAL_BLOCKS_ERROR));
    }
    if let Some(rows) = entry.block_postings.borrow().get(&block_index) {
        return Ok(rows.clone());
    }
    let bytes = inline_block_bytes(segment, entry, block_index);
    let block = &entry.blocks[block_index];
    let rows = Rc::new(if block.codec == BlockCodec::Bp128 {
        decode_bp128_rows(&bytes, block)
    } else {
        decode_posting_bytes(&bytes, block.codec)
    });
    entry.block_postings.borrow_mut().insert(block_index, rows.clone());
    segment.note_decoded_rows(rows.len());
    Ok(rows)
}

pub fn lookup_posting_block<T: PostingTargets + ?Sized>(
    segment: &PostingSegment,
    entry: &TermEntry,
    block_index: usize,
    targets: &T,
) -> Result<(Vec<i32>, usize)> {
    if block_index >= entry.blocks.len() {
        return Ok((Vec::new(), 0));
    }
    if entry.external {
        return Err(Error::new(EXTERNAL_BLOCKS_ERROR));
    }
    let bytes = inline_block_bytes(segment, entry, block_index);
    let block = &entry.blocks[block_index];
    if block.codec == BlockCodec::Bp128 {
        Ok(lookup_bp128(&bytes, block, targets))
    } else {
        Ok(lookup_posting_bytes(&bytes, targets, block.codec))
    }
}

pub fn decode_postings(segment: &PostingSegment, entry: &TermEntry) -> Result<Rc<Vec<i32>>> {
    if entry.external {
        return Err(Error::new(EXTERNAL_BLOCKS_ERROR));
    }
    if let Some(rows) = entry.postings.borrow().as_ref() {
        return Ok(rows.clone());
    }
    let mut out = Vec::new();
    for index in 0..entry.blocks.len() {
        out.extend_from_slice(&decode_posting_block(segment, entry, index)?);
    }
    let out = Rc::new(out);
    *entry.postings.borrow_mut() = Some(out.clone());
    segment.note_decoded_rows(out.len());
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bp128_round_trip_and_v7_lazy_binary_search() {
        let mut docs = Vec::new();
        let mut imps = Vec::new();
        let mut d = 5u32;
        for i in 0..300u32 {
            docs.push(d);
            imps.push(((i * 37) % 1000 + 1) as u16);
            d += 1 + (i % 13);
        }
        let seg_bytes = encode_posting_segment_v7(
            vec![
                PostingTermV7Input { term: "zebra".into(), df: 1, docs: vec![42], impacts: vec![99], block_filters: vec![] },
                PostingTermV7Input { term: "alpha".into(), df: 300, docs: docs.clone(), impacts: imps.clone(), block_filters: vec![] },
                PostingTermV7Input { term: "mid".into(), df: 2, docs: vec![1, 99999], impacts: vec![50, 75], block_filters: vec![] },
            ],
            &[],
        ).unwrap();
        let seg = parse_posting_segment(Bytes::new(seg_bytes), &PostingManifest::default()).unwrap();
        assert!(seg.is_v7());
        assert_eq!(seg.format(), POSTING_SEGMENT_V7_FORMAT);
        assert_eq!(seg.len(), 3);
        assert!(seg.terms.is_empty(), "v7 must not eagerly parse all terms");
        assert!(seg.term("missing").is_none());
        let alpha = seg.term("alpha").unwrap();
        assert_eq!(alpha.blocks.len(), 3); // 128 + 128 + 44
        let decoded = decode_postings(&seg, &alpha).unwrap();
        assert_eq!(decoded.len(), 600);
        for i in 0..300 {
            assert_eq!(decoded[i * 2] as u32, docs[i]);
            assert_eq!(decoded[i * 2 + 1] as u16, imps[i]);
        }
        let targets: HashSet<i32> = [docs[10] as i32, docs[200] as i32, 999_999].into_iter().collect();
        let (found, _) = lookup_posting_block(&seg, &alpha, 0, &targets).unwrap();
        assert_eq!(found, vec![docs[10] as i32, imps[10] as i32]);
        let (found2, _) = lookup_posting_block(&seg, &alpha, 1, &targets).unwrap();
        assert_eq!(found2, vec![docs[200] as i32, imps[200] as i32]);
        let zebra = seg.term("zebra").unwrap();
        assert_eq!(*decode_postings(&seg, &zebra).unwrap(), vec![42, 99]);
    }

    #[test]
    fn impact_bitset_trailing_zeros_matches() {
        let groups = [1u8, 5, 100, 9, 2, 0b1000_0001, 0b0000_0001];
        assert_eq!(decode_impact_bitset(&groups), vec![100, 5, 107, 5, 108, 5]);
    }

    #[test]
    fn codec_names() {
        assert_eq!(BlockCodec::from_code(4), BlockCodec::Bp128);
        assert_eq!(BlockCodec::from_code(9), BlockCodec::PairVarint);
        assert_eq!(BlockCodec::from_name("impact-runs-v1"), BlockCodec::ImpactRuns);
        assert_eq!(BlockCodec::Bp128.name(), "bp128-v1");
    }
}
