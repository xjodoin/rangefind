//! Doc-value chunks (`RFVB`) stored in typed columnar layout (zero per-doc
//! `Vec<DocValue>` / `Vec<u64>` heap bloat!), the legacy/v2 code table
//! (`RFCB`, `codes.bin.gz`), and facet dictionaries (`RFFD`).

use std::collections::HashSet;

use serde_json::{Map, Value};

use super::binary::{check_magic, CODE_MAGIC, DOC_VALUE_MAGIC, FACET_DICT_MAGIC};
use super::postings::f64_view_at;
use super::{byte_at, fixed_int, read_utf8};
use crate::error::{Error, Result};
use crate::util::bytes::Reader;
use crate::util::json::num;

pub const DOC_VALUE_ENCODING_DENSE: u8 = 0;
pub const DOC_VALUE_ENCODING_SPARSE_FACET: u8 = 1;

/// `CODE_KIND_NAME[byte] || "number"`
pub fn code_kind_name(code: Option<u8>) -> &'static str {
    match code {
        Some(1) => "facet",
        Some(2) => "number",
        Some(3) => "boolean",
        _ => "number",
    }
}

/// `CODE_TYPE_NAME[byte] || "int"`
pub fn code_type_name(code: Option<u8>) -> &'static str {
    match code {
        Some(1) => "keyword",
        Some(2) => "int",
        Some(3) => "long",
        Some(4) => "float",
        Some(5) => "double",
        Some(6) => "date",
        Some(7) => "boolean",
        _ => "int",
    }
}

/// A facet value as stored per document.
#[derive(Clone, Debug, PartialEq)]
pub enum FacetValue {
    /// Sparse encoding: `{ codes: [...] }` (ascending, as stored).
    Codes(Vec<u64>),
    /// Dense encoding: bitset words (`[w0, w1, ...]`).
    Words(Vec<u64>),
}

/// One document's value (`chunk.value_at(doc)` / `codes.value(field, doc)`).
#[derive(Clone, Debug, PartialEq)]
pub enum DocValue {
    /// `null`
    Missing,
    Number(f64),
    Bool(bool),
    Facet(FacetValue),
}

impl DocValue {
    pub fn is_missing(&self) -> bool {
        matches!(self, DocValue::Missing)
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            DocValue::Number(n) => Some(*n),
            _ => None,
        }
    }

    /// `facetCodeMatches(value, selected)`.
    pub fn facet_matches(&self, selected: &HashSet<u32>) -> bool {
        if selected.is_empty() {
            return false;
        }
        match self {
            DocValue::Facet(facet) => facet.facet_matches(selected),
            DocValue::Number(n) => *n >= 0.0 && *n <= u32::MAX as f64 && *n == n.trunc() && selected.contains(&(*n as u32)),
            DocValue::Missing | DocValue::Bool(_) => false,
        }
    }

    /// The JS value as JSON (`null`, number, boolean, `{codes}` or words).
    pub fn to_json(&self) -> Value {
        match self {
            DocValue::Missing => Value::Null,
            DocValue::Number(n) => num(*n),
            DocValue::Bool(flag) => Value::Bool(*flag),
            DocValue::Facet(FacetValue::Codes(codes)) => {
                let mut map = Map::new();
                map.insert("codes".into(), Value::Array(codes.iter().map(|c| num(*c as f64)).collect()));
                Value::Object(map)
            }
            DocValue::Facet(FacetValue::Words(words)) => Value::Array(words.iter().map(|w| num(*w as f64)).collect()),
        }
    }
}

impl FacetValue {
    pub fn facet_matches(&self, selected: &HashSet<u32>) -> bool {
        if selected.is_empty() {
            return false;
        }
        match self {
            FacetValue::Codes(codes) => codes.iter().any(|&code| code <= u32::MAX as u64 && selected.contains(&(code as u32))),
            FacetValue::Words(words) => selected.iter().any(|&value| {
                let word = (value / 32) as usize;
                let bit = value % 32;
                (words.get(word).copied().unwrap_or(0) as u32) & (1u32 << bit) != 0
            }),
        }
    }
}

/// Typed columnar storage for a doc-value chunk (zero per-doc heap allocs!).
#[derive(Clone, Debug, PartialEq)]
pub enum DocValueColumn {
    Missing,
    /// `f64::NAN` represents missing values.
    F64(Vec<f64>),
    /// Integer column with packed presence bitmap (`present[i >> 6] & (1 << (i & 63))`).
    I64 { values: Vec<i64>, present: Vec<u64> },
    /// Boolean column with packed presence and value bitmaps.
    Bool { values: Vec<u64>, present: Vec<u64> },
    /// CSR-style sparse facet codes (`offsets.len() == count + 1`).
    SparseFacet { offsets: Vec<u32>, codes: Vec<u32> },
    /// Contiguous dense facet words (`words.len() == count * stride`).
    DenseFacet { words: Vec<u64>, stride: usize },
}

impl DocValueColumn {
    #[inline]
    pub fn len_hint(&self) -> usize {
        match self {
            DocValueColumn::Missing => 0,
            DocValueColumn::F64(v) => v.len(),
            DocValueColumn::I64 { values, .. } => values.len(),
            DocValueColumn::Bool { present, .. } => present.len() * 64,
            DocValueColumn::SparseFacet { offsets, .. } => offsets.len().saturating_sub(1),
            DocValueColumn::DenseFacet { words, stride } => if *stride == 0 { 0 } else { words.len() / *stride },
        }
    }

    pub fn byte_size(&self) -> usize {
        match self {
            DocValueColumn::Missing => 0,
            DocValueColumn::F64(v) => v.capacity() * 8,
            DocValueColumn::I64 { values, present } => values.capacity() * 8 + present.capacity() * 8,
            DocValueColumn::Bool { values, present } => values.capacity() * 8 + present.capacity() * 8,
            DocValueColumn::SparseFacet { offsets, codes } => offsets.capacity() * 4 + codes.capacity() * 4,
            DocValueColumn::DenseFacet { words, .. } => words.capacity() * 8,
        }
    }

    #[inline]
    pub fn f64_at(&self, i: usize) -> Option<f64> {
        match self {
            DocValueColumn::F64(v) => v.get(i).copied().filter(|n| !n.is_nan()),
            DocValueColumn::I64 { values, present } => {
                let w = *present.get(i >> 6)?;
                if (w >> (i & 63)) & 1 != 0 {
                    Some(values[i] as f64)
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    #[inline]
    pub fn bool_at(&self, i: usize) -> Option<bool> {
        match self {
            DocValueColumn::Bool { values, present } => {
                let p = *present.get(i >> 6)?;
                if (p >> (i & 63)) & 1 == 0 {
                    return None;
                }
                Some((values[i >> 6] >> (i & 63)) & 1 != 0)
            }
            _ => None,
        }
    }

    /// Zero-alloc facet code iteration for both sparse and dense facet columns!
    #[inline]
    pub fn for_each_facet_code(&self, i: usize, mut f: impl FnMut(u32)) {
        match self {
            DocValueColumn::SparseFacet { offsets, codes } => {
                if let (Some(&start), Some(&end)) = (offsets.get(i), offsets.get(i + 1)) {
                    for &code in &codes[start as usize..end as usize] {
                        f(code);
                    }
                }
            }
            DocValueColumn::DenseFacet { words, stride } => {
                let base = i.saturating_mul(*stride);
                if base + *stride <= words.len() {
                    for (widx, &raw) in words[base..base + *stride].iter().enumerate() {
                        // Legacy dense words pack 32 bits per word (`word = code / 32`).
                        let mut bits = raw as u32;
                        let word_base = (widx as u32) * 32;
                        while bits != 0 {
                            let tz = bits.trailing_zeros();
                            f(word_base + tz);
                            bits &= bits - 1;
                        }
                    }
                }
            }
            _ => {}
        }
    }

    /// Zero-alloc facet match check against precomputed 32-bit or 64-bit word masks.
    #[inline]
    pub fn facet_matches_mask(&self, i: usize, selected: &HashSet<u32>) -> bool {
        if selected.is_empty() {
            return false;
        }
        match self {
            DocValueColumn::SparseFacet { offsets, codes } => {
                if let (Some(&start), Some(&end)) = (offsets.get(i), offsets.get(i + 1)) {
                    return codes[start as usize..end as usize].iter().any(|c| selected.contains(c));
                }
                false
            }
            DocValueColumn::DenseFacet { words, stride } => {
                let base = i.saturating_mul(*stride);
                if base + *stride > words.len() {
                    return false;
                }
                let row = &words[base..base + *stride];
                selected.iter().any(|&code| {
                    let w = (code / 32) as usize;
                    let b = code % 32;
                    row.get(w).is_some_and(|word| (*word as u32) & (1u32 << b) != 0)
                })
            }
            DocValueColumn::F64(v) => v.get(i).copied().filter(|n| !n.is_nan()).is_some_and(|n| {
                n >= 0.0 && n <= u32::MAX as f64 && n == n.trunc() && selected.contains(&(n as u32))
            }),
            DocValueColumn::I64 { values, present } => {
                present.get(i >> 6).is_some_and(|w| (w >> (i & 63)) & 1 != 0)
                    && u32::try_from(values[i]).is_ok_and(|c| selected.contains(&c))
            }
            _ => false,
        }
    }

    /// Materialize one `DocValue` on demand (for JSON/API output).
    pub fn value_at(&self, i: usize) -> DocValue {
        match self {
            DocValueColumn::Missing => DocValue::Missing,
            DocValueColumn::F64(v) => match v.get(i).copied() {
                Some(n) if !n.is_nan() => DocValue::Number(n),
                _ => DocValue::Missing,
            },
            DocValueColumn::I64 { values, present } => {
                match present.get(i >> 6) {
                    Some(w) if (w >> (i & 63)) & 1 != 0 => DocValue::Number(values[i] as f64),
                    _ => DocValue::Missing,
                }
            }
            DocValueColumn::Bool { values, present } => {
                match present.get(i >> 6) {
                    Some(w) if (w >> (i & 63)) & 1 != 0 => DocValue::Bool((values[i >> 6] >> (i & 63)) & 1 != 0),
                    _ => DocValue::Missing,
                }
            }
            DocValueColumn::SparseFacet { offsets, codes } => {
                match (offsets.get(i), offsets.get(i + 1)) {
                    (Some(&s), Some(&e)) => DocValue::Facet(FacetValue::Codes(codes[s as usize..e as usize].iter().map(|&c| c as u64).collect())),
                    _ => DocValue::Missing,
                }
            }
            DocValueColumn::DenseFacet { words, stride } => {
                let base = i.saturating_mul(*stride);
                if base + *stride <= words.len() {
                    DocValue::Facet(FacetValue::Words(words[base..base + *stride].to_vec()))
                } else {
                    DocValue::Missing
                }
            }
        }
    }
}

/// A parsed doc-value chunk backed by typed columnar vectors.
#[derive(Clone, Debug, PartialEq)]
pub struct DocValueChunk {
    pub name: String,
    pub kind: &'static str,
    pub type_: &'static str,
    pub width: u8,
    pub words: u64,
    pub encoding: u8,
    pub start: usize,
    pub count: usize,
    pub min: f64,
    pub column: DocValueColumn,
}

impl DocValueChunk {
    #[inline]
    pub fn value_at(&self, doc: usize) -> DocValue {
        match doc.checked_sub(self.start) {
            Some(i) if i < self.count => self.column.value_at(i),
            _ => DocValue::Missing,
        }
    }

    #[inline]
    pub fn f64_at(&self, doc: usize) -> Option<f64> {
        let i = doc.checked_sub(self.start)?;
        if i >= self.count { return None; }
        self.column.f64_at(i)
    }

    #[inline]
    pub fn bool_at(&self, doc: usize) -> Option<bool> {
        let i = doc.checked_sub(self.start)?;
        if i >= self.count { return None; }
        self.column.bool_at(i)
    }

    #[inline]
    pub fn for_each_facet_code(&self, doc: usize, f: impl FnMut(u32)) {
        if let Some(i) = doc.checked_sub(self.start) {
            if i < self.count {
                self.column.for_each_facet_code(i, f);
            }
        }
    }

    #[inline]
    pub fn facet_matches(&self, doc: usize, selected: &HashSet<u32>) -> bool {
        match doc.checked_sub(self.start) {
            Some(i) if i < self.count => self.column.facet_matches_mask(i, selected),
            _ => false,
        }
    }
}

fn f64_at(bytes: &[u8], pos: usize) -> Result<f64> {
    f64_view_at(bytes, pos)
}

fn read_f64(reader: &mut Reader) -> Result<f64> {
    let value = f64_at(reader.bytes, reader.pos)?;
    reader.pos += 8;
    Ok(value)
}

fn next_byte(reader: &mut Reader) -> Option<u8> {
    let value = byte_at(reader.bytes, reader.pos);
    reader.pos += 1;
    value
}

fn parse_integer_column(bytes: &[u8], pos: usize, count: usize, w: usize, min: f64) -> DocValueColumn {
    let is_exact_i64 = min == min.trunc() && min >= (i64::MIN / 2) as f64 && min <= (i64::MAX / 2) as f64 && w <= 7;
    if is_exact_i64 {
        let min_i = min as i64;
        let word_count = count.div_ceil(64);
        let mut values = vec![0i64; count];
        let mut present = vec![0u64; word_count];
        for doc in 0..count {
            if let Some(encoded) = fixed_int(bytes, pos + doc * w, w) {
                if encoded != 0 {
                    values[doc] = min_i.wrapping_add(encoded as i64 - 1);
                    present[doc >> 6] |= 1u64 << (doc & 63);
                }
            }
        }
        DocValueColumn::I64 { values, present }
    } else {
        let mut values = Vec::with_capacity(count);
        for doc in 0..count {
            let v = match fixed_int(bytes, pos + doc * w, w) {
                Some(encoded) if encoded != 0 => min + encoded as f64 - 1.0,
                _ => f64::NAN,
            };
            values.push(v);
        }
        DocValueColumn::F64(values)
    }
}

/// `parseDocValueChunk(buffer)` — decodes directly into typed columnar vectors.
pub fn parse_doc_value_chunk(bytes: &[u8]) -> Result<DocValueChunk> {
    check_magic(bytes, DOC_VALUE_MAGIC, "Unsupported Rangefind doc-value chunk")?;
    let mut r = Reader::at(bytes, DOC_VALUE_MAGIC.len());
    let version = r.varint();
    if version != 1 && version != 2 {
        return Err(Error::new(format!("Unsupported Rangefind doc-value chunk version {version}")));
    }
    let name = read_utf8(&mut r);
    let kind = code_kind_name(next_byte(&mut r));
    let type_ = code_type_name(next_byte(&mut r));
    let width = next_byte(&mut r).unwrap_or(0);
    let words = r.varint();
    let encoding = if version >= 2 { next_byte(&mut r).unwrap_or(0) } else { DOC_VALUE_ENCODING_DENSE };
    let start = r.varint_usize();
    let count = r.varint_usize();
    let min = read_f64(&mut r)?;
    let pos = r.pos;
    let w = width as usize;
    let capped = count.min(1 << 24);
    let column = if kind == "facet" && encoding == DOC_VALUE_ENCODING_SPARSE_FACET {
        let mut offsets = Vec::with_capacity(capped + 1);
        let mut codes = Vec::new();
        let data_start = pos + (count + 1) * w;
        offsets.push(0u32);
        for doc in 0..count {
            if let (Some(begin), Some(end)) = (fixed_int(bytes, pos + doc * w, w), fixed_int(bytes, pos + (doc + 1) * w, w)) {
                let end = data_start as u64 + end;
                let mut cursor = Reader::at(bytes, (data_start as u64 + begin) as usize);
                let code_count = cursor.varint();
                let mut previous = 0u64;
                let mut i = 0;
                while i < code_count && cursor.pos as u64 <= end {
                    previous = previous.wrapping_add(cursor.varint());
                    if previous <= u32::MAX as u64 {
                        codes.push(previous as u32);
                    }
                    i += 1;
                }
            }
            offsets.push(codes.len() as u32);
        }
        DocValueColumn::SparseFacet { offsets, codes }
    } else if kind == "facet" {
        let stride = words as usize;
        let mut flat = Vec::with_capacity(capped.saturating_mul(stride));
        for doc in 0..count {
            for word in 0..stride {
                flat.push(fixed_int(bytes, pos + (doc * stride + word) * w, w).unwrap_or(0));
            }
        }
        DocValueColumn::DenseFacet { words: flat, stride }
    } else if kind == "boolean" {
        let word_count = count.div_ceil(64);
        let mut values = vec![0u64; word_count];
        let mut present = vec![0u64; word_count];
        for doc in 0..count {
            match byte_at(bytes, pos + doc) {
                Some(0) => {}
                Some(2) => {
                    present[doc >> 6] |= 1u64 << (doc & 63);
                    values[doc >> 6] |= 1u64 << (doc & 63);
                }
                _ => {
                    present[doc >> 6] |= 1u64 << (doc & 63);
                }
            }
        }
        DocValueColumn::Bool { values, present }
    } else if type_ == "float" || type_ == "double" {
        let mut values = Vec::with_capacity(capped);
        for doc in 0..count {
            values.push(f64_at(bytes, pos + doc * 8)?);
        }
        DocValueColumn::F64(values)
    } else {
        parse_integer_column(bytes, pos, count, w, min)
    };
    Ok(DocValueChunk { name, kind, type_, width, words, encoding, start, count, min, column })
}

// ---------------------------------------------------------------------------
// Code table (codes.bin.gz)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub struct CodeField {
    pub name: String,
    pub kind: &'static str,
    pub type_: &'static str,
    pub width: u8,
    pub words: u64,
    pub min: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CodesMeta {
    pub version: u64,
    pub total: u64,
    pub fields: Vec<CodeField>,
}

/// `parseCodes(buffer)`: per-field typed columnar tables.
#[derive(Clone, Debug, PartialEq)]
pub struct Codes {
    pub columns: Vec<(String, DocValueColumn)>,
    pub meta: Option<CodesMeta>,
}

impl Codes {
    pub fn column(&self, field: &str) -> Option<&DocValueColumn> {
        self.columns.iter().find(|(name, _)| name == field).map(|(_, col)| col)
    }

    pub fn value(&self, field: &str, doc: usize) -> DocValue {
        self.column(field).map(|col| col.value_at(doc)).unwrap_or(DocValue::Missing)
    }
}

fn set_column(columns: &mut Vec<(String, DocValueColumn)>, name: String, values: DocValueColumn) {
    match columns.iter_mut().find(|(key, _)| *key == name) {
        Some(slot) => slot.1 = values,
        None => columns.push((name, values)),
    }
}

fn parse_legacy_codes(bytes: &[u8]) -> Codes {
    let mut r = Reader::at(bytes, CODE_MAGIC.len());
    let total = r.varint_usize();
    let field_count = r.varint_usize();
    let mut fields = Vec::new();
    for _ in 0..field_count {
        let name = read_utf8(&mut r);
        let width = next_byte(&mut r).unwrap_or(0) as usize;
        fields.push((name, width));
    }
    let mut columns = Vec::new();
    for (name, width) in fields {
        let values: Vec<f64> = (0..total)
            .map(|i| match fixed_int(bytes, r.pos + i * width, width) {
                Some(raw) => raw as f64,
                None => f64::NAN,
            })
            .collect();
        r.pos += total * width;
        set_column(&mut columns, name, DocValueColumn::F64(values));
    }
    Codes { columns, meta: None }
}

/// `parseCodes(buffer)`.
pub fn parse_codes(bytes: &[u8]) -> Result<Codes> {
    check_magic(bytes, CODE_MAGIC, "Unsupported Rangefind code table")?;
    let mut r = Reader::at(bytes, CODE_MAGIC.len());
    let version = r.varint();
    if version != 2 {
        return Ok(parse_legacy_codes(bytes));
    }
    let total = r.varint();
    let field_count = r.varint_usize();
    let mut fields = Vec::new();
    for _ in 0..field_count {
        let name = read_utf8(&mut r);
        let kind = code_kind_name(next_byte(&mut r));
        let type_ = code_type_name(next_byte(&mut r));
        let width = next_byte(&mut r).unwrap_or(0);
        let words = r.varint();
        let min = read_f64(&mut r)?;
        fields.push(CodeField { name, kind, type_, width, words, min });
    }
    let n = total as usize;
    let mut columns = Vec::new();
    for field in &fields {
        let w = field.width as usize;
        let pos = r.pos;
        let col = if field.kind == "facet" {
            let stride = field.words as usize;
            let mut flat = Vec::with_capacity(n.saturating_mul(stride).min(1 << 24));
            for doc in 0..n {
                for word in 0..stride {
                    flat.push(fixed_int(bytes, pos + (doc * stride + word) * w, w).unwrap_or(0));
                }
            }
            r.pos += n * stride * w;
            DocValueColumn::DenseFacet { words: flat, stride }
        } else if field.kind == "boolean" {
            let word_count = n.div_ceil(64);
            let mut values = vec![0u64; word_count];
            let mut present = vec![0u64; word_count];
            for doc in 0..n {
                match byte_at(bytes, pos + doc) {
                    Some(0) => {}
                    Some(2) => {
                        present[doc >> 6] |= 1u64 << (doc & 63);
                        values[doc >> 6] |= 1u64 << (doc & 63);
                    }
                    _ => {
                        present[doc >> 6] |= 1u64 << (doc & 63);
                    }
                }
            }
            r.pos += n;
            DocValueColumn::Bool { values, present }
        } else if field.type_ == "float" || field.type_ == "double" {
            let mut values = Vec::with_capacity(n.min(1 << 24));
            for doc in 0..n {
                values.push(f64_at(bytes, pos + doc * 8)?);
            }
            r.pos += n * 8;
            DocValueColumn::F64(values)
        } else {
            let col = parse_integer_column(bytes, pos, n, w, field.min);
            r.pos += n * w;
            col
        };
        set_column(&mut columns, field.name.clone(), col);
    }
    Ok(Codes { columns, meta: Some(CodesMeta { version, total, fields }) })
}

// ---------------------------------------------------------------------------
// Facet dictionaries
// ---------------------------------------------------------------------------

/// One dictionary row (`{ value, label, n }`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FacetDictEntry {
    pub value: String,
    pub label: String,
    pub n: u64,
}

impl FacetDictEntry {
    pub fn to_json(&self) -> Value {
        let mut map = Map::new();
        map.insert("value".into(), Value::String(self.value.clone()));
        map.insert("label".into(), Value::String(self.label.clone()));
        map.insert("n".into(), num(self.n as f64));
        Value::Object(map)
    }
}

/// Typed `parseFacetDictionary`.
pub fn parse_facet_dictionary_entries(bytes: &[u8]) -> Result<Vec<FacetDictEntry>> {
    check_magic(bytes, FACET_DICT_MAGIC, "Unsupported Rangefind facet dictionary")?;
    let mut r = Reader::at(bytes, FACET_DICT_MAGIC.len());
    let version = r.varint();
    if version != 1 {
        return Err(Error::new(format!("Unsupported Rangefind facet dictionary version {version}")));
    }
    let count = r.varint_usize();
    let mut values = Vec::with_capacity(count.min(1 << 20));
    for _ in 0..count {
        let value = read_utf8(&mut r);
        let label = read_utf8(&mut r);
        let n = r.varint();
        values.push(FacetDictEntry { value, label, n });
    }
    Ok(values)
}

/// `parseFacetDictionary(buffer)`.
pub fn parse_facet_dictionary(bytes: &[u8]) -> Result<Vec<Value>> {
    Ok(parse_facet_dictionary_entries(bytes)?.iter().map(FacetDictEntry::to_json).collect())
}

pub use super::doc_value_manifest::{doc_values_meta_from_json, parse_doc_value_manifest, DocValueChunkMeta, DocValuesMeta};
