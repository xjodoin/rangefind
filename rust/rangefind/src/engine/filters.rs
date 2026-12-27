//! Filter plans, batched Roaring bitmap loading, pre-resolved `field_idx` +
//! precomputed bitmasks for block pruning, lean UTF-8 ISO-8601 + integer epoch
//! date parsing, and unknown-facet -> empty-match bug fix!

use std::collections::HashSet;
use std::rc::Rc;

use roaring::RoaringBitmap;
use serde_json::Value;

use crate::codec::doc_values::{Codes, DocValue, DocValueChunkMeta};
use crate::codec::filter_bitmap::FilterBitmap;
use crate::codec::postings::{BlockFilters, FilterSummary};
use crate::error::{Error, Result};
use crate::util::json::{to_number, NULL};

use super::geo_plan::GeoPlan;
use super::index::IndexEngine;
use super::options::FILTER_BITMAP_SPARSE_DOC_LIMIT;

#[derive(Clone, Default)]
pub struct Filters {
    pub facets: Vec<(String, Vec<Value>)>,
    pub numbers: Vec<(String, Value)>,
    pub booleans: Vec<(String, Value)>,
    pub geo: Option<Rc<GeoPlan>>,
    pub facet_error: Option<String>,
}

impl Filters {
    pub fn from_json(value: &Value) -> Filters {
        let entries = |key: &str| -> Vec<(String, Value)> {
            value.get(key).and_then(Value::as_object).map(|map| map.iter().map(|(k, v)| (k.clone(), v.clone())).collect()).unwrap_or_default()
        };
        let mut facet_error = None;
        let facets = entries("facets")
            .into_iter()
            .map(|(field, values)| {
                let list = match values {
                    Value::Array(items) => items,
                    Value::String(text) => text.chars().map(|c| Value::String(c.to_string())).collect(),
                    Value::Null => Vec::new(),
                    other => {
                        facet_error.get_or_insert_with(|| not_iterable_message(&other));
                        Vec::new()
                    }
                };
                (field, list)
            })
            .collect();
        Filters { facets, numbers: entries("numbers"), booleans: entries("booleans"), geo: None, facet_error }
    }

    pub fn check_facets(&self) -> Result<()> {
        match &self.facet_error {
            Some(message) => Err(Error::new(message.clone())),
            None => Ok(()),
        }
    }

    pub fn has_filters(&self) -> bool {
        !self.facets.is_empty() || !self.numbers.is_empty() || !self.booleans.is_empty()
    }

    pub fn has_filters_js(&self) -> usize {
        if !self.facets.is_empty() {
            self.facets.len()
        } else if !self.numbers.is_empty() {
            self.numbers.len()
        } else {
            self.booleans.len()
        }
    }

    pub fn facet_fields(&self) -> Vec<String> {
        self.facets.iter().map(|(field, _)| field.clone()).collect()
    }

    pub fn without_geo(&self) -> Filters {
        Filters { geo: None, ..self.clone() }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct NumberRange {
    pub min: Option<f64>,
    pub max: Option<f64>,
}

#[derive(Clone, Default)]
pub struct DocFilterPlan {
    pub facets: Vec<(String, Rc<HashSet<u32>>)>,
    pub numbers: Vec<(String, NumberRange)>,
    pub booleans: Vec<(String, bool)>,
    pub geo: Option<Rc<GeoPlan>>,
    pub active: bool,
    /// True when a non-empty facet filter matched zero dictionary values (must
    /// yield 0 results instead of silently dropping the filter!).
    pub impossible: bool,
}

#[derive(Clone)]
pub struct BlockFacetClause {
    pub field: String,
    pub field_idx: Option<usize>,
    pub selected: Rc<HashSet<u32>>,
    /// Precomputed 32-bit query bitmasks aligned with `FilterSummary::Facet { words }`.
    pub mask_words: Vec<u64>,
}

#[derive(Clone)]
pub struct BlockNumberClause {
    pub field: String,
    pub field_idx: Option<usize>,
    pub range: NumberRange,
}

#[derive(Clone)]
pub struct BlockBoolClause {
    pub field: String,
    pub field_idx: Option<usize>,
    pub code: u64,
}

#[derive(Clone, Default)]
pub struct BlockFilterPlan {
    pub facets: Vec<(String, Rc<HashSet<u32>>)>,
    pub numbers: Vec<(String, NumberRange)>,
    pub booleans: Vec<(String, u64)>,
    pub facet_clauses: Vec<BlockFacetClause>,
    pub number_clauses: Vec<BlockNumberClause>,
    pub boolean_clauses: Vec<BlockBoolClause>,
    pub unknown_fields: Vec<String>,
    pub active: bool,
    pub impossible: bool,
}

fn precompute_facet_masks(selected: &HashSet<u32>) -> Vec<u64> {
    let Some(&max_code) = selected.iter().max() else { return Vec::new() };
    let len = (max_code as usize) / 32 + 1;
    let mut words = vec![0u64; len];
    for &code in selected {
        words[(code / 32) as usize] |= 1u64 << (code % 32);
    }
    words
}

/// Loaded filter bitmaps covering some facet/boolean clauses.
pub struct BitmapStore {
    pub facets: Vec<(String, Vec<Rc<FilterBitmap>>)>,
    pub booleans: Vec<(String, Rc<FilterBitmap>)>,
    pub covered: HashSet<String>,
}

impl BitmapStore {
    pub(super) fn matches_doc(&self, doc: i32) -> bool {
        self.facets.iter().all(|(_, maps)| maps.iter().any(|m| m.has(doc as i64)))
            && self.booleans.iter().all(|(_, map)| map.has(doc as i64))
    }

    /// Build a combined `RoaringBitmap` intersection (used by in-scan vector filtering!).
    pub fn to_roaring_intersection(&self) -> Option<RoaringBitmap> {
        let mut acc: Option<RoaringBitmap> = None;
        for (_, maps) in &self.facets {
            let mut union = RoaringBitmap::new();
            for m in maps {
                match m.as_roaring() {
                    Some(rb) => union |= rb,
                    None => union |= m.to_roaring(),
                }
            }
            acc = Some(match acc {
                Some(cur) => cur & union,
                None => union,
            });
        }
        for (_, m) in &self.booleans {
            acc = Some(match acc {
                Some(cur) => match m.as_roaring() {
                    Some(rb) => cur & rb,
                    None => cur & m.to_roaring(),
                },
                None => m.to_roaring(),
            });
        }
        acc
    }
}

#[derive(Clone, Default)]
pub struct ValueStore {
    pub doc_values: bool,
    pub codes: Option<Rc<Codes>>,
    pub bitmaps: Option<Rc<BitmapStore>>,
    pub geo_doc_set: bool,
}

fn not_iterable_message(value: &Value) -> String {
    let described = match value {
        Value::Bool(flag) => format!("boolean {flag}"),
        Value::Number(number) => {
            let mut text = crate::util::json::js_number_to_string(number.as_f64().unwrap_or(0.0));
            if let Some(at) = text.find('e') {
                if !text[at + 1..].starts_with('-') && !text[at + 1..].starts_with('+') {
                    text.insert(at + 1, '+');
                }
            }
            format!("number {text}")
        }
        _ => "object".to_string(),
    };
    format!("{described} is not iterable (cannot read property Symbol(Symbol.iterator))")
}

pub fn boolean_code(value: &Value) -> Option<u64> {
    match value {
        Value::Bool(true) => Some(2),
        Value::Bool(false) => Some(1),
        Value::Number(n) if n.as_f64() == Some(1.0) => Some(2),
        Value::Number(n) if n.as_f64() == Some(0.0) => Some(1),
        Value::String(text) if text == "true" || text == "1" => Some(2),
        Value::String(text) if text == "false" || text == "0" => Some(1),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Lean, strict UTF-8 ISO-8601 + integer epoch date parser (replaces 675-line V8 DateParser)
// ---------------------------------------------------------------------------

#[inline]
fn parse_digits(bytes: &[u8], start: usize, len: usize) -> Option<i64> {
    let slice = bytes.get(start..start + len)?;
    let mut val = 0i64;
    for &b in slice {
        if !b.is_ascii_digit() {
            return None;
        }
        val = val * 10 + (b - b'0') as i64;
    }
    Some(val)
}

#[inline]
fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_from_civil(y: i64, m: i64, d: i64) -> Option<i64> {
    if !(1..=12).contains(&m) { return None; }
    let max_d = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => if is_leap_year(y) { 29 } else { 28 },
        _ => return None,
    };
    if !(1..=max_d).contains(&d) { return None; }
    // Howard Hinnant's branchless civil-from-days inverse.
    let y = y - i64::from(m <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

/// Lean, strict UTF-8 ISO-8601 + integer epoch millisecond parser.
/// Accepts:
/// - `YYYY`
/// - `YYYY-MM`
/// - `YYYY-MM-DD`
/// - `YYYY-MM-DD[T| ]HH:MM[:SS[.fraction]][Z|±HH:MM|±HHMM]`
/// - Signed integer Unix epoch milliseconds (e.g. `"1700000000000"`).
pub fn parse_date(text: &str) -> Option<f64> {
    let s = text.trim();
    if s.is_empty() {
        return None;
    }
    let b = s.as_bytes();
    // Integer epoch string (all digits, optional leading '-').
    let num_slice = b.strip_prefix(b"-").unwrap_or(b);
    if num_slice.len() >= 5 && num_slice.iter().all(|c| c.is_ascii_digit()) {
        return s.parse::<f64>().ok().filter(|n| n.is_finite());
    }

    let (sign, rest) = if let Some(r) = b.strip_prefix(b"-") {
        (-1i64, r)
    } else if let Some(r) = b.strip_prefix(b"+") {
        (1i64, r)
    } else {
        (1i64, b)
    };
    let year_len = if rest.len() >= 6 && (rest.len() == 6 || rest[6] == b'-') && (b[0] == b'+' || b[0] == b'-') {
        6
    } else if rest.len() >= 4 {
        4
    } else {
        return None;
    };
    let year = sign * parse_digits(rest, 0, year_len)?;
    let mut pos = year_len;

    let mut month = 1i64;
    let mut day = 1i64;
    if pos < rest.len() && rest[pos] == b'-' {
        month = parse_digits(rest, pos + 1, 2)?;
        pos += 3;
        if pos < rest.len() && rest[pos] == b'-' {
            day = parse_digits(rest, pos + 1, 2)?;
            pos += 3;
        }
    }

    let (mut hour, mut min, mut sec, mut ms) = (0i64, 0i64, 0i64, 0i64);
    let mut tz_offset_sec = 0i64;

    if pos < rest.len() {
        if !matches!(rest[pos], b'T' | b't' | b' ') {
            return None;
        }
        pos += 1;
        hour = parse_digits(rest, pos, 2)?;
        if rest.get(pos + 2) != Some(&b':') { return None; }
        min = parse_digits(rest, pos + 3, 2)?;
        pos += 5;
        if rest.get(pos) == Some(&b':') {
            sec = parse_digits(rest, pos + 1, 2)?;
            pos += 3;
            if rest.get(pos) == Some(&b'.') {
                pos += 1;
                let frac_start = pos;
                let mut scale = 100i64;
                while pos < rest.len() && rest[pos].is_ascii_digit() {
                    if scale > 0 {
                        ms += (rest[pos] - b'0') as i64 * scale;
                        scale /= 10;
                    }
                    pos += 1;
                }
                if pos == frac_start { return None; }
            }
        }
        if hour == 24 {
            if min != 0 || sec != 0 || ms != 0 { return None; }
        } else if !(0..=23).contains(&hour) || !(0..=59).contains(&min) || !(0..=59).contains(&sec) {
            return None;
        }
        if pos < rest.len() {
            match rest[pos] {
                b'Z' | b'z' => pos += 1,
                b'+' | b'-' => {
                    let tz_sign = if rest[pos] == b'-' { -1i64 } else { 1i64 };
                    pos += 1;
                    let th = parse_digits(rest, pos, 2)?;
                    pos += 2;
                    let tm = if rest.get(pos) == Some(&b':') {
                        pos += 1;
                        let m = parse_digits(rest, pos, 2)?;
                        pos += 2;
                        m
                    } else if pos + 2 <= rest.len() && rest[pos].is_ascii_digit() {
                        let m = parse_digits(rest, pos, 2)?;
                        pos += 2;
                        m
                    } else {
                        0
                    };
                    if th > 23 || tm > 59 { return None; }
                    tz_offset_sec = tz_sign * (th * 3600 + tm * 60);
                }
                _ => return None,
            }
        }
    }
    if pos != rest.len() {
        return None;
    }
    let days = days_from_civil(year, month, day)?;
    let total_ms = days as f64 * 86_400_000.0
        + (hour * 3_600_000 + min * 60_000 + sec * 1_000 + ms) as f64
        - tz_offset_sec as f64 * 1_000.0;
    if total_ms.abs() > 8.64e15 {
        return None;
    }
    Some(total_ms + 0.0)
}

pub fn normalize_range_value(value: &Value, field: Option<&Value>) -> Option<f64> {
    match value {
        Value::Null => return None,
        Value::String(text) if text.is_empty() => return None,
        _ => {}
    }
    let is_date = field.and_then(|f| f.get("type")).and_then(Value::as_str) == Some("date");
    if is_date {
        let time = match value {
            Value::Number(n) => n.as_f64(),
            other => parse_date(&js_string(other)),
        };
        return time.filter(|t| t.is_finite());
    }
    let number = to_number(value);
    if number.is_finite() { Some(number) } else { None }
}

pub(crate) fn js_string(value: &Value) -> String {
    match value {
        Value::Null => "null".into(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => crate::util::json::js_number_to_string(number.as_f64().unwrap_or(0.0)),
        Value::String(text) => text.clone(),
        Value::Array(items) => items.iter().map(|item| if item.is_null() { String::new() } else { js_string(item) }).collect::<Vec<_>>().join(","),
        Value::Object(_) => "[object Object]".into(),
    }
}

fn values_contain(selected: &[Value], item: &Value) -> bool {
    !item.is_null() && selected.iter().any(|value| value == item)
}

/// Fast bitwise word match using precomputed `[u64]` query masks.
#[inline]
pub fn words_match_masks(words: &[u64], masks: &[u64]) -> bool {
    words.iter().zip(masks).any(|(&w, &m)| (w & m) != 0)
}

pub fn words_match(words: &[u64], selected: &HashSet<u32>) -> bool {
    selected.iter().any(|&value| {
        let word = (value / 32) as usize;
        let bit = value % 32;
        words.get(word).is_some_and(|w| (w >> bit) & 1 == 1)
    })
}

impl IndexEngine {
    pub fn selected_facet_codes(&self, field: &str, selected: &[Value]) -> Option<Rc<HashSet<u32>>> {
        if selected.is_empty() {
            return None;
        }
        let manifest = self.manifest.borrow();
        let values = manifest.get("facets").and_then(|f| f.get(field)).and_then(Value::as_array);
        let mut out = HashSet::new();
        if let Some(values) = values {
            for (index, item) in values.iter().enumerate() {
                if values_contain(selected, item.get("value").unwrap_or(&NULL)) || values_contain(selected, item.get("label").unwrap_or(&NULL)) {
                    out.insert(index as u32);
                }
            }
        }
        Some(Rc::new(out))
    }

    fn number_field_meta(&self, field: &str) -> Option<&Value> {
        self.info.number_fields.get(field)
    }

    pub fn normalize_range(&self, field: &str, range: &Value) -> NumberRange {
        let meta = self.number_field_meta(field);
        NumberRange {
            min: normalize_range_value(range.get("min").unwrap_or(&NULL), meta),
            max: normalize_range_value(range.get("max").unwrap_or(&NULL), meta),
        }
    }

    /// Build doc filter plan. BUG FIX: a non-empty facet filter whose values
    /// are unknown in the dictionary sets `impossible = true` (0 results)
    /// instead of silently dropping the filter!
    pub fn make_doc_filter_plan(&self, filters: &Filters) -> Result<DocFilterPlan> {
        filters.check_facets()?;
        let mut impossible = false;
        let mut facets = Vec::with_capacity(filters.facets.len());
        for (field, values) in &filters.facets {
            if let Some(selected) = self.selected_facet_codes(field, values) {
                if selected.is_empty() {
                    impossible = true;
                }
                facets.push((field.clone(), selected));
            }
        }
        let numbers: Vec<(String, NumberRange)> = filters
            .numbers
            .iter()
            .map(|(field, range)| (field.clone(), self.normalize_range(field, range)))
            .filter(|(_, range)| range.min.is_some() || range.max.is_some())
            .collect();
        let booleans: Vec<(String, bool)> =
            filters.booleans.iter().filter_map(|(field, expected)| boolean_code(expected).map(|code| (field.clone(), code == 2))).collect();
        let geo = filters.geo.clone().filter(|geo| geo.filtered);
        let numbers = match &geo {
            Some(geo) if geo.has_doc_set() => {
                numbers.into_iter().filter(|(field, _)| *field != geo.lat_field && *field != geo.lon_field).collect()
            }
            _ => numbers,
        };
        let active = impossible || !facets.is_empty() || !numbers.is_empty() || !booleans.is_empty() || geo.is_some();
        Ok(DocFilterPlan { facets, numbers, booleans, geo, active, impossible })
    }

    /// Build block filter plan with pre-resolved `field_idx` and precomputed
    /// `[u64]` facet bitmasks. Unknown facet values set `impossible = true`.
    pub fn make_block_filter_plan(&self, filters: &Filters) -> Result<BlockFilterPlan> {
        filters.check_facets()?;
        let block_fields = self.block_filter_fields.borrow();
        let uint32 = self.facet_summary_uint32.get();
        let mut plan = BlockFilterPlan::default();
        for (field, values) in &filters.facets {
            let Some(selected) = self.selected_facet_codes(field, values) else { continue };
            if selected.is_empty() {
                plan.impossible = true;
                plan.active = true;
                continue;
            }
            if block_fields.contains(field) && uint32 {
                let mask_words = precompute_facet_masks(&selected);
                let field_idx = self.block_filter_index(field);
                plan.facets.push((field.clone(), selected.clone()));
                plan.facet_clauses.push(BlockFacetClause { field: field.clone(), field_idx, selected, mask_words });
            } else {
                plan.unknown_fields.push(field.clone());
            }
        }
        for (field, range) in &filters.numbers {
            let normalized = self.normalize_range(field, range);
            if normalized.min.is_none() && normalized.max.is_none() {
                continue;
            }
            if block_fields.contains(field) {
                let field_idx = self.block_filter_index(field);
                plan.numbers.push((field.clone(), normalized));
                plan.number_clauses.push(BlockNumberClause { field: field.clone(), field_idx, range: normalized });
            } else {
                plan.unknown_fields.push(field.clone());
            }
        }
        for (field, value) in &filters.booleans {
            let Some(code) = boolean_code(value) else { continue };
            if block_fields.contains(field) {
                let field_idx = self.block_filter_index(field);
                plan.booleans.push((field.clone(), code));
                plan.boolean_clauses.push(BlockBoolClause { field: field.clone(), field_idx, code });
            } else {
                plan.unknown_fields.push(field.clone());
            }
        }
        plan.active = plan.impossible || !plan.facets.is_empty() || !plan.numbers.is_empty() || !plan.booleans.is_empty();
        Ok(plan)
    }

    #[inline]
    pub fn value_for_doc(&self, store: Option<&ValueStore>, field: &str, doc: i32) -> DocValue {
        match store {
            Some(store) if store.doc_values => self.doc_value(field, doc),
            Some(ValueStore { codes: Some(codes), .. }) => if doc < 0 { DocValue::Missing } else { codes.value(field, doc as usize) },
            _ => DocValue::Missing,
        }
    }

    fn value_with_known(&self, store: Option<&ValueStore>, field: &str, doc: i32, known: Option<(&str, &DocValue)>) -> DocValue {
        match known {
            Some((name, value)) if name == field => value.clone(),
            _ => self.value_for_doc(store, field, doc),
        }
    }

    pub fn passes_filter_plan(&self, doc: i32, store: Option<&ValueStore>, plan: &DocFilterPlan, known: Option<(&str, &DocValue)>) -> bool {
        if plan.impossible {
            return false;
        }
        if !plan.active {
            return true;
        }
        let bitmaps = store.and_then(|s| s.bitmaps.as_deref());
        for (field, selected) in &plan.facets {
            if selected.is_empty() {
                return false;
            }
            if let Some(bitmaps) = bitmaps {
                if let Some((_, list)) = bitmaps.facets.iter().find(|(name, _)| name == field) {
                    if !list.iter().any(|bitmap| bitmap.has(doc as i64)) {
                        return false;
                    }
                    continue;
                }
            }
            if known.is_none_or(|(name, _)| name != field) && store.is_some_and(|s| s.doc_values) {
                let matched = self.doc_value_chunk_for_doc(field, doc).is_some_and(|c| c.facet_matches(doc as usize, selected));
                if !matched {
                    return false;
                }
                continue;
            }
            if !self.value_with_known(store, field, doc, known).facet_matches(selected) {
                return false;
            }
        }
        for (field, range) in &plan.numbers {
            let Some(value) = self.value_with_known(store, field, doc, known).as_number() else { return false };
            if range.min.is_some_and(|min| value < min) || range.max.is_some_and(|max| value > max) {
                return false;
            }
        }
        for (field, expected) in &plan.booleans {
            if let Some(bitmaps) = bitmaps {
                if let Some((_, bitmap)) = bitmaps.booleans.iter().find(|(name, _)| name == field) {
                    if !bitmap.has(doc as i64) {
                        return false;
                    }
                    continue;
                }
            }
            match self.value_with_known(store, field, doc, known).as_bool() {
                Some(value) if value == *expected => {}
                _ => return false,
            }
        }
        if let Some(geo) = &plan.geo {
            if !geo.doc_matches(self, store, doc, known) {
                return false;
            }
        }
        true
    }

    pub fn filter_plan_fields(plan: Option<&DocFilterPlan>) -> Vec<String> {
        let Some(plan) = plan.filter(|p| p.active && !p.impossible) else { return Vec::new() };
        let mut out: Vec<String> = plan.facets.iter().map(|(f, _)| f.clone()).collect();
        out.extend(plan.numbers.iter().map(|(f, _)| f.clone()));
        out.extend(plan.booleans.iter().map(|(f, _)| f.clone()));
        if let Some(geo) = &plan.geo {
            if !geo.has_doc_set() {
                out.push(geo.lat_field.clone());
                out.push(geo.lon_field.clone());
            }
        }
        out
    }

    pub fn plan_fields(plan: Option<&DocFilterPlan>, sort_field: Option<&str>) -> Vec<String> {
        let mut seen = rustc_hash::FxHashSet::default();
        let mut out = Vec::new();
        for field in Self::filter_plan_fields(plan).into_iter().chain(sort_field.map(str::to_string)) {
            if seen.insert(field.clone()) {
                out.push(field);
            }
        }
        out
    }

    /// Batch ALL filter bitmaps in one `load_batch` call (zero serial RTTs!).
    pub async fn filter_bitmap_store_for_plan(&self, plan: &DocFilterPlan) -> Result<Option<Rc<BitmapStore>>> {
        if !plan.active || plan.impossible || (plan.facets.is_empty() && plan.booleans.is_empty()) {
            return Ok(None);
        }
        if self.filter_bitmaps_meta().is_none() {
            self.ensure_filter_bitmap_manifest().await?;
        }
        let Some(meta) = self.filter_bitmaps_meta() else { return Ok(None) };
        if !meta.get("fields").map(Value::is_object).unwrap_or(false) {
            return Ok(None);
        }

        let mut batch_requests = Vec::new();
        let mut facet_keys: Vec<(String, Vec<String>)> = Vec::new();
        for (field, selected) in &plan.facets {
            let Some(field_meta) = self.filter_bitmap_field(field) else { continue };
            if field_meta.get("kind").and_then(Value::as_str) != Some("facet") {
                continue;
            }
            let mut codes: Vec<u32> = selected.iter().copied().collect();
            codes.sort_unstable();
            let mut vals = Vec::with_capacity(codes.len());
            let mut ok = true;
            for code in codes {
                let key = code.to_string();
                let entry = crate::util::json::path(&field_meta, &["values", &key]);
                if !entry.is_object() {
                    ok = false;
                    break;
                }
                if !self.filter_bitmap_cache.has(&(field.clone(), key.clone())) {
                    batch_requests.push((field.clone(), key.clone(), crate::codec::pointer_from_json(entry)));
                }
                vals.push(key);
            }
            if ok && !vals.is_empty() {
                facet_keys.push((field.clone(), vals));
            }
        }
        let mut bool_keys: Vec<(String, String)> = Vec::new();
        for (field, expected) in &plan.booleans {
            let Some(field_meta) = self.filter_bitmap_field(field) else { continue };
            if field_meta.get("kind").and_then(Value::as_str) != Some("boolean") {
                continue;
            }
            let key = if *expected { "true" } else { "false" }.to_string();
            let entry = crate::util::json::path(&field_meta, &["values", &key]);
            if !entry.is_object() {
                continue;
            }
            if !self.filter_bitmap_cache.has(&(field.clone(), key.clone())) {
                batch_requests.push((field.clone(), key.clone(), crate::codec::pointer_from_json(entry)));
            }
            bool_keys.push((field.clone(), key));
        }

        if !batch_requests.is_empty() {
            self.load_filter_bitmaps_batch(batch_requests).await?;
        }

        let mut store = BitmapStore { facets: Vec::new(), booleans: Vec::new(), covered: HashSet::new() };
        for (field, vals) in facet_keys {
            let mut bitmaps = Vec::with_capacity(vals.len());
            let mut complete = true;
            for v in &vals {
                match self.filter_bitmap_cache.ready(&(field.clone(), v.clone())).flatten() {
                    Some(bm) => bitmaps.push(bm),
                    None => { complete = false; break; }
                }
            }
            if complete && !bitmaps.is_empty() {
                store.facets.push((field.clone(), bitmaps));
                store.covered.insert(field);
            }
        }
        for (field, key) in bool_keys {
            if let Some(bm) = self.filter_bitmap_cache.ready(&(field.clone(), key)).flatten() {
                store.booleans.push((field.clone(), bm));
                store.covered.insert(field);
            }
        }
        Ok(if store.covered.is_empty() { None } else { Some(Rc::new(store)) })
    }

    pub async fn doc_filter_plan_needs_doc_values(&self, plan: &DocFilterPlan) -> Result<bool> {
        if !plan.active || plan.impossible {
            return Ok(false);
        }
        if !plan.numbers.is_empty() {
            return Ok(true);
        }
        if plan.geo.as_ref().is_some_and(|g| !g.has_doc_set()) {
            return Ok(true);
        }
        if self.filter_bitmaps_meta().is_none() {
            self.ensure_filter_bitmap_manifest().await?;
        }
        let Some(meta) = self.filter_bitmaps_meta() else { return Ok(true) };
        if !meta.get("fields").map(Value::is_object).unwrap_or(false) {
            return Ok(true);
        }
        for (field, selected) in &plan.facets {
            let Some(field_meta) = self.filter_bitmap_field(field) else { return Ok(true) };
            if field_meta.get("kind").and_then(Value::as_str) != Some("facet") {
                return Ok(true);
            }
            for code in selected.iter() {
                if field_meta.get("values").and_then(|v| v.get(code.to_string())).is_none_or(|v| v.is_null()) {
                    return Ok(true);
                }
            }
        }
        for (field, expected) in &plan.booleans {
            let Some(field_meta) = self.filter_bitmap_field(field) else { return Ok(true) };
            if field_meta.get("kind").and_then(Value::as_str) != Some("boolean") {
                return Ok(true);
            }
            let key = if *expected { "true" } else { "false" };
            if field_meta.get("values").and_then(|v| v.get(key)).is_none_or(|v| v.is_null()) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub async fn value_store_for_docs(&self, fields: &[String], docs: &[i32]) -> Result<Option<ValueStore>> {
        if fields.is_empty() {
            return Ok(None);
        }
        if self.doc_values_meta().is_none() {
            self.ensure_doc_values_manifest().await?;
        }
        if self.doc_values_meta().is_some() {
            let loaded = self.ensure_doc_values_for_docs(fields, docs).await?;
            return Ok(if loaded { Some(ValueStore { doc_values: true, ..Default::default() }) } else { None });
        }
        Ok(Some(ValueStore { codes: Some(self.load_codes().await?), ..Default::default() }))
    }

    pub async fn value_store_for_filter_plan(&self, plan: &DocFilterPlan, docs: &[i32], omitted: &[&str]) -> Result<Option<ValueStore>> {
        if !plan.active || plan.impossible {
            return Ok(None);
        }
        let bitmaps = if docs.len() <= FILTER_BITMAP_SPARSE_DOC_LIMIT || self.doc_values_meta().is_none() {
            self.filter_bitmap_store_for_plan(plan).await?
        } else {
            None
        };
        let fields: Vec<String> = Self::filter_plan_fields(Some(plan))
            .into_iter()
            .filter(|field| !omitted.contains(&field.as_str()) && !bitmaps.as_ref().is_some_and(|b| b.covered.contains(field)))
            .collect();
        let primary = self.value_store_for_docs(&fields, docs).await?;
        let store = match (primary, bitmaps) {
            (primary, None) => primary,
            (None, Some(bitmaps)) => Some(ValueStore { bitmaps: Some(bitmaps), ..Default::default() }),
            (Some(mut primary), Some(bitmaps)) => {
                primary.bitmaps = Some(bitmaps);
                Some(primary)
            }
        };
        if store.is_none() && plan.geo.as_ref().is_some_and(|g| g.has_doc_set()) {
            return Ok(Some(ValueStore { geo_doc_set: true, ..Default::default() }));
        }
        Ok(store)
    }

    pub async fn prefetch_filter_plan_doc_values(&self, plan: &DocFilterPlan, docs_per_block: &[Vec<i32>]) -> Result<()> {
        if !plan.active || plan.impossible {
            return Ok(());
        }
        let union: Vec<i32> = docs_per_block.iter().flatten().copied().collect();
        if union.is_empty() {
            return Ok(());
        }
        let bitmaps = self.filter_bitmap_store_for_plan(plan).await?;
        let fields: Vec<String> = Self::filter_plan_fields(Some(plan))
            .into_iter()
            .filter(|field| !bitmaps.as_ref().is_some_and(|b| b.covered.contains(field)))
            .collect();
        if fields.is_empty() {
            return Ok(());
        }
        if self.doc_values_meta().is_none() {
            self.ensure_doc_values_manifest().await?;
        }
        if self.doc_values_meta().is_none() {
            return Ok(());
        }
        self.ensure_doc_values_for_docs(&fields, &union).await.map(|_| ())
    }

    pub fn chunk_may_pass(&self, index: usize, plan: Option<&DocFilterPlan>) -> bool {
        let Some(plan) = plan.filter(|p| p.active) else { return true };
        if plan.impossible {
            return false;
        }
        let Some(meta) = self.doc_values_meta() else { return true };
        let chunk = |field: &str| -> Option<DocValueChunkMeta> { meta.field(field).and_then(|f| f.chunks.get(index).cloned().flatten()) };
        for (field, selected) in &plan.facets {
            if selected.is_empty() { return false; }
            let Some(summary) = chunk(field) else { continue };
            if let Some(words) = &summary.words {
                if !words_match(words, selected) {
                    return false;
                }
            }
        }
        for (field, range) in &plan.numbers {
            let Some(summary) = chunk(field) else { return false };
            let (Some(min), Some(max)) = (summary.min, summary.max) else { return false };
            if range.min.is_some_and(|v| max < v) || range.max.is_some_and(|v| min > v) {
                return false;
            }
        }
        for (field, expected) in &plan.booleans {
            let Some(summary) = chunk(field) else { return false };
            let code = if *expected { 2.0 } else { 1.0 };
            let (Some(min), Some(max)) = (summary.min, summary.max) else { return false };
            if max < code || min > code {
                return false;
            }
        }
        true
    }

    pub fn candidate_doc_value_chunks(&self, plan: Option<&DocFilterPlan>) -> Vec<usize> {
        if plan.is_some_and(|p| p.impossible) {
            return Vec::new();
        }
        let Some(meta) = self.doc_values_meta() else { return Vec::new() };
        let chunk_size = meta.chunk_size_or(self.total()).max(1);
        let count = self.total().div_ceil(chunk_size);
        (0..count).filter(|index| self.chunk_may_pass(*index, plan)).collect()
    }
}

/// Fast block/superblock pruning using pre-resolved `field_idx` and precomputed
/// `[u64]` facet bitmasks!
#[inline]
pub fn block_may_pass(filters: &BlockFilters, plan: Option<&BlockFilterPlan>) -> bool {
    let Some(plan) = plan.filter(|p| p.active) else { return true };
    if plan.impossible {
        return false;
    }
    for clause in &plan.facet_clauses {
        let summary = clause.field_idx.and_then(|i| filters.get_idx(i)).or_else(|| filters.get(&clause.field));
        if let Some(FilterSummary::Facet { words }) = summary {
            if !words_match_masks(words, &clause.mask_words) {
                return false;
            }
        }
    }
    for clause in &plan.number_clauses {
        let summary = clause.field_idx.and_then(|i| filters.get_idx(i)).or_else(|| filters.get(&clause.field));
        let bounds = match summary {
            Some(FilterSummary::Number { min: Some(min), max: Some(max) }) => Some((*min, *max)),
            Some(FilterSummary::Boolean { min, max }) => Some((*min as f64, *max as f64)),
            _ => None,
        };
        if let Some((min, max)) = bounds {
            if clause.range.min.is_some_and(|v| max < v) || clause.range.max.is_some_and(|v| min > v) {
                return false;
            }
        }
    }
    for clause in &plan.boolean_clauses {
        let summary = clause.field_idx.and_then(|i| filters.get_idx(i)).or_else(|| filters.get(&clause.field));
        match summary {
            Some(FilterSummary::Boolean { min, max }) if *max != 0 => {
                if *max < clause.code || *min > clause.code {
                    return false;
                }
            }
            Some(FilterSummary::Number { min: Some(min), max: Some(max) }) if *max != 0.0 => {
                let code = clause.code as f64;
                if *max < code || *min > code {
                    return false;
                }
            }
            _ => {}
        }
    }
    true
}

pub fn block_definitely_passes(filters: &BlockFilters, plan: Option<&DocFilterPlan>) -> bool {
    let Some(plan) = plan.filter(|p| p.active) else { return true };
    if plan.impossible || !plan.facets.is_empty() || plan.geo.is_some() {
        return false;
    }
    for (field, range) in &plan.numbers {
        let Some(FilterSummary::Number { min: Some(min), max: Some(max) }) = filters.get(field) else { return false };
        if range.min.is_some_and(|v| *min < v) || range.max.is_some_and(|v| *max > v) {
            return false;
        }
    }
    for (field, expected) in &plan.booleans {
        let code = if *expected { 2 } else { 1 };
        match filters.get(field) {
            Some(FilterSummary::Boolean { min, max }) if *min == code && *max == code => {}
            _ => return false,
        }
    }
    true
}

pub fn page_summary(page: &crate::codec::sort_tree::SortPageMeta, field: &str, sorted_field: &str) -> Option<NumberRange> {
    if let Some(summary) = page.summary(field) {
        return Some(NumberRange { min: summary.min, max: summary.max });
    }
    if field == sorted_field && page.min.is_finite() && page.max.is_finite() {
        return Some(NumberRange { min: Some(page.min), max: Some(page.max) });
    }
    None
}

pub fn page_may_pass(page: &crate::codec::sort_tree::SortPageMeta, plan: Option<&DocFilterPlan>, sorted_field: &str) -> bool {
    let Some(plan) = plan.filter(|p| p.active) else { return true };
    if plan.impossible {
        return false;
    }
    for (field, range) in &plan.numbers {
        let Some(NumberRange { min: Some(min), max: Some(max) }) = page_summary(page, field, sorted_field) else { return false };
        if range.min.is_some_and(|v| max < v) || range.max.is_some_and(|v| min > v) {
            return false;
        }
    }
    for (field, expected) in &plan.booleans {
        let code = if *expected { 2.0 } else { 1.0 };
        let Some(NumberRange { min: Some(min), max: Some(max) }) = page_summary(page, field, sorted_field) else { return false };
        if max < code || min > code {
            return false;
        }
    }
    true
}

pub fn page_definitely_passes(page: &crate::codec::sort_tree::SortPageMeta, plan: Option<&DocFilterPlan>, sorted_field: &str) -> bool {
    let Some(plan) = plan.filter(|p| p.active) else { return true };
    if plan.impossible || !plan.facets.is_empty() || plan.geo.is_some() {
        return false;
    }
    for (field, range) in &plan.numbers {
        let Some(NumberRange { min: Some(min), max: Some(max) }) = page_summary(page, field, sorted_field) else { return false };
        if range.min.is_some_and(|v| min < v) || range.max.is_some_and(|v| max > v) {
            return false;
        }
    }
    for (field, expected) in &plan.booleans {
        let code = if *expected { 2.0 } else { 1.0 };
        let Some(NumberRange { min: Some(min), max: Some(max) }) = page_summary(page, field, sorted_field) else { return false };
        if min != code || max != code {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lean_iso_date_parser() {
        assert_eq!(parse_date("1970-01-01"), Some(0.0));
        assert_eq!(parse_date("2010-01-01"), Some(1_262_304_000_000.0));
        assert_eq!(parse_date("2010-01-01T01:00:00Z"), Some(1_262_307_600_000.0));
        assert_eq!(parse_date("2010-01-01T01:00:00+01:00"), Some(1_262_304_000_000.0));
        assert_eq!(parse_date("2026"), Some(1_767_225_600_000.0));
        assert_eq!(parse_date("1700000000000"), Some(1_700_000_000_000.0));
        assert_eq!(parse_date("nope"), None);
        assert_eq!(parse_date("2023-02-29"), None);
        assert_eq!(parse_date("2024-02-29"), Some(1_709_164_800_000.0));
    }

    #[test]
    fn boolean_codes() {
        assert_eq!(boolean_code(&Value::Bool(true)), Some(2));
        assert_eq!(boolean_code(&Value::from("0")), Some(1));
        assert_eq!(boolean_code(&Value::from("yes")), None);
    }
}
