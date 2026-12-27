//! Columnar document pages and pointer tables. Version 2 supports lossless
//! civic and OSM templates on marked primary pages. Extra records and
//! embedded capsules continue to decode as version 1.
//!
//! Documents are `serde_json::Value` objects shaped exactly like the JS
//! objects: `index` first, then every non-null field in manifest order, with
//! JS property-order rules applied (array-index keys such as `"0"` or `"42"`
//! enumerate first, ascending).

mod street;

use serde_json::{Map, Value};

use super::binary::{check_magic, DOC_PAGE_PAYLOAD_MAGIC};
use super::decode_utf8;
use super::postings::property_key;
use crate::error::{Error, Result};
use crate::util::bytes::Reader;
use crate::util::json::num;

pub use super::doc_pointers::{decode_doc_page_pointer_record, parse_doc_page_pointer_header, parse_doc_page_pointer_page};

pub const DOC_PAGE_FORMAT: &str = "rfdocpage-v1";
pub const DOC_PAGE_POINTER_FORMAT: &str = "rfdocpageptr-v1";
pub const DOC_PAGE_ENCODING: &str = "rfdocpagecols-v1";
pub const DOC_PAGE_STREET_ENCODING: &str = "rfdocpagecols-v3";
pub const DOC_PAGE_ADDRESS_ENCODING: &str = "rfdocpagecols-v2";
pub const DOC_PAGE_V4_ENCODING: &str = "rfdocpagecols-v4";
const DOC_PAGE_VERSION: u64 = 1;
const DOC_PAGE_V4_VERSION: u64 = 4;
const VALUE_TITLE: u8 = 8;
const VALUE_OSM_URL: u8 = 9;
const VALUE_CIVIC: u8 = 10;
const VALUE_REPEAT: u8 = 11;

const VALUE_NULL: u8 = 0;
const VALUE_FALSE: u8 = 1;
const VALUE_TRUE: u8 = 2;
const VALUE_NUMBER: u8 = 3;
const VALUE_STRING: u8 = 4;
const VALUE_STRING_ARRAY: u8 = 5;
const VALUE_JSON: u8 = 6;
const VALUE_DELTA: u8 = 7;
pub const DOC_PAGE_DELTAS: &str = "zigzag-i32-e7-v1";

/// Is `key` an array index (canonical integer string below 2^32 - 1)?
pub fn is_array_index(key: &str) -> bool {
    if key.is_empty() || key.len() > 10 || !key.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    if key.len() > 1 && key.starts_with('0') {
        return false;
    }
    key.parse::<u64>().map(|n| n < 4_294_967_295).unwrap_or(false)
}

/// Property order helper (retained for compatibility; callers in Rangefind 2.0
/// decode directly without invoking O(k^2) reordering).
pub fn js_property_order(map: Map<String, Value>) -> Map<String, Value> {
    map
}

/// Normalize a parsed JSON value to what `JSON.parse` would produce in JS:
/// every number is a double (re-emitted like `JSON.stringify`) and object
/// keys follow JS enumeration order.
pub fn js_json_value(value: Value) -> Value {
    match value {
        Value::Number(number) => num(number.as_f64().unwrap_or(f64::NAN)),
        Value::Array(items) => Value::Array(items.into_iter().map(js_json_value).collect()),
        Value::Object(map) => {
            let map: Map<String, Value> = map.into_iter().map(|(key, value)| (key, js_json_value(value))).collect();
            Value::Object(js_property_order(map))
        }
        other => other,
    }
}

fn read_bytes<'a>(r: &mut Reader<'a>) -> Result<&'a [u8]> {
    let length = r.varint_usize();
    let start = r.pos;
    let end = start.saturating_add(length);
    r.pos = end;
    if end > r.bytes.len() {
        return Err(Error::new("Rangefind doc page payload ended inside a value."));
    }
    Ok(&r.bytes[start..end])
}

fn decode_string(r: &mut Reader) -> Result<String> {
    Ok(decode_utf8(read_bytes(r)?))
}

/// Decoded value plus whether JS would keep it (`value !== null`; NaN is a
/// kept number that serializes as null).
fn decode_value(r: &mut Reader) -> Result<Option<Value>> {
    let tag = r.bytes.get(r.pos).copied();
    r.pos += 1;
    match tag {
        Some(VALUE_NULL) => Ok(None),
        Some(VALUE_FALSE) => Ok(Some(Value::Bool(false))),
        Some(VALUE_TRUE) => Ok(Some(Value::Bool(true))),
        Some(VALUE_NUMBER) => {
            if r.pos + 8 > r.bytes.len() {
                return Err(Error::new("Rangefind doc page payload ended inside a number."));
            }
            Ok(Some(num(r.f64_le())))
        }
        Some(VALUE_STRING) => Ok(Some(Value::String(decode_string(r)?))),
        Some(VALUE_STRING_ARRAY) => {
            let count = r.varint_usize();
            let mut items = Vec::with_capacity(count.min(1 << 20));
            for _ in 0..count {
                items.push(Value::String(decode_string(r)?));
            }
            Ok(Some(Value::Array(items)))
        }
        Some(VALUE_JSON) => {
            let text = decode_string(r)?;
            let parsed: Value = serde_json::from_str(&text).map_err(|error| Error::new(format!("Rangefind doc page JSON value: {error}")))?;
            match parsed {
                Value::Null => Ok(None),
                other => Ok(Some(js_json_value(other))),
            }
        }
        Some(other) => Err(Error::new(format!("Unsupported Rangefind doc page value type {other}."))),
        None => Err(Error::new("Unsupported Rangefind doc page value type undefined.")),
    }
}

/// `decodeDocPageColumns(buffer, fields, startIndex)`.
pub fn decode_doc_page_columns(bytes: &[u8], fields: &[Value], start: usize) -> Result<Vec<Value>> {
    let names: Vec<String> = fields.iter().map(property_key).collect();
    decode_doc_page_columns_named(bytes, &names, start)
}

/// A street shard mixes independent v3 civic pages with v2 pages (or v4).
pub(crate) fn decode_street_page(bytes: &[u8], fields: &[Value], start: usize, marker: &Value) -> Result<Vec<Value>> {
    if bytes.starts_with(b"RFPC\x04") {
        return decode_doc_page_v4(bytes, fields, start);
    }
    if !bytes.starts_with(b"RFPC\x03") {
        return decode_primary_page(bytes, fields, start, marker, true);
    }
    if !marker.is_null() && marker != DOC_PAGE_DELTAS {
        return Err(Error::new("Unsupported Rangefind doc page numeric deltas."));
    }
    street::decode(bytes, fields, start)
}

/// Selective-row decoding for street shards (materializes only requested `doc_indices`).
pub(crate) fn decode_street_page_rows(bytes: &[u8], fields: &[Value], start: usize, marker: &Value, doc_indices: &[usize]) -> Result<Vec<(usize, Value)>> {
    if bytes.starts_with(b"RFPC\x04") {
        return decode_doc_page_v4_rows(bytes, fields, start, doc_indices);
    }
    if !bytes.starts_with(b"RFPC\x03") {
        return decode_primary_page_rows(bytes, fields, start, marker, true, doc_indices);
    }
    if !marker.is_null() && marker != DOC_PAGE_DELTAS {
        return Err(Error::new("Unsupported Rangefind doc page numeric deltas."));
    }
    street::decode_rows(bytes, fields, start, doc_indices)
}

/// Delta tags are valid only for primary pages with a matching manifest marker.
pub(crate) fn decode_primary_page(bytes: &[u8], fields: &[Value], start: usize, marker: &Value, address_v2: bool) -> Result<Vec<Value>> {
    if bytes.starts_with(b"RFPC\x04") {
        return decode_doc_page_v4(bytes, fields, start);
    }
    if !marker.is_null() && marker != DOC_PAGE_DELTAS {
        return Err(Error::new("Unsupported Rangefind doc page numeric deltas."));
    }
    let names: Vec<String> = fields.iter().map(property_key).collect();
    decode_columns(bytes, &names, start, !marker.is_null(), address_v2)
}

/// Selective-row decoding for primary pages (`RFPC` v1/v2/v4): avoids allocating
/// `serde_json::Map`s for unselected rows on the page.
pub(crate) fn decode_primary_page_rows(
    bytes: &[u8],
    fields: &[Value],
    start: usize,
    marker: &Value,
    address_v2: bool,
    doc_indices: &[usize],
) -> Result<Vec<(usize, Value)>> {
    if bytes.starts_with(b"RFPC\x04") {
        return decode_doc_page_v4_rows(bytes, fields, start, doc_indices);
    }
    if !marker.is_null() && marker != DOC_PAGE_DELTAS {
        return Err(Error::new("Unsupported Rangefind doc page numeric deltas."));
    }
    let names: Vec<String> = fields.iter().map(property_key).collect();
    decode_columns_selected(bytes, &names, start, !marker.is_null(), address_v2, doc_indices)
}

fn read_delta(r: &mut Reader, predictor: i32) -> Result<i32> {
    let mut word = 0u32;
    for shift in (0..=28).step_by(7) {
        if r.eof() {
            break;
        }
        let byte = r.u8();
        if (shift == 28 && byte > 15) || (shift > 0 && byte == 0) {
            break;
        }
        word |= u32::from(byte & 127) << shift;
        if byte < 128 {
            let delta = ((word >> 1) as i32) ^ -((word & 1) as i32);
            if let Some(value) = predictor.checked_add(delta) {
                return Ok(value);
            }
            break;
        }
    }
    Err(Error::new("Invalid Rangefind doc page numeric delta."))
}

/// [`decode_doc_page_columns`] with field names already resolved.
pub fn decode_doc_page_columns_named(bytes: &[u8], fields: &[String], start: usize) -> Result<Vec<Value>> {
    decode_columns(bytes, fields, start, false, false)
}

fn bad_template() -> Error {
    Error::new("Invalid Rangefind doc page template.")
}

fn string_field<'a>(doc: &'a Map<String, Value>, key: &str) -> Result<&'a str> {
    doc.get(key).and_then(Value::as_str).filter(|s| !s.is_empty()).ok_or_else(bad_template)
}

// Derived strings occupy their original slots, preserving JSON field order.
// Resolve only after the source columns are available.
const CIVIC_TITLE: u8 = 1;
const NAME_FROM_TITLE: u8 = 2;
const ADDRESS_FROM_TITLE: u8 = 4;
const CIVIC_ADDRESS: u8 = 8;

fn resolve_templates(doc: &mut Map<String, Value>, flags: u8) -> Result<()> {
    if flags & (CIVIC_TITLE | CIVIC_ADDRESS) != 0 {
        let mut value = String::with_capacity(64);
        if let Some(unit) = doc.get("unit").and_then(Value::as_str).filter(|s| !s.is_empty()) {
            value.push_str(unit);
            value.push('-');
        }
        value.push_str(string_field(doc, "house_number")?);
        value.push(' ');
        value.push_str(string_field(doc, "street")?);
        for key in ["city", "state", "postcode", "country"] {
            if let Some(part) = doc.get(key).and_then(Value::as_str).filter(|s| !s.is_empty()) {
                value.push_str(", ");
                value.push_str(part);
            }
        }
        if flags & CIVIC_TITLE != 0 {
            if flags & NAME_FROM_TITLE != 0 {
                doc.insert("name".into(), Value::String(value.clone()));
            }
            if flags & (CIVIC_ADDRESS | ADDRESS_FROM_TITLE) != 0 {
                doc.insert("address".into(), Value::String(value.clone()));
            }
            doc.insert("title".into(), Value::String(value));
            return Ok(());
        } else {
            doc.insert("address".into(), Value::String(value));
        }
    }
    if flags & NAME_FROM_TITLE != 0 {
        doc.insert("name".into(), Value::String(string_field(doc, "title")?.to_owned()));
    }
    if flags & ADDRESS_FROM_TITLE != 0 {
        doc.insert("address".into(), Value::String(string_field(doc, "title")?.to_owned()));
    }
    Ok(())
}

/// Skip one v1/v2 encoded value without allocating a `Value` or `String`.
fn skip_value(r: &mut Reader) -> Result<()> {
    let tag = r.bytes.get(r.pos).copied();
    r.pos += 1;
    match tag {
        Some(VALUE_NULL | VALUE_FALSE | VALUE_TRUE) => Ok(()),
        Some(VALUE_NUMBER) => {
            if r.pos + 8 > r.bytes.len() {
                return Err(Error::new("Rangefind doc page payload ended inside a number."));
            }
            r.pos += 8;
            Ok(())
        }
        Some(VALUE_STRING | VALUE_JSON) => {
            let _ = read_bytes(r)?;
            Ok(())
        }
        Some(VALUE_STRING_ARRAY) => {
            let count = r.varint_usize();
            for _ in 0..count {
                let _ = read_bytes(r)?;
            }
            Ok(())
        }
        Some(other) => Err(Error::new(format!("Unsupported Rangefind doc page value type {other}."))),
        None => Err(Error::new("Unsupported Rangefind doc page value type undefined.")),
    }
}

/// Decode only `doc_indices` (0-based row numbers within the page) from an
/// `RFPC` v1 or v2 payload without materializing Maps for skipped rows.
pub fn decode_columns_selected(
    bytes: &[u8],
    fields: &[String],
    start: usize,
    deltas: bool,
    address_v2: bool,
    doc_indices: &[usize],
) -> Result<Vec<(usize, Value)>> {
    check_magic(bytes, DOC_PAGE_PAYLOAD_MAGIC, "Unsupported Rangefind doc page payload")?;
    let mut r = Reader::at(bytes, DOC_PAGE_PAYLOAD_MAGIC.len());
    let version = r.varint();
    let expected_version = if address_v2 { 2 } else { DOC_PAGE_VERSION };
    if version != expected_version {
        return Err(Error::new(format!("Unsupported Rangefind doc page payload version {version}")));
    }
    let count = r.varint_usize();
    let field_count = r.varint_usize();
    if field_count != fields.len() {
        return Err(Error::new("Rangefind doc page field count does not match the manifest."));
    }
    if address_v2 && (!(1..=32).contains(&count) || fields.len() < 4 || fields[..4] != ["id", "title", "name", "address"]) {
        return Err(bad_template());
    }
    let mut want = vec![u32::MAX; count];
    let mut unique_rows = Vec::with_capacity(doc_indices.len());
    for &idx in doc_indices {
        if idx < count && want[idx] == u32::MAX {
            want[idx] = unique_rows.len() as u32;
            unique_rows.push(idx);
        }
    }
    if unique_rows.is_empty() {
        return Ok(Vec::new());
    }
    let mut templates = vec![0u8; unique_rows.len()];
    let mut docs: Vec<Map<String, Value>> = unique_rows
        .iter()
        .map(|&row| {
            let mut map = Map::with_capacity(if address_v2 { 18 } else { fields.len() + 1 });
            map.insert("index".into(), num((start + row) as f64));
            map
        })
        .collect();
    // For v2 `VALUE_REPEAT`, keep zero-copy `&str` slices of the previous row
    // for repeatable columns even when the previous row itself is skipped!
    let mut prev_str_slice: Option<&str> = None;
    let mut needed_for_prev = [false; 32];
    if address_v2 {
        // Any row preceding a wanted row might be referenced by VALUE_REPEAT,
        // and any wanted row may need `id`/`house_number`/`street`/etc.
        let _ = &mut needed_for_prev;
    }
    for field in fields {
        let field_name = field.as_str();
        let repeatable = address_v2 && matches!(field_name, "street" | "suburb" | "city" | "district" | "state" | "postcode" | "country" | "source" | "category" | "type");
        let template_source = address_v2 && matches!(field_name, "id" | "title" | "house_number" | "street" | "unit" | "city" | "state" | "postcode" | "country");
        let mut predictor = 0i32;
        let scale = if matches!(field_name, "lat" | "lon") { 1e7 } else { 1.0 };
        prev_str_slice = None;
        for row in 0..count {
            let slot = want[row];
            let keep = slot != u32::MAX;
            if address_v2 && r.bytes.get(r.pos).is_some_and(|&t| t >= VALUE_TITLE) {
                let tag = r.u8();
                match (tag, field_name) {
                    (VALUE_TITLE, "name") => if keep { templates[slot as usize] |= NAME_FROM_TITLE; },
                    (VALUE_TITLE, "address") => if keep { templates[slot as usize] |= ADDRESS_FROM_TITLE; },
                    (VALUE_CIVIC, "title") => if keep { templates[slot as usize] |= CIVIC_TITLE; },
                    (VALUE_CIVIC, "address") => if keep { templates[slot as usize] |= CIVIC_ADDRESS; },
                    (VALUE_OSM_URL, "url") => if keep {
                        let url = format!("https://www.openstreetmap.org/{}", string_field(&docs[slot as usize], "id")?);
                        docs[slot as usize].insert("url".into(), Value::String(url));
                    },
                    (VALUE_REPEAT, _) if repeatable && row > 0 => {
                        let prev = prev_str_slice.filter(|s| s.len() <= 4096).ok_or_else(bad_template)?;
                        if keep {
                            docs[slot as usize].insert(field.clone(), Value::String(prev.to_owned()));
                        }
                    }
                    _ => return Err(bad_template()),
                }
            } else if deltas && r.bytes.get(r.pos) == Some(&VALUE_DELTA) {
                r.pos += 1;
                predictor = read_delta(&mut r, predictor)?;
                if keep && field_name != "__proto__" {
                    docs[slot as usize].insert(field.clone(), num(f64::from(predictor) / scale));
                }
            } else if keep || repeatable {
                if !keep && repeatable {
                    if r.bytes.get(r.pos) == Some(&VALUE_STRING) {
                        r.pos += 1;
                        let raw = read_bytes(&mut r)?;
                        prev_str_slice = std::str::from_utf8(raw).ok();
                    } else {
                        skip_value(&mut r)?;
                        prev_str_slice = None;
                    }
                } else {
                    let val_start = r.pos;
                    let value = decode_value(&mut r)?;
                    if repeatable {
                        prev_str_slice = match value.as_ref().and_then(Value::as_str) {
                            Some(_) => {
                                let mut tmp = Reader::at(bytes, val_start + 1);
                                read_bytes(&mut tmp).ok().and_then(|b| std::str::from_utf8(b).ok())
                            }
                            None => None,
                        };
                    }
                    if let Some(value) = value {
                        if field_name != "__proto__" {
                            docs[slot as usize].insert(field.clone(), value);
                        }
                    }
                    let _ = template_source;
                }
            } else {
                skip_value(&mut r)?;
                prev_str_slice = None;
            }
        }
    }
    let _ = prev_str_slice;
    if r.pos != bytes.len() {
        return Err(Error::new("Rangefind doc page payload has trailing bytes."));
    }
    if address_v2 {
        for (doc, flags) in docs.iter_mut().zip(templates) {
            if flags != 0 {
                resolve_templates(doc, flags)?;
            }
        }
    }
    Ok(unique_rows.into_iter().zip(docs.into_iter().map(Value::Object)).collect())
}

fn decode_columns(bytes: &[u8], fields: &[String], start: usize, deltas: bool, address_v2: bool) -> Result<Vec<Value>> {
    check_magic(bytes, DOC_PAGE_PAYLOAD_MAGIC, "Unsupported Rangefind doc page payload")?;
    let mut r = Reader::at(bytes, DOC_PAGE_PAYLOAD_MAGIC.len());
    let version = r.varint();
    let expected_version = if address_v2 { 2 } else { DOC_PAGE_VERSION };
    if version != expected_version {
        return Err(Error::new(format!("Unsupported Rangefind doc page payload version {version}")));
    }
    let count = r.varint_usize();
    let field_count = r.varint_usize();
    if field_count != fields.len() {
        return Err(Error::new("Rangefind doc page field count does not match the manifest."));
    }
    if address_v2 && (!(1..=32).contains(&count) || fields.len() < 4 || fields[..4] != ["id", "title", "name", "address"]) {
        return Err(bad_template());
    }
    let mut templates = [0u8; 32];
    let mut docs: Vec<Map<String, Value>> = (0..count.min(1 << 24))
        .map(|row| {
            let mut map = if address_v2 { Map::with_capacity(18) } else { Map::new() };
            map.insert("index".into(), num((start + row) as f64));
            map
        })
        .collect();
    for field in fields {
        let mut predictor = 0i32;
        let scale = if matches!(field.as_str(), "lat" | "lon") { 1e7 } else { 1.0 };
        for row in 0..docs.len() {
            let value = if address_v2 && r.bytes.get(r.pos).is_some_and(|&t| t >= VALUE_TITLE) {
                let tag = r.u8();
                let field = field.as_str();
                let value = match (tag, field) {
                    (VALUE_TITLE, "name") => { templates[row] |= NAME_FROM_TITLE; Value::Null }
                    (VALUE_TITLE, "address") => { templates[row] |= ADDRESS_FROM_TITLE; Value::Null }
                    (VALUE_CIVIC, "title") => { templates[row] |= CIVIC_TITLE; Value::Null }
                    (VALUE_CIVIC, "address") => { templates[row] |= CIVIC_ADDRESS; Value::Null }
                    (VALUE_OSM_URL, "url") => Value::String(format!("https://www.openstreetmap.org/{}", string_field(&docs[row], "id")?)),
                    (VALUE_REPEAT, "street" | "suburb" | "city" | "district" | "state" | "postcode" | "country" | "source" | "category" | "type")
                        if row > 0 => {
                            let prev = docs[row - 1].get(field).and_then(Value::as_str).filter(|s| s.len() <= 4096).ok_or_else(bad_template)?;
                            Value::String(prev.to_owned())
                        }
                    _ => return Err(bad_template()),
                };
                Some(value)
            } else if deltas && r.bytes.get(r.pos) == Some(&VALUE_DELTA) {
                r.pos += 1;
                predictor = read_delta(&mut r, predictor)?;
                Some(num(f64::from(predictor) / scale))
            } else {
                decode_value(&mut r)?
            };
            if let Some(value) = value {
                if field != "__proto__" {
                    docs[row].insert(field.clone(), value);
                }
            }
        }
    }
    if r.pos != bytes.len() {
        return Err(Error::new("Rangefind doc page payload has trailing bytes."));
    }
    if address_v2 {
        for (doc, flags) in docs.iter_mut().zip(templates) {
            if flags != 0 {
                resolve_templates(doc, flags)?;
            }
        }
    }
    Ok(docs.into_iter().map(Value::Object).collect())
}

// ---------------------------------------------------------------------------
// RFPC v4: Columnar typed binary doc pages (Rangefind 2.0)
// ---------------------------------------------------------------------------

const V4_COL_ALL_NULL: u8 = 0;
const V4_COL_BOOL: u8 = 1;
const V4_COL_I64_DELTA: u8 = 2;
const V4_COL_F64: u8 = 3;
const V4_COL_SCALED_I32: u8 = 4;
const V4_COL_DICT_STRING: u8 = 5;
const V4_COL_RAW_STRING: u8 = 6;
const V4_COL_JSON: u8 = 7;

fn push_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn push_zigzag(out: &mut Vec<u8>, value: i64) {
    let z = ((value << 1) ^ (value >> 63)) as u64;
    push_varint(out, z);
}

fn read_zigzag(r: &mut Reader) -> i64 {
    let z = r.varint();
    ((z >> 1) as i64) ^ -((z & 1) as i64)
}

fn push_bitmap(out: &mut Vec<u8>, bits: &[bool]) {
    let bytes_len = bits.len().div_ceil(8);
    let start = out.len();
    out.resize(start + bytes_len, 0);
    for (i, &flag) in bits.iter().enumerate() {
        if flag {
            out[start + (i >> 3)] |= 1 << (i & 7);
        }
    }
}

fn bitmap_get(bytes: &[u8], i: usize) -> bool {
    bytes.get(i >> 3).is_some_and(|b| (b >> (i & 7)) & 1 != 0)
}

/// Encode documents as an **`RFPC` v4** columnar typed binary page.
/// Supports O(selected) random-row decoding via offset tables and compact
/// dictionary/delta encodings. Pair with `encode_doc_page_v4_zstd` for
/// trained-dictionary Zstd compression.
pub fn encode_doc_page_v4(docs: &[Value], fields: &[String]) -> Result<Vec<u8>> {
    let count = docs.len();
    let mut out = Vec::with_capacity(count.saturating_mul(64).max(32));
    out.extend_from_slice(DOC_PAGE_PAYLOAD_MAGIC);
    push_varint(&mut out, DOC_PAGE_V4_VERSION);
    push_varint(&mut out, count as u64);
    push_varint(&mut out, fields.len() as u64);

    // Column offset table (allows skipping unrequested columns / random access).
    let dir_pos = out.len();
    out.resize(dir_pos + fields.len() * 4, 0);

    for (fi, field) in fields.iter().enumerate() {
        let col_start = out.len() as u32;
        out[dir_pos + fi * 4..dir_pos + fi * 4 + 4].copy_from_slice(&col_start.to_le_bytes());

        let mut present = Vec::with_capacity(count);
        let mut all_null = true;
        let mut all_bool = true;
        let mut all_int = true;
        let mut all_num = true;
        let mut all_str = true;
        let mut scaled_ok = matches!(field.as_str(), "lat" | "lon");
        let scale = if scaled_ok { 1e7 } else { 1.0 };

        for doc in docs {
            let val = doc.get(field.as_str()).unwrap_or(&Value::Null);
            if val.is_null() {
                present.push(false);
                continue;
            }
            all_null = false;
            present.push(true);
            match val {
                Value::Bool(_) => {
                    all_int = false;
                    all_num = false;
                    all_str = false;
                    scaled_ok = false;
                }
                Value::Number(n) => {
                    all_bool = false;
                    all_str = false;
                    let f = n.as_f64().unwrap_or(f64::NAN);
                    if !f.is_finite() {
                        all_int = false;
                        scaled_ok = false;
                    } else {
                        if f.fract() != 0.0 || f < (i64::MIN / 2) as f64 || f > (i64::MAX / 2) as f64 {
                            all_int = false;
                        }
                        if scaled_ok {
                            let s = (f * scale).round();
                            if (s / scale - f).abs() > 1e-12 || s < i32::MIN as f64 || s > i32::MAX as f64 {
                                scaled_ok = false;
                            }
                        }
                    }
                }
                Value::String(_) => {
                    all_bool = false;
                    all_int = false;
                    all_num = false;
                    scaled_ok = false;
                }
                _ => {
                    all_bool = false;
                    all_int = false;
                    all_num = false;
                    all_str = false;
                    scaled_ok = false;
                }
            }
        }

        if all_null {
            out.push(V4_COL_ALL_NULL);
            continue;
        }
        if all_bool {
            out.push(V4_COL_BOOL);
            push_bitmap(&mut out, &present);
            let flags: Vec<bool> = docs.iter().map(|d| d.get(field.as_str()).and_then(Value::as_bool).unwrap_or(false)).collect();
            push_bitmap(&mut out, &flags);
            continue;
        }
        if scaled_ok {
            out.push(V4_COL_SCALED_I32);
            out.extend_from_slice(&scale.to_le_bytes());
            push_bitmap(&mut out, &present);
            let mut prev = 0i64;
            for (i, doc) in docs.iter().enumerate() {
                if !present[i] { continue; }
                let f = doc.get(field.as_str()).and_then(Value::as_f64).unwrap_or(0.0);
                let q = (f * scale).round() as i64;
                push_zigzag(&mut out, q - prev);
                prev = q;
            }
            continue;
        }
        if all_int {
            out.push(V4_COL_I64_DELTA);
            push_bitmap(&mut out, &present);
            let mut prev = 0i64;
            for (i, doc) in docs.iter().enumerate() {
                if !present[i] { continue; }
                let v = doc.get(field.as_str()).and_then(Value::as_f64).unwrap_or(0.0) as i64;
                push_zigzag(&mut out, v - prev);
                prev = v;
            }
            continue;
        }
        if all_num {
            out.push(V4_COL_F64);
            push_bitmap(&mut out, &present);
            for (i, doc) in docs.iter().enumerate() {
                if !present[i] { continue; }
                let v = doc.get(field.as_str()).and_then(Value::as_f64).unwrap_or(f64::NAN);
                out.extend_from_slice(&v.to_le_bytes());
            }
            continue;
        }
        if all_str {
            let mut dict: Vec<&str> = Vec::new();
            let mut dict_map: rustc_hash::FxHashMap<&str, u32> = rustc_hash::FxHashMap::default();
            let mut codes: Vec<u32> = Vec::with_capacity(count);
            let mut present_count = 0usize;
            for (i, doc) in docs.iter().enumerate() {
                if !present[i] {
                    codes.push(0);
                    continue;
                }
                present_count += 1;
                let s = doc.get(field.as_str()).and_then(Value::as_str).unwrap_or("");
                let id = *dict_map.entry(s).or_insert_with(|| {
                    let id = dict.len() as u32;
                    dict.push(s);
                    id
                });
                codes.push(id);
            }
            if present_count >= 2 && dict.len() * 2 <= present_count && dict.len() <= u16::MAX as usize {
                out.push(V4_COL_DICT_STRING);
                push_bitmap(&mut out, &present);
                push_varint(&mut out, dict.len() as u64);
                let mut blob = Vec::new();
                let mut offsets = Vec::with_capacity(dict.len() + 1);
                offsets.push(0u32);
                for s in &dict {
                    blob.extend_from_slice(s.as_bytes());
                    offsets.push(blob.len() as u32);
                }
                for off in offsets {
                    out.extend_from_slice(&off.to_le_bytes());
                }
                out.extend_from_slice(&(blob.len() as u32).to_le_bytes());
                out.extend_from_slice(&blob);
                let code_width = if dict.len() <= 256 { 1u8 } else { 2u8 };
                out.push(code_width);
                for (i, &code) in codes.iter().enumerate() {
                    if !present[i] { continue; }
                    if code_width == 1 {
                        out.push(code as u8);
                    } else {
                        out.extend_from_slice(&(code as u16).to_le_bytes());
                    }
                }
            } else {
                out.push(V4_COL_RAW_STRING);
                push_bitmap(&mut out, &present);
                let mut blob = Vec::new();
                let mut offsets = Vec::with_capacity(present_count + 1);
                offsets.push(0u32);
                for (i, doc) in docs.iter().enumerate() {
                    if !present[i] { continue; }
                    let s = doc.get(field.as_str()).and_then(Value::as_str).unwrap_or("");
                    blob.extend_from_slice(s.as_bytes());
                    offsets.push(blob.len() as u32);
                }
                for off in offsets {
                    out.extend_from_slice(&off.to_le_bytes());
                }
                out.extend_from_slice(&(blob.len() as u32).to_le_bytes());
                out.extend_from_slice(&blob);
            }
            continue;
        }

        // JSON fallback with O(1) offset table.
        out.push(V4_COL_JSON);
        push_bitmap(&mut out, &present);
        let mut blob = Vec::new();
        let mut offsets = Vec::with_capacity(count + 1);
        offsets.push(0u32);
        for (i, doc) in docs.iter().enumerate() {
            if !present[i] { continue; }
            let val = doc.get(field.as_str()).unwrap_or(&Value::Null);
            let encoded = serde_json::to_vec(val)?;
            blob.extend_from_slice(&encoded);
            offsets.push(blob.len() as u32);
        }
        for off in offsets {
            out.extend_from_slice(&off.to_le_bytes());
        }
        out.extend_from_slice(&(blob.len() as u32).to_le_bytes());
        out.extend_from_slice(&blob);
    }
    Ok(out)
}

#[cfg(feature = "zstd-pages")]
pub fn encode_doc_page_v4_zstd(docs: &[Value], fields: &[String], level: i32, dict: Option<&[u8]>) -> Result<Vec<u8>> {
    let raw = encode_doc_page_v4(docs, fields)?;
    let mut compressor = match dict {
        Some(d) => zstd::bulk::Compressor::with_dictionary(level, d)
            .map_err(|e| Error::new(format!("zstd compressor init failed: {e}")))?,
        None => zstd::bulk::Compressor::new(level)
            .map_err(|e| Error::new(format!("zstd compressor init failed: {e}")))?,
    };
    compressor.compress(&raw).map_err(|e| Error::new(format!("zstd compress failed: {e}")))
}

#[cfg(feature = "zstd-pages")]
pub fn decode_doc_page_v4_zstd(compressed: &[u8], expected_len: usize, fields: &[Value], start: usize, dict: Option<&[u8]>) -> Result<Vec<Value>> {
    let mut decompressor = match dict {
        Some(d) => zstd::bulk::Decompressor::with_dictionary(d)
            .map_err(|e| Error::new(format!("zstd decompressor init failed: {e}")))?,
        None => zstd::bulk::Decompressor::new()
            .map_err(|e| Error::new(format!("zstd decompressor init failed: {e}")))?,
    };
    let raw = decompressor.decompress(compressed, expected_len)
        .map_err(|e| Error::new(format!("zstd decompress failed: {e}")))?;
    decode_doc_page_v4(&raw, fields, start)
}

/// Decode all rows of an **`RFPC` v4** columnar typed binary page.
pub fn decode_doc_page_v4(bytes: &[u8], fields: &[Value], start: usize) -> Result<Vec<Value>> {
    check_magic(bytes, DOC_PAGE_PAYLOAD_MAGIC, "Unsupported Rangefind doc page v4 payload")?;
    let mut r = Reader::at(bytes, DOC_PAGE_PAYLOAD_MAGIC.len());
    let version = r.varint();
    if version != DOC_PAGE_V4_VERSION {
        return Err(Error::new(format!("Unsupported Rangefind doc page v4 version {version}")));
    }
    let count = r.varint_usize();
    let all: Vec<usize> = (0..count).collect();
    let rows = decode_doc_page_v4_rows(bytes, fields, start, &all)?;
    Ok(rows.into_iter().map(|(_, v)| v).collect())
}

/// Decode only the requested `doc_indices` from an **`RFPC` v4** page.
pub fn decode_doc_page_v4_rows(bytes: &[u8], fields: &[Value], start: usize, doc_indices: &[usize]) -> Result<Vec<(usize, Value)>> {
    check_magic(bytes, DOC_PAGE_PAYLOAD_MAGIC, "Unsupported Rangefind doc page v4 payload")?;
    let mut r = Reader::at(bytes, DOC_PAGE_PAYLOAD_MAGIC.len());
    let version = r.varint();
    if version != DOC_PAGE_V4_VERSION {
        return Err(Error::new(format!("Unsupported Rangefind doc page v4 version {version}")));
    }
    let count = r.varint_usize();
    let field_count = r.varint_usize();
    if field_count != fields.len() {
        return Err(Error::new("Rangefind doc page v4 field count does not match the manifest."));
    }
    let dir_pos = r.pos;
    if dir_pos + field_count * 4 > bytes.len() {
        return Err(Error::new("Rangefind doc page v4 directory truncated."));
    }
    let names: Vec<String> = fields.iter().map(property_key).collect();

    let mut want = vec![u32::MAX; count];
    let mut unique_rows = Vec::with_capacity(doc_indices.len());
    for &idx in doc_indices {
        if idx < count && want[idx] == u32::MAX {
            want[idx] = unique_rows.len() as u32;
            unique_rows.push(idx);
        }
    }
    if unique_rows.is_empty() {
        return Ok(Vec::new());
    }
    let mut docs: Vec<Map<String, Value>> = unique_rows
        .iter()
        .map(|&row| {
            let mut m = Map::with_capacity(fields.len() + 1);
            m.insert("index".into(), num((start + row) as f64));
            m
        })
        .collect();
    let bm_len = count.div_ceil(8);
    let read_u32_le = |pos: usize| -> Result<u32> {
        let slice = bytes.get(pos..pos + 4).ok_or_else(|| Error::new("Rangefind doc page v4 truncated."))?;
        Ok(u32::from_le_bytes(slice.try_into().unwrap()))
    };

    for (fi, field_name) in names.iter().enumerate() {
        if field_name == "__proto__" {
            continue;
        }
        let col_pos = read_u32_le(dir_pos + fi * 4)? as usize;
        let col_end = if fi + 1 < field_count {
            read_u32_le(dir_pos + (fi + 1) * 4)? as usize
        } else {
            bytes.len()
        };
        if col_pos >= bytes.len() || col_end > bytes.len() || col_pos >= col_end {
            return Err(Error::new("Rangefind doc page v4 column bounds invalid."));
        }
        let mut cr = Reader::at(bytes, col_pos);
        let tag = cr.u8();
        if tag == V4_COL_ALL_NULL {
            continue;
        }
        let present = cr.take(bm_len);
        if present.len() != bm_len {
            return Err(Error::new("Rangefind doc page v4 presence bitmap truncated."));
        }
        match tag {
            V4_COL_BOOL => {
                let flags = cr.take(bm_len);
                for (slot, &row) in unique_rows.iter().enumerate() {
                    if bitmap_get(present, row) {
                        docs[slot].insert(field_name.clone(), Value::Bool(bitmap_get(flags, row)));
                    }
                }
            }
            V4_COL_SCALED_I32 => {
                let scale = cr.f64_le();
                let pbm = cr.take(bm_len);
                let mut prev = 0i64;
                for row in 0..count {
                    if !bitmap_get(pbm, row) { continue; }
                    prev += read_zigzag(&mut cr);
                    let slot = want[row];
                    if slot != u32::MAX {
                        docs[slot as usize].insert(field_name.clone(), num(prev as f64 / scale));
                    }
                }
            }
            V4_COL_I64_DELTA => {
                let mut prev = 0i64;
                for row in 0..count {
                    if !bitmap_get(present, row) { continue; }
                    prev += read_zigzag(&mut cr);
                    let slot = want[row];
                    if slot != u32::MAX {
                        docs[slot as usize].insert(field_name.clone(), num(prev as f64));
                    }
                }
            }
            V4_COL_F64 => {
                let mut rank = vec![0usize; count];
                let mut p = 0usize;
                for row in 0..count {
                    rank[row] = p;
                    if bitmap_get(present, row) { p += 1; }
                }
                let data_start = cr.pos;
                for (slot, &row) in unique_rows.iter().enumerate() {
                    if !bitmap_get(present, row) { continue; }
                    let at = data_start + rank[row] * 8;
                    let raw = bytes.get(at..at + 8).ok_or_else(|| Error::new("Rangefind doc page v4 f64 truncated."))?;
                    docs[slot].insert(field_name.clone(), num(f64::from_le_bytes(raw.try_into().unwrap())));
                }
            }
            V4_COL_DICT_STRING => {
                let dict_count = cr.varint_usize();
                let offs_pos = cr.pos;
                let blob_len_pos = offs_pos + (dict_count + 1) * 4;
                let blob_len = read_u32_le(blob_len_pos)? as usize;
                let blob_start = blob_len_pos + 4;
                let blob = bytes.get(blob_start..blob_start + blob_len).ok_or_else(|| Error::new("Rangefind doc page v4 dict truncated."))?;
                let width_pos = blob_start + blob_len;
                let code_width = *bytes.get(width_pos).ok_or_else(|| Error::new("Rangefind doc page v4 code width missing."))? as usize;
                let codes_start = width_pos + 1;
                let mut rank = vec![0usize; count];
                let mut p = 0usize;
                for row in 0..count {
                    rank[row] = p;
                    if bitmap_get(present, row) { p += 1; }
                }
                for (slot, &row) in unique_rows.iter().enumerate() {
                    if !bitmap_get(present, row) { continue; }
                    let cat = codes_start + rank[row] * code_width;
                    let id = if code_width == 1 {
                        *bytes.get(cat).ok_or_else(|| Error::new("v4 code truncated"))? as usize
                    } else {
                        let s = bytes.get(cat..cat + 2).ok_or_else(|| Error::new("v4 code truncated"))?;
                        u16::from_le_bytes([s[0], s[1]]) as usize
                    };
                    if id >= dict_count {
                        return Err(Error::new("Rangefind doc page v4 dict id out of range."));
                    }
                    let s0 = read_u32_le(offs_pos + id * 4)? as usize;
                    let s1 = read_u32_le(offs_pos + (id + 1) * 4)? as usize;
                    let text = std::str::from_utf8(blob.get(s0..s1).ok_or_else(|| Error::new("v4 dict slice invalid"))?)
                        .map_err(|_| Error::new("v4 invalid UTF-8"))?;
                    docs[slot].insert(field_name.clone(), Value::String(text.to_owned()));
                }
            }
            V4_COL_RAW_STRING | V4_COL_JSON => {
                let mut rank = vec![0usize; count];
                let mut p = 0usize;
                for row in 0..count {
                    rank[row] = p;
                    if bitmap_get(present, row) { p += 1; }
                }
                let offs_pos = cr.pos;
                let blob_len_pos = offs_pos + (p + 1) * 4;
                let blob_len = read_u32_le(blob_len_pos)? as usize;
                let blob_start = blob_len_pos + 4;
                let blob = bytes.get(blob_start..blob_start + blob_len).ok_or_else(|| Error::new("Rangefind doc page v4 blob truncated."))?;
                for (slot, &row) in unique_rows.iter().enumerate() {
                    if !bitmap_get(present, row) { continue; }
                    let ridx = rank[row];
                    let s0 = read_u32_le(offs_pos + ridx * 4)? as usize;
                    let s1 = read_u32_le(offs_pos + (ridx + 1) * 4)? as usize;
                    let raw = blob.get(s0..s1).ok_or_else(|| Error::new("v4 blob slice invalid"))?;
                    let val = if tag == V4_COL_RAW_STRING {
                        let text = std::str::from_utf8(raw).map_err(|_| Error::new("v4 invalid UTF-8"))?;
                        Value::String(text.to_owned())
                    } else {
                        serde_json::from_slice(raw).map_err(|e| Error::new(format!("v4 JSON value: {e}")))?
                    };
                    docs[slot].insert(field_name.clone(), val);
                }
            }
            other => return Err(Error::new(format!("Unsupported Rangefind doc page v4 column encoding {other}."))),
        }
    }
    Ok(unique_rows.into_iter().zip(docs.into_iter().map(Value::Object)).collect())
}

pub use super::doc_pointers::DocPointerMeta as DocPagePointerMeta;

#[cfg(test)]
mod delta_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn address_page_round_trip_and_strict_references() {
        let fields = ["id", "title", "name", "address", "house_number", "street", "unit", "city", "url"].map(|s| json!(s));
        let mut bytes = b"RFPC\x02\x02\x09".to_vec();
        bytes.extend(b"\x04\x05way/1\x04\x05way/2\x0a\x04\x01B\x08\x08\x08\x0a");
        bytes.extend(b"\x04\x0201\x04\x012\x04\x04Main\x0b\x04\x01A\x00\x04\x01Q\x0b\x09\x09");
        let decode = |data: &[u8]| decode_primary_page(data, &fields, 7, &Value::Null, true);
        assert!(decode_doc_page_columns(&bytes, &fields, 7).is_err());
        let rows = decode(&bytes).unwrap();
        let selected = decode_primary_page_rows(&bytes, &fields, 7, &Value::Null, true, &[0, 1]).unwrap();
        assert_eq!(selected, vec![(0, rows[0].clone()), (1, rows[1].clone())]);
        let selected_second = decode_primary_page_rows(&bytes, &fields, 7, &Value::Null, true, &[1]).unwrap();
        assert_eq!(selected_second, vec![(1, rows[1].clone())]);
        assert_eq!(rows[0], json!({"index":7,"id":"way/1","title":"A-01 Main, Q","name":"A-01 Main, Q",
            "address":"A-01 Main, Q","house_number":"01","street":"Main","unit":"A","city":"Q","url":"https://www.openstreetmap.org/way/1"}));
        assert_eq!(rows[1], json!({"index":8,"id":"way/2","title":"B","name":"B",
            "address":"2 Main, Q","house_number":"2","street":"Main","city":"Q","url":"https://www.openstreetmap.org/way/2"}));
        let first_street = bytes.windows(4).position(|w| w == b"Main").unwrap() - 2;
        bytes[first_street] = VALUE_REPEAT;
        assert!(decode(&bytes).is_err());
        bytes[5] = 33;
        assert!(decode(&bytes).is_err());
    }

    #[test]
    fn only_marked_primary_pages_decode_canonical_numeric_deltas() {
        let fields = [json!("lon"), json!("n")];
        let data = b"RFPC\x01\x03\x02\x07\x01\x00\x07\x04\x07\x02\x07\x01\x07\x03";
        assert!(decode_doc_page_columns(data, &fields, 0).is_err());
        assert!(decode_primary_page(data, &fields, 0, &json!("unknown"), false).is_err());
        let docs = decode_primary_page(data, &fields, 0, &json!(DOC_PAGE_DELTAS), false).unwrap();
        assert_eq!(docs, vec![json!({"index":0,"lon":-0.0000001,"n":1}), json!({"index":1,"n":0}), json!({"index":2,"lon":0.0000001,"n":-2})]);
        assert_eq!(read_delta(&mut Reader::new(&[255, 255, 255, 255, 15]), 0).unwrap(), i32::MIN);
        assert!(read_delta(&mut Reader::new(&[2]), i32::MAX).is_err());
        for bytes in [&[][..], &[128], &[128, 0], &[255, 255, 255, 255, 16], &[128, 128, 128, 128, 128, 1]] {
            assert!(read_delta(&mut Reader::new(bytes), 0).is_err());
        }
    }
}
