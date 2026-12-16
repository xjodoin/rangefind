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
const DOC_PAGE_VERSION: u64 = 1;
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

/// Reorder an object's keys the way JS enumerates them: array indexes
/// ascending first, then the remaining keys in insertion order.
pub fn js_property_order(map: Map<String, Value>) -> Map<String, Value> {
    if !map.keys().any(|key| is_array_index(key)) {
        return map;
    }
    let mut indexes: Vec<(u64, String, Value)> = Vec::new();
    let mut rest: Vec<(String, Value)> = Vec::new();
    for (key, value) in map {
        if is_array_index(&key) {
            indexes.push((key.parse().unwrap_or(0), key, value));
        } else {
            rest.push((key, value));
        }
    }
    indexes.sort_by_key(|item| item.0);
    let mut out = Map::new();
    for (_, key, value) in indexes {
        out.insert(key, value);
    }
    for (key, value) in rest {
        out.insert(key, value);
    }
    out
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

/// A street shard mixes independent v3 civic pages with v2 pages when
/// uncommon records or precision constraints require the literal codec.
pub(crate) fn decode_street_page(bytes: &[u8], fields: &[Value], start: usize, marker: &Value) -> Result<Vec<Value>> {
    if !bytes.starts_with(b"RFPC\x03") {
        return decode_primary_page(bytes, fields, start, marker, true);
    }
    if !marker.is_null() && marker != DOC_PAGE_DELTAS {
        return Err(Error::new("Unsupported Rangefind doc page numeric deltas."));
    }
    street::decode(bytes, fields, start)
}

/// Delta tags are valid only for primary pages with a matching manifest marker.
pub(crate) fn decode_primary_page(bytes: &[u8], fields: &[Value], start: usize, marker: &Value, address_v2: bool) -> Result<Vec<Value>> {
    if !marker.is_null() && marker != DOC_PAGE_DELTAS {
        return Err(Error::new("Unsupported Rangefind doc page numeric deltas."));
    }
    let names: Vec<String> = fields.iter().map(property_key).collect();
    decode_columns(bytes, &names, start, !marker.is_null(), address_v2)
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
                doc["name"] = Value::String(value.clone());
            }
            if flags & (CIVIC_ADDRESS | ADDRESS_FROM_TITLE) != 0 {
                doc["address"] = Value::String(value.clone());
            }
            doc["title"] = Value::String(value);
            return Ok(());
        } else {
            doc["address"] = Value::String(value);
        }
    }
    if flags & NAME_FROM_TITLE != 0 {
        doc["name"] = Value::String(string_field(doc, "title")?.to_owned());
    }
    if flags & ADDRESS_FROM_TITLE != 0 {
        doc["address"] = Value::String(string_field(doc, "title")?.to_owned());
    }
    Ok(())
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
            // V2 has at most 32 rows and civic rows usually carry 15–18 fields.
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
                // Assigning `__proto__` sets the prototype (or is ignored);
                // it never creates an own property.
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
    Ok(docs.into_iter().map(|doc| Value::Object(js_property_order(doc))).collect())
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
