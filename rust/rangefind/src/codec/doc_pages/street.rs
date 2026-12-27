//! RFPC v3 civic pages. No dictionary fetch is needed. Each locality
//! column can reference up to 32 earlier values within the same page.
use super::{
    bad_template, num, read_delta, resolve_templates, Error, Map, Reader, Result, Value,
    ADDRESS_FROM_TITLE, CIVIC_TITLE, NAME_FROM_TITLE,
};

const FIELDS: [&str; 19] = [
    "id",
    "title",
    "name",
    "address",
    "house_number",
    "street",
    "unit",
    "suburb",
    "city",
    "district",
    "state",
    "postcode",
    "country",
    "url",
    "source",
    "category",
    "type",
    "lat",
    "lon",
];
const SOURCE: &str = "OpenAddresses worldwide civic addresses";
const OA_URL: &str = "https://github.com/openaddresses/openaddresses/blob/master/sources/";

fn invalid() -> Error {
    Error::new("Invalid Rangefind street page.")
}

fn byte(r: &mut Reader) -> Result<u8> {
    if r.eof() {
        return Err(invalid());
    }
    Ok(r.u8())
}

// Reject truncated, overflowing and non-canonical varints before using
// them as lengths, row references or predictor inputs.
fn var(r: &mut Reader) -> Result<u32> {
    let mut n = 0;
    for shift in (0..=28).step_by(7) {
        let b = byte(r)?;
        if shift == 28 && b > 15 || shift > 0 && b == 0 {
            return Err(invalid());
        }
        n |= ((b & 127) as u32) << shift;
        if b < 128 {
            return Ok(n);
        }
    }
    Err(invalid())
}

fn literal<'a>(r: &mut Reader<'a>, len: usize) -> Result<&'a str> {
    if len > 4096 || len > r.bytes.len().saturating_sub(r.pos) {
        return Err(invalid());
    }
    std::str::from_utf8(r.take(len)).map_err(|_| invalid())
}

fn text<'a>(r: &mut Reader<'a>) -> Result<&'a str> {
    let len = var(r)? as usize;
    literal(r, len)
}

type Docs = [Map<String, Value>];
fn identities(r: &mut Reader, docs: &mut Docs) -> Result<[String; 4]> {
    match byte(r)? {
        0 => {
            let metadata = [
                text(r)?.to_owned(),
                text(r)?.to_owned(),
                text(r)?.to_owned(),
                text(r)?.to_owned(),
            ];
            for doc in docs {
                let id = text(r)?;
                if id.is_empty() {
                    return Err(invalid());
                }
                doc.insert("id".into(), Value::from(id));
            }
            Ok(metadata)
        }
        1 => {
            let path = text(r)?;
            let area = text(r)?;
            if path.is_empty() || area.is_empty() {
                return Err(invalid());
            }
            let prefix = format!("openaddresses-global/{path}/addresses/{area}/");
            for doc in docs {
                let hash = u64::from_be_bytes(r.take(8).try_into().map_err(|_| invalid())?);
                doc.insert("id".into(), Value::String(format!("{prefix}{hash:016x}")));
            }
            Ok([
                format!("{OA_URL}{path}.json"),
                SOURCE.into(),
                "address".into(),
                "civic_address".into(),
            ])
        }
        _ => Err(invalid()),
    }
}

fn houses(r: &mut Reader, docs: &mut Docs) -> Result<()> {
    let mut previous = 0i32;
    for doc in docs {
        // Reserve these positions before adding source fields. This preserves
        // public JSON field order when the template is expanded below.
        for key in ["title", "name", "address"] {
            doc.insert(key.into(), Value::Null);
        }
        let code = var(r)?;
        let value = if code == 0 {
            let raw = text(r)?;
            if raw.is_empty() {
                return Err(invalid());
            }
            raw.to_owned()
        } else {
            let zig = code - 1;
            let delta = ((zig >> 1) as i32) ^ -((zig & 1) as i32);
            previous = previous
                .checked_add(delta)
                .filter(|n| (0..=999_999_999).contains(n))
                .ok_or_else(invalid)?;
            previous.to_string()
        };
        doc.insert("house_number".into(), Value::String(value));
    }
    Ok(())
}

fn locality(r: &mut Reader, docs: &mut Docs, key: &str) -> Result<()> {
    let common = match byte(r)? {
        0 => Some(text(r)?),
        1 => None,
        _ => return Err(invalid()),
    };
    let mut values = [""; 32];
    for (i, doc) in docs.iter_mut().enumerate() {
        let value = if let Some(text) = common {
            text
        } else {
            match var(r)? as usize {
                0 => "",
                index @ 1..=32 if index <= i && !values[index - 1].is_empty() => values[index - 1],
                size if size > 32 => literal(r, size - 32)?,
                _ => return Err(invalid()),
            }
        };
        values[i] = value;
        if !value.is_empty() {
            doc.insert(key.into(), Value::from(value));
        }
    }
    Ok(())
}

/// True selective decode: skips allocating `Map`s or `String`s for unselected
/// rows while tracking `&str` locality references across the page.
pub(super) fn decode_rows(bytes: &[u8], fields: &[Value], start: usize, doc_indices: &[usize]) -> Result<Vec<(usize, Value)>> {
    let mut r = Reader::at(bytes, 5);
    let count = var(&mut r)? as usize;
    if !(1..=32).contains(&count)
        || var(&mut r)? as usize != fields.len()
        || !fields.starts_with(&FIELDS.map(Value::from))
    {
        return Err(invalid());
    }
    let mut want = [u32::MAX; 32];
    let mut unique_rows = Vec::with_capacity(doc_indices.len().min(count));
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
        .map(|&i| {
            let mut doc = Map::with_capacity(20);
            doc.insert("index".into(), num(start.saturating_add(i) as f64));
            doc
        })
        .collect();

    // Parse identities (keeping strings only for wanted rows).
    let metadata = match byte(&mut r)? {
        0 => {
            let metadata = [
                text(&mut r)?.to_owned(),
                text(&mut r)?.to_owned(),
                text(&mut r)?.to_owned(),
                text(&mut r)?.to_owned(),
            ];
            for row in 0..count {
                let id = text(&mut r)?;
                if id.is_empty() {
                    return Err(invalid());
                }
                let slot = want[row];
                if slot != u32::MAX {
                    docs[slot as usize].insert("id".into(), Value::from(id));
                }
            }
            metadata
        }
        1 => {
            let path = text(&mut r)?;
            let area = text(&mut r)?;
            if path.is_empty() || area.is_empty() {
                return Err(invalid());
            }
            let prefix = format!("openaddresses-global/{path}/addresses/{area}/");
            for row in 0..count {
                let hash = u64::from_be_bytes(r.take(8).try_into().map_err(|_| invalid())?);
                let slot = want[row];
                if slot != u32::MAX {
                    docs[slot as usize].insert("id".into(), Value::String(format!("{prefix}{hash:016x}")));
                }
            }
            [format!("{OA_URL}{path}.json"), SOURCE.into(), "address".into(), "civic_address".into()]
        }
        _ => return Err(invalid()),
    };

    // Parse house numbers (track predictor across all rows, allocate only wanted).
    let mut previous = 0i32;
    for row in 0..count {
        let slot = want[row];
        if slot != u32::MAX {
            for key in ["title", "name", "address"] {
                docs[slot as usize].insert(key.into(), Value::Null);
            }
        }
        let code = var(&mut r)?;
        if code == 0 {
            let raw = text(&mut r)?;
            if raw.is_empty() {
                return Err(invalid());
            }
            if slot != u32::MAX {
                docs[slot as usize].insert("house_number".into(), Value::from(raw));
            }
        } else {
            let zig = code - 1;
            let delta = ((zig >> 1) as i32) ^ -((zig & 1) as i32);
            previous = previous
                .checked_add(delta)
                .filter(|n| (0..=999_999_999).contains(n))
                .ok_or_else(invalid)?;
            if slot != u32::MAX {
                docs[slot as usize].insert("house_number".into(), Value::String(previous.to_string()));
            }
        }
    }

    // Locality columns using zero-copy `&str` slice references.
    for key in &FIELDS[5..=12] {
        let common = match byte(&mut r)? {
            0 => Some(text(&mut r)?),
            1 => None,
            _ => return Err(invalid()),
        };
        let mut values = [""; 32];
        for row in 0..count {
            let value = if let Some(t) = common {
                t
            } else {
                match var(&mut r)? as usize {
                    0 => "",
                    index @ 1..=32 if index <= row && !values[index - 1].is_empty() => values[index - 1],
                    size if size > 32 => literal(&mut r, size - 32)?,
                    _ => return Err(invalid()),
                }
            };
            values[row] = value;
            let slot = want[row];
            if slot != u32::MAX && !value.is_empty() {
                docs[slot as usize].insert((*key).into(), Value::from(value));
            }
        }
    }
    for (key, value) in FIELDS[13..=16].iter().zip(metadata) {
        if !value.is_empty() {
            for doc in &mut docs {
                doc.insert((*key).into(), Value::String(value.clone()));
            }
        }
    }
    for key in ["lat", "lon"] {
        let places = byte(&mut r)?;
        if places > 7 {
            return Err(invalid());
        }
        let scale = f64::from(10u32.pow(u32::from(places)));
        let mut coord = 0;
        for row in 0..count {
            coord = read_delta(&mut r, coord)?;
            let slot = want[row];
            if slot != u32::MAX {
                docs[slot as usize].insert(key.into(), num(coord as f64 / scale));
            }
        }
    }
    if r.pos != bytes.len() {
        return Err(invalid());
    }
    for doc in &mut docs {
        if !doc.contains_key("street") {
            return Err(bad_template());
        }
        resolve_templates(doc, CIVIC_TITLE | NAME_FROM_TITLE | ADDRESS_FROM_TITLE)?;
    }
    Ok(unique_rows.into_iter().zip(docs.into_iter().map(Value::Object)).collect())
}

pub(super) fn decode(bytes: &[u8], fields: &[Value], start: usize) -> Result<Vec<Value>> {
    let mut r = Reader::at(bytes, 5);
    let count = var(&mut r)? as usize;
    if !(1..=32).contains(&count)
        || var(&mut r)? as usize != fields.len()
        || !fields.starts_with(&FIELDS.map(Value::from))
    {
        return Err(invalid());
    }
    let mut docs = Vec::with_capacity(count);
    for i in 0..count {
        let mut doc = Map::with_capacity(20);
        doc.insert(
            "index".into(),
            num(start.checked_add(i).ok_or_else(invalid)? as f64),
        );
        docs.push(doc)
    }
    let metadata = identities(&mut r, &mut docs)?;
    houses(&mut r, &mut docs)?;
    for key in &FIELDS[5..=12] {
        locality(&mut r, &mut docs, key)?;
    }
    for (key, value) in FIELDS[13..=16].iter().zip(metadata) {
        if !value.is_empty() {
            for doc in &mut docs {
                doc.insert((*key).into(), Value::String(value.clone()));
            }
        }
    }
    for key in ["lat", "lon"] {
        let places = byte(&mut r)?;
        if places > 7 {
            return Err(invalid());
        }
        let scale = f64::from(10u32.pow(u32::from(places)));
        let mut coord = 0;
        for doc in &mut docs {
            coord = read_delta(&mut r, coord)?;
            doc.insert(key.into(), num(coord as f64 / scale));
        }
    }
    if r.pos != bytes.len() {
        return Err(invalid());
    }
    for doc in &mut docs {
        if !doc.contains_key("street") {
            return Err(bad_template());
        }
        resolve_templates(doc, CIVIC_TITLE | NAME_FROM_TITLE | ADDRESS_FROM_TITLE)?;
    }
    Ok(docs.into_iter().map(Value::Object).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::doc_pages::{decode_primary_page, decode_street_page};
    use serde_json::json;
    #[test]
    fn street_wire_preserves_literals_and_rejects_bad_references() {
        let fields = FIELDS.map(Value::from);
        let decode = |bytes: &[u8]| decode_street_page(bytes, &fields, 41, &Value::Null);
        // Same three rows and bytes as in the indexer's writer test.
        let bytes=b"RFPC\x03\x03\x13\0\x01u\x01S\x01C\x01T\x011\x012\x013\x03\0\x0202\x05\x01!A!B\x01\x01\0!x\0\0\0\0\x01Q\0\0\0\0\0\0\0\x01X\0\x02\x02\x02\x07\0\x02\x03";
        let docs = decode(bytes).unwrap();
        assert_eq!(
            docs[1],
            json!({"index":42,"id":"2","title":"x-02 B, Q, X","name":"x-02 B, Q, X","address":"x-02 B, Q, X",
            "house_number":"02","street":"B","unit":"x","city":"Q","country":"X","url":"u","source":"S","category":"C",
            "type":"T","lat":2,"lon":1e-7})
        );
        assert_eq!(docs[2]["title"], "3 A, Q, X");
        assert_eq!(docs[2]["lon"], -1e-7);
        assert!(decode_primary_page(bytes, &fields, 41, &Value::Null, true).is_err());
        for i in 0..bytes.len() {
            assert!(decode(&bytes[..i]).is_err(), "truncation {i}");
        }
        let mut bad = bytes.to_vec();
        let repeated = bad.windows(4).position(|w| w == b"!A!B").unwrap() + 4;
        bad[repeated] = 3;
        assert!(decode(&bad).is_err());
        bad[repeated] = 1;
        bad.push(0);
        assert!(decode(&bad).is_err());
    }

    #[test]
    fn street_source_reconstructs_all_identifier_digits() {
        let mut docs = vec![Map::new()];
        let mut r = Reader::new(b"\x01\x01a\x01b\x01\x23\x45\x67\x89\xab\xcd\xef");
        let metadata = identities(&mut r, &mut docs).unwrap();
        assert_eq!(
            docs[0]["id"],
            "openaddresses-global/a/addresses/b/0123456789abcdef"
        );
        assert_eq!(
            metadata,
            [
                format!("{OA_URL}a.json"),
                SOURCE.into(),
                "address".into(),
                "civic_address".into()
            ]
        );
    }
}
