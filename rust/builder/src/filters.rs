//! Range-readable filter columns. Facets use sparse sorted code lists,
//! so a high-cardinality field does not allocate a mask per document.
use crate::{
    path,
    storage::{ints, number, string, Archive},
    string_value, Config, Filter,
};
use anyhow::{bail, ensure, Context, Result};
use rangefind::{codec::binary::DOC_VALUE_MAGIC, engine::filters::parse_date, util::bytes::hex};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

fn values(v: &Value) -> BTreeSet<String> {
    v.as_array()
        .map_or(std::slice::from_ref(v), Vec::as_slice)
        .iter()
        .map(string_value)
        .filter(|v| !v.is_empty())
        .collect()
}

fn column(
    rows: &[Value],
    f: &Filter,
    kind: u8,
    size: usize,
    archive: &mut Archive,
    m: &mut Value,
) -> Result<Value> {
    let get = |i: usize| path(&rows[i], &f.path, &f.name);
    let mut codes = BTreeMap::new();
    let (name, ty, tag, width) = match kind {
        1 => {
            let mut counts = BTreeMap::new();
            for i in 0..rows.len() {
                for value in values(get(i)) {
                    *counts.entry(value).or_insert(0usize) += 1;
                }
            }
            let mut dict = Vec::new();
            for (value, count) in counts {
                dict.push(json!({"value":value,"label":value,"n":count}));
                codes.insert(value, codes.len());
            }
            m["facets"][&f.name] = json!(dict);
            ("facet", "keyword", 1, 4)
        }
        2 => {
            let ty = match f.kind.as_str() {
                "" => "int",
                s => s,
            };
            let tag = match ty {
                "int" => 2,
                "long" => 3,
                "float" => 4,
                "double" => 5,
                "date" => 6,
                _ => bail!("invalid numeric type {ty}"),
            };
            m["numbers"]
                .as_array_mut()
                .unwrap()
                .push(json!({"name":f.name,"type":ty,"sortable":f.sortable.unwrap_or(true)}));
            ("number", ty, tag, 8)
        }
        _ => {
            m["booleans"]
                .as_array_mut()
                .unwrap()
                .push(json!({"name":f.name,"sortable":f.sortable.unwrap_or(true)}));
            ("boolean", "boolean", 7, 1)
        }
    };
    let mut chunks = Vec::new();
    for start in (0..rows.len()).step_by(size) {
        let count = size.min(rows.len() - start);
        let mut bytes = DOC_VALUE_MAGIC.to_vec();
        number(&mut bytes, 2);
        string(&mut bytes, &f.name);
        bytes.extend([kind, tag, width]);
        ints(&mut bytes, &[0, usize::from(kind == 1), start, count]);
        let mut min = f64::INFINITY;
        let mut max = f64::NEG_INFINITY;
        if kind == 1 {
            bytes.extend(0_f64.to_le_bytes());
            let mut data = Vec::new();
            for i in start..start + count {
                bytes.extend(u32::try_from(data.len())?.to_le_bytes());
                let entries = values(get(i));
                number(&mut data, entries.len());
                let mut prev = 0;
                for value in entries {
                    let id = codes[&value];
                    number(&mut data, id - prev);
                    prev = id;
                }
            }
            bytes.extend(u32::try_from(data.len())?.to_le_bytes());
            bytes.extend(data);
        } else {
            let mut numbers = Vec::with_capacity(count);
            for i in start..start + count {
                let v = get(i);
                let n = if v.is_null() || v == "" {
                    None
                } else if kind == 3 {
                    Some(
                        if v.as_bool().with_context(|| {
                            format!("invalid boolean {} in document {}", f.name, i + 1)
                        })? {
                            2.
                        } else {
                            1.
                        },
                    )
                } else {
                    let parsed = v.as_f64().or_else(|| {
                        let s = v.as_str()?;
                        if tag == 6 {
                            parse_date(s)
                        } else {
                            s.parse().ok()
                        }
                    });
                    let n = parsed
                        .filter(|v| v.is_finite())
                        .with_context(|| format!("invalid {} in document {}", f.name, i + 1))?;
                    ensure!(
                        matches!(tag, 4 | 5)
                            || (n.fract() == 0. && n.abs() < 9_007_199_254_740_992.),
                        "invalid integer in field {}",
                        f.name
                    );
                    Some(n)
                };
                if let Some(value) = n {
                    min = min.min(value);
                    max = max.max(value);
                }
                numbers.push(n);
            }
            let base = if min.is_finite() { min } else { 0. };
            bytes.extend(base.to_le_bytes());
            for value in numbers {
                match tag {
                    7 => bytes.push(value.unwrap_or(0.) as u8),
                    4 | 5 => bytes.extend(value.unwrap_or(f64::NAN).to_le_bytes()),
                    _ => {
                        let code = value.map_or(0, |v| (v - base) as u64 + 1);
                        ensure!(
                            code <= 9_007_199_254_740_991,
                            "integer range too wide for {}",
                            f.name
                        );
                        bytes.extend(code.to_le_bytes());
                    }
                }
            }
        }
        let ptr = archive.insert(&bytes)?;
        chunks.push(json!({"start":start,"count":count,"width":width,"min":min,"max":max,"packIndex":ptr.file,
            "offset":ptr.at,"length":ptr.length,"logicalLength":ptr.raw,"checksum":{"algorithm":"sha256","value":hex(&ptr.digest)}}));
    }
    Ok(json!({"kind":name,"type":ty,"words":0,"chunks":chunks}))
}

pub fn index(rows: &[Value], c: &Config, out: &Path, m: &mut Value) -> Result<()> {
    m["facets"] = json!({});
    m["numbers"] = json!([]);
    m["booleans"] = json!([]);
    if c.facets.is_empty() && c.numbers.is_empty() && c.booleans.is_empty() {
        return Ok(());
    }
    let mut archive = Archive::new(out.join("doc-values/packs"), c.pack_bytes)?;
    let size = c.doc_value_chunk_size.unwrap_or(c.doc_chunk_size);
    let mut fields = serde_json::Map::new();
    for (kind, filters) in [(1, &c.facets), (2, &c.numbers), (3, &c.booleans)] {
        for field in filters {
            fields.insert(
                field.name.clone(),
                column(rows, field, kind, size, &mut archive, m)?,
            );
        }
    }
    let files = archive.finish()?;
    for field in fields.values_mut() {
        for chunk in field["chunks"].as_array_mut().unwrap() {
            chunk["pack"] = json!(files[chunk["packIndex"].as_u64().unwrap() as usize]);
        }
    }
    m["features"]["docValues"] = json!(true);
    m["doc_values"] = json!({"chunk_size":size,"fields":fields,"packs":files,"total":rows.len(),
        "storage":"range-pack-v1","compression":"gzip-member","format":"rfdocvalues-v2"});
    Ok(())
}
