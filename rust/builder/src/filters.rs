//! Range-readable filter columns (`RFVB` v2), `rfdvm-v2` binary manifest with
//! inline `xxh3-64` checksums, `RFBM` v3 Roaring filter bitmaps, and sorted
//! doc-value trees (`RFDT` v1 / `RFDV` v1) with lossless `i64` integer handling.
use crate::{
    path,
    storage::{ints, number, string, zstd_compress, Archive},
    string_value, Config,
};
use anyhow::{bail, Context, Result};
use rangefind::{
    codec::{
        binary::{DOC_VALUE_MAGIC, DOC_VALUE_SORT_DIRECTORY_MAGIC, DOC_VALUE_SORT_PAGE_MAGIC},
        doc_value_manifest::{
            encode_doc_value_manifest_v2, DocValueChunkMeta, DocValueFieldMeta, DocValuesMeta,
        },
        filter_bitmap::encode_roaring_bitmap_v3,
        object_store::xxh3_64,
    },
    engine::filters::parse_date,
    pointer::Pointer,
    util::bytes::hex,
};
use roaring::RoaringBitmap;
use rustc_hash::FxHashMap;
use serde_json::{json, Value};
use std::{fs, path::Path};

const SORT_PAGE_SIZE_DEFAULT: usize = 1024;
const MAX_I64_SAFE_RANGE_WIDTH7: u128 = (1u128 << 56) - 2;

fn extract_strings_into(v: &Value, out: &mut Vec<String>) {
    match v {
        Value::Null => {}
        Value::Array(arr) => {
            for item in arr {
                let s = string_value(item);
                if !s.is_empty() {
                    out.push(s);
                }
            }
        }
        _ => {
            let s = string_value(v);
            if !s.is_empty() {
                out.push(s);
            }
        }
    }
}

fn minimal_int_width(max_code: u128) -> u8 {
    if max_code <= u8::MAX as u128 {
        1
    } else if max_code <= u16::MAX as u128 {
        2
    } else if max_code <= u32::MAX as u128 {
        4
    } else if max_code <= (1u128 << 56) - 1 {
        7
    } else {
        8
    }
}

fn parse_i64_value(v: &Value, tag: u8) -> Option<i64> {
    if let Some(i) = v.as_i64() {
        return Some(i);
    }
    if let Some(u) = v.as_u64() {
        return i64::try_from(u).ok();
    }
    if let Some(f) = v.as_f64() {
        if f.is_finite() && f.fract() == 0.0 && f >= i64::MIN as f64 && f <= i64::MAX as f64 {
            return Some(f as i64);
        }
        return None;
    }
    let s = v.as_str()?;
    if tag == 6 {
        let d = parse_date(s)?;
        if d.is_finite() && d.fract() == 0.0 && d >= i64::MIN as f64 && d <= i64::MAX as f64 {
            return Some(d as i64);
        }
        None
    } else {
        s.parse::<i64>().ok().or_else(|| {
            let f = s.parse::<f64>().ok()?;
            if f.is_finite() && f.fract() == 0.0 && f >= i64::MIN as f64 && f <= i64::MAX as f64 {
                Some(f as i64)
            } else {
                None
            }
        })
    }
}

struct PendingSortField {
    name: String,
    kind: String,
    ty: String,
    page_size: usize,
    total: usize,
    pages: Vec<(usize, usize, f64, f64, crate::storage::Member)>,
}

fn encode_sort_pages_numeric(
    field_name: &str,
    ty: &str,
    pairs: &mut Vec<(f64, u32)>,
    page_size: usize,
    all_exact_int: bool,
    archive: &mut Archive,
) -> Result<PendingSortField> {
    pairs.sort_unstable_by(|a, b| {
        a.0.partial_cmp(&b.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.1.cmp(&b.1))
    });
    let total = pairs.len();
    let mut pages = Vec::with_capacity(total.div_ceil(page_size));
    for (pi, chunk) in pairs.chunks(page_size).enumerate() {
        let rank_start = pi * page_size;
        let count = chunk.len();
        let min_v = chunk[0].0;
        let max_v = chunk[count - 1].0;
        let max_doc = chunk.iter().map(|&(_, d)| d).max().unwrap_or(0);
        let doc_width: u8 = if max_doc <= u8::MAX as u32 {
            1
        } else if max_doc <= u16::MAX as u32 {
            2
        } else {
            4
        };
        let use_int_delta = all_exact_int
            && min_v.is_finite()
            && max_v.is_finite()
            && min_v.fract() == 0.0
            && max_v.fract() == 0.0
            && (max_v - min_v) >= 0.0
            && (max_v - min_v) < 9_007_199_254_740_991.0;
        let (encoding, val_width) = if use_int_delta {
            (2u8, minimal_int_width((max_v - min_v) as u128).min(7))
        } else {
            (1u8, 8u8)
        };

        let mut page = Vec::with_capacity(64 + count * (val_width as usize + doc_width as usize));
        page.extend_from_slice(DOC_VALUE_SORT_PAGE_MAGIC);
        number(&mut page, 1);
        string(&mut page, field_name);
        string(&mut page, "number");
        string(&mut page, ty);
        ints(&mut page, &[rank_start, count]);
        page.extend([encoding, val_width, doc_width]);
        page.extend_from_slice(&min_v.to_le_bytes());
        if encoding == 2 {
            for &(v, _) in chunk {
                let delta = (v - min_v).round() as u64;
                page.extend_from_slice(&delta.to_le_bytes()[..val_width as usize]);
            }
        } else {
            for &(v, _) in chunk {
                page.extend_from_slice(&v.to_le_bytes());
            }
        }
        for &(_, doc) in chunk {
            page.extend_from_slice(&doc.to_le_bytes()[..doc_width as usize]);
        }
        let ptr = archive.insert(&page)?;
        pages.push((rank_start, count, min_v, max_v, ptr));
    }
    Ok(PendingSortField {
        name: field_name.to_owned(),
        kind: "number".into(),
        ty: ty.to_owned(),
        page_size,
        total,
        pages,
    })
}

fn encode_sort_pages_bool(
    field_name: &str,
    false_docs: &[u32],
    true_docs: &[u32],
    page_size: usize,
    archive: &mut Archive,
) -> Result<PendingSortField> {
    let mut pairs: Vec<(u8, u32)> = Vec::with_capacity(false_docs.len() + true_docs.len());
    for &d in false_docs {
        pairs.push((1, d));
    }
    for &d in true_docs {
        pairs.push((2, d));
    }
    let total = pairs.len();
    let mut pages = Vec::with_capacity(total.div_ceil(page_size));
    for (pi, chunk) in pairs.chunks(page_size).enumerate() {
        let rank_start = pi * page_size;
        let count = chunk.len();
        let min_v = chunk[0].0 as f64;
        let max_v = chunk[count - 1].0 as f64;
        let max_doc = chunk.iter().map(|&(_, d)| d).max().unwrap_or(0);
        let doc_width: u8 = if max_doc <= u8::MAX as u32 {
            1
        } else if max_doc <= u16::MAX as u32 {
            2
        } else {
            4
        };
        let mut page = Vec::with_capacity(64 + count * (1 + doc_width as usize));
        page.extend_from_slice(DOC_VALUE_SORT_PAGE_MAGIC);
        number(&mut page, 1);
        string(&mut page, field_name);
        string(&mut page, "boolean");
        string(&mut page, "boolean");
        ints(&mut page, &[rank_start, count]);
        page.extend([2u8, 1u8, doc_width]); // INT_DELTA, width 1
        page.extend_from_slice(&min_v.to_le_bytes());
        for &(v, _) in chunk {
            page.push(v - chunk[0].0);
        }
        for &(_, doc) in chunk {
            page.extend_from_slice(&doc.to_le_bytes()[..doc_width as usize]);
        }
        let ptr = archive.insert(&page)?;
        pages.push((rank_start, count, min_v, max_v, ptr));
    }
    Ok(PendingSortField {
        name: field_name.to_owned(),
        kind: "boolean".into(),
        ty: "boolean".into(),
        page_size,
        total,
        pages,
    })
}

fn finalize_sort_tree(
    out: &Path,
    pending: PendingSortField,
    pack_table: &[String],
) -> Result<Value> {
    let dir_folder = out.join("doc-values/sorted");
    fs::create_dir_all(&dir_folder)?;
    let mut buf = Vec::with_capacity(64 + pending.pages.len() * 48);
    buf.extend_from_slice(DOC_VALUE_SORT_DIRECTORY_MAGIC);
    number(&mut buf, 1);
    string(&mut buf, &pending.name);
    string(&mut buf, &pending.kind);
    string(&mut buf, &pending.ty);
    ints(&mut buf, &[pending.page_size, pending.total, pack_table.len()]);
    for p in pack_table {
        string(&mut buf, p);
    }
    number(&mut buf, 0); // no summary fields
    number(&mut buf, pending.pages.len());
    for (rank_start, count, min_v, max_v, ptr) in &pending.pages {
        ints(&mut buf, &[*rank_start, *count]);
        buf.extend_from_slice(&min_v.to_le_bytes());
        buf.extend_from_slice(&max_v.to_le_bytes());
        ints(&mut buf, &[ptr.file, ptr.at, ptr.length, ptr.length, ptr.raw]);
        string(&mut buf, "xxh3-64");
        string(&mut buf, &format!("{:016x}", ptr.xxh3));
    }
    let compressed = zstd_compress(&buf)?;
    let name_hash = xxh3_64(pending.name.as_bytes());
    let content_hash = xxh3_64(&compressed);
    let rel = format!("doc-values/sorted/{name_hash:016x}.{content_hash:016x}.bin.zst");
    fs::write(out.join(&rel), &compressed)?;
    Ok(json!({
        "name": pending.name,
        "kind": pending.kind,
        "type": pending.ty,
        "page_size": pending.page_size,
        "total": pending.total,
        "directory": { "file": rel }
    }))
}

pub fn index(rows: &[Value], c: &Config, out: &Path, m: &mut Value, browser_gzip: bool) -> Result<()> {
    m["facets"] = json!({});
    m["numbers"] = json!([]);
    m["booleans"] = json!([]);
    if c.facets.is_empty() && c.numbers.is_empty() && c.booleans.is_empty() {
        return Ok(());
    }

    let n_docs = rows.len();
    let total_u32 = u32::try_from(n_docs).context("too many documents for Roaring bitmaps")?;
    let size = c.doc_value_chunk_size.unwrap_or(c.doc_chunk_size);
    let sort_page_size = size.clamp(256, 4096).min(SORT_PAGE_SIZE_DEFAULT.max(size.min(4096)));

    let mut dv_archive = if browser_gzip {
        Archive::new_gzip_sha256(out.join("doc-values/packs"), c.pack_bytes)?
    } else {
        Archive::new(out.join("doc-values/packs"), c.pack_bytes)?
    };
    let mut browser_dv_sha256: Vec<Vec<String>> = Vec::new();
    let mut bm_archive = Archive::new(out.join("filter-bitmaps/packs"), c.pack_bytes)?;
    let mut sort_archive = Archive::new(out.join("doc-values/sorted-packs"), c.pack_bytes)?;

    let mut dv_fields: Vec<DocValueFieldMeta> = Vec::new();
    let mut pending_bm_fields: Vec<(String, String, Vec<(String, crate::storage::Member)>)> =
        Vec::new();
    let mut pending_sort_fields: Vec<PendingSortField> = Vec::new();

    // ---- 1. Facets (single-pass interned u32 codes + Roaring RFBM v3) ----
    let mut scratch_vals: Vec<String> = Vec::with_capacity(8);
    for f in &c.facets {
        let mut intern: FxHashMap<String, u32> = FxHashMap::default();
        let mut raw_terms: Vec<String> = Vec::new();
        let mut raw_counts: Vec<usize> = Vec::new();
        let mut doc_codes: Vec<Vec<u32>> = Vec::with_capacity(n_docs);

        for row in rows {
            scratch_vals.clear();
            extract_strings_into(path(row, &f.path, &f.name), &mut scratch_vals);
            if scratch_vals.is_empty() {
                doc_codes.push(Vec::new());
                continue;
            }
            let mut codes = Vec::with_capacity(scratch_vals.len());
            for val in &scratch_vals {
                let id = match intern.get(val.as_str()) {
                    Some(&id) => id,
                    None => {
                        let id = raw_terms.len() as u32;
                        raw_terms.push(val.clone());
                        raw_counts.push(0);
                        intern.insert(val.clone(), id);
                        id
                    }
                };
                codes.push(id);
            }
            codes.sort_unstable();
            codes.dedup();
            for &id in &codes {
                raw_counts[id as usize] += 1;
            }
            doc_codes.push(codes);
        }

        // Canonical sorted dictionary order -> remap raw IDs once.
        let mut order: Vec<u32> = (0..raw_terms.len() as u32).collect();
        order.sort_unstable_by(|&a, &b| raw_terms[a as usize].cmp(&raw_terms[b as usize]));
        let mut remap = vec![0u32; raw_terms.len()];
        let mut dict_json = Vec::with_capacity(order.len());
        let mut bitmaps: Vec<RoaringBitmap> = vec![RoaringBitmap::new(); order.len()];
        for (new_id, &old_id) in order.iter().enumerate() {
            remap[old_id as usize] = new_id as u32;
            let term = &raw_terms[old_id as usize];
            dict_json.push(json!({
                "value": term,
                "label": term,
                "n": raw_counts[old_id as usize]
            }));
        }
        m["facets"][&f.name] = json!(dict_json);

        for (doc, codes) in doc_codes.iter_mut().enumerate() {
            if codes.is_empty() {
                continue;
            }
            for id in codes.iter_mut() {
                *id = remap[*id as usize];
                bitmaps[*id as usize].insert(doc as u32);
            }
            codes.sort_unstable();
        }

        // Emit RFBM v3 Roaring filter bitmaps.
        let mut bm_entries = Vec::with_capacity(bitmaps.len());
        for (code, bm) in bitmaps.iter().enumerate() {
            let encoded = encode_roaring_bitmap_v3(total_u32, bm)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            let ptr = bm_archive.insert(&encoded)?;
            bm_entries.push((code.to_string(), ptr));
        }
        if !bm_entries.is_empty() {
            pending_bm_fields.push((f.name.clone(), "facet".into(), bm_entries));
        }

        // Emit sparse CSR RFVB v2 chunks.
        let mut chunks = Vec::with_capacity(n_docs.div_ceil(size));
        for start in (0..n_docs).step_by(size) {
            let count = size.min(n_docs - start);
            let mut bytes = Vec::with_capacity(32 + count * 6);
            bytes.extend_from_slice(DOC_VALUE_MAGIC);
            number(&mut bytes, 2);
            string(&mut bytes, &f.name);
            bytes.extend([1u8, 1u8, 4u8]); // facet, keyword, offset width 4
            ints(&mut bytes, &[0, 1, start, count]); // words=0, sparse=1
            bytes.extend_from_slice(&0_f64.to_le_bytes());

            let mut data = Vec::with_capacity(count * 2);
            for doc in start..start + count {
                bytes.extend_from_slice(&(data.len() as u32).to_le_bytes());
                let codes = &doc_codes[doc];
                number(&mut data, codes.len());
                let mut prev = 0u32;
                for &id in codes {
                    number(&mut data, (id - prev) as usize);
                    prev = id;
                }
            }
            bytes.extend_from_slice(&(data.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&data);

            let ptr = dv_archive.insert(&bytes)?;
            if browser_gzip {
                if browser_dv_sha256.len() <= dv_fields.len() {
                    browser_dv_sha256.resize_with(dv_fields.len() + 1, Vec::new);
                }
                browser_dv_sha256[dv_fields.len()].push(hex(&ptr.digest));
            }
            chunks.push(Some(DocValueChunkMeta {
                start,
                count,
                pointer: Pointer {
                    pack: String::new().into(),
                    offset: ptr.at as u64,
                    length: ptr.length as u64,
                    logical_length: Some(ptr.raw as u64),
                    checksum: None,
                    checksum_row: None,
                }
                .with_xxh3(ptr.xxh3),
                pack_index: Some(ptr.file),
                width: 4,
                min: None,
                max: None,
                words: None,
            }));
        }
        dv_fields.push(DocValueFieldMeta {
            name: f.name.clone(),
            kind: "facet".into(),
            type_: "keyword".into(),
            words: 0,
            chunks,
            lookup_chunks: Vec::new(),
        });
    }

    // ---- 2. Numbers & Dates (lossless i64 + compact width + sort trees) ----
    for f in &c.numbers {
        let ty = if f.kind.is_empty() { "int" } else { f.kind.as_str() };
        let tag: u8 = match ty {
            "int" => 2,
            "long" => 3,
            "float" => 4,
            "double" => 5,
            "date" => 6,
            _ => bail!("invalid numeric type {ty}"),
        };
        let sortable = f.sortable.unwrap_or(true);
        m["numbers"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name": f.name, "type": ty, "sortable": sortable}));

        let is_int_type = matches!(tag, 2 | 3 | 6);
        let mut int_vals: Vec<Option<i64>> = if is_int_type {
            Vec::with_capacity(n_docs)
        } else {
            Vec::new()
        };
        let mut f64_vals: Vec<Option<f64>> = Vec::with_capacity(n_docs);
        let mut sort_pairs: Vec<(f64, u32)> = if sortable {
            Vec::with_capacity(n_docs)
        } else {
            Vec::new()
        };
        let mut all_fit_i64_exact = is_int_type;

        for (i, row) in rows.iter().enumerate() {
            let v = path(row, &f.path, &f.name);
            if v.is_null() || v == "" {
                if is_int_type {
                    int_vals.push(None);
                }
                f64_vals.push(None);
                continue;
            }
            if is_int_type {
                let parsed_i64 = parse_i64_value(v, tag)
                    .with_context(|| format!("invalid {} in document {}", f.name, i + 1))?;
                let as_f = parsed_i64 as f64;
                if as_f.abs() >= 9_007_199_254_740_992.0 {
                    // Preserve precision in int_vals while flagging >2^53.
                    all_fit_i64_exact = true;
                }
                int_vals.push(Some(parsed_i64));
                f64_vals.push(Some(as_f));
                if sortable {
                    sort_pairs.push((as_f, i as u32));
                }
            } else {
                let parsed = v
                    .as_f64()
                    .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
                    .filter(|n| n.is_finite())
                    .with_context(|| format!("invalid {} in document {}", f.name, i + 1))?;
                f64_vals.push(Some(parsed));
                if sortable {
                    sort_pairs.push((parsed, i as u32));
                }
            }
        }

        if sortable && !sort_pairs.is_empty() {
            pending_sort_fields.push(encode_sort_pages_numeric(
                &f.name,
                ty,
                &mut sort_pairs,
                sort_page_size,
                all_fit_i64_exact,
                &mut sort_archive,
            )?);
        }

        let mut chunks = Vec::with_capacity(n_docs.div_ceil(size));
        for start in (0..n_docs).step_by(size) {
            let count = size.min(n_docs - start);
            let mut min_f = f64::INFINITY;
            let mut max_f = f64::NEG_INFINITY;

            // Choose lossless compact integer encoding when possible (matching
            // `parse_integer_column` in `rangefind::codec::doc_values`).
            let (use_compact_int, width, base_i64, min_out, max_out) = if is_int_type {
                let mut mn = i64::MAX;
                let mut mx = i64::MIN;
                let mut any = false;
                for i in start..start + count {
                    if let Some(iv) = int_vals[i] {
                        mn = mn.min(iv);
                        mx = mx.max(iv);
                        any = true;
                    }
                }
                if !any {
                    (true, 1u8, 0i64, None, None)
                } else {
                    let span = (mx as i128) - (mn as i128);
                    let mn_f = mn as f64;
                    let mn_roundtrips = mn >= (i64::MIN / 2)
                        && mn <= (i64::MAX / 2)
                        && (mn_f as i64) == mn;
                    if mn_roundtrips && span >= 0 && (span as u128) <= MAX_I64_SAFE_RANGE_WIDTH7 {
                        let w = minimal_int_width(span as u128 + 1).min(7);
                        (true, w, mn, Some(mn_f), Some(mx as f64))
                    } else {
                        // Fall back to exact f64/double encoding when span > 56 bits
                        // or min cannot round-trip through f64.
                        (false, 8u8, 0i64, Some(mn_f), Some(mx as f64))
                    }
                }
            } else {
                for i in start..start + count {
                    if let Some(val) = f64_vals[i] {
                        min_f = min_f.min(val);
                        max_f = max_f.max(val);
                    }
                }
                let mm = if min_f.is_finite() {
                    (Some(min_f), Some(max_f))
                } else {
                    (None, None)
                };
                (false, 8u8, 0i64, mm.0, mm.1)
            };

            let wire_tag = if is_int_type && !use_compact_int { 5u8 } else { tag };
            let mut bytes = Vec::with_capacity(32 + count * width as usize);
            bytes.extend_from_slice(DOC_VALUE_MAGIC);
            number(&mut bytes, 2);
            string(&mut bytes, &f.name);
            bytes.extend([2u8, wire_tag, width]);
            ints(&mut bytes, &[0, 0, start, count]);
            if use_compact_int {
                bytes.extend_from_slice(&(base_i64 as f64).to_le_bytes());
                for i in start..start + count {
                    let code: u64 = match int_vals[i] {
                        None => 0,
                        Some(iv) => ((iv as i128) - (base_i64 as i128) + 1) as u64,
                    };
                    bytes.extend_from_slice(&code.to_le_bytes()[..width as usize]);
                }
            } else {
                bytes.extend_from_slice(&min_out.unwrap_or(0.0).to_le_bytes());
                for i in start..start + count {
                    let val = f64_vals[i].unwrap_or(f64::NAN);
                    bytes.extend_from_slice(&val.to_le_bytes());
                }
            }

            let ptr = dv_archive.insert(&bytes)?;
            if browser_gzip {
                if browser_dv_sha256.len() <= dv_fields.len() {
                    browser_dv_sha256.resize_with(dv_fields.len() + 1, Vec::new);
                }
                browser_dv_sha256[dv_fields.len()].push(hex(&ptr.digest));
            }
            chunks.push(Some(DocValueChunkMeta {
                start,
                count,
                pointer: Pointer {
                    pack: String::new().into(),
                    offset: ptr.at as u64,
                    length: ptr.length as u64,
                    logical_length: Some(ptr.raw as u64),
                    checksum: None,
                    checksum_row: None,
                }
                .with_xxh3(ptr.xxh3),
                pack_index: Some(ptr.file),
                width: width as u64,
                min: min_out,
                max: max_out,
                words: None,
            }));
        }
        dv_fields.push(DocValueFieldMeta {
            name: f.name.clone(),
            kind: "number".into(),
            type_: if is_int_type && chunks.iter().all(|ch| ch.as_ref().is_some_and(|c| c.width <= 7)) {
                ty.to_owned()
            } else if is_int_type {
                "double".into()
            } else {
                ty.to_owned()
            },
            words: 0,
            chunks,
            lookup_chunks: Vec::new(),
        });
    }

    // ---- 3. Booleans (RFBM v3 Roaring + sort tree + RFVB v2) ----
    for f in &c.booleans {
        let sortable = f.sortable.unwrap_or(true);
        m["booleans"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name": f.name, "sortable": sortable}));

        let mut bool_vals: Vec<u8> = Vec::with_capacity(n_docs);
        let mut true_bm = RoaringBitmap::new();
        let mut false_bm = RoaringBitmap::new();
        let mut true_docs = Vec::new();
        let mut false_docs = Vec::new();

        for (i, row) in rows.iter().enumerate() {
            let v = path(row, &f.path, &f.name);
            if v.is_null() || v == "" {
                bool_vals.push(0);
            } else {
                let flag = v.as_bool().with_context(|| {
                    format!("invalid boolean {} in document {}", f.name, i + 1)
                })?;
                if flag {
                    bool_vals.push(2);
                    true_bm.insert(i as u32);
                    if sortable {
                        true_docs.push(i as u32);
                    }
                } else {
                    bool_vals.push(1);
                    false_bm.insert(i as u32);
                    if sortable {
                        false_docs.push(i as u32);
                    }
                }
            }
        }

        let mut bm_entries = Vec::with_capacity(2);
        let bm_false = encode_roaring_bitmap_v3(total_u32, &false_bm)
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        bm_entries.push(("false".into(), bm_archive.insert(&bm_false)?));
        let bm_true = encode_roaring_bitmap_v3(total_u32, &true_bm)
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        bm_entries.push(("true".into(), bm_archive.insert(&bm_true)?));
        pending_bm_fields.push((f.name.clone(), "boolean".into(), bm_entries));

        if sortable && (!false_docs.is_empty() || !true_docs.is_empty()) {
            pending_sort_fields.push(encode_sort_pages_bool(
                &f.name,
                &false_docs,
                &true_docs,
                sort_page_size,
                &mut sort_archive,
            )?);
        }

        let mut chunks = Vec::with_capacity(n_docs.div_ceil(size));
        for start in (0..n_docs).step_by(size) {
            let count = size.min(n_docs - start);
            let mut min_v = u8::MAX;
            let mut max_v = 0u8;
            for &b in &bool_vals[start..start + count] {
                if b != 0 {
                    min_v = min_v.min(b);
                    max_v = max_v.max(b);
                }
            }
            let (min_opt, max_opt) = if max_v != 0 {
                (Some(min_v as f64), Some(max_v as f64))
            } else {
                (None, None)
            };
            let mut bytes = Vec::with_capacity(32 + count);
            bytes.extend_from_slice(DOC_VALUE_MAGIC);
            number(&mut bytes, 2);
            string(&mut bytes, &f.name);
            bytes.extend([3u8, 7u8, 1u8]);
            ints(&mut bytes, &[0, 0, start, count]);
            bytes.extend_from_slice(&min_opt.unwrap_or(0.0).to_le_bytes());
            bytes.extend_from_slice(&bool_vals[start..start + count]);

            let ptr = dv_archive.insert(&bytes)?;
            if browser_gzip {
                if browser_dv_sha256.len() <= dv_fields.len() {
                    browser_dv_sha256.resize_with(dv_fields.len() + 1, Vec::new);
                }
                browser_dv_sha256[dv_fields.len()].push(hex(&ptr.digest));
            }
            chunks.push(Some(DocValueChunkMeta {
                start,
                count,
                pointer: Pointer {
                    pack: String::new().into(),
                    offset: ptr.at as u64,
                    length: ptr.length as u64,
                    logical_length: Some(ptr.raw as u64),
                    checksum: None,
                    checksum_row: None,
                }
                .with_xxh3(ptr.xxh3),
                pack_index: Some(ptr.file),
                width: 1,
                min: min_opt,
                max: max_opt,
                words: None,
            }));
        }
        dv_fields.push(DocValueFieldMeta {
            name: f.name.clone(),
            kind: "boolean".into(),
            type_: "boolean".into(),
            words: 0,
            chunks,
            lookup_chunks: Vec::new(),
        });
    }

    // ---- Finalize archives & write binary/lazy manifests ----
    let dv_packs = dv_archive.finish()?;
    let dv_compression = if browser_gzip { "gzip" } else { "zstd" };
    let dv_meta = DocValuesMeta::new(
        "range-pack-v1".into(),
        dv_compression.into(),
        "rfdocvalues-v2".into(),
        size,
        None,
        Some(n_docs as u64),
        dv_fields.clone(),
        dv_packs.clone(),
        None,
    );
    let dv_manifest_raw = encode_doc_value_manifest_v2(&dv_meta);
    let dv_manifest_zst = zstd_compress(&dv_manifest_raw)?;
    let dv_hash = format!("{:016x}", xxh3_64(&dv_manifest_zst));
    let dv_manifest_path = format!("doc-values/manifest.{dv_hash}.bin.zst");
    fs::write(out.join(&dv_manifest_path), dv_manifest_zst)?;

    m["features"]["docValues"] = json!(true);
    m["features"]["docValuesV2"] = json!(true);
    m["lazy_manifests"]["doc_values_v2"] = json!(dv_manifest_path);

    if browser_gzip {
        let mut fields_json = serde_json::Map::new();
        for (fi, field) in dv_fields.iter().enumerate() {
            let shas = browser_dv_sha256.get(fi);
            let mut chunks_json = Vec::with_capacity(field.chunks.len());
            for (ci, maybe_chunk) in field.chunks.iter().enumerate() {
                if let Some(chunk) = maybe_chunk {
                    let pack_idx = chunk.pack_index.unwrap_or(0);
                    let sha = shas.and_then(|v| v.get(ci)).map(String::as_str).unwrap_or("");
                    let mut obj = serde_json::Map::new();
                    obj.insert("start".into(), json!(chunk.start));
                    obj.insert("count".into(), json!(chunk.count));
                    obj.insert("width".into(), json!(chunk.width));
                    obj.insert("pack".into(), json!(dv_packs[pack_idx]));
                    obj.insert("offset".into(), json!(chunk.pointer.offset));
                    obj.insert("length".into(), json!(chunk.pointer.length));
                    obj.insert("checksum".into(), json!({ "algorithm": "sha256", "value": sha }));
                    if let Some(min) = chunk.min {
                        obj.insert("min".into(), json!(min));
                    }
                    if let Some(max) = chunk.max {
                        obj.insert("max".into(), json!(max));
                    }
                    chunks_json.push(Value::Object(obj));
                } else {
                    chunks_json.push(Value::Null);
                }
            }
            fields_json.insert(
                field.name.clone(),
                json!({
                    "kind": field.kind,
                    "type": field.type_,
                    "words": field.words,
                    "chunks": chunks_json
                }),
            );
        }
        m["doc_values"] = json!({
            "format": "rfdocvalues-v2",
            "storage": "range-pack-v1",
            "compression": "gzip",
            "chunk_size": size,
            "fields": fields_json
        });
    }

    let bm_packs = bm_archive.finish()?;
    if !pending_bm_fields.is_empty() {
        let mut bm_fields_json = serde_json::Map::new();
        for (fname, kind, entries) in pending_bm_fields {
            let mut values_json = serde_json::Map::new();
            for (k, ptr) in entries {
                values_json.insert(
                    k,
                    json!({
                        "pack": bm_packs[ptr.file],
                        "offset": ptr.at,
                        "length": ptr.length,
                        "logicalLength": ptr.raw,
                        "checksum": {
                            "algorithm": "xxh3-64",
                            "value": format!("{:016x}", ptr.xxh3)
                        }
                    }),
                );
            }
            bm_fields_json.insert(
                fname,
                json!({
                    "kind": kind,
                    "format": "rffilterbitmap-v3",
                    "values": values_json
                }),
            );
        }
        let bm_manifest = json!({
            "format": "rffilterbitmap-v3",
            "storage": "range-pack-v1",
            "compression": "zstd",
            "packs": bm_packs,
            "fields": bm_fields_json
        });
        let bm_zst = zstd_compress(&serde_json::to_vec(&bm_manifest)?)?;
        let bm_hash = format!("{:016x}", xxh3_64(&bm_zst));
        let bm_manifest_path = format!("filter-bitmaps/manifest.{bm_hash}.bin.zst");
        fs::write(out.join(&bm_manifest_path), bm_zst)?;
        m["features"]["filterBitmaps"] = json!(true);
        m["lazy_manifests"]["filter_bitmaps"] = json!(bm_manifest_path);
    }

    let sort_packs = sort_archive.finish()?;
    if !pending_sort_fields.is_empty() {
        let mut sort_fields_json = serde_json::Map::new();
        for pending in pending_sort_fields {
            let fname = pending.name.clone();
            let entry = finalize_sort_tree(out, pending, &sort_packs)?;
            sort_fields_json.insert(fname, entry);
        }
        let sort_manifest = json!({
            "format": "rfdocvaluesort-v1",
            "missing_values": "omitted",
            "storage": "range-pack-v1",
            "compression": "zstd",
            "packs": sort_packs,
            "fields": sort_fields_json
        });
        let sort_zst = zstd_compress(&serde_json::to_vec(&sort_manifest)?)?;
        let sort_hash = format!("{:016x}", xxh3_64(&sort_zst));
        let sort_manifest_path = format!("doc-values/sorted-manifest.{sort_hash}.bin.zst");
        fs::write(out.join(&sort_manifest_path), sort_zst)?;
        m["features"]["docValueSorted"] = json!(true);
        m["lazy_manifests"]["doc_value_sorted"] = json!(sort_manifest_path);
    }

    Ok(())
}
