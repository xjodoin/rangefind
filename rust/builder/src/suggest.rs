//! Adaptive-depth, front-coded title + word-suffix autocomplete (`RFAU` v4 /
//! `RFLX` v1) with weight support, Zstd compression, and `xxh3-64` checksums.
use crate::{
    storage::{common_prefix_utf16, directory, ints, number, string, zstd_compress, Archive},
    Config,
};
use anyhow::Result;
use rangefind::{
    authority::{
        suggest_key, AUTHORITY_FORMAT, AUTHORITY_LEXICON_FORMAT, AUTOCOMPLETE_PREFIX,
        AUTOCOMPLETE_SEPARATOR, DEFAULT_AUTOCOMPLETE_DOC_ROWS,
    },
    codec::{
        binary::{AUTHORITY_LEXICON_MAGIC, AUTHORITY_SHARD_MAGIC},
        object_store::xxh3_64,
    },
    util::jsstr::{cmp16, shard_key},
};
use rayon::prelude::*;
use rustc_hash::FxHashMap;
use serde_json::{json, Value};
use std::{fs, path::Path};

const TARGET_SHARD_ENTRIES: usize = 512;

fn extract_weight(doc: &Value) -> usize {
    for key in ["weight", "boost", "popularity"] {
        if let Some(n) = doc.get(key).and_then(Value::as_f64) {
            if n.is_finite() && n > 0.0 {
                return n.round().clamp(1.0, 1_000_000.0) as usize;
            }
        }
    }
    1
}

type SuggestEntry = (String, Vec<(usize, usize)>);

fn collect_shards<'a>(
    entries: &'a [SuggestEntry],
    depth: usize,
    max_depth: usize,
    out: &mut Vec<(String, &'a [SuggestEntry])>,
) {
    for group in entries.chunk_by(|a, b| shard_key(&a.0, depth) == shard_key(&b.0, depth)) {
        if depth < max_depth && group.len() > TARGET_SHARD_ENTRIES {
            collect_shards(group, depth + 1, max_depth, out);
        } else {
            out.push((shard_key(&group[0].0, depth), group));
        }
    }
}

pub fn index(docs: &[Value], c: &Config, out: &Path, m: &mut Value) -> Result<()> {
    let mut entries: FxHashMap<String, Vec<(usize, usize)>> = FxHashMap::default();
    for (index, doc) in docs.iter().enumerate() {
        let text = doc["title"].as_str().unwrap_or_default().trim();
        let key = suggest_key(text);
        if key.is_empty() {
            continue;
        }
        let weight = extract_weight(doc);
        // Full normalized title.
        entries
            .entry(format!(
                "{AUTOCOMPLETE_PREFIX}{key}{AUTOCOMPLETE_SEPARATOR}{text}"
            ))
            .or_default()
            .push((index, weight));

        // Index up to 4 trailing word suffixes so queries matching non-leading
        // words in titles (e.g. "Tremblant" -> "Mont Tremblant Park") autocomplete!
        let words: Vec<&str> = key.split(' ').collect();
        if words.len() > 1 {
            let start_idx = words.len().saturating_sub(4);
            for wi in start_idx.max(1)..words.len() {
                let suffix = words[wi..].join(" ");
                if suffix.len() < 2 {
                    continue;
                }
                let list = entries
                    .entry(format!(
                        "{AUTOCOMPLETE_PREFIX}{suffix}{AUTOCOMPLETE_SEPARATOR}{text}"
                    ))
                    .or_default();
                if list.last().map(|&(d, _)| d) != Some(index) {
                    list.push((index, weight));
                }
            }
        }
    }
    if entries.is_empty() {
        return Ok(());
    }

    let mut entries: Vec<SuggestEntry> = entries.into_iter().collect();
    entries.par_sort_unstable_by(|a, b| cmp16(&a.0, &b.0));

    let base_depth = c.base_shard_depth.min(4).max(1);
    let max_depth = c.max_shard_depth.max(base_depth).min(6);
    let mut shard_slices: Vec<(String, &[SuggestEntry])> = Vec::new();
    collect_shards(&entries, base_depth, max_depth, &mut shard_slices);

    let encoded_shards: Vec<(String, usize, usize, Vec<u8>, usize)> = shard_slices
        .par_iter()
        .map(|(prefix, group)| -> Result<(String, usize, usize, Vec<u8>, usize)> {
            let mut bytes = Vec::with_capacity(group.len() * 24);
            bytes.extend_from_slice(AUTHORITY_SHARD_MAGIC);
            ints(&mut bytes, &[4, group.len()]);
            let mut max_rank = 0usize;
            let mut prev_key = "";
            for (key, doc_rows) in *group {
                let (prefix_u16, prefix_u8) = common_prefix_utf16(prev_key, key);
                number(&mut bytes, prefix_u16);
                string(&mut bytes, &key[prefix_u8..]);
                let mut rows = doc_rows.clone();
                // Keep highest-weighted documents first when hydrating top rows.
                if rows.iter().any(|&(_, w)| w > 1) {
                    rows.sort_unstable_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
                }
                let count = rows.len();
                let top_w = rows.iter().map(|&(_, w)| w).max().unwrap_or(1);
                let total_w: usize = rows.iter().map(|&(_, w)| w).sum();
                max_rank = max_rank.max(2 * total_w + top_w);
                ints(
                    &mut bytes,
                    &[count, total_w, count.min(DEFAULT_AUTOCOMPLETE_DOC_ROWS)],
                );
                for &(doc, w) in rows.iter().take(DEFAULT_AUTOCOMPLETE_DOC_ROWS) {
                    ints(&mut bytes, &[doc, w]);
                }
                prev_key = key.as_str();
            }
            let compressed = zstd_compress(&bytes)?;
            Ok((prefix.clone(), max_rank, group.len(), compressed, bytes.len()))
        })
        .collect::<Result<_>>()?;

    let mut archive = Archive::new(out.join("authority/packs"), c.pack_bytes)?;
    let mut keys = Vec::with_capacity(encoded_shards.len());
    let mut summaries = Vec::with_capacity(encoded_shards.len() * 16);
    let mut prev_prefix = String::new();
    for (prefix, max_rank, group_len, comp, raw_len) in encoded_shards {
        let (p_u16, p_u8) = common_prefix_utf16(&prev_prefix, &prefix);
        number(&mut summaries, p_u16);
        string(&mut summaries, &prefix[p_u8..]);
        ints(&mut summaries, &[max_rank, group_len]);
        prev_prefix = prefix.clone();
        keys.push((prefix, archive.insert_compressed(comp, raw_len)?));
    }

    let mut root = Vec::with_capacity(32 + summaries.len());
    root.extend_from_slice(AUTHORITY_LEXICON_MAGIC);
    ints(&mut root, &[1, 1, keys.len()]);
    root.extend_from_slice(&summaries);
    number(&mut root, 0);
    let compressed_root = zstd_compress(&root)?;
    let root_hash = format!("{:016x}", xxh3_64(&compressed_root));
    let file = format!("authority/lexicon.{root_hash}.bin.zst");
    fs::write(out.join(&file), compressed_root)?;

    let dir = directory(out, "authority", keys, archive.finish()?)?;
    m["authority"] = json!({
        "format": AUTHORITY_FORMAT,
        "base_shard_depth": base_depth,
        "max_shard_depth": max_depth,
        "packs": dir["pack_table"],
        "directory": dir,
        "autocomplete": {
            "format": AUTHORITY_LEXICON_FORMAT,
            "directory": { "file": file },
            "weighted": true
        }
    });
    Ok(())
}
