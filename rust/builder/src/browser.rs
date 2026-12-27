//! Compact Browser Bucket v3 (`RFBT\x03`) writer for instant zero-Wasm queries.
//!
//! Container: gzip (`DecompressionStream("gzip")` compatible) when `>= 128` B,
//! raw otherwise, stored at `browser/<sha256_16>.bin` with full SHA-256 hex in
//! `manifest.browserText.buckets`.
//!
//! Uncompressed layout (little-endian, unsigned LEB128 varints):
//! - Magic: `b"RFBT\x03"` (5 bytes)
//! - `flags: u8` (`0x01` = word map + ascending doc-id delta varints;
//!   bit 1 reserved for optional 64-doc impact blocks)
//! - `word_count: varint` followed by UTF-8 sorted entries:
//!   `(shared_prefix, suffix_len, suffix_bytes, en_stem_idx, fr_stem_idx)`
//!   where `0` = stopword/none and `1..=term_count` = 1-based index into this
//!   bucket's term table.
//! - `term_count: varint` followed by UTF-8 sorted entries:
//!   `(shared_prefix, suffix_len, suffix_bytes, max_impact, doc_freq, posting_byte_len)`
//! - Posting payload section: `term_count` contiguous slices of `posting_byte_len`
//!   bytes containing `doc_freq` pairs of `(doc_id_delta, impact)` with
//!   `doc_id_delta = doc_id - prev_doc_id` starting from `prev_doc_id = 0`.
use crate::storage::{common_prefix_utf8, gzip, number, number_u64};
use anyhow::Result;
use rangefind::{
    analysis::{stemmer_for, stopwords::RAW_STOPWORDS, Analyzer},
    util::bytes::hex,
};
use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{fs, path::Path};

pub const RFBT_V3_MAGIC: &[u8; 5] = b"RFBT\x03";
const RFBT_FLAGS_WORD_MAP: u8 = 0x01;

pub type Vocabulary = FxHashSet<String>;

/// Languages eligible for compact zero-WASM `RFBT\x03` browser buckets:
/// any 1- or 2-language index without a per-document `languageField`.
pub(crate) fn browser_text_languages(analyzer: &Analyzer) -> Option<Vec<&str>> {
    let no_lang_field = analyzer.profile["languageField"]
        .as_str()
        .unwrap_or("")
        .is_empty();
    if !no_lang_field || analyzer.languages.is_empty() || analyzer.languages.len() > 2 {
        return None;
    }
    Some(analyzer.languages.iter().map(String::as_str).collect())
}

/// FNV-1a over ASCII bytes for stable bucket routing.
#[inline]
fn bucket(key: &str, count: usize) -> usize {
    let hash = key
        .bytes()
        .fold(2166136261u32, |h, b| (h ^ b as u32).wrapping_mul(16777619));
    (hash as usize) % count
}

fn folded_stopwords(lang: &str, analyzer: &Analyzer) -> FxHashSet<String> {
    RAW_STOPWORDS
        .iter()
        .filter(|(code, _)| *code == lang)
        .flat_map(|(_, words)| words.iter().map(|w| analyzer.fold(w)))
        .filter(|w| !w.is_empty())
        .collect()
}

/// Direct stopword + stemmer lookup for an already-folded ASCII word (avoids
/// re-running `analyzer.tokenize` / `fold_multi` / `word_matches`).
fn stem_folded_ascii(
    word: &str,
    min_len: usize,
    use_stopwords: bool,
    stopwords: &FxHashSet<String>,
    stemmer: Option<rangefind::analysis::Stemmer>,
) -> Option<String> {
    if word.is_empty() {
        return None;
    }
    let is_single_digit = word.len() == 1 && word.as_bytes()[0].is_ascii_digit();
    if (word.len() < min_len && !is_single_digit) || (use_stopwords && stopwords.contains(word)) {
        return None;
    }
    let stemmed = match stemmer {
        Some(stem) => stem(word),
        None => word.to_owned(),
    };
    let stem_digit = stemmed.len() == 1 && stemmed.as_bytes()[0].is_ascii_digit();
    if stemmed.is_empty()
        || (stemmed.len() < min_len && !stem_digit)
        || (use_stopwords && stopwords.contains(&stemmed))
    {
        return None;
    }
    Some(stemmed)
}

pub fn write(
    out: &Path,
    analyzer: &Analyzer,
    words: Vocabulary,
    entries: &[(String, Vec<(u32, u16)>)],
    manifest: &mut Value,
) -> Result<()> {
    let Some(langs) = browser_text_languages(analyzer) else {
        return Ok(());
    };
    let lang0 = langs[0];
    let lang1 = langs.get(1).copied();
    let total_postings: usize = entries.iter().map(|(_, p)| p.len()).sum();
    let count = (entries.len() / 115)
        .max(total_postings / 4_000)
        .clamp(1, 1024);
    let min_len = analyzer.profile["minLength"]
        .as_f64()
        .filter(|v| v.is_finite() && *v >= 0.0)
        .map(|v| v as usize)
        .unwrap_or(2);
    let use_stopwords = analyzer.profile["stopwords"].as_str() != Some("off");
    let use_stemming = analyzer.profile["stemming"].as_str() == Some("light");

    let stop0 = folded_stopwords(lang0, analyzer);
    let stop1 = lang1.map(|l| folded_stopwords(l, analyzer));
    let stem0 = if use_stemming { stemmer_for(lang0) } else { None };
    let stem1 = if use_stemming { lang1.and_then(stemmer_for) } else { None };

    let mut term_index: FxHashMap<&str, usize> =
        FxHashMap::with_capacity_and_hasher(entries.len(), Default::default());
    for (idx, (term, _)) in entries.iter().enumerate() {
        term_index.insert(term.as_str(), idx);
    }

    let mut bucket_words: Vec<Vec<(String, Option<usize>, Option<usize>)>> =
        vec![Vec::new(); count];
    let mut bucket_terms: Vec<Vec<usize>> = vec![Vec::new(); count];

    for word in words {
        let b = bucket(&word, count);
        let idx0 = stem_folded_ascii(&word, min_len, use_stopwords, &stop0, stem0)
            .and_then(|s| term_index.get(s.as_str()).copied());
        let idx1 = stop1.as_ref().and_then(|s1| {
            stem_folded_ascii(&word, min_len, use_stopwords, s1, stem1)
                .and_then(|s| term_index.get(s.as_str()).copied())
        });
        // Co-locate referenced stem postings in the word's own bucket so every
        // stem index resolves in 1 RTT inside `RFBT\x03`.
        if let Some(ti) = idx0 {
            bucket_terms[b].push(ti);
        }
        if let Some(ti) = idx1 {
            bucket_terms[b].push(ti);
        }
        bucket_words[b].push((word, idx0, idx1));
    }

    let home_bucket: Vec<Option<usize>> = entries
        .iter()
        .map(|(term, _)| {
            // Co-locate every phrase with its longest component (last on ties).
            let route = term
                .split_once('~')
                .map(|(word, _)| word)
                .unwrap_or_else(|| term.split('_').max_by_key(|word| word.len()).unwrap());
            route.is_ascii().then(|| bucket(route, count))
        })
        .collect();

    for (idx, hb) in home_bucket.iter().enumerate() {
        if let Some(b) = *hb {
            bucket_terms[b].push(idx);
        }
    }

    let dir = out.join("browser");
    fs::create_dir_all(&dir)?;

    let buckets_meta: Vec<Value> = bucket_words
        .into_par_iter()
        .zip(bucket_terms.into_par_iter())
        .enumerate()
        .map(|(b_idx, (mut wlist, mut tlist))| -> Result<Value> {
            // Sort and deduplicate terms by UTF-8 bytes for front-coding and binary search.
            tlist.sort_unstable();
            tlist.dedup();
            tlist.sort_unstable_by(|&a, &b| entries[a].0.as_bytes().cmp(entries[b].0.as_bytes()));

            let mut local_idx: FxHashMap<usize, usize> =
                FxHashMap::with_capacity_and_hasher(tlist.len(), Default::default());
            for (pos, &global_idx) in tlist.iter().enumerate() {
                local_idx.insert(global_idx, pos + 1); // 1-based; 0 = stopword/none
            }

            wlist.sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));

            let mut raw = Vec::with_capacity(64 + wlist.len() * 12 + tlist.len() * 24);
            raw.extend_from_slice(RFBT_V3_MAGIC);
            raw.push(RFBT_FLAGS_WORD_MAP);

            // Word map section.
            number(&mut raw, wlist.len());
            let mut prev_word: &[u8] = &[];
            for (word, en, fr) in &wlist {
                let wb = word.as_bytes();
                let shared = common_prefix_utf8(prev_word, wb);
                number(&mut raw, shared);
                number(&mut raw, wb.len() - shared);
                raw.extend_from_slice(&wb[shared..]);
                number(&mut raw, en.and_then(|g| local_idx.get(&g).copied()).unwrap_or(0));
                number(&mut raw, fr.and_then(|g| local_idx.get(&g).copied()).unwrap_or(0));
                prev_word = wb;
            }

            // Term table section + contiguous posting payloads.
            number(&mut raw, tlist.len());
            let mut payloads = Vec::with_capacity(tlist.len() * 16);
            let mut prev_term: &[u8] = &[];
            for &global_idx in &tlist {
                let (term, postings) = &entries[global_idx];
                let tb = term.as_bytes();
                let shared = common_prefix_utf8(prev_term, tb);
                number(&mut raw, shared);
                number(&mut raw, tb.len() - shared);
                raw.extend_from_slice(&tb[shared..]);

                if home_bucket[global_idx] == Some(b_idx) {
                    let p_start = payloads.len();
                    let mut prev_doc = 0u32;
                    let mut max_impact = 0u16;
                    for &(doc_id, impact) in postings {
                        debug_assert!(doc_id >= prev_doc);
                        number_u64(&mut payloads, (doc_id - prev_doc) as u64);
                        number_u64(&mut payloads, impact as u64);
                        prev_doc = doc_id;
                        if impact > max_impact {
                            max_impact = impact;
                        }
                    }
                    let p_len = payloads.len() - p_start;
                    number(&mut raw, max_impact as usize);
                    number(&mut raw, postings.len());
                    number(&mut raw, p_len);
                } else {
                    // Stem name stub only: `compactReader` always fetches postings
                    // from the term's canonical home bucket (zero duplicate postings!).
                    number(&mut raw, 0);
                    number(&mut raw, 0);
                    number(&mut raw, 0);
                }
                prev_term = tb;
            }
            raw.extend_from_slice(&payloads);

            let raw_len = raw.len();
            let stored = gzip(&raw)?;
            let encoding = "gzip";
            let digest = Sha256::digest(&stored);
            let sha_full = hex(&digest);
            let file_name = format!("{}.bin", &sha_full[..16]);
            fs::write(dir.join(&file_name), &stored)?;
            Ok(json!({
                "file": format!("browser/{file_name}"),
                "sha256": sha_full,
                "encoding": encoding,
                "bytes": stored.len(),
                "rawBytes": raw_len
            }))
        })
        .collect::<Result<_>>()?;

    let stopwords: Vec<Vec<String>> = langs
        .iter()
        .map(|&lang| {
            RAW_STOPWORDS
                .iter()
                .filter(|(code, _)| *code == lang)
                .flat_map(|(_, words)| words.iter().map(|word| analyzer.fold(word)))
                .collect::<Vec<_>>()
        })
        .collect();
    manifest["browserText"] = json!({
        "version": 3,
        "languages": langs,
        "encoding": "gzip",
        "buckets": buckets_meta,
        "stopwords": stopwords
    });
    Ok(())
}
