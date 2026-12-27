//! Parallel inverted text indexer emitting Rangefind 2.0 `rfsegpost-v7`
//! (BP128, front-coded term table, superblock max bounds) and `rftypo-v2`
//! (SymSpell delete-neighborhood index).
use crate::{
    path,
    storage::{directory, zstd_compress, Archive, Member},
    string_value, Config,
};
use anyhow::Result;
use rangefind::{
    analysis::{is_bigram_char, stemmer_for, stopwords::RAW_STOPWORDS, word_matches, Analyzer, Stemmer},
    codec::{
        object_store::xxh3_64,
        postings::{encode_posting_segment_v7, PostingTermV7Input, POSTING_SEGMENT_V7_FORMAT},
    },
    typo::{encode_typo_index_v2, TYPO_INDEX_V2_FORMAT},
    util::{
        fold::fold_multi,
        jsstr::{cmp16, len16, shard_key},
    },
};
use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use serde_json::{json, Value};
use std::{fs, path::Path};

fn language(row: &Value, c: &Config, analyzer: &Analyzer) -> String {
    if let Some(field) = analyzer.profile["languageField"]
        .as_str()
        .filter(|s| !s.is_empty())
    {
        if let Some(lang) = path(row, field, "").as_str() {
            let lang = lang.split(['-', '_']).next().unwrap_or("").to_lowercase();
            if analyzer.languages.contains(&lang) {
                return lang;
            }
        }
    }
    if analyzer.profile["detect"] == true {
        let mut sample = String::with_capacity(512);
        let mut chars_taken = 0usize;
        for f in &c.fields {
            let s = string_value(path(row, &f.path, &f.name));
            for ch in s.chars().take(800) {
                sample.push(ch);
                chars_taken += 1;
                if chars_taken >= 1600 {
                    break;
                }
            }
            sample.push(' ');
            chars_taken += 1;
            if chars_taken >= 1600 {
                break;
            }
        }
        return analyzer.detect_language(&sample);
    }
    analyzer.primary.clone()
}

/// Truncate `text` to at most `budget` Unicode scalar values without counting
/// or allocating unless truncation is actually needed. Returns `(slice, char_len)`.
#[inline]
fn truncate_chars(text: &str, budget: usize) -> (&str, usize) {
    if budget == 0 {
        return ("", 0);
    }
    // Fast path: if byte length <= budget, char count is also <= budget.
    if text.len() <= budget {
        if text.is_ascii() {
            return (text, text.len());
        }
        return (text, text.chars().count());
    }
    for (count, (byte_idx, _)) in text.char_indices().enumerate() {
        if count == budget {
            return (&text[..byte_idx], budget);
        }
    }
    (text, text.chars().count())
}

struct PreparedAnalysis {
    stopword_sets: FxHashMap<String, FxHashSet<String>>,
    stemming: bool,
    use_stopwords: bool,
    fold_diacritics: bool,
    min_length: f64,
}

impl PreparedAnalysis {
    fn from_analyzer(a: &Analyzer) -> Self {
        let mut stopword_sets = FxHashMap::default();
        let stemming = a.profile["stemming"].as_str() == Some("light");
        let use_stopwords = a.profile["stopwords"].as_str() != Some("off");
        let fold_diacritics = a.profile["foldDiacritics"] != Value::Bool(false);
        let min_length = a.profile["minLength"].as_f64().unwrap_or(2.0);
        for lang in a.languages.iter().chain(std::iter::once(&a.primary)) {
            if stopword_sets.contains_key(lang) {
                continue;
            }
            let set: FxHashSet<String> = RAW_STOPWORDS
                .iter()
                .filter(|(code, _)| code == lang)
                .flat_map(|(_, words)| words.iter().map(|w| a.fold(w)))
                .filter(|w| !w.is_empty())
                .collect();
            stopword_sets.insert(lang.clone(), set);
        }
        Self {
            stopword_sets,
            stemming,
            use_stopwords,
            fold_diacritics,
            min_length,
        }
    }

    #[inline]
    fn below_min(&self, value: &str) -> bool {
        let single_digit = value.len() == 1 && value.as_bytes()[0].is_ascii_digit();
        !single_digit && (len16(value) as f64) < self.min_length
    }

    #[inline]
    fn normalize_alpha(
        &self,
        raw: &str,
        stopwords: Option<&FxHashSet<String>>,
        stemmer: Option<Stemmer>,
        out: &mut String,
    ) -> bool {
        if self.below_min(raw) || stopwords.is_some_and(|s| s.contains(raw)) {
            return false;
        }
        out.clear();
        match stemmer {
            Some(stem) => out.push_str(&stem(raw)),
            None => out.push_str(raw),
        }
        if out.is_empty() || self.below_min(out) || stopwords.is_some_and(|s| s.contains(out.as_str())) {
            return false;
        }
        true
    }

    /// Single-pass fold + word segmentation: yields both exact-spelling surface
    /// tokens (when `collect_surface` is true) and normalized index terms.
    fn analyze_into(
        &self,
        text: &str,
        lang: &str,
        analyzer: &Analyzer,
        collect_surface: bool,
        mut on_surface: impl FnMut(&str, &str),
        terms: &mut Vec<u32>,
        extra_unigrams: &mut Vec<u32>,
        interner: &mut Interner,
        tmp_fold: &mut String,
        tmp_stem: &mut String,
    ) {
        let resolved_lang = if analyzer.languages.iter().any(|l| l == lang) {
            lang
        } else {
            analyzer.primary.as_str()
        };
        let stopwords = if self.use_stopwords {
            self.stopword_sets.get(resolved_lang)
        } else {
            None
        };
        let stemmer = if self.stemming {
            stemmer_for(resolved_lang)
        } else {
            None
        };

        // Fold ONCE: keep diacritics when collecting surfaces so exact-spelling
        // variants stay distinguishable without a second `fold_multi` + `word_matches`.
        let surface_owned;
        let surface: &str = if text.is_ascii() {
            tmp_fold.clear();
            tmp_fold.reserve(text.len());
            for b in text.bytes() {
                tmp_fold.push(b.to_ascii_lowercase() as char);
            }
            tmp_fold.as_str()
        } else {
            surface_owned = fold_multi(text, !collect_surface && self.fold_diacritics);
            surface_owned.as_str()
        };

        let mut folded_tok;
        for found in word_matches(surface) {
            let word = found.word;
            let folded_word: &str = if collect_surface {
                let fw = if word.is_ascii() || !self.fold_diacritics {
                    word
                } else {
                    folded_tok = fold_multi(word, true);
                    folded_tok.as_str()
                };
                if word.len() <= 256 {
                    on_surface(word, fw);
                }
                fw
            } else {
                word
            };

            // Fast path: pure non-bigram token (all EN/FR/Latin/numeric tokens).
            if folded_word.is_ascii() || !folded_word.chars().any(is_bigram_char) {
                if self.normalize_alpha(folded_word, stopwords, stemmer, tmp_stem) {
                    terms.push(interner.intern(tmp_stem.as_str()));
                }
                continue;
            }
            // Mixed/CJK path: split script runs cleanly.
            let mut chars = folded_word.char_indices().peekable();
            while let Some((start, ch)) = chars.next() {
                let is_bg = is_bigram_char(ch);
                let mut end = start + ch.len_utf8();
                while let Some(&(next_i, next_ch)) = chars.peek() {
                    if is_bigram_char(next_ch) != is_bg {
                        break;
                    }
                    chars.next();
                    end = next_i + next_ch.len_utf8();
                }
                let run = &folded_word[start..end];
                if is_bg {
                    let cs: Vec<char> = run.chars().collect();
                    if cs.len() == 1 {
                        tmp_stem.clear();
                        tmp_stem.push(cs[0]);
                        terms.push(interner.intern(tmp_stem.as_str()));
                    } else {
                        for w in cs.windows(2) {
                            tmp_stem.clear();
                            tmp_stem.push(w[0]);
                            tmp_stem.push(w[1]);
                            terms.push(interner.intern(tmp_stem.as_str()));
                        }
                        // Also index 1-char unigrams for single-character CJK
                        // lookups inside compounds without inflating BM25 doc
                        // lengths or phrase shingles.
                        for &ch in &cs {
                            tmp_stem.clear();
                            tmp_stem.push(ch);
                            extra_unigrams.push(interner.intern(tmp_stem.as_str()));
                        }
                    }
                } else if self.normalize_alpha(run, stopwords, stemmer, tmp_stem) {
                    terms.push(interner.intern(tmp_stem.as_str()));
                }
            }
        }
    }
}

#[derive(Default)]
struct Interner {
    strings: Vec<String>,
    map: FxHashMap<String, u32>,
}

impl Interner {
    #[inline]
    fn intern(&mut self, s: &str) -> u32 {
        if let Some(&id) = self.map.get(s) {
            return id;
        }
        let id = self.strings.len() as u32;
        self.strings.push(s.to_owned());
        self.map.insert(s.to_owned(), id);
        id
    }
}

struct DocFieldEntry {
    doc_offset: u32, // relative to chunk start
    field_idx: u8,
    term_id: u32, // local to chunk
    tf: u16,
    is_phrase: bool,
}

struct ChunkOutput {
    start_doc: usize,
    doc_count: usize,
    interner: Interner,
    field_totals: Vec<u64>,
    field_lengths: Vec<u32>, // row-major: doc_count * num_fields
    entries: Vec<DocFieldEntry>,
    /// Strictly ascending doc IDs per surface word within this chunk.
    surfaces: FxHashMap<String, (String, Vec<u32>)>,
}

type Posting = (u32, u16);
type Entry = (String, Vec<Posting>);

pub fn index(rows: &[Value], c: &Config, a: &Analyzer, out: &Path, m: &mut Value) -> Result<()> {
    let n_docs = rows.len();
    let num_fields = c.fields.len();
    let langs: Vec<String> = rows.par_iter().map(|r| language(r, c, a)).collect();

    // Detect resolved bilingual capability from the normalized profile rather
    // than checking `c.analysis == json!({})`.
    let supports_en_fr = a.languages.iter().any(|l| l == "en") && a.languages.iter().any(|l| l == "fr");
    let no_lang_field = a.profile["languageField"]
        .as_str()
        .unwrap_or("")
        .is_empty();
    let bilingual = supports_en_fr && no_lang_field;
    if bilingual {
        m["search"]["languageFallback"] = json!(true);
    }
    let collect_surfaces = n_docs <= 50_000;
    let compact = c.browser_text && crate::browser::browser_text_languages(a).is_some() && c.vectors.is_empty() && collect_surfaces;
    let prep = PreparedAnalysis::from_analyzer(a);

    let field_paths: Vec<&str> = c
        .fields
        .iter()
        .map(|f| if f.path.is_empty() { f.name.as_str() } else { f.path.as_str() })
        .collect();
    let fields_meta: Vec<Value> = c
        .fields
        .iter()
        .zip(&field_paths)
        .map(|(f, fp)| json!({"name": f.name, "path": fp, "weight": f.weight, "b": f.b, "phrase": f.phrase}))
        .collect();

    // Pass 1: Rayon-parallel single-pass fold + tokenize + surface collection.
    let chunk_size = (n_docs / rayon::current_num_threads().max(1)).clamp(64, 1024);
    let chunks: Vec<ChunkOutput> = rows
        .par_chunks(chunk_size)
        .enumerate()
        .map(|(ci, row_chunk)| {
            let start_doc = ci * chunk_size;
            let doc_count = row_chunk.len();
            let mut interner = Interner::default();
            let mut field_totals = vec![0u64; num_fields];
            let mut field_lengths = vec![0u32; doc_count * num_fields];
            let mut entries = Vec::with_capacity(doc_count * 16);
            let mut surfaces: FxHashMap<String, (String, Vec<u32>)> = FxHashMap::default();

            let mut run_terms = Vec::<u32>::with_capacity(128);
            let mut extra_unigrams = Vec::<u32>::with_capacity(64);
            let mut uni_counts: FxHashMap<u32, u16> = FxHashMap::default();
            let mut phr_counts: FxHashMap<u32, u16> = FxHashMap::default();
            let mut tmp_fold = String::with_capacity(512);
            let mut tmp_stem = String::with_capacity(64);
            let mut tmp_phrase = String::with_capacity(128);

            for (local_doc, row) in row_chunk.iter().enumerate() {
                let global_doc = (start_doc + local_doc) as u32;
                let lang = langs[start_doc + local_doc].as_str();
                for (fi, f) in c.fields.iter().enumerate() {
                    let value = path(row, field_paths[fi], "");
                    let items = value
                        .as_array()
                        .map_or(std::slice::from_ref(value), Vec::as_slice);
                    let mut budget = f.index_chars.unwrap_or(c.body_index_chars);
                    if budget == 0 {
                        budget = usize::MAX;
                    }
                    let want_surface = collect_surfaces && f.weight > 0.0;
                    let want_phrase = f.phrase && f.phrase_weight > 0.0;
                    let want_uni = f.weight > 0.0;
                    let mut length = 0u32;
                    uni_counts.clear();
                    phr_counts.clear();

                    for item in items {
                        if budget == 0 {
                            break;
                        }
                        let raw_text = string_value(item);
                        let (text, char_len) = truncate_chars(&raw_text, budget);
                        budget = budget.saturating_sub(char_len.saturating_add(1));
                        run_terms.clear();
                        extra_unigrams.clear();
                        prep.analyze_into(
                            text,
                            lang,
                            a,
                            want_surface,
                            |surface, folded| {
                                if let Some((_, ids)) = surfaces.get_mut(surface) {
                                    if ids.last() != Some(&global_doc) {
                                        ids.push(global_doc);
                                    }
                                } else {
                                    surfaces.insert(
                                        surface.to_owned(),
                                        (folded.to_owned(), vec![global_doc]),
                                    );
                                }
                            },
                            &mut run_terms,
                            &mut extra_unigrams,
                            &mut interner,
                            &mut tmp_fold,
                            &mut tmp_stem,
                        );
                        length += run_terms.len() as u32;
                        if want_phrase {
                            for n in [2usize, 3usize] {
                                for window in run_terms.windows(n) {
                                    tmp_phrase.clear();
                                    for (wi, &tid) in window.iter().enumerate() {
                                        if wi > 0 {
                                            tmp_phrase.push('_');
                                        }
                                        tmp_phrase.push_str(&interner.strings[tid as usize]);
                                    }
                                    let pid = interner.intern(&tmp_phrase);
                                    let slot = phr_counts.entry(pid).or_insert(0);
                                    *slot = slot.saturating_add(1);
                                }
                            }
                        }
                        if want_uni {
                            for &tid in &run_terms {
                                let slot = uni_counts.entry(tid).or_insert(0);
                                *slot = slot.saturating_add(1);
                            }
                            for &tid in &extra_unigrams {
                                let slot = uni_counts.entry(tid).or_insert(0);
                                *slot = slot.saturating_add(1);
                            }
                        }
                    }

                    field_lengths[local_doc * num_fields + fi] = length;
                    field_totals[fi] += length as u64;
                    for (&tid, &tf) in &uni_counts {
                        entries.push(DocFieldEntry {
                            doc_offset: local_doc as u32,
                            field_idx: fi as u8,
                            term_id: tid,
                            tf,
                            is_phrase: false,
                        });
                    }
                    for (&tid, &tf) in &phr_counts {
                        entries.push(DocFieldEntry {
                            doc_offset: local_doc as u32,
                            field_idx: fi as u8,
                            term_id: tid,
                            tf,
                            is_phrase: true,
                        });
                    }
                }
            }

            ChunkOutput {
                start_doc,
                doc_count,
                interner,
                field_totals,
                field_lengths,
                entries,
                surfaces,
            }
        })
        .collect();

    // Reduce field totals & compute BM25F averages.
    let mut field_totals = vec![0u64; num_fields];
    for ch in &chunks {
        for fi in 0..num_fields {
            field_totals[fi] += ch.field_totals[fi];
        }
    }
    let mut totals_json = json!({});
    let averages: Vec<f64> = c
        .fields
        .iter()
        .enumerate()
        .map(|(fi, f)| {
            totals_json[&f.name] = json!(field_totals[fi]);
            (field_totals[fi] as f64 / n_docs as f64).max(1.0)
        })
        .collect();

    // Merge chunk-local term interners into one global term table.
    let mut global_interner = Interner::default();
    let mut remaps: Vec<Vec<u32>> = Vec::with_capacity(chunks.len());
    for ch in &chunks {
        let mut remap = Vec::with_capacity(ch.interner.strings.len());
        for s in &ch.interner.strings {
            remap.push(global_interner.intern(s));
        }
        remaps.push(remap);
    }

    // Pass 2: Accumulate BM25F unigram scores separately from phrase boosts so
    // `phrase_weight` is never flattened by BM25 saturation!
    let vocab_size = global_interner.strings.len();
    let mut postings_by_tid: Vec<Vec<Posting>> = vec![Vec::new(); vocab_size];
    let k1 = c.bm25f_k1;

    let mut uni_acc: FxHashMap<u32, f64> = FxHashMap::default();
    let mut phr_hits_acc: FxHashMap<u32, f64> = FxHashMap::default();
    let mut phr_wsum_acc: FxHashMap<u32, f64> = FxHashMap::default();

    for (ch, remap) in chunks.iter().zip(&remaps) {
        // Group entries in this chunk by doc_offset (already emitted doc-by-doc!).
        let mut cursor = 0usize;
        for local_doc in 0..ch.doc_count {
            let global_doc = (ch.start_doc + local_doc) as u32;
            uni_acc.clear();
            phr_hits_acc.clear();
            phr_wsum_acc.clear();
            while cursor < ch.entries.len() && ch.entries[cursor].doc_offset as usize == local_doc {
                let e = &ch.entries[cursor];
                cursor += 1;
                let gtid = remap[e.term_id as usize];
                let fi = e.field_idx as usize;
                let f = &c.fields[fi];
                if e.is_phrase {
                    let hits = e.tf as f64;
                    *phr_hits_acc.entry(gtid).or_insert(0.0) += hits;
                    *phr_wsum_acc.entry(gtid).or_insert(0.0) += hits * f.phrase_weight;
                } else {
                    let doc_len = ch.field_lengths[local_doc * num_fields + fi] as f64;
                    let norm = (1.0 - f.b + f.b * doc_len / averages[fi]).max(0.2);
                    *uni_acc.entry(gtid).or_insert(0.0) += (f.weight / norm) * e.tf as f64;
                }
            }
            for (&gtid, &tf) in &uni_acc {
                let uni_score = (k1 + 1.0) * tf / (k1 + tf);
                let phrase_boost = if let Some(ph) = phr_hits_acc.remove(&gtid) {
                    let avg_pw = phr_wsum_acc[&gtid] / ph;
                    avg_pw * (k1 + 1.0) * ph / (k1 + ph)
                } else {
                    0.0
                };
                let pre_idf = ((uni_score + phrase_boost) * 100.0)
                    .round()
                    .clamp(1.0, u16::MAX as f64) as u16;
                postings_by_tid[gtid as usize].push((global_doc, pre_idf));
            }
            for (&gtid, &ph) in &phr_hits_acc {
                let avg_pw = phr_wsum_acc[&gtid] / ph;
                let phrase_boost = avg_pw * (k1 + 1.0) * ph / (k1 + ph);
                let pre_idf = (phrase_boost * 100.0)
                    .round()
                    .clamp(1.0, u16::MAX as f64) as u16;
                postings_by_tid[gtid as usize].push((global_doc, pre_idf));
            }
        }
    }

    // Merge per-chunk surface lists in ascending chunk order -> strictly ascending
    // doc IDs across ALL fields with zero cross-field duplicates!
    let mut surfaces: FxHashMap<String, (String, Vec<u32>)> = FxHashMap::default();
    if collect_surfaces {
        for ch in chunks {
            for (surface, (folded, ids)) in ch.surfaces {
                let entry = surfaces
                    .entry(surface)
                    .or_insert_with(|| (folded, Vec::with_capacity(ids.len())));
                for doc in ids {
                    if entry.1.last() != Some(&doc) {
                        entry.1.push(doc);
                    }
                }
            }
        }
    } else {
        drop(chunks);
    }

    // Build final scored entries and apply IDF in parallel.
    let mut entries: Vec<Entry> = global_interner
        .strings
        .into_iter()
        .zip(postings_by_tid)
        .filter(|(_, p)| !p.is_empty())
        .collect();
    let mut count: usize = entries.iter().map(|(_, p)| p.len()).sum();

    entries.par_iter_mut().for_each(|(_, postings)| {
        let idf = ((n_docs as f64 + 1.0) / (postings.len() as f64 + 0.5)).ln();
        for (_, impact) in postings.iter_mut() {
            *impact = ((*impact as f64 * idf).round().clamp(1.0, u16::MAX as f64)) as u16;
        }
    });

    // Exact-spelling disambiguation lists (`word~surface`) and browser vocabulary.
    let mut variants: FxHashMap<String, Vec<String>> = FxHashMap::default();
    let mut vocabulary = crate::browser::Vocabulary::default();
    for (surface, (folded, _)) in &surfaces {
        if folded.is_ascii() && !folded.is_empty() && folded.len() <= 64 {
            if folded != surface {
                variants
                    .entry(folded.clone())
                    .or_default()
                    .push(surface.clone());
            }
            if compact {
                vocabulary.insert(folded.clone());
            }
        }
    }
    let mut exact_spelling = false;
    for (word, mut forms) in variants {
        if surfaces.contains_key(&word) {
            forms.push(word.clone());
        }
        if forms.len() < 2
            || ((bilingual || compact)
                && a.languages
                    .iter()
                    .any(|lang| a.tokenize(&word, lang, false).is_empty()))
        {
            continue;
        }
        exact_spelling = true;
        for surface in forms {
            if let Some((_, ids)) = surfaces.remove(&surface) {
                count += ids.len();
                entries.push((
                    format!("{word}~{surface}"),
                    ids.into_iter().map(|id| (id, 1u16)).collect(),
                ));
            }
        }
    }
    drop(surfaces);
    if exact_spelling {
        m["search"]["exactSpelling"] = json!(true);
    }

    // Sort by UTF-16 code units for `rfdir-v2` shard routing compatibility.
    entries.par_sort_unstable_by(|a, b| cmp16(&a.0, &b.0));

    // Build compact SymSpell `rftypo-v2` index over high-signal single-word
    // alphabetic terms (avoids quadratic delete blow-up from rare `df=1` noise
    // and numeric tokens on large corpora).
    let write_typo = || -> Result<Option<Value>> {
        const MAX_TYPO_TERMS: usize = 12_000;
        let min_df = if entries.len() > 5_000 { 2 } else { 1 };
        let mut typo_terms: Vec<(String, u32)> = entries
            .iter()
            .filter(|(t, p)| {
                p.len() >= min_df
                    && !t.contains('_')
                    && !t.contains('~')
                    && {
                        let mut len = 0usize;
                        let alpha = t.chars().all(|ch| {
                            len += 1;
                            ch.is_alphabetic()
                        });
                        alpha && (3..=20).contains(&len)
                    }
            })
            .map(|(t, p)| (t.clone(), p.len().min(u32::MAX as usize) as u32))
            .collect();
        if typo_terms.is_empty() {
            return Ok(None);
        }
        if typo_terms.len() > MAX_TYPO_TERMS {
            typo_terms.select_nth_unstable_by(MAX_TYPO_TERMS, |a, b| {
                b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0))
            });
            typo_terms.truncate(MAX_TYPO_TERMS);
        }
        typo_terms.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        let max_edits: u8 = if typo_terms.len() <= 8_000 { 2 } else { 1 };
        let raw = encode_typo_index_v2(&typo_terms, max_edits);
        let compressed = zstd_compress(&raw)?;
        let hash = xxh3_64(&compressed);
        let rel = format!("terms/typo.{hash:016x}.bin.zst");
        fs::create_dir_all(out.join("terms"))?;
        fs::write(out.join(&rel), compressed)?;
        Ok(Some(json!({
            "format": TYPO_INDEX_V2_FORMAT,
            "file": rel,
            "terms": typo_terms.len(),
            "max_edits": max_edits
        })))
    };

    let write_directory = || -> Result<Value> {
        // Group slices according to adaptive shard depth, then encode & compress
        // segments in parallel with Rayon before packing sequentially!
        let mut shard_slices: Vec<(String, &[Entry])> = Vec::new();
        collect_shards(&entries, c.base_shard_depth, c, &mut shard_slices);

        let compressed_segments: Vec<(String, Vec<u8>, usize)> = shard_slices
            .par_iter()
            .map(|(key, group)| -> Result<(String, Vec<u8>, usize)> {
                let raw = encode_segment_v7(group)?;
                let compressed = zstd_compress(&raw)?;
                Ok((key.clone(), compressed, raw.len()))
            })
            .collect::<Result<_>>()?;

        let mut archive = Archive::new(out.join("terms/packs"), c.pack_bytes)?;
        let mut keys: Vec<(String, Member)> = Vec::with_capacity(compressed_segments.len());
        for (key, comp, raw_len) in compressed_segments {
            keys.push((key, archive.insert_compressed(comp, raw_len)?));
        }
        directory(out, "terms", keys, archive.finish()?)
    };

    let (dir_meta, typo_meta) = if compact && count <= 10_000_000 && entries.len() <= 500_000 {
        let mut typo_res = Ok(None);
        let dir_res = std::thread::scope(|scope| -> Result<Value> {
            let native = scope.spawn(write_directory);
            let typo = scope.spawn(write_typo);
            crate::browser::write(out, a, vocabulary, &entries, m)?;
            typo_res = typo.join().expect("typo writer panicked");
            native.join().expect("term writer panicked")
        })?;
        (dir_res, typo_res?)
    } else {
        let mut typo_res = Ok(None);
        let dir_res = std::thread::scope(|scope| -> Result<Value> {
            let typo = scope.spawn(write_typo);
            let d = write_directory()?;
            typo_res = typo.join().expect("typo writer panicked");
            Ok(d)
        })?;
        (dir_res, typo_res?)
    };

    m["directory"] = dir_meta;
    if let Some(typo) = typo_meta {
        m["search"]["typo"] = typo;
    }
    m["fields"] = json!(fields_meta);
    m["field_stats"] = json!({"total": n_docs, "field_totals": totals_json});
    m["stats"] = json!({
        "terms": entries.len(),
        "postings": count,
        "base_shard_depth": c.base_shard_depth,
        "max_shard_depth": c.max_shard_depth,
        "posting_segment_storage": "range-pack-v1",
        "posting_segment_format": POSTING_SEGMENT_V7_FORMAT
    });
    Ok(())
}

fn collect_shards<'a>(
    entries: &'a [Entry],
    depth: usize,
    c: &Config,
    out: &mut Vec<(String, &'a [Entry])>,
) {
    for group in entries.chunk_by(|a, b| shard_key(&a.0, depth) == shard_key(&b.0, depth)) {
        if depth < c.max_shard_depth
            && group.len() > 1
            && group.iter().map(|e| e.1.len()).sum::<usize>() > c.target_shard_postings
        {
            collect_shards(group, depth + 1, c, out);
        } else {
            out.push((shard_key(&group[0].0, depth), group));
        }
    }
}

fn encode_segment_v7(group: &[Entry]) -> Result<Vec<u8>> {
    let inputs: Vec<PostingTermV7Input> = group
        .iter()
        .map(|(term, postings)| {
            let mut docs = Vec::with_capacity(postings.len());
            let mut impacts = Vec::with_capacity(postings.len());
            for &(d, imp) in postings {
                docs.push(d);
                impacts.push(imp);
            }
            PostingTermV7Input {
                term: term.clone(),
                df: postings.len() as u32,
                docs,
                impacts,
                block_filters: Vec::new(),
            }
        })
        .collect();
    encode_posting_segment_v7(inputs, &[]).map_err(|e| anyhow::anyhow!("{e}"))
}
