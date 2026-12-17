use crate::{
    path,
    storage::{directory, ints, string, Archive},
    string_value, Config,
};
use anyhow::Result;
use rangefind::{
    analysis::Analyzer,
    codec::binary::POSTING_SEGMENT_MAGIC,
    util::jsstr::{cmp16, shard_key},
};
use serde_json::{json, Value};
use std::{collections::HashMap, path::Path};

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
        let mut sample = String::new();
        for f in &c.fields {
            sample.extend(string_value(path(row, &f.path, &f.name)).chars().take(800));
            sample.push(' ');
            if sample.len() >= 1600 {
                break;
            }
        }
        return analyzer.detect_language(&sample);
    }
    analyzer.primary.clone()
}

type Posting = (usize, usize);
type Entry = (String, Vec<Posting>);
pub fn index(rows: &[Value], c: &Config, a: &Analyzer, out: &Path, m: &mut Value) -> Result<()> {
    let langs: Vec<_> = rows.iter().map(|r| language(r, c, a)).collect();
    let bilingual = c.analysis == json!({});
    if bilingual {
        m["search"]["languageFallback"] = json!(true);
    }
    let compact = c.browser_text && bilingual && c.vectors.is_empty() && rows.len() <= 50000;
    let mut surfaces = HashMap::<String, Vec<usize>>::new();
    let mut scores = vec![HashMap::<String, f64>::new(); rows.len()];
    let mut fields = Vec::new();
    let mut totals = json!({});
    for f in &c.fields {
        let field_path = if f.path.is_empty() { &f.name } else { &f.path };
        fields.push(
            json!({"name":f.name,"path":field_path,"weight":f.weight,"b":f.b,"phrase":f.phrase}),
        );
        // Keep independent phrase runs for array items.
        let mut tokens = Vec::with_capacity(rows.len());
        let mut total = 0;
        for (doc, (row, lang)) in rows.iter().zip(&langs).enumerate() {
            let value = path(row, field_path, "");
            let items = value
                .as_array()
                .map_or(std::slice::from_ref(value), Vec::as_slice);
            let mut budget = f.index_chars.unwrap_or(c.body_index_chars);
            if budget == 0 {
                budget = usize::MAX;
            }
            let mut runs = Vec::new();
            let mut length = 0;
            for item in items {
                if budget == 0 {
                    break;
                }
                let text = string_value(item);
                let text = if text.len() > budget {
                    text.chars().take(budget).collect()
                } else {
                    text
                };
                budget = budget.saturating_sub(text.chars().count() + 1);
                if bilingual && rows.len() <= 50000 && f.weight > 0. {
                    let surface = if text.is_ascii() {
                        text.to_ascii_lowercase()
                    } else {
                        rangefind::util::fold::fold_multi(&text, false)
                    };
                    for token in rangefind::analysis::word_matches(&surface) {
                        if let Some(ids) = surfaces.get_mut(token.word) {
                            if ids.last() != Some(&doc) {
                                ids.push(doc);
                            }
                        } else if token.word.len() <= 256 {
                            surfaces.insert(token.word.to_owned(), vec![doc]);
                        }
                    }
                }
                let terms = a.tokenize(&text, lang, false);
                length += terms.len();
                runs.push(terms);
            }
            total += length;
            tokens.push((runs, length));
        }
        totals[&f.name] = json!(total);
        let average = (total as f64 / rows.len() as f64).max(1.);
        for (score, (runs, length)) in scores.iter_mut().zip(tokens) {
            let weight = f.weight / (1. - f.b + f.b * length as f64 / average).max(0.2);
            for run in runs {
                if f.phrase && f.phrase_weight > 0. {
                    for n in [2, 3] {
                        for group in run.windows(n) {
                            *score.entry(group.join("_")).or_default() += f.phrase_weight;
                        }
                    }
                }
                if weight > 0. {
                    for term in run {
                        *score.entry(term).or_default() += weight;
                    }
                }
            }
        }
    }
    let mut by_term = HashMap::<String, Vec<Posting>>::new();
    let mut count = 0;
    for (doc, terms) in scores.into_iter().enumerate() {
        for (term, tf) in terms {
            let score = (c.bm25f_k1 + 1.) * tf / (c.bm25f_k1 + tf);
            by_term
                .entry(term)
                .or_default()
                .push((doc, (score * 1000.).round().max(1.) as usize));
            count += 1;
        }
    }
    let mut entries = by_term.into_iter().collect::<Vec<_>>();
    for (_, postings) in &mut entries {
        let idf = ((rows.len() as f64 + 1.) / (postings.len() as f64 + 0.5)).ln();
        for (_, impact) in postings {
            *impact = (*impact as f64 * idf / 10.).round().max(1.) as usize;
        }
    }
    // One point for exact spelling, never a required match. Only ambiguous
    // spellings need storage. Keep the additional lists out of BM25 statistics.
    let mut variants = HashMap::<String, Vec<String>>::new();
    let mut vocabulary = crate::browser::Vocabulary::new();
    for surface in surfaces.keys() {
        let word = a.fold(surface);
        if word.is_ascii() && !word.is_empty() && word.len() <= 64 {
            if word != *surface {
                variants
                    .entry(word.clone())
                    .or_default()
                    .push(surface.clone());
            }
            if compact {
                vocabulary.insert(word);
            }
        }
    }
    for (word, mut forms) in variants {
        if surfaces.contains_key(&word) {
            forms.push(word.clone());
        }
        if forms.len() < 2
            || ["en", "fr"]
                .iter()
                .any(|lang| a.tokenize(&word, lang, false).is_empty())
        {
            continue;
        }
        m["search"]["exactSpelling"] = json!(true);
        for surface in forms {
            let mut ids = surfaces.remove(&surface).unwrap();
            ids.sort_unstable();
            ids.dedup();
            count += ids.len();
            entries.push((
                format!("{word}~{surface}"),
                ids.into_iter().map(|id| (id, 1)).collect(),
            ));
        }
    }
    drop(surfaces);
    entries.sort_unstable_by(|a, b| cmp16(&a.0, &b.0));
    // Both encodings share immutable scored postings. Compress the native
    // ranges concurrently with the browser buckets, preserving bucket order.
    let write_directory = || -> Result<Value> {
        let mut archive = Archive::new(out.join("terms/packs"), c.pack_bytes)?;
        let mut keys = Vec::new();
        split(&entries, c.base_shard_depth, c, &mut archive, &mut keys)?;
        directory(out, "terms", keys, archive.finish()?)
    };
    m["directory"] = if compact && count <= 2_000_000 && entries.len() <= 250_000 {
        std::thread::scope(|scope| -> Result<Value> {
            let native = scope.spawn(write_directory);
            crate::browser::write(out, a, vocabulary, &entries, m)?;
            native.join().expect("term writer panicked")
        })?
    } else {
        write_directory()?
    };
    m["fields"] = json!(fields);
    m["field_stats"] = json!({"total":rows.len(),"field_totals":totals});
    m["stats"] = json!({"terms":entries.len(),"postings":count,"base_shard_depth":c.base_shard_depth,
        "max_shard_depth":c.max_shard_depth,"posting_segment_storage":"range-pack-v1","posting_segment_format":"rfsegpost-v6"});
    Ok(())
}

fn split(
    entries: &[Entry],
    depth: usize,
    c: &Config,
    archive: &mut Archive,
    keys: &mut Vec<(String, crate::storage::Member)>,
) -> Result<()> {
    for group in entries.chunk_by(|a, b| shard_key(&a.0, depth) == shard_key(&b.0, depth)) {
        if depth < c.max_shard_depth
            && group.len() > 1
            && group.iter().map(|e| e.1.len()).sum::<usize>() > c.target_shard_postings
        {
            split(group, depth + 1, c, archive, keys)?;
        } else {
            keys.push((
                shard_key(&group[0].0, depth),
                archive.insert(&segment(group))?,
            ));
        }
    }
    Ok(())
}

// RFPS v6 with inline doc-id ordered pair-varint blocks. Block offsets are
// relative to the term, and each term offset is relative to the data area.
fn segment(group: &[Entry]) -> Vec<u8> {
    const BLOCK: usize = 128;
    let mut header = POSTING_SEGMENT_MAGIC.to_vec();
    ints(&mut header, &[6, group.len()]);
    let mut data = Vec::new();
    for (term, postings) in group {
        let base = data.len();
        let mut blocks = Vec::new();
        for rows in postings.chunks(BLOCK) {
            let &(best, max) = rows
                .iter()
                .max_by_key(|&&(doc, score)| (score, std::cmp::Reverse(doc)))
                .unwrap();
            ints(
                &mut blocks,
                &[
                    data.len() - base,
                    rows.len(),
                    max,
                    best,
                    rows[0].0,
                    rows[rows.len() - 1].0,
                    0,
                    0,
                ],
            );
            for &(doc, score) in rows {
                ints(&mut data, &[doc, score]);
            }
        }
        string(&mut header, term);
        let df = postings.len();
        ints(
            &mut header,
            &[
                df,
                df,
                base,
                data.len() - base,
                BLOCK,
                df.div_ceil(BLOCK),
                0,
            ],
        );
        header.extend(blocks);
        ints(&mut header, &[0, 0, 0]); // no superblocks, range bounds or impact tiers
    }
    header.extend(data);
    header
}
