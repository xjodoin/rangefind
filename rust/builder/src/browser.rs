//! Small static sites can run plain text queries before loading the full Wasm
//! runtime. Reuse the scored postings and analyzer from this build, never a
//! separate title index. Old readers simply ignore the optional manifest key.
use crate::storage::gzip;
use anyhow::Result;
use base64::{engine::general_purpose::STANDARD, Engine};
use rangefind::{analysis::Analyzer, util::bytes::hex};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    path::Path,
};

pub type Vocabulary = HashSet<String>;

// FNV-1a over ASCII. The browser checks the full key after routing.
fn bucket(key: &str, count: usize) -> usize {
    let hash = key
        .bytes()
        .fold(2166136261u32, |h, b| (h ^ b as u32).wrapping_mul(16777619));
    (hash as usize) % count
}

pub fn write(
    out: &Path,
    analyzer: &Analyzer,
    words: Vocabulary,
    entries: &[(String, Vec<(usize, usize)>)],
    manifest: &mut Value,
) -> Result<()> {
    let count = (entries.len() / 115).clamp(1, 512);
    let mut groups = vec![(Vec::new(), Vec::new()); count];
    for word in words {
        groups[bucket(&word, count)].0.push(word);
    }
    for (term, postings) in entries {
        // Co-locate every phrase with its longest component (last on
        // ties). The reader already needs that bucket for the unigram.
        let route = term
            .split_once('~')
            .map(|(word, _)| word)
            .unwrap_or_else(|| term.split('_').max_by_key(|word| word.len()).unwrap());
        if route.is_ascii() {
            groups[bucket(route, count)].1.push((term, postings));
        }
    }
    let dir = out.join("browser");
    fs::create_dir_all(&dir)?;
    // Work on disjoint bucket ranges and collect in routing order. Sorted
    // keys keep the compressed bytes deterministic across worker counts.
    let workers = std::thread::available_parallelism().map_or(1, |n| n.get().min(4));
    let hashes = std::thread::scope(|scope| -> Result<Vec<String>> {
        let mut jobs = Vec::new();
        for slice in groups.chunks(count.div_ceil(workers)) {
            let dir = &dir;
            jobs.push(scope.spawn(move || -> Result<Vec<String>> {
                let mut hashes = Vec::with_capacity(slice.len());
                for (words, lists) in slice {
                    let mut part = BTreeMap::new();
                    for word in words {
                        let forms = ["en", "fr"]
                            .map(|lang| analyzer.tokenize(word, lang, false).into_iter().next());
                        part.insert(format!("w{word}"), json!(forms));
                    }
                    for &(term, postings) in lists {
                        let mut flat = Vec::with_capacity(postings.len() * 2);
                        let mut prev = 0;
                        for &(id, impact) in postings {
                            flat.extend([id - prev, impact]);
                            prev = id;
                        }
                        part.insert(format!("p{term}"), json!(flat));
                    }
                    let bytes = gzip(&serde_json::to_vec(&part)?)?;
                    let digest = Sha256::digest(&bytes);
                    fs::write(dir.join(format!("{}.bin", hex(&digest))), bytes)?;
                    hashes.push(STANDARD.encode(digest));
                }
                Ok(hashes)
            }));
        }
        let mut hashes = Vec::with_capacity(count);
        for job in jobs {
            hashes.extend(job.join().expect("browser writer panicked")?);
        }
        Ok(hashes)
    })?;
    let stopwords = ["en", "fr"].map(|lang| {
        rangefind::analysis::stopwords::RAW_STOPWORDS
            .iter()
            .filter(|(code, _)| *code == lang)
            .flat_map(|(_, words)| words.iter().map(|word| analyzer.fold(word)))
            .collect::<Vec<_>>()
    });
    manifest["browserText"] = json!({"version": 2, "hashes": hashes, "stopwords": stopwords});
    Ok(())
}
