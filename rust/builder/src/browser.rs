//! Small static sites can run plain text queries before loading the full Wasm
//! runtime. Reuse the scored postings and analyzer from this build, never a
//! separate title index. Old readers simply ignore the optional manifest key.
use crate::storage::gzip;
use anyhow::Result;
use rangefind::{analysis::Analyzer, codec::object_store::sha256_hex};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};

pub type Vocabulary = BTreeSet<String>;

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
    let count = (entries.len() / 160).clamp(1, 512);
    let mut parts = vec![BTreeMap::new(); count];
    for word in words {
        let forms =
            ["en", "fr"].map(|lang| analyzer.tokenize(&word, lang, false).into_iter().next());
        parts[bucket(&word, count)].insert(format!("w{word}"), json!(forms));
    }
    for (term, postings) in entries {
        if term.is_ascii() {
            parts[bucket(term, count)].insert(format!("p{term}"), json!(postings));
        }
    }
    let dir = out.join("browser");
    fs::create_dir_all(&dir)?;
    let mut hashes = Vec::new();
    for part in parts {
        let bytes = gzip(&serde_json::to_vec(&part)?)?;
        let hash = sha256_hex(&bytes);
        fs::write(dir.join(format!("{hash}.bin")), bytes)?;
        hashes.push(hash);
    }
    let stopwords = ["en", "fr"].map(|lang| {
        rangefind::analysis::stopwords::RAW_STOPWORDS
            .iter()
            .filter(|(code, _)| *code == lang)
            .flat_map(|(_, words)| words.iter().map(|word| analyzer.fold(word)))
            .collect::<Vec<_>>()
    });
    manifest["browserText"] = json!({"version": 1, "hashes": hashes, "stopwords": stopwords});
    Ok(())
}
