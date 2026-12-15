//! Title-prefix autocomplete. Keep duplicate titles together and provide
//! the reader up to three document ids for optional result hydration.
use crate::{
    storage::{directory, gzip, ints, number, string, Archive},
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
        object_store::sha256_hex,
    },
    util::jsstr::{cmp16, shard_key},
};
use serde_json::{json, Value};
use std::{collections::HashMap, fs, path::Path};

pub fn index(docs: &[Value], c: &Config, out: &Path, m: &mut Value) -> Result<()> {
    let mut entries = HashMap::<String, Vec<usize>>::new();
    for (index, doc) in docs.iter().enumerate() {
        let text = doc["title"].as_str().unwrap_or_default().trim();
        let key = suggest_key(text);
        if key.is_empty() {
            continue;
        }
        entries
            .entry(format!(
                "{AUTOCOMPLETE_PREFIX}{key}{AUTOCOMPLETE_SEPARATOR}{text}"
            ))
            .or_default()
            .push(index);
    }
    if entries.is_empty() {
        return Ok(());
    }
    let mut entries = entries.into_iter().collect::<Vec<_>>();
    entries.sort_unstable_by(|a, b| cmp16(&a.0, &b.0));
    let mut archive = Archive::new(out.join("authority/packs"), c.pack_bytes)?;
    let mut summaries = Vec::new();
    let mut keys = Vec::new();
    for group in entries.chunk_by(|a, b| shard_key(&a.0, 3) == shard_key(&b.0, 3)) {
        let mut bytes = AUTHORITY_SHARD_MAGIC.to_vec();
        ints(&mut bytes, &[4, group.len()]);
        let mut max_rank = 0;
        for (key, docs) in group {
            number(&mut bytes, 0);
            string(&mut bytes, key);
            let count = docs.len();
            max_rank = max_rank.max(2 * count + 1);
            ints(
                &mut bytes,
                &[count, count, count.min(DEFAULT_AUTOCOMPLETE_DOC_ROWS)],
            );
            for &doc in docs.iter().take(DEFAULT_AUTOCOMPLETE_DOC_ROWS) {
                ints(&mut bytes, &[doc, 1]);
            }
        }
        let prefix = shard_key(&group[0].0, 3);
        number(&mut summaries, 0);
        string(&mut summaries, &prefix);
        ints(&mut summaries, &[max_rank, group.len()]);
        keys.push((prefix, archive.insert(&bytes)?));
    }
    let mut root = AUTHORITY_LEXICON_MAGIC.to_vec();
    ints(&mut root, &[1, 1, keys.len()]);
    root.extend(summaries);
    number(&mut root, 0);
    let compressed = gzip(&root)?;
    let file = format!(
        "authority/lexicon.{}.bin.gz",
        &sha256_hex(&compressed)[..24]
    );
    fs::write(out.join(&file), compressed)?;
    let dir = directory(out, "authority", keys, archive.finish()?)?;
    m["authority"] = json!({"format":AUTHORITY_FORMAT,"base_shard_depth":3,"max_shard_depth":3,"packs":dir["pack_table"],"directory":dir,
        "autocomplete":{"format":AUTHORITY_LEXICON_FORMAT,"directory":{"file":file},"weighted":true}});
    Ok(())
}
