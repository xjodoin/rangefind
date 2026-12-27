//! Port of `src/integrations/osm/category_lexicon.js`: the category gate the
//! OSM planner consults before treating a token as a locality.
//!
//! The lexicon is a folded-surface → `{type, query}` map in insertion order,
//! exactly like the JS `Map`. On top of it the Rust version keeps a hash
//! index (exact lookups) and a bucket of single-word keys per UTF-16 length,
//! so the one-edit fuzzy gate scans only keys of length n-1..n+1 instead of
//! the whole lexicon. Results are identical: the fuzzy match set does not
//! depend on scan order, and the winner is chosen by a total order.

mod data;

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};

use serde_json::{json, Map, Value};
use unicode_normalization::UnicodeNormalization;
use unicode_properties::{GeneralCategory, GeneralCategoryGroup, UnicodeGeneralCategory};

pub use data::{CATEGORY_EXCLUDED_TYPES, OSM_CANONICAL_TYPES, OSM_TYPE_ALIASES};

use crate::osm::constraints::js::js_string;
use crate::typo::{is_letter, is_number};
use crate::util::jsstr::{cmp16, len16};
use crate::util::json::{num, to_number, truthy};

/// `OSM_CATEGORY_LEXICON_VERSION`.
pub const OSM_CATEGORY_LEXICON_VERSION: u32 = 1;

/// `CATEGORY_EXCLUDED_TYPES.has(type)`.
pub fn is_category_excluded_type(type_: &str) -> bool {
    CATEGORY_EXCLUDED_TYPES.contains(&type_)
}

/// `OSM_TYPE_ALIASES[type]`.
pub fn osm_type_aliases(type_: &str) -> Option<&'static [&'static str]> {
    OSM_TYPE_ALIASES.iter().find(|(key, _)| *key == type_).map(|(_, aliases)| *aliases)
}

/// One lexicon value: the OSM type a surface gates to and its searchable
/// text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CategoryEntry {
    pub type_: String,
    pub query: String,
}

/// The intent `lookupCategory` / `lookupCategoryFuzzy` return. The two
/// `corrected_*` fields are only set by the fuzzy lookup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CategoryMatch {
    pub type_: String,
    pub query: String,
    pub label: String,
    pub corrected_from: Option<String>,
    pub corrected_to: Option<String>,
}

impl CategoryMatch {
    /// The JS object shape (`{type, query, label[, correctedFrom, correctedTo]}`).
    pub fn to_json(&self) -> Value {
        let mut out = Map::new();
        out.insert("type".into(), Value::String(self.type_.clone()));
        out.insert("query".into(), Value::String(self.query.clone()));
        out.insert("label".into(), Value::String(self.label.clone()));
        if let Some(from) = &self.corrected_from {
            out.insert("correctedFrom".into(), Value::String(from.clone()));
        }
        if let Some(to) = &self.corrected_to {
            out.insert("correctedTo".into(), Value::String(to.clone()));
        }
        Value::Object(out)
    }
}

/// The folded alias → entry map (`Map` in JS), insertion ordered.
#[derive(Clone, Debug, Default)]
pub struct CategoryLexicon {
    entries: Vec<(String, CategoryEntry)>,
    index: HashMap<String, usize>,
    /// Single-word keys bucketed by UTF-8 byte length, entry indexes ascending.
    by_byte_len: HashMap<usize, Vec<usize>>,
}

impl CategoryLexicon {
    pub fn new() -> Self {
        Self::default()
    }

    /// `lexicon.get(key)`.
    pub fn get(&self, key: &str) -> Option<&CategoryEntry> {
        self.index.get(key).map(|&slot| &self.entries[slot].1)
    }

    /// `lexicon.has(key)`.
    pub fn contains_key(&self, key: &str) -> bool {
        self.index.contains_key(key)
    }

    /// `lexicon.size`.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Entries in insertion order (`for (const [key, entry] of lexicon)`).
    pub fn iter(&self) -> impl Iterator<Item = (&str, &CategoryEntry)> {
        self.entries.iter().map(|(key, entry)| (key.as_str(), entry))
    }

    /// `lexicon.set(key, entry)` when the key is new; an existing key keeps
    /// its value (the only way the JS builder writes).
    fn insert_new(&mut self, key: String, entry: CategoryEntry) {
        if self.index.contains_key(&key) {
            return;
        }
        let slot = self.entries.len();
        if !key.contains(' ') {
            self.by_byte_len.entry(key.len()).or_default().push(slot);
        }
        self.index.insert(key.clone(), slot);
        self.entries.push((key, entry));
    }
}

/// Marks that carry phonetic/semantic meaning and MUST NOT be stripped:
/// Japanese dakuten/handakuten and Indic/Thai/Lao/Khmer/Tibetan/Myanmar vowel
/// and spacing marks.
fn is_preserved_mark(c: char) -> bool {
    if matches!(c, '\u{3099}' | '\u{309a}') {
        return true;
    }
    if c.general_category() == GeneralCategory::SpacingMark {
        return true;
    }
    matches!(
        c as u32,
        0x0900..=0x0dff // Devanagari, Bengali, Gurmukhi, Gujarati, Oriya, Tamil, Telugu, Kannada, Malayalam, Sinhala
        | 0x0e00..=0x0eff // Thai, Lao
        | 0x0f00..=0x0fff // Tibetan
        | 0x1000..=0x109f // Myanmar
        | 0x1780..=0x17ff // Khmer
    )
}

fn is_strippable_mark(c: char) -> bool {
    c.general_category_group() == GeneralCategoryGroup::Mark && !is_preserved_mark(c)
}

/// Multilingual text folding: NFKD, strip Latin/European combining diacritics
/// while preserving `ß/œ/æ/ø/đ/ł/ı/ς/ٱ/ى`, Japanese dakuten/handakuten
/// (`\u{3099}`/`\u{309a}`), and Indic/SEA vowel signs, NFC-recompose,
/// lowercase, and collapse non-letter/number/mark runs to single spaces.
pub fn fold(value: &str) -> String {
    let recomposed: String = value.nfkd().filter(|&c| !is_strippable_mark(c)).nfc().collect();
    let lowered = recomposed.to_lowercase();
    let mut out = String::with_capacity(lowered.len());
    let mut gap = false;
    for c in lowered.chars() {
        if is_letter(c) || is_number(c) || is_preserved_mark(c) {
            if gap {
                out.push(' ');
                gap = false;
            }
            out.push(c);
        } else if !out.is_empty() {
            gap = true;
        }
    }
    out
}

/// `typeQueryText(type)`: `_`/`;` runs become spaces ("fast_food" →
/// "fast food").
pub fn type_query_text(type_: &str) -> String {
    let mut out = String::with_capacity(type_.len());
    let mut in_run = false;
    for c in type_.chars() {
        if c == '_' || c == ';' {
            if !in_run {
                out.push(' ');
                in_run = true;
            }
        } else {
            out.push(c);
            in_run = false;
        }
    }
    crate::osm::constraints::js::js_trim(&out).to_string()
}

/// Unicode-aware title casing: uppercase the first letter of each word
/// ("café" → "Café", never "CafÉ").
fn labelize(folded: &str) -> String {
    let mut out = String::with_capacity(folded.len());
    let mut at_word_start = true;
    for c in folded.chars() {
        let word = is_letter(c) || is_number(c) || is_preserved_mark(c);
        if is_letter(c) && at_word_start {
            out.extend(c.to_uppercase());
            at_word_start = false;
        } else {
            out.push(c);
            at_word_start = !word;
        }
    }
    out
}

fn add_entry(lexicon: &mut CategoryLexicon, key: &str, type_: &str) {
    let folded = fold(key);
    if folded.is_empty() || lexicon.contains_key(&folded) {
        return;
    }
    lexicon.insert_new(folded, CategoryEntry { type_: type_.to_string(), query: type_query_text(type_) });
}

fn gateable_type(type_: &str) -> bool {
    if is_category_excluded_type(type_) {
        return false;
    }
    let folded = fold(&type_query_text(type_));
    !folded.is_empty() && len16(&folded) <= 32 && folded.split(' ').count() <= 3 && folded.chars().any(is_letter)
}

/// `String(value || "")`.
fn string_or_empty(value: &Value) -> String {
    if truthy(value) {
        js_string(value)
    } else {
        String::new()
    }
}

/// `String(item?.value ?? item ?? "")` for a facet dictionary row.
fn row_value(item: &Value) -> String {
    match item.get("value") {
        Some(value) if !value.is_null() => js_string(value),
        _ => {
            if item.is_null() {
                String::new()
            } else {
                js_string(item)
            }
        }
    }
}

/// `buildCategoryLexicon(typeValues)`. Accepts `null` (bundled vocabulary),
/// a type facet dictionary (array of strings or `{value}` rows), or an
/// embedded artifact `{ types: [...], aliases: { folded: type } }`.
pub fn build_category_lexicon(type_values: &Value) -> CategoryLexicon {
    let mut lexicon = CategoryLexicon::new();
    if let Some(types) = type_values.as_object().and_then(|map| map.get("types")).and_then(Value::as_array) {
        if let Some(aliases) = type_values.get("aliases").filter(|value| truthy(value)).and_then(Value::as_object) {
            for (alias, type_) in aliases {
                add_entry(&mut lexicon, alias, &string_or_empty(type_));
            }
        }
        // `new Set(typeValues.types)`: only string members can equal an
        // alias-table key.
        let present: HashSet<&str> = types.iter().filter_map(Value::as_str).collect();
        for (type_, aliases) in OSM_TYPE_ALIASES {
            if !present.contains(type_) {
                continue;
            }
            for alias in aliases.iter() {
                add_entry(&mut lexicon, alias, type_);
            }
        }
        for type_ in types {
            let text = string_or_empty(type_);
            add_entry(&mut lexicon, &type_query_text(&text), &text);
        }
        return lexicon;
    }
    let types: Vec<String> = match type_values.as_array() {
        Some(items) if !items.is_empty() => items.iter().map(row_value).filter(|value| gateable_type(value)).collect(),
        _ => OSM_CANONICAL_TYPES.iter().map(|value| value.to_string()).collect(),
    };
    let present: HashSet<&str> = types.iter().map(String::as_str).collect();
    for (type_, aliases) in OSM_TYPE_ALIASES {
        if !present.contains(type_) {
            continue;
        }
        for alias in aliases.iter() {
            add_entry(&mut lexicon, alias, type_);
        }
    }
    for type_ in &types {
        add_entry(&mut lexicon, &type_query_text(type_), type_);
    }
    lexicon
}

/// `buildCategoryLexiconArtifact(typeValues, { minCount })` (build side; the
/// artifact a sharded root manifest embeds). `min_count` defaults to 250.
pub fn build_category_lexicon_artifact(type_values: &Value, min_count: Option<f64>) -> Value {
    let min_count = min_count.unwrap_or(250.0);
    let curated: HashSet<&str> =
        OSM_CANONICAL_TYPES.iter().copied().chain(OSM_TYPE_ALIASES.iter().map(|(key, _)| *key)).collect();
    let empty = Vec::new();
    let items = type_values.as_array().unwrap_or(&empty);
    let types: Vec<String> = items
        .iter()
        .filter_map(|item| {
            let value = row_value(item);
            let n = match item.get("n") {
                Some(n) if truthy(n) => to_number(n),
                _ => 0.0,
            };
            (!value.is_empty() && gateable_type(&value) && (curated.contains(value.as_str()) || n >= min_count))
                .then_some(value)
        })
        .collect();
    let present: HashSet<&str> = types.iter().map(String::as_str).collect();
    let mut aliases = Map::new();
    for (type_, list) in OSM_TYPE_ALIASES {
        if !present.contains(type_) {
            continue;
        }
        for alias in list.iter() {
            let folded = fold(alias);
            if !folded.is_empty() && !aliases.contains_key(&folded) {
                aliases.insert(folded, Value::String(type_.to_string()));
            }
        }
    }
    json!({
        "version": num(OSM_CATEGORY_LEXICON_VERSION as f64),
        "facet": "type",
        "types": types,
        "aliases": aliases
    })
}

/// Singular candidates for a folded surface: exact form, English `-ies → -y`,
/// French `-eaux → -eau` / `-aux → -al`, then regular `-es`/`-s`/`-x` strips.
fn lookup_keys(folded: &str) -> Vec<String> {
    let mut keys = vec![folded.to_string()];
    if folded.len() > 3 {
        if let Some(stem) = folded.strip_suffix("ies") {
            keys.push(format!("{stem}y"));
        }
    }
    if folded.len() > 4 {
        if let Some(stem) = folded.strip_suffix("eaux") {
            keys.push(format!("{stem}eau"));
        }
    }
    if folded.len() > 3 {
        if let Some(stem) = folded.strip_suffix("aux") {
            keys.push(format!("{stem}al"));
        }
    }
    if let Some(stem) = folded.strip_suffix("es") {
        if !stem.is_empty() {
            keys.push(stem.to_string());
        }
    }
    if folded.len() > 1 && (folded.ends_with('s') || folded.ends_with('x')) {
        keys.push(folded[..folded.len() - 1].to_string());
    }
    keys
}

/// `lookupCategory(lexicon, surface)`.
pub fn lookup_category(lexicon: &CategoryLexicon, surface: &str) -> Option<CategoryMatch> {
    let folded = fold(surface);
    if folded.is_empty() {
        return None;
    }
    for key in lookup_keys(&folded) {
        if let Some(entry) = lexicon.get(&key) {
            return Some(CategoryMatch {
                type_: entry.type_.clone(),
                query: entry.query.clone(),
                label: labelize(&folded),
                corrected_from: None,
                corrected_to: None,
            });
        }
    }
    None
}

/// Bounded Damerau-Levenshtein (optimal string alignment) over UTF-8 bytes.
/// Returns `Some(dist)` when `dist <= max_dist`, else `None`.
fn byte_edit_distance_bounded(a: &[u8], b: &[u8], max_dist: usize) -> Option<usize> {
    if a == b {
        return Some(0);
    }
    let m = a.len();
    let n = b.len();
    if m.abs_diff(n) > max_dist {
        return None;
    }
    if max_dist == 1 {
        if m == n {
            let mut diffs = [0usize; 2];
            let mut count = 0;
            for i in 0..m {
                if a[i] != b[i] {
                    if count == 2 {
                        return None;
                    }
                    diffs[count] = i;
                    count += 1;
                }
            }
            if count == 1 {
                return Some(1);
            }
            return (count == 2 && diffs[1] == diffs[0] + 1 && a[diffs[0]] == b[diffs[1]] && a[diffs[1]] == b[diffs[0]]).then_some(1);
        }
        let (shorter, longer) = if m < n { (a, b) } else { (b, a) };
        let (mut si, mut li, mut edits) = (0, 0, 0);
        while si < shorter.len() && li < longer.len() {
            if shorter[si] == longer[li] {
                si += 1;
                li += 1;
            } else {
                edits += 1;
                if edits > 1 {
                    return None;
                }
                li += 1;
            }
        }
        return Some(1);
    }
    // General OSA DP for max_dist >= 2 over stack/small Vec rows.
    const MAX_STACK: usize = 65;
    if n < MAX_STACK {
        let mut prev2 = [0u8; MAX_STACK];
        let mut prev = [0u8; MAX_STACK];
        let mut curr = [0u8; MAX_STACK];
        let inf = (max_dist + 1) as u8;
        for j in 0..=n {
            prev[j] = j.min(max_dist + 1) as u8;
        }
        for i in 1..=m {
            curr[0] = i.min(max_dist + 1) as u8;
            let lo = i.saturating_sub(max_dist).max(1);
            let hi = (i + max_dist).min(n);
            if lo > 1 {
                curr[lo - 1] = inf;
            }
            let mut row_min = curr[0];
            for j in lo..=hi {
                let cost = u8::from(a[i - 1] != b[j - 1]);
                let del = prev[j].saturating_add(1);
                let ins = curr[j - 1].saturating_add(1);
                let sub = prev[j - 1].saturating_add(cost);
                let mut d = del.min(ins).min(sub);
                if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                    d = d.min(prev2[j - 2].saturating_add(1));
                }
                curr[j] = d.min(inf);
                if curr[j] < row_min {
                    row_min = curr[j];
                }
            }
            if hi < n {
                curr[hi + 1] = inf;
            }
            if row_min as usize > max_dist {
                return None;
            }
            prev2[..=n].copy_from_slice(&prev[..=n]);
            prev[..=n].copy_from_slice(&curr[..=n]);
        }
        let d = prev[n] as usize;
        return (d <= max_dist).then_some(d);
    }
    let inf = max_dist + 1;
    let mut prev2 = vec![inf; n + 1];
    let mut prev: Vec<usize> = (0..=n).map(|j| j.min(inf)).collect();
    let mut curr = vec![inf; n + 1];
    for i in 1..=m {
        curr[0] = i.min(inf);
        let lo = i.saturating_sub(max_dist).max(1);
        let hi = (i + max_dist).min(n);
        if lo > 1 {
            curr[lo - 1] = inf;
        }
        let mut row_min = curr[0];
        for j in lo..=hi {
            let cost = usize::from(a[i - 1] != b[j - 1]);
            let mut d = (prev[j] + 1).min(curr[j - 1] + 1).min(prev[j - 1] + cost);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                d = d.min(prev2[j - 2] + 1);
            }
            curr[j] = d.min(inf);
            if curr[j] < row_min {
                row_min = curr[j];
            }
        }
        if hi < n {
            curr[hi + 1] = inf;
        }
        if row_min > max_dist {
            return None;
        }
        std::mem::swap(&mut prev2, &mut prev);
        std::mem::swap(&mut prev, &mut curr);
    }
    let d = prev[n];
    (d <= max_dist).then_some(d)
}

/// `withinOneEdit(left, right)` over UTF-8 bytes (one substitution,
/// insertion/deletion, or adjacent transposition).
pub fn within_one_edit(left: &str, right: &str) -> bool {
    byte_edit_distance_bounded(left.as_bytes(), right.as_bytes(), 1).is_some()
}

/// The fuzzy-match tie-break between two lexicon keys: UTF-16 code-unit order.
fn locale_compare(left: &str, right: &str) -> Ordering {
    cmp16(left, right)
}

/// UTF-8 byte Damerau-Levenshtein category lookup: edit distance 1 for len
/// 4–7 and distance 2 for len >= 8. Strictly closer matches win; only ties
/// at the exact minimum distance across distinct types are rejected.
pub fn lookup_category_fuzzy(lexicon: &CategoryLexicon, surface: &str) -> Option<CategoryMatch> {
    let folded = fold(surface);
    let byte_len = folded.len();
    if byte_len < 4 || folded.contains(' ') {
        return None;
    }
    let max_dist = if byte_len >= 8 { 2 } else { 1 };
    let needle = folded.as_bytes();
    let mut best_dist = max_dist + 1;
    let mut best_type: Option<&str> = None;
    let mut ambiguous = false;
    let mut matches: Vec<(&str, &CategoryEntry, usize)> = Vec::new();
    let min_len = byte_len.saturating_sub(max_dist);
    let max_len = byte_len + max_dist;
    for candidate_len in min_len..=max_len {
        let Some(slots) = lexicon.by_byte_len.get(&candidate_len) else { continue };
        for &slot in slots {
            let (key, entry) = &lexicon.entries[slot];
            let Some(dist) = byte_edit_distance_bounded(needle, key.as_bytes(), best_dist.min(max_dist)) else {
                continue;
            };
            if dist < best_dist {
                best_dist = dist;
                best_type = Some(entry.type_.as_str());
                ambiguous = false;
                matches.clear();
                matches.push((key.as_str(), entry, candidate_len.abs_diff(byte_len)));
            } else if dist == best_dist {
                if best_type != Some(entry.type_.as_str()) {
                    ambiguous = true;
                }
                matches.push((key.as_str(), entry, candidate_len.abs_diff(byte_len)));
            }
        }
    }
    if ambiguous {
        return None;
    }
    let (key, entry, _) = matches
        .into_iter()
        .min_by(|left, right| left.2.cmp(&right.2).then_with(|| locale_compare(left.0, right.0)))?;
    Some(CategoryMatch {
        type_: entry.type_.clone(),
        query: entry.query.clone(),
        label: labelize(&folded),
        corrected_from: Some(folded.clone()),
        corrected_to: Some(key.to_string()),
    })
}

fn default_lexicon_slot() -> &'static Arc<CategoryLexicon> {
    static LEXICON: OnceLock<Arc<CategoryLexicon>> = OnceLock::new();
    LEXICON.get_or_init(|| Arc::new(build_category_lexicon(&Value::Null)))
}

/// Shared `Arc<CategoryLexicon>` (zero per-call cloning).
pub fn default_category_lexicon_arc() -> Arc<CategoryLexicon> {
    Arc::clone(default_lexicon_slot())
}

/// `defaultCategoryLexicon()`: canonical vocabulary + aliases, built once.
pub fn default_category_lexicon() -> &'static CategoryLexicon {
    default_lexicon_slot().as_ref()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folds_and_labels_correctly() {
        assert_eq!(fold("  Crème-Glacée!! "), "creme glacee");
        assert_eq!(labelize("cafe"), "Cafe");
        assert_eq!(labelize("caf\u{e9}"), "Caf\u{e9}");
        assert_eq!(type_query_text("fast__food;x_"), "fast food x");
        // Preserve Japanese dakuten/handakuten and Indic vowel marks.
        assert_eq!(fold("がっこう"), "がっこう");
        assert_eq!(fold("ぱん"), "ぱん");
        assert_eq!(fold("किताब"), "किताब");
        assert_eq!(fold("straße"), "straße");
    }

    #[test]
    fn default_lexicon_gates_categories() {
        let lexicon = default_category_lexicon();
        let cinema = lookup_category(lexicon, "Cinémas").unwrap();
        assert_eq!((cinema.type_.as_str(), cinema.label.as_str()), ("cinema", "Cinemas"));
        assert_eq!(lookup_category(lexicon, "coffee").unwrap().type_, "coffee");
        assert_eq!(lookup_category(lexicon, "coffee shop").unwrap().type_, "cafe");
        assert_eq!(lookup_category(lexicon, "libraries").unwrap().type_, "library");
        assert_eq!(lookup_category(lexicon, "bakeries").unwrap().type_, "bakery");
        assert_eq!(lookup_category(lexicon, "groceries").unwrap().type_, "supermarket");
        assert_eq!(lookup_category(lexicon, "laundries").unwrap().type_, "laundry");
        let typo = lookup_category_fuzzy(lexicon, "cinma").unwrap();
        assert_eq!(typo.corrected_to.as_deref(), Some("cinema"));
        let typo2 = lookup_category_fuzzy(lexicon, "restaurntt").unwrap();
        assert_eq!(typo2.type_, "restaurant");
        assert!(within_one_edit("abcd", "abdc"));
        assert!(!within_one_edit("abcd", "badc"));
    }
}
