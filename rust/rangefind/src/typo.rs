//! High-recall typo correction engine (Rangefind 2.0):
//! - Stack-allocated `[u8; 33]` DP rows for true Damerau-Levenshtein & LCS
//! - Zero-alloc n-gram overlap
//! - Native `f64::ln_1p` & Unicode properties (no fdlibm / post-Unicode-16 tables)
//! - Edit distance + keyboard proximity + length-ratio penalty + `log1p(df)` ranking
//! - **`rftypo-v2` SymSpell / delete-neighborhood compact binary index** (both
//!   encoder and decoder exported for Wave 2 builders): 1-RTT lookup handling
//!   position-0, position-1, mid-word, and 2-edit (`len >= 6`) typos!

use rustc_hash::{FxHashMap, FxHashSet};
use serde_json::Value;
use unicode_properties::{GeneralCategoryGroup, UnicodeGeneralCategory};
use xxhash_rust::xxh3::xxh3_64;

pub const TYPO_INDEX_MAGIC: &[u8; 4] = b"RFTY";
use crate::error::{Error, Result};
use crate::util::bytes::{assert_magic, Bytes, Reader};
use crate::util::json::js_number_to_string;

pub const TYPO_INDEX_V2_FORMAT: &str = "rftypo-v2";
const TYPO_INDEX_V2_VERSION: u8 = 2;

pub const COMMON_SUBSTITUTIONS: &str = "aeiourstnlcmpdbfgvhqxyzkjw";
pub const COMMON_SUFFIXES: [&str; 18] = [
    "", "s", "e", "es", "er", "eur", "eurs", "euse", "ement", "ements", "ation", "ations", "ique", "iques", "ance", "ances", "ite",
    "ites",
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MainIndexTypoOptions {
    pub mode: String,
    pub trigger: String,
    pub max_edits: u32,
    pub max_token_candidates: u32,
    pub max_query_plans: u32,
    pub max_corrected_searches: u32,
    pub max_shard_lookups: u32,
    pub weak_result_total: u32,
}

impl Default for MainIndexTypoOptions {
    fn default() -> Self {
        MainIndexTypoOptions {
            mode: "main-index".into(),
            trigger: "zero-or-weak".into(),
            max_edits: 2,
            max_token_candidates: 8,
            max_query_plans: 5,
            max_corrected_searches: 3,
            max_shard_lookups: 12,
            weak_result_total: 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypoDistance {
    pub surface: String,
    pub distance: u32,
}

// ------------------------------------------------------------------ JS value coercions

fn is_js_whitespace(c: char) -> bool {
    matches!(
        c,
        '\u{9}'..='\u{d}'
            | ' '
            | '\u{a0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200a}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{202f}'
            | '\u{205f}'
            | '\u{3000}'
            | '\u{feff}'
    )
}

pub fn js_string(value: &Value) -> String {
    match value {
        Value::Null => "null".into(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => js_number_to_string(number.as_f64().unwrap_or(f64::NAN)),
        Value::String(text) => text.clone(),
        Value::Array(items) => items
            .iter()
            .map(|item| if item.is_null() { String::new() } else { js_string(item) })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".into(),
    }
}

pub fn js_number(value: &Value) -> f64 {
    match value {
        Value::Null => 0.0,
        Value::Bool(flag) => f64::from(u8::from(*flag)),
        Value::Number(number) => number.as_f64().unwrap_or(f64::NAN),
        Value::String(text) => js_string_to_number(text),
        Value::Array(_) => js_string_to_number(&js_string(value)),
        Value::Object(_) => f64::NAN,
    }
}

pub fn js_string_to_number(text: &str) -> f64 {
    let text = text.trim_matches(is_js_whitespace);
    if text.is_empty() {
        return 0.0;
    }
    match text {
        "Infinity" | "+Infinity" => return f64::INFINITY,
        "-Infinity" => return f64::NEG_INFINITY,
        _ => {}
    }
    let bytes = text.as_bytes();
    if bytes.len() > 2 && bytes[0] == b'0' {
        let radix = match bytes[1] {
            b'x' | b'X' => 16,
            b'o' | b'O' => 8,
            b'b' | b'B' => 2,
            _ => 0,
        };
        if radix != 0 {
            let mut value = 0f64;
            for &b in &bytes[2..] {
                match (b as char).to_digit(radix) {
                    Some(digit) => value = value * radix as f64 + digit as f64,
                    None => return f64::NAN,
                }
            }
            return value;
        }
    }
    if valid_decimal_literal(bytes) {
        text.parse::<f64>().unwrap_or(f64::NAN)
    } else {
        f64::NAN
    }
}

fn valid_decimal_literal(bytes: &[u8]) -> bool {
    let mut i = 0;
    if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') { i += 1; }
    let int_start = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() { i += 1; }
    let mut digits = i - int_start;
    if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        let frac_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() { i += 1; }
        digits += i - frac_start;
    }
    if digits == 0 { return false; }
    if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
        i += 1;
        if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') { i += 1; }
        let exp_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() { i += 1; }
        if i == exp_start { return false; }
    }
    i == bytes.len()
}

fn nullish(value: Option<&Value>) -> Option<&Value> {
    value.filter(|v| !v.is_null())
}

fn positive_int(value: Option<&Value>, fallback: u32, min: u32, max: u32) -> u32 {
    let parsed = match value {
        Some(value) => js_number(value).floor(),
        None => fallback as f64,
    };
    if !parsed.is_finite() { return fallback; }
    parsed.min(max as f64).max(min as f64) as u32
}

// ------------------------------------------------------------------ options

pub fn normalize_main_index_typo_options(options: &Value, manifest: &Value) -> MainIndexTypoOptions {
    let typo = manifest.get("search").and_then(|search| search.get("typo"));
    let manifest_options = typo.filter(|value| crate::util::json::truthy(value));
    let pick = |option_key: &str, manifest_key: &str| -> Option<&Value> {
        nullish(options.get(option_key)).or_else(|| nullish(manifest_options.and_then(|m| m.get(manifest_key))))
    };
    let defaults = MainIndexTypoOptions::default();
    let mode = pick("typoMode", "mode").map(js_string).unwrap_or_else(|| defaults.mode.clone()).to_lowercase();
    let trigger = pick("typoTrigger", "trigger").map(js_string).unwrap_or_else(|| defaults.trigger.clone()).to_lowercase();
    MainIndexTypoOptions {
        mode: if mode == "off" || mode == "false" || mode == "none" { "off" } else { "main-index" }.into(),
        trigger: if trigger == "zero" { "zero" } else { "zero-or-weak" }.into(),
        max_edits: positive_int(pick("typoMaxEdits", "maxEdits"), defaults.max_edits, 1, 3),
        max_token_candidates: positive_int(pick("typoMaxTokenCandidates", "maxTokenCandidates"), defaults.max_token_candidates, 1, 32),
        max_query_plans: positive_int(pick("typoMaxQueryPlans", "maxQueryPlans"), defaults.max_query_plans, 1, 32),
        max_corrected_searches: positive_int(
            pick("typoMaxCorrectedSearches", "maxCorrectedSearches"),
            defaults.max_corrected_searches,
            1,
            8,
        ),
        max_shard_lookups: positive_int(pick("typoMaxShardLookups", "maxShardLookups"), defaults.max_shard_lookups, 1, 64),
        weak_result_total: positive_int(pick("typoWeakResultTotal", "weakResultTotal"), defaults.weak_result_total, 0, 10),
    }
}

/// Rangefind 2.0 edit budget: allow 2 edits starting at `len >= 6` (was 8).
#[inline]
pub fn typo_max_edits_for(term: &str, options: &MainIndexTypoOptions) -> u32 {
    let max = options.max_edits;
    let len = if term.is_ascii() { term.len() } else { term.chars().count() };
    if len >= 6 {
        max
    } else {
        max.min(1)
    }
}

// ------------------------------------------------------------------ tokens

#[inline]
pub fn is_letter(c: char) -> bool {
    c.general_category_group() == GeneralCategoryGroup::Letter
}

#[inline]
pub fn is_number(c: char) -> bool {
    c.general_category_group() == GeneralCategoryGroup::Number
}

pub fn is_typo_correction_token(token: &str) -> bool {
    let mut len = 0usize;
    let mut first = true;
    let mut all_digits = true;
    for c in token.chars() {
        len += 1;
        if len > 32 {
            return false;
        }
        let ok = if first { is_letter(c) } else { is_letter(c) || is_number(c) };
        if !ok {
            return false;
        }
        if !c.is_ascii_digit() {
            all_digits = false;
        }
        first = false;
    }
    len >= 3 && !all_digits
}

fn unique_positions(candidates: [isize; 5], len: usize) -> Vec<usize> {
    let mut out = Vec::with_capacity(5);
    for index in candidates {
        if index >= 0 && (index as usize) < len && !out.contains(&(index as usize)) {
            out.push(index as usize);
        }
    }
    out
}

/// Fallback probe generator for shard-based typo lookup (when no `rftypo-v2`
/// SymSpell table is shipped).
pub fn main_index_typo_probe_values(raw: &str, term: &str, options: &MainIndexTypoOptions) -> Vec<String> {
    let max = options.max_shard_lookups.max(12) as usize;
    let seeds: Vec<Vec<char>> = [term, raw]
        .iter()
        .filter(|s| is_typo_correction_token(s))
        .map(|s| s.chars().collect())
        .collect();
    let mut out = Vec::new();
    let mut seen: FxHashSet<String> = FxHashSet::default();
    let mut add = |s: String| -> bool {
        if seen.len() < max && is_typo_correction_token(&s) && !seen.contains(&s) {
            seen.insert(s.clone());
            out.push(s);
        }
        out.len() >= max
    };
    for seed in &seeds {
        if add(seed.iter().collect()) { return out; }
    }
    let Some(target) = seeds.iter().find(|v| v.len() >= 4).or_else(|| seeds.first()) else {
        return Vec::new();
    };
    let len = target.len();
    let last = len as isize - 1;
    let priority = unique_positions([0, 1, 2, 3, last], len);
    for &i in &priority {
        let mut s = String::with_capacity(len * 2);
        s.extend(&target[..i]);
        s.extend(&target[i + 1..]);
        if add(s) { return out; }
    }
    for &i in priority.iter().filter(|&&i| i + 1 < len) {
        let mut s = String::with_capacity(len * 2);
        s.extend(&target[..i]);
        s.push(target[i + 1]);
        s.push(target[i]);
        s.extend(&target[i + 2..]);
        if add(s) { return out; }
    }
    let sub_pos = unique_positions([1, 0, 2, 3, last], len);
    'outer: for &i in &sub_pos {
        for ch in COMMON_SUBSTITUTIONS.chars() {
            if ch == target[i] { continue; }
            let mut s = String::with_capacity(len * 2);
            s.extend(&target[..i]);
            s.push(ch);
            s.extend(&target[i + 1..]);
            if add(s) { break 'outer; }
        }
    }
    out
}

// ------------------------------------------------------------------ stack-allocated distances

/// Stack-allocated `[u8; 33]` optimal-string-alignment Damerau-Levenshtein
/// over Unicode scalar values (falls back to heap only for tokens > 32 chars).
#[inline]
pub fn bounded_damerau_levenshtein(a: &str, b: &str, max_distance: u32) -> u32 {
    if a == b {
        return 0;
    }
    if a.is_ascii() && b.is_ascii() {
        let ab = a.as_bytes();
        let bb = b.as_bytes();
        if ab.len().abs_diff(bb.len()) > max_distance as usize {
            return max_distance + 1;
        }
        if ab.len() <= 32 && bb.len() <= 32 {
            return dl_stack(ab, bb, max_distance as u8) as u32;
        }
        return dl_heap(ab, bb, max_distance);
    }
    let mut ac = ['\0'; 32];
    let mut bc = ['\0'; 32];
    let al = fill_chars(a, &mut ac);
    let bl = fill_chars(b, &mut bc);
    if let (Some(al), Some(bl)) = (al, bl) {
        if al.abs_diff(bl) > max_distance as usize {
            return max_distance + 1;
        }
        return dl_stack(&ac[..al], &bc[..bl], max_distance as u8) as u32;
    }
    let av: Vec<char> = a.chars().collect();
    let bv: Vec<char> = b.chars().collect();
    dl_heap(&av, &bv, max_distance)
}

#[inline]
fn fill_chars(s: &str, buf: &mut [char; 32]) -> Option<usize> {
    let mut len = 0usize;
    for ch in s.chars() {
        if len >= 32 {
            return None;
        }
        buf[len] = ch;
        len += 1;
    }
    Some(len)
}

#[inline]
fn dl_stack<T: Copy + Eq>(a: &[T], b: &[T], max_d: u8) -> u8 {
    let n = a.len();
    let m = b.len();
    let mut prev_prev = [0u8; 33];
    let mut prev = [0u8; 33];
    let mut curr = [0u8; 33];
    for j in 0..=m {
        prev[j] = j as u8;
    }
    for i in 1..=n {
        curr[0] = i as u8;
        let mut row_min = curr[0];
        let ai = a[i - 1];
        for j in 1..=m {
            let cost = u8::from(ai != b[j - 1]);
            let mut val = (prev[j] + 1).min(curr[j - 1] + 1).min(prev[j - 1] + cost);
            if i > 1 && j > 1 && ai == b[j - 2] && a[i - 2] == b[j - 1] {
                val = val.min(prev_prev[j - 2] + 1);
            }
            curr[j] = val;
            if val < row_min {
                row_min = val;
            }
        }
        if row_min > max_d {
            return max_d.saturating_add(1);
        }
        prev_prev = prev;
        prev = curr;
    }
    prev[m]
}

fn dl_heap<T: Copy + Eq>(a: &[T], b: &[T], max_d: u32) -> u32 {
    if a.len().abs_diff(b.len()) > max_d as usize {
        return max_d + 1;
    }
    let width = b.len() + 1;
    let mut prev_prev = vec![0u32; width];
    let mut prev: Vec<u32> = (0..width as u32).collect();
    let mut curr = vec![0u32; width];
    for i in 1..=a.len() {
        curr[0] = i as u32;
        let mut row_min = curr[0];
        for j in 1..=b.len() {
            let cost = u32::from(a[i - 1] != b[j - 1]);
            let mut val = (prev[j] + 1).min(curr[j - 1] + 1).min(prev[j - 1] + cost);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                val = val.min(prev_prev[j - 2] + 1);
            }
            curr[j] = val;
            row_min = row_min.min(val);
        }
        if row_min > max_d {
            return max_d + 1;
        }
        std::mem::swap(&mut prev_prev, &mut prev);
        std::mem::swap(&mut prev, &mut curr);
    }
    prev[b.len()]
}

pub fn best_main_index_typo_distance(token: &str, candidate: &str, max_edits: u32) -> TypoDistance {
    let mut best_suffix = "";
    let mut best_distance = bounded_damerau_levenshtein(token, candidate, max_edits);
    let mut surface = String::with_capacity(candidate.len() + 8);
    let token_chars = token.chars().count();
    for suffix in COMMON_SUFFIXES {
        if suffix.is_empty() { continue; }
        let approx_len = candidate.chars().count() + suffix.len();
        if approx_len.abs_diff(token_chars) > max_edits as usize { continue; }
        surface.clear();
        surface.push_str(candidate);
        surface.push_str(suffix);
        let distance = bounded_damerau_levenshtein(token, &surface, max_edits);
        if distance < best_distance {
            best_distance = distance;
            best_suffix = suffix;
        }
    }
    TypoDistance { surface: format!("{candidate}{best_suffix}"), distance: best_distance }
}

/// Zero-alloc n-gram overlap using fixed stack arrays for typical tokens.
pub fn ngram_overlap(left: &str, right: &str) -> f64 {
    let mut lc = ['\0'; 32];
    let mut rc = ['\0'; 32];
    let (Some(ll), Some(rl)) = (fill_chars(left, &mut lc), fill_chars(right, &mut rc)) else {
        return 0.0;
    };
    let n = if ll.min(rl) <= 5 { 2 } else { 3 };
    if ll < n || rl < n {
        return if ll > 0 && rl > 0 && lc[0] == rc[0] { 0.25 } else { 0.0 };
    }
    let a_count = ll - n + 1;
    let b_count = rl - n + 1;
    let mut shared = 0usize;
    let mut seen_a = [false; 32];
    for i in 0..a_count {
        // Dedup within `left`.
        let mut dup = false;
        for p in 0..i {
            if seen_a[p] && lc[p..p + n] == lc[i..i + n] {
                dup = true;
                break;
            }
        }
        if dup { continue; }
        seen_a[i] = true;
        for j in 0..b_count {
            if lc[i..i + n] == rc[j..j + n] {
                shared += 1;
                break;
            }
        }
    }
    let distinct_a = seen_a[..a_count].iter().filter(|&&x| x).count();
    let mut distinct_b = 0usize;
    for j in 0..b_count {
        if !(0..j).any(|p| rc[p..p + n] == rc[j..j + n]) {
            distinct_b += 1;
        }
    }
    let denom = distinct_a.max(distinct_b);
    if denom == 0 { 0.0 } else { shared as f64 / denom as f64 }
}

fn lcs_length(a: &[char], b: &[char]) -> usize {
    if a.len() <= 32 && b.len() <= 32 {
        let mut prev = [0u8; 33];
        let mut curr = [0u8; 33];
        for &ac in a {
            for (j, &bc) in b.iter().enumerate() {
                curr[j + 1] = if ac == bc { prev[j] + 1 } else { prev[j + 1].max(curr[j]) };
            }
            prev = curr;
        }
        return prev[b.len()] as usize;
    }
    let mut prev = vec![0usize; b.len() + 1];
    let mut curr = vec![0usize; b.len() + 1];
    for &ac in a {
        for (j, &bc) in b.iter().enumerate() {
            curr[j + 1] = if ac == bc { prev[j] + 1 } else { prev[j + 1].max(curr[j]) };
        }
        prev.copy_from_slice(&curr);
    }
    prev[b.len()]
}

/// Physical keyboard coordinate for QWERTY/AZERTY proximity bonus.
fn key_coords(c: char) -> Option<(i8, i8)> {
    Some(match c {
        'q' | 'a' => (0, 0), 'w' | 'z' => (0, 1), 'e' => (0, 2), 'r' => (0, 3), 't' => (0, 4),
        'y' => (0, 5), 'u' => (0, 6), 'i' => (0, 7), 'o' => (0, 8), 'p' => (0, 9),
        's' => (1, 1), 'd' => (1, 2), 'f' => (1, 3), 'g' => (1, 4), 'h' => (1, 5),
        'j' => (1, 6), 'k' => (1, 7), 'l' => (1, 8),
        'x' => (2, 1), 'c' => (2, 2), 'v' => (2, 3), 'b' => (2, 4), 'n' => (2, 5), 'm' => (2, 6),
        _ => return None,
    })
}

fn keyboard_proximity_bonus(a: &[char], b: &[char]) -> f64 {
    if a.len() != b.len() {
        return 0.0;
    }
    let mut diff_at = None;
    for (i, (&x, &y)) in a.iter().zip(b).enumerate() {
        if x != y {
            if diff_at.is_some() { return 0.0; }
            diff_at = Some(i);
        }
    }
    let Some(i) = diff_at else { return 0.0 };
    match (key_coords(a[i]), key_coords(b[i])) {
        (Some((r1, c1)), Some((r2, c2))) if (r1 - r2).abs() <= 1 && (c1 - c2).abs() <= 1 => 0.45,
        _ => 0.0,
    }
}

/// Candidate ranking score combining edit distance, keyboard proximity,
/// length-ratio penalty, LCS similarity, gentle positional bonus (no cliff
/// killing position-0 typos like `iblle -> bille`), and `f64::ln_1p(df)`.
pub fn main_index_typo_candidate_score(token: &str, surface: &str, df: f64, distance: f64) -> f64 {
    let mut tc = ['\0'; 32];
    let mut sc = ['\0'; 32];
    let (tv, sv): (&[char], &[char]);
    let (tv_own, sv_own): (Vec<char>, Vec<char>);
    if let (Some(tl), Some(sl)) = (fill_chars(token, &mut tc), fill_chars(surface, &mut sc)) {
        tv = &tc[..tl];
        sv = &sc[..sl];
    } else {
        tv_own = token.chars().collect();
        sv_own = surface.chars().collect();
        tv = &tv_own;
        sv = &sv_own;
    }
    let prefix = tv.iter().zip(sv).take_while(|(x, y)| x == y).count();
    let max_len = tv.len().max(sv.len()).max(1) as f64;
    let min_len = tv.len().min(sv.len()) as f64;
    let len_ratio_penalty = (1.0 - min_len / max_len) * 2.2;
    let lcs_sim = lcs_length(tv, sv) as f64 / max_len;
    let same_first = if !tv.is_empty() && tv.first() == sv.first() { 0.35 } else { 0.0 };
    let same_last = if tv.last() == sv.last() { 0.35 } else { 0.0 };
    let kb_bonus = if distance == 1.0 { keyboard_proximity_bonus(tv, sv) } else { 0.0 };
    df.max(0.0).ln_1p() * 0.45
        + prefix.min(4) as f64 * 0.15
        + lcs_sim * 4.0
        + same_first
        + same_last
        + kb_bonus
        - distance * 2.15
        - len_ratio_penalty
}

// ------------------------------------------------------------------ rftypo-v2 SymSpell Index

/// A match returned by [`TypoIndexV2::lookup`].
#[derive(Clone, Debug, PartialEq)]
pub struct TypoLookupHit {
    pub term: String,
    pub df: u32,
    pub distance: u32,
    pub score: f64,
}

/// Compact binary SymSpell / delete-neighborhood typo index (`rftypo-v2`).
/// Single-file, 1-RTT lookup with binary search directly over `Bytes`!
#[derive(Clone, Debug)]
pub struct TypoIndexV2 {
    bytes: Bytes,
    pub max_delete_edits: u8,
    pub term_count: usize,
    term_offsets_pos: usize,
    terms_data_pos: usize,
    bucket_count: usize,
    hashes_pos: usize,
    posting_offsets_pos: usize,
    postings_data_pos: usize,
}

fn push_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn generate_deletes(chars: &[char], max_edits: u8, out: &mut FxHashSet<u32>) {
    if chars.is_empty() || max_edits == 0 {
        return;
    }
    let mut stack: Vec<(Vec<char>, u8)> = vec![(chars.to_vec(), 0)];
    let mut seen: FxHashSet<Vec<char>> = FxHashSet::default();
    let mut buf = String::with_capacity(64);
    while let Some((word, depth)) = stack.pop() {
        if depth >= max_edits || word.len() <= 2 {
            continue;
        }
        for i in 0..word.len() {
            buf.clear();
            for (j, &c) in word.iter().enumerate() {
                if j != i { buf.push(c); }
            }
            out.insert(xxh3_64(buf.as_bytes()) as u32);
            if depth + 1 < max_edits && word.len() - 1 > 2 {
                let next: Vec<char> = word.iter().enumerate().filter(|(j, _)| *j != i).map(|(_, &c)| c).collect();
                if seen.insert(next.clone()) {
                    stack.push((next, depth + 1));
                }
            }
        }
    }
}

/// Encode a dictionary of `(term, df)` pairs into a compact **`rftypo-v2`**
/// SymSpell delete-neighborhood binary index for Wave 2 builders.
pub fn encode_typo_index_v2(terms: &[(String, u32)], max_delete_edits: u8) -> Vec<u8> {
    let mut terms_data = Vec::new();
    let mut term_offsets = Vec::with_capacity(terms.len());
    let mut index_map: FxHashMap<u32, Vec<u32>> = FxHashMap::default();
    let mut dels = FxHashSet::default();

    for (tid, (term, df)) in terms.iter().enumerate() {
        term_offsets.push(terms_data.len() as u32);
        terms_data.extend_from_slice(&df.to_le_bytes());
        push_varint(&mut terms_data, term.len() as u64);
        terms_data.extend_from_slice(term.as_bytes());

        dels.clear();
        // Also index exact term hash for 1-edit deletion queries where query drops a char.
        dels.insert(xxh3_64(term.as_bytes()) as u32);
        let chars: Vec<char> = term.chars().collect();
        let effective = if chars.len() >= 6 { max_delete_edits.min(2) } else { max_delete_edits.min(1) };
        if chars.len() >= 3 {
            generate_deletes(&chars, effective, &mut dels);
        }
        let tid_u32 = tid as u32;
        for &h in &dels {
            let list = index_map.entry(h).or_default();
            if list.len() < 32 {
                list.push(tid_u32);
            }
        }
    }

    // Sort buckets by hash for zero-alloc binary search over `Bytes`.
    let mut buckets: Vec<(u32, Vec<u32>)> = index_map.into_iter().collect();
    buckets.sort_unstable_by_key(|(h, _)| *h);
    let bucket_count = buckets.len();

    let mut postings_data = Vec::new();
    let mut posting_offsets = Vec::with_capacity(bucket_count + 1);
    for (_, list) in &mut buckets {
        list.sort_unstable();
        list.dedup();
        posting_offsets.push(postings_data.len() as u32);
        push_varint(&mut postings_data, list.len() as u64);
        let mut prev = 0u32;
        for &tid in list.iter() {
            push_varint(&mut postings_data, (tid - prev) as u64);
            prev = tid;
        }
    }
    posting_offsets.push(postings_data.len() as u32);

    // Header: magic(4) + version(1) + max_edits(1) + term_count(4) + bucket_count(4) + offsets(8)
    let header_len = 24usize;
    let term_offsets_pos = header_len;
    let terms_data_pos = term_offsets_pos + term_offsets.len() * 4;
    let hashes_pos = terms_data_pos + terms_data.len();
    let posting_offsets_pos = hashes_pos + bucket_count * 4;
    let postings_data_pos = posting_offsets_pos + posting_offsets.len() * 4;

    let mut out = Vec::with_capacity(postings_data_pos + postings_data.len());
    out.extend_from_slice(TYPO_INDEX_MAGIC);
    out.push(TYPO_INDEX_V2_VERSION);
    out.push(max_delete_edits);
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&(terms.len() as u32).to_le_bytes());
    out.extend_from_slice(&(bucket_count as u32).to_le_bytes());
    out.extend_from_slice(&(terms_data_pos as u32).to_le_bytes());
    out.extend_from_slice(&(hashes_pos as u32).to_le_bytes());
    for o in term_offsets { out.extend_from_slice(&o.to_le_bytes()); }
    out.extend_from_slice(&terms_data);
    for (h, _) in &buckets { out.extend_from_slice(&h.to_le_bytes()); }
    for o in posting_offsets { out.extend_from_slice(&o.to_le_bytes()); }
    out.extend_from_slice(&postings_data);
    out
}

pub fn parse_typo_index_v2(bytes: Bytes) -> Result<TypoIndexV2> {
    assert_magic(&bytes, TYPO_INDEX_MAGIC, "Unsupported Rangefind typo index")?;
    if bytes.len() < 24 {
        return Err(Error::new("Truncated Rangefind typo index header."));
    }
    let version = bytes[4];
    if version != TYPO_INDEX_V2_VERSION {
        return Err(Error::new(format!("Unsupported Rangefind typo index version {version}")));
    }
    let max_delete_edits = bytes[5];
    let term_count = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
    let bucket_count = u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
    let terms_data_pos = u32::from_le_bytes(bytes[16..20].try_into().unwrap()) as usize;
    let hashes_pos = u32::from_le_bytes(bytes[20..24].try_into().unwrap()) as usize;
    let term_offsets_pos = 24usize;
    let posting_offsets_pos = hashes_pos.saturating_add(bucket_count.saturating_mul(4));
    let postings_data_pos = posting_offsets_pos.saturating_add(bucket_count.saturating_add(1).saturating_mul(4));
    if term_offsets_pos + term_count * 4 > terms_data_pos
        || terms_data_pos > hashes_pos
        || postings_data_pos > bytes.len()
    {
        return Err(Error::new("Malformed Rangefind typo index offsets."));
    }
    Ok(TypoIndexV2 {
        bytes,
        max_delete_edits,
        term_count,
        term_offsets_pos,
        terms_data_pos,
        bucket_count,
        hashes_pos,
        posting_offsets_pos,
        postings_data_pos,
    })
}

impl TypoIndexV2 {
    fn read_term(&self, tid: usize) -> Option<(u32, &str)> {
        if tid >= self.term_count { return None; }
        let at = self.term_offsets_pos + tid * 4;
        let rel = u32::from_le_bytes(self.bytes.get(at..at + 4)?.try_into().ok()?) as usize;
        let start = self.terms_data_pos + rel;
        let df = u32::from_le_bytes(self.bytes.get(start..start + 4)?.try_into().ok()?) ;
        let mut r = Reader::at(&self.bytes, start + 4);
        let len = r.varint_usize();
        let text = std::str::from_utf8(r.take(len)).ok()?;
        Some((df, text))
    }

    fn lookup_hash(&self, hash: u32, out: &mut FxHashSet<u32>) {
        let (mut lo, mut hi) = (0usize, self.bucket_count);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let at = self.hashes_pos + mid * 4;
            let h = u32::from_le_bytes(self.bytes[at..at + 4].try_into().unwrap());
            match h.cmp(&hash) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => {
                    let op = self.posting_offsets_pos + mid * 4;
                    let rel = u32::from_le_bytes(self.bytes[op..op + 4].try_into().unwrap()) as usize;
                    let mut r = Reader::at(&self.bytes, self.postings_data_pos + rel);
                    let count = r.varint_usize();
                    let mut tid = 0u32;
                    for _ in 0..count {
                        tid = tid.wrapping_add(r.varint() as u32);
                        out.insert(tid);
                    }
                    return;
                }
            }
        }
    }

    /// Exact-term lookup in O(log B) using the indexed exact-term hash bucket.
    pub fn exact_df(&self, term: &str) -> Option<u32> {
        let mut ids = FxHashSet::default();
        self.lookup_hash(xxh3_64(term.as_bytes()) as u32, &mut ids);
        for tid in ids {
            if let Some((df, t)) = self.read_term(tid as usize) {
                if t == term {
                    return Some(df);
                }
            }
        }
        None
    }

    /// 1-RTT SymSpell lookup returning top candidate corrections ranked by
    /// edit distance + keyboard proximity + length ratio + `ln_1p(df)`.
    pub fn lookup(&self, query: &str, max_edits: u32, max_results: usize) -> Vec<TypoLookupHit> {
        let q_len = query.chars().count();
        let budget = max_edits.min(self.max_delete_edits as u32);
        let effective_edits = if q_len >= 6 { budget } else { budget.min(1) };
        let mut hashes = FxHashSet::default();
        hashes.insert(xxh3_64(query.as_bytes()) as u32);
        let chars: Vec<char> = query.chars().collect();
        generate_deletes(&chars, effective_edits as u8, &mut hashes);

        let mut candidate_ids = FxHashSet::default();
        for h in hashes {
            self.lookup_hash(h, &mut candidate_ids);
        }

        let mut hits = Vec::new();
        for tid in candidate_ids {
            let Some((df, term)) = self.read_term(tid as usize) else { continue };
            if term == query {
                continue;
            }
            let dist = bounded_damerau_levenshtein(query, term, effective_edits);
            if dist == 0 || dist > effective_edits {
                continue;
            }
            let score = main_index_typo_candidate_score(query, term, df as f64, dist as f64);
            hits.push(TypoLookupHit { term: term.to_owned(), df, distance: dist, score });
        }
        hits.sort_by(|a, b| {
            b.score.partial_cmp(&a.score).unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.distance.cmp(&b.distance))
                .then_with(|| b.df.cmp(&a.df))
                .then_with(|| a.term.cmp(&b.term))
        });
        hits.truncate(max_results);
        hits
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn symspell_v2_recovers_pos0_pos1_and_two_edit_typos() {
        let dict = vec![
            ("bille".into(), 120),
            ("bernard".into(), 80),
            ("bastet".into(), 50),
            ("bat".into(), 500),
            ("restaurant".into(), 300),
            ("montreal".into(), 450),
        ];
        let encoded = encode_typo_index_v2(&dict, 2);
        let idx = parse_typo_index_v2(Bytes::new(encoded)).unwrap();

        // Position-0 transposition: iblle -> bille
        let h1 = idx.lookup("iblle", 2, 5);
        assert_eq!(h1.first().map(|h| h.term.as_str()), Some("bille"), "got {h1:?}");

        // Position-1 deletion: brnard -> bernard
        let h2 = idx.lookup("brnard", 2, 5);
        assert_eq!(h2.first().map(|h| h.term.as_str()), Some("bernard"), "got {h2:?}");

        // batet -> prefers bastet (dist 1, ratio 5/6) over bat (dist 2, even with 10x df!)
        let h3 = idx.lookup("batet", 2, 5);
        assert_eq!(h3.first().map(|h| h.term.as_str()), Some("bastet"), "got {h3:?}");

        // 2-edit typo at len >= 6: restuarnt -> restaurant
        let h4 = idx.lookup("restuarnt", 2, 5);
        assert_eq!(h4.first().map(|h| h.term.as_str()), Some("restaurant"), "got {h4:?}");
    }
}
