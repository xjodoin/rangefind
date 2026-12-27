//! O(matches) UTF-8 query-term highlighting.
//!
//! Word scanning, sliding-window selection, boundary snapping, and slicing
//! all operate directly on UTF-8 `&str` byte offsets. Final emitted ranges
//! convert byte offsets to UTF-16 code units in a single linear pass so
//! JS/HTML hosts can slice strings directly without paying for `to16`.

use rustc_hash::FxHashMap;
use serde_json::{json, Map, Value};
use unicode_properties::{GeneralCategoryGroup, UnicodeGeneralCategory};

use crate::analysis::{default_analyzer, is_bigram_char, is_word_char, stemmer_for, Analyzer, TermSet};

/// `highlightTermSet(query, correctedQuery, analyzer)`.
pub fn highlight_term_set(query: &str, corrected_query: &str, analyzer: Option<&Analyzer>) -> TermSet {
    analyzer.unwrap_or_else(|| default_analyzer()).highlight_terms(query, corrected_query)
}

#[derive(Clone, Copy, Debug)]
struct ByteMatch {
    start: usize,
    end: usize,
    /// Canonical term ID assigned across all index languages.
    term_id: usize,
}

/// A snippet: `{ text, ranges, matches }`.
/// languages so each match inside the sliding window is O(1).
fn build_term_id_map(term_set: &TermSet) -> FxHashMap<&str, usize> {
    let mut map = FxHashMap::with_capacity_and_hasher(term_set.len(), Default::default());
    for (id, term) in term_set.iter().enumerate() {
        map.insert(term.as_str(), id);
    }
    map
}

/// Scan `text` directly in UTF-8, matching words and CJK bigrams/unigrams
/// across ALL configured analyzer languages.
fn find_byte_matches(text: &str, term_set: &TermSet, term_ids: &FxHashMap<&str, usize>, analyzer: &Analyzer) -> Vec<ByteMatch> {
    if term_set.is_empty() || text.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut word_start: Option<usize> = None;
    for (byte, ch) in text.char_indices() {
        if is_word_char(ch) {
            if word_start.is_none() {
                word_start = Some(byte);
            }
        } else if let Some(start) = word_start.take() {
            match_word_utf8(&text[start..byte], start, term_ids, analyzer, &mut out);
        }
    }
    if let Some(start) = word_start {
        match_word_utf8(&text[start..], start, term_ids, analyzer, &mut out);
    }
    out
}

fn match_word_utf8(word: &str, word_offset: usize, term_ids: &FxHashMap<&str, usize>, analyzer: &Analyzer, out: &mut Vec<ByteMatch>) {
    let mut run_start = 0usize;
    let mut current: Option<bool> = None;
    for (byte, ch) in word.char_indices() {
        let bigram = is_bigram_char(ch);
        match current {
            Some(kind) if kind == bigram => {}
            Some(kind) => {
                match_run_utf8(&word[run_start..byte], word_offset + run_start, kind, term_ids, analyzer, out);
                run_start = byte;
                current = Some(bigram);
            }
            None => current = Some(bigram),
        }
    }
    if let Some(kind) = current {
        match_run_utf8(&word[run_start..], word_offset + run_start, kind, term_ids, analyzer, out);
    }
}

fn match_run_utf8(run: &str, base: usize, is_bigram: bool, term_ids: &FxHashMap<&str, usize>, analyzer: &Analyzer, out: &mut Vec<ByteMatch>) {
    if is_bigram {
        let indices: Vec<(usize, char)> = run.char_indices().collect();
        if indices.len() == 1 {
            if let Some(&term_id) = term_ids.get(run) {
                out.push(ByteMatch { start: base, end: base + run.len(), term_id });
            }
            return;
        }
        // Check bigrams first, merging overlapping adjacent matches into one span.
        let mut matched_any_bigram = false;
        for i in 0..indices.len() - 1 {
            let start_rel = indices[i].0;
            let end_rel = indices[i + 1].0 + indices[i + 1].1.len_utf8();
            if let Some(&term_id) = term_ids.get(&run[start_rel..end_rel]) {
                matched_any_bigram = true;
                let s = base + start_rel;
                let e = base + end_rel;
                match out.last_mut() {
                    Some(prev) if prev.end >= s && prev.term_id == term_id => prev.end = e,
                    Some(prev) if prev.end > s => {
                        // Keep distinct term_id for accurate distinct-count in sliding window
                        // by clamping the previous end if needed only when emitting ranges;
                        // wait, merging spans when emitting is cleaner, push exact span here.
                        out.push(ByteMatch { start: s, end: e, term_id });
                    }
                    _ => out.push(ByteMatch { start: s, end: e, term_id }),
                }
            }
        }
        // Fallback: single-char matches inside compounds if present in term_set.
        if !matched_any_bigram {
            for &(rel, ch) in &indices {
                let end_rel = rel + ch.len_utf8();
                if let Some(&term_id) = term_ids.get(&run[rel..end_rel]) {
                    out.push(ByteMatch { start: base + rel, end: base + end_rel, term_id });
                }
            }
        }
    } else {
        let folded = analyzer.fold(run);
        let mut matched_id = term_ids.get(folded.as_str()).copied();
        if matched_id.is_none() && analyzer.stemming {
            for language in &analyzer.languages {
                if let Some(stem) = stemmer_for(language) {
                    let stemmed = stem(&folded);
                    if let Some(&id) = term_ids.get(stemmed.as_str()) {
                        matched_id = Some(id);
                        break;
                    }
                }
            }
        }
        if let Some(term_id) = matched_id {
            out.push(ByteMatch { start: base, end: base + run.len(), term_id });
        }
    }
}

/// Merge overlapping/touching byte spans before emitting final ranges.
fn merge_byte_spans(matches: &[ByteMatch]) -> Vec<[usize; 2]> {
    let mut spans: Vec<[usize; 2]> = Vec::with_capacity(matches.len());
    for m in matches {
        match spans.last_mut() {
            Some(prev) if prev[1] >= m.start => prev[1] = prev[1].max(m.end),
            _ => spans.push([m.start, m.end]),
        }
    }
    spans
}

/// `findMatchRanges(text, termSet, analyzer)`: `[start, end)` UTF-16 ranges
/// of query-term occurrences in raw text.
pub fn find_match_ranges(text: &str, term_set: &TermSet, analyzer: Option<&Analyzer>) -> Vec<[usize; 2]> {
    let analyzer = analyzer.unwrap_or_else(|| default_analyzer());
    let term_ids = build_term_id_map(term_set);
    let matches = find_byte_matches(text, term_set, &term_ids, analyzer);
    let merged = merge_byte_spans(&matches);
    let mut out = Vec::with_capacity(merged.len());
    let mut cursor_byte = 0usize;
    let mut cursor_u16 = 0usize;
    for [start, end] in merged {
        cursor_u16 += text[cursor_byte..start].encode_utf16().count();
        let s16 = cursor_u16;
        cursor_u16 += text[start..end].encode_utf16().count();
        cursor_byte = end;
        out.push([s16, cursor_u16]);
    }
    out
}

/// A snippet: `{ text, ranges, matches }`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Highlight {
    pub text: String,
    pub ranges: Vec<[usize; 2]>,
    pub matches: usize,
}

impl Highlight {
    pub fn to_json(&self) -> Value {
        json!({ "text": self.text, "ranges": self.ranges, "matches": self.matches })
    }
}

#[inline]
fn is_boundary_char(ch: char) -> bool {
    ch.is_whitespace()
        || ch.general_category_group() == GeneralCategoryGroup::Punctuation
        || is_bigram_char(ch)
}

#[inline]
fn snap_char_boundary_ceil(text: &str, byte: usize) -> usize {
    let mut b = byte.min(text.len());
    while b < text.len() && !text.is_char_boundary(b) {
        b += 1;
    }
    b
}

#[inline]
fn snap_char_boundary_floor(text: &str, byte: usize) -> usize {
    let mut b = byte.min(text.len());
    while b > 0 && !text.is_char_boundary(b) {
        b -= 1;
    }
    b
}

/// Advance `start` forward up to `limit_chars` chars to a Unicode whitespace,
/// punctuation, or CJK boundary so snippets never open mid-word.
fn snap_start_boundary(text: &str, from: usize, limit_chars: usize) -> usize {
    let from = snap_char_boundary_floor(text, from);
    if from == 0 {
        return 0;
    }
    // Check if already at a clean boundary.
    if let Some(prev) = text[..from].chars().next_back() {
        if prev.is_whitespace() || is_bigram_char(prev) {
            return from;
        }
    }
    for (seen, (rel, ch)) in text[from..].char_indices().enumerate() {
        if seen >= limit_chars {
            break;
        }
        if is_bigram_char(ch) {
            return from + rel;
        }
        if ch.is_whitespace() || ch.general_category_group() == GeneralCategoryGroup::Punctuation {
            let after = from + rel + ch.len_utf8();
            return after.min(text.len());
        }
    }
    from
}

/// Retreat `to` backward to a Unicode whitespace, punctuation, or CJK boundary
/// as long as it remains past `min_to`.
fn snap_end_boundary(text: &str, to: usize, min_to: usize) -> usize {
    let to = snap_char_boundary_ceil(text, to);
    if to >= text.len() {
        return text.len();
    }
    let slice = &text[min_to.min(to)..to];
    for (rel, ch) in slice.char_indices().rev() {
        if is_boundary_char(ch) {
            if is_bigram_char(ch) {
                return min_to.min(to) + rel + ch.len_utf8();
            }
            return min_to.min(to) + rel;
        }
    }
    to
}

/// Compute a byte end position roughly `max_chars` Unicode scalar values past `start`.
fn advance_chars(text: &str, start: usize, max_chars: usize) -> usize {
    let mut end = start;
    for (count, (rel, ch)) in text[start..].char_indices().enumerate() {
        if count >= max_chars {
            break;
        }
        end = start + rel + ch.len_utf8();
    }
    end
}

/// `highlightText(text, termSet, { maxChars, analyzer })` using a single-pass
/// O(matches) two-pointer sliding window directly over UTF-8 byte offsets.
pub fn highlight_text(
    text: &str,
    term_set: &TermSet,
    max_chars: Option<f64>,
    analyzer: Option<&Analyzer>,
) -> Option<Highlight> {
    let analyzer = analyzer.unwrap_or_else(|| default_analyzer());
    if text.is_empty() || term_set.is_empty() {
        return None;
    }
    let max_chars = max_chars.unwrap_or(240.0).floor().max(40.0) as usize;
    let term_ids = build_term_id_map(term_set);
    let matches = find_byte_matches(text, term_set, &term_ids, analyzer);
    if matches.is_empty() {
        return None;
    }

    let total_chars = text.chars().count();
    let (mut from, mut to) = if total_chars <= max_chars {
        (0usize, text.len())
    } else {
        // Single-pass O(matches) two-pointer sliding window over `matches`.
        let mut counts = vec![0u32; term_set.len()];
        let mut distinct = 0usize;
        let mut best_distinct = 0usize;
        let mut best_count = 0usize;
        let mut best_left = 0usize;
        let mut best_right = 0usize;
        let mut left = 0usize;
        for right in 0..matches.len() {
            let tid = matches[right].term_id;
            if counts[tid] == 0 {
                distinct += 1;
            }
            counts[tid] += 1;

            // Shrink `left` while the char span exceeds `max_chars`.
            let max_span_bytes = max_chars.saturating_mul(4);
            while left < right {
                let too_wide = matches[right].end - matches[left].start > max_span_bytes
                    || text[matches[left].start..matches[right].end].chars().count() > max_chars;
                if !too_wide {
                    break;
                }
                let ltid = matches[left].term_id;
                counts[ltid] -= 1;
                if counts[ltid] == 0 {
                    distinct -= 1;
                }
                left += 1;
            }

            let count = right - left + 1;
            if distinct > best_distinct || (distinct == best_distinct && count > best_count) {
                best_distinct = distinct;
                best_count = count;
                best_left = left;
                best_right = right;
            }
        }
        // Give roughly 30 chars of leading context before the winning window's first match.
        let lead = matches[best_left].start;
        let mut lead_start = lead;
        for (seen, (rel, _)) in text[..lead].char_indices().rev().enumerate() {
            if seen >= 30 {
                break;
            }
            lead_start = rel;
        }
        let candidate_end = advance_chars(text, lead_start, max_chars);
        let win_end = candidate_end.max(matches[best_right].end).min(text.len());
        let win_start = if win_end > candidate_end {
            // Ensure start doesn't push total window past max_chars unnecessarily.
            snap_char_boundary_floor(text, matches[best_left].start)
        } else {
            lead_start
        };
        (win_start, win_end)
    };

    if from > 0 {
        from = snap_start_boundary(text, from, 24);
    }
    if to < text.len() {
        let min_to = advance_chars(text, from, max_chars / 2);
        let snapped = snap_end_boundary(text, to, min_to);
        if snapped >= min_to {
            to = snapped;
        }
    }

    let prefix = if from > 0 { "… " } else { "" };
    let prefix_u16 = if from > 0 { 2 } else { 0 };
    let suffix = if to < text.len() { " …" } else { "" };

    let in_window: Vec<ByteMatch> = matches.iter().copied().filter(|m| m.start >= from && m.end <= to).collect();
    if in_window.is_empty() {
        return None;
    }
    let merged = merge_byte_spans(&in_window);
    let mut snippet_ranges = Vec::with_capacity(merged.len());
    let mut cursor_byte = from;
    let mut cursor_u16 = prefix_u16;
    for [s, e] in merged {
        cursor_u16 += text[cursor_byte..s].encode_utf16().count();
        let s16 = cursor_u16;
        cursor_u16 += text[s..e].encode_utf16().count();
        cursor_byte = e;
        snippet_ranges.push([s16, cursor_u16]);
    }
    let count = snippet_ranges.len();
    Some(Highlight {
        text: format!("{prefix}{}{suffix}", &text[from..to]),
        ranges: snippet_ranges,
        matches: count,
    })
}

/// Options for [`apply_highlights`] (`{ fields, maxChars, analyzer }`).
#[derive(Clone, Debug, Default)]
pub struct HighlightOptions<'a> {
    pub fields: Option<Vec<String>>,
    pub max_chars: Option<f64>,
    pub analyzer: Option<&'a Analyzer>,
}

/// `applyHighlights(results, termSet, options)`: sets
/// `highlights: { field: { text, ranges, matches } }` on every result with
/// at least one highlighted field.
pub fn apply_highlights(results: &mut [Value], term_set: &TermSet, options: &HighlightOptions<'_>) {
    let wanted = options.fields.as_ref().filter(|fields| !fields.is_empty());
    let analyzer = options.analyzer.unwrap_or_else(|| default_analyzer());
    for result in results.iter_mut() {
        let Some(map) = result.as_object_mut() else { continue };
        let mut highlights = Map::new();
        for (field, val) in map.iter() {
            let Some(value) = val.as_str() else { continue };
            if value.is_empty() {
                continue;
            }
            let skip = match wanted {
                Some(fields) => !fields.iter().any(|w| w == field),
                None => field == "id" || field == "url",
            };
            if skip {
                continue;
            }
            if let Some(highlight) = highlight_text(value, term_set, options.max_chars, Some(analyzer)) {
                highlights.insert(field.clone(), highlight.to_json());
            }
        }
        if !highlights.is_empty() {
            map.insert("highlights".to_string(), Value::Object(highlights));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::jsstr::{from16, to16};

    #[test]
    fn ranges_follow_the_analyzer() {
        let terms = highlight_term_set("montreal walking", "", None);
        let text = "Walk from Montréal to MONTREAL-Est, walked far.";
        let ranges = find_match_ranges(text, &terms, None);
        let units = to16(text);
        let words: Vec<String> = ranges.iter().map(|[s, e]| from16(&units[*s..*e])).collect();
        assert_eq!(words, vec!["Walk", "Montréal", "MONTREAL", "walked"]);
    }

    #[test]
    fn sliding_window_handles_unicode_and_cjk_boundaries() {
        let terms = highlight_term_set("東京 駅", "", None);
        let filler = "あいうえおかきくけこ".repeat(20);
        let text = format!("{filler}東京都の東京駅に着きました。{filler}");
        let hl = highlight_text(&text, &terms, Some(60.0), None).unwrap();
        assert!(hl.text.contains("東京駅"));
        assert!(hl.matches >= 1);
    }

    #[test]
    fn no_match_is_none() {
        let terms = highlight_term_set("zebra", "", None);
        assert_eq!(highlight_text("Nothing to see", &terms, None, None), None);
        assert_eq!(highlight_text("", &terms, None, None), None);
    }
}
