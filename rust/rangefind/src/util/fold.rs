//! Multilingual script-aware text folding. A leaf module: the analyzer,
//! stemmers, address and authority normalizers all fold through this function
//! so index terms and query terms cannot drift.

use unicode_normalization::char::decompose_compatible;
use unicode_normalization::UnicodeNormalization;

/// Returns true for combining diacritic marks that should be stripped when
/// `fold_diacritics` is enabled. Preserves Japanese dakuten/handakuten
/// (`\u{3099}`, `\u{309A}`) and Indic vowel/virama marks.
#[inline]
fn is_folded_diacritic(ch: char) -> bool {
    matches!(
        ch,
        '\u{0300}'..='\u{036f}'
            | '\u{1ab0}'..='\u{1aff}'
            | '\u{1dc0}'..='\u{1dff}'
            | '\u{20d0}'..='\u{20ff}'
            | '\u{fe20}'..='\u{fe2f}'
    )
}

#[inline]
fn is_semitic_mark(ch: char) -> bool {
    matches!(
        ch,
        '\u{0640}' | '\u{064b}'..='\u{065f}' | '\u{0670}' | '\u{0591}'..='\u{05c7}'
    )
}

#[inline]
fn push_folded_char(ch: char, fold_diacritics: bool, out: &mut String) {
    match ch {
        'ß' => out.push_str("ss"),
        'œ' => out.push_str("oe"),
        'æ' => out.push_str("ae"),
        'ø' => out.push('o'),
        'đ' => out.push('d'),
        'ł' => out.push('l'),
        'ı' => out.push('i'),
        'ς' => out.push('σ'),
        'ٱ' => out.push('ا'),
        'ى' => out.push('ي'),
        // Japanese dakuten/handakuten must always be preserved.
        '\u{3099}' | '\u{309a}' => out.push(ch),
        c if fold_diacritics && is_folded_diacritic(c) => {}
        c if is_semitic_mark(c) => {}
        other => out.push(other),
    }
}

/// Script-aware multilingual folding with a zero-extra-pass ASCII fast path.
///
/// - Hangul syllables (`U+AC00..=U+D7A3`) are NOT decomposed into Jamo.
/// - Precomposed Hiragana/Katakana keep their voiced marks intact (halfwidth
///   kana still normalizes via NFKD while keeping `\u{3099}`/`\u{309A}`).
/// - Indic vowel/virama marks are preserved.
/// - Latin/Greek/Cyrillic combining diacritic blocks are stripped when
///   `fold_diacritics` is true; Arabic tashkeel/tatweel and Hebrew niqqud are
///   always stripped.
pub fn fold_multi(text: &str, fold_diacritics: bool) -> String {
    if text.is_ascii() {
        let mut out = String::with_capacity(text.len());
        for &b in text.as_bytes() {
            out.push(b.to_ascii_lowercase() as char);
        }
        return out;
    }

    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if ch.is_ascii() {
            out.push((ch as u8).to_ascii_lowercase() as char);
            continue;
        }
        // Preserve Hangul syllables directly (never decompose to Jamo) and
        // precomposed Hiragana/Katakana (avoid splitting が into か + U+3099).
        if matches!(ch, '\u{ac00}'..='\u{d7a3}' | '\u{3040}'..='\u{3098}' | '\u{309b}'..='\u{30ff}') {
            out.push(ch);
            continue;
        }
        // Fast path for Han ideographs (no case, no NFKD).
        if matches!(ch, '\u{4e00}'..='\u{9fff}' | '\u{3400}'..='\u{4dbf}') {
            out.push(ch);
            continue;
        }
        // Indic blocks (Devanagari..Malayalam) keep vowel/virama marks and
        // have no case folding; skip NFKD expansion.
        if matches!(ch, '\u{0900}'..='\u{0dff}') {
            out.push(ch);
            continue;
        }
        // Preserve composed letters with diacritics (e.g. `é` -> `é`) when
        // `fold_diacritics` is false; still run NFKD for fullwidth/halfwidth forms.
        if !fold_diacritics && !('\u{ff00}'..='\u{ffef}').contains(&ch) {
            if matches!(ch, 'ß' | 'œ' | 'æ' | 'ø' | 'đ' | 'ł' | 'ı' | 'ς' | 'ٱ' | 'ى') {
                push_folded_char(ch, false, &mut out);
            } else if is_semitic_mark(ch) {
                // stripped
            } else {
                for lower in ch.to_lowercase() {
                    push_folded_char(lower, false, &mut out);
                }
            }
            continue;
        }
        decompose_compatible(ch, |decomposed| {
            if decomposed.is_ascii() {
                out.push((decomposed as u8).to_ascii_lowercase() as char);
            } else if matches!(decomposed, 'ß' | 'œ' | 'æ' | 'ø' | 'đ' | 'ł' | 'ı' | 'ς' | 'ٱ' | 'ى') {
                push_folded_char(decomposed, fold_diacritics, &mut out);
            } else if fold_diacritics && is_folded_diacritic(decomposed) {
                // stripped
            } else if is_semitic_mark(decomposed) {
                // stripped
            } else {
                for lower in decomposed.to_lowercase() {
                    push_folded_char(lower, fold_diacritics, &mut out);
                }
            }
        });
    }
    if !fold_diacritics {
        return out.nfc().collect();
    }
    out
}

/// Zero-alloc variant for ASCII lowercase strings.
pub fn fold_cow<'a>(text: &'a str, fold_diacritics: bool) -> std::borrow::Cow<'a, str> {
    if text.is_ascii() && !text.as_bytes().iter().any(|b| b.is_ascii_uppercase()) {
        std::borrow::Cow::Borrowed(text)
    } else {
        std::borrow::Cow::Owned(fold_multi(text, fold_diacritics))
    }
}

pub fn fold(text: &str) -> String {
    fold_multi(text, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folds_latin_greek_arabic_hebrew_and_ligatures() {
        assert_eq!(fold("Élève Straße Œuvre"), "eleve strasse oeuvre");
        assert_eq!(fold("ΌΣΟΣ"), "οσοσ");
        assert_eq!(fold_multi("Élève", false), "élève");
        assert_eq!(fold("ﬁ"), "fi");
        assert_eq!(fold("Æther Øresund Łódź Đakovo ı"), "aether oresund lodz dakovo i");
        assert_eq!(fold("مُحَمَّد ٱلْكِتَابُ مَرْمَى"), "محمد الكتاب مرمي");
        assert_eq!(fold("שָׁלוֹם"), "שלום");
    }

    #[test]
    fn preserves_hangul_kana_dakuten_and_indic_marks() {
        // Hangul syllables stay composed (U+AC00..=U+D7A3), NOT Jamo.
        assert_eq!(fold("서울특별시"), "서울특별시");
        assert!("서울".chars().all(|c| ('\u{ac00}'..='\u{d7a3}').contains(&c)));
        // Precomposed Japanese kana keeps voiced marks intact.
        assert_eq!(fold("がぎぐげご パピプペポ"), "がぎぐげご パピプペポ");
        // Halfwidth katakana with dakuten preserves U+3099.
        let half = fold("ｶﾞ");
        assert!(half.contains('\u{3099}') || half.contains('ガ'), "got {half:?}");
        // Explicit combining dakuten/handakuten preserved.
        assert_eq!(fold("か\u{3099}は\u{309a}"), "か\u{3099}は\u{309a}");
        // Devanagari vowel/virama marks preserved.
        assert_eq!(fold("प्रणाम हिन्दी"), "प्रणाम हिन्दी");
    }

    #[test]
    fn ascii_fast_path_zero_alloc() {
        let s = "hello world 123";
        assert!(matches!(fold_cow(s, true), std::borrow::Cow::Borrowed(_)));
        assert_eq!(fold_cow("Hello", true).as_ref(), "hello");
    }
}
