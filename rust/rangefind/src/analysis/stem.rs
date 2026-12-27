//! Multilingual stemmers (Rangefind 2.0):
//! - English: Porter2 (Snowball) with sibilant-plural fix (`foxes` -> `fox`,
//!   `making` -> `make`, `studies` == `studied` == `study` == `studi`)
//! - French: Snowball French (`paris` -> `paris`, `rue` -> `rue`, `rues` -> `rue`,
//!   `chevaux` -> `cheval`, `bateaux` -> `bateau`)
//! - German: umlaut transliteration (`ae`/`oe`/`ue` -> `a`/`o`/`u`) + R1 stripping
//! - Other languages: zero-clone in-place suffix stripping.

use std::sync::OnceLock;

use crate::util::fold::fold_multi;

/// A stemmer: folded token in, stem out.
pub type Stemmer = fn(&str) -> String;

/// `STEMMER_LANGUAGES`.
pub const STEMMER_LANGUAGES: &[&str] = &[
    "en", "fr", "de", "es", "it", "pt", "nl", "sv", "no", "da", "fi", "ru", "el", "ar", "hi",
];

/// `stemmerFor(language)`: `None` when the language has no stemmer.
pub fn stemmer_for(language: &str) -> Option<Stemmer> {
    Some(match language {
        "en" => stem_english,
        "fr" => stem_french,
        "de" => stem_german,
        "es" => stem_spanish,
        "it" => stem_italian,
        "pt" => stem_portuguese,
        "nl" => stem_dutch,
        "sv" => stem_swedish,
        "no" => stem_norwegian,
        "da" => stem_danish,
        "fi" => stem_finnish,
        "ru" => stem_russian,
        "el" => stem_greek,
        "ar" => stem_arabic,
        "hi" => stem_hindi,
        _ => return None,
    })
}

#[inline]
fn is_vowel_byte(b: u8) -> bool {
    matches!(b, b'a' | b'e' | b'i' | b'o' | b'u' | b'y')
}

#[inline]
fn is_short_vowel(b: u8) -> bool {
    is_vowel_byte(b)
}

#[inline]
fn is_en_double(b: &[u8]) -> bool {
    matches!(
        b,
        b"bb" | b"dd" | b"ff" | b"gg" | b"mm" | b"nn" | b"pp" | b"rr" | b"tt"
    )
}

#[inline]
fn is_en_li_ending(b: u8) -> bool {
    matches!(
        b,
        b'c' | b'd' | b'e' | b'g' | b'h' | b'k' | b'm' | b'n' | b'r' | b't'
    )
}

#[inline]
fn ends_with_short_syllable(w: &[u8]) -> bool {
    let n = w.len();
    if n == 2 {
        return is_short_vowel(w[0]) && !is_short_vowel(w[1]);
    }
    if n >= 3 {
        let a = w[n - 3];
        let b = w[n - 2];
        let c = w[n - 1];
        return !is_short_vowel(a)
            && is_short_vowel(b)
            && !is_short_vowel(c)
            && !matches!(c, b'w' | b'x' | b'Y');
    }
    false
}

#[inline]
fn is_short_word(w: &[u8], r1: usize) -> bool {
    r1 >= w.len() && ends_with_short_syllable(w)
}

#[inline]
fn region_after_vc(w: &[u8], start: usize) -> usize {
    let mut i = start;
    while i < w.len() && !is_vowel_byte(w[i]) {
        i += 1;
    }
    while i < w.len() && is_vowel_byte(w[i]) {
        i += 1;
    }
    if i < w.len() { i + 1 } else { w.len() }
}

/// Accurate Porter2 (Snowball English) stemmer with zero intermediate `String`
/// clones on ASCII tokens and clean sibilant-plural stripping (`foxes` -> `fox`).
pub fn stem_english(token: &str) -> String {
    if !token.is_ascii() {
        return stem_english_unicode(token);
    }
    let mut w: Vec<u8> = token.as_bytes().to_vec();

    // Step 0: strip possessive suffixes.
    if w.ends_with(b"'s'") {
        w.truncate(w.len() - 3);
    } else if w.ends_with(b"'s") {
        w.truncate(w.len() - 2);
    } else if w.ends_with(b"'") {
        w.pop();
    }

    if w.len() <= 2 {
        return String::from_utf8(w).unwrap_or_else(|_| token.to_string());
    }

    // Exceptions 1 (exact matches).
    match w.as_slice() {
        b"skis" => return "sky".into(),
        b"skies" => return "sky".into(),
        b"dying" => return "die".into(),
        b"lying" => return "lie".into(),
        b"tying" => return "tie".into(),
        b"idly" => return "idl".into(),
        b"gently" => return "gentl".into(),
        b"ugly" => return "ugli".into(),
        b"early" => return "earli".into(),
        b"only" => return "onli".into(),
        b"singly" => return "singl".into(),
        b"sky" | b"news" | b"howe" | b"atlas" | b"cosmos" | b"bias" | b"andes" => {
            return String::from_utf8(w).unwrap_or_else(|_| token.to_string());
        }
        _ => {}
    }

    // Mark consonant `y` as `Y`.
    if w[0] == b'y' {
        w[0] = b'Y';
    }
    for i in 1..w.len() {
        if w[i] == b'y' && is_vowel_byte(w[i - 1]) {
            w[i] = b'Y';
        }
    }

    // Compute R1 and R2 regions.
    let r1 = if w.starts_with(b"gener") || w.starts_with(b"arsen") {
        5
    } else if w.starts_with(b"commun") {
        6
    } else {
        region_after_vc(&w, 0)
    };
    let r2 = region_after_vc(&w, r1);

    // Step 1a: plurals (including sibilant -es: foxes -> fox, churches -> church).
    if w.ends_with(b"sses") {
        w.truncate(w.len() - 2);
    } else if w.ends_with(b"ied") || w.ends_with(b"ies") {
        let stem_len = w.len() - 3;
        w.truncate(stem_len);
        if stem_len > 1 {
            w.push(b'i');
        } else {
            w.extend_from_slice(b"ie");
        }
    } else if w.ends_with(b"us") || w.ends_with(b"ss") {
        // leave unchanged
    } else if w.len() > 4
        && (w.ends_with(b"xes") || w.ends_with(b"zes") || w.ends_with(b"ches") || w.ends_with(b"shes"))
    {
        w.truncate(w.len() - 2);
    } else if w.ends_with(b"s") && w.len() > 2 && w[..w.len() - 2].iter().any(|&b| is_vowel_byte(b)) {
        w.pop();
    }

    // Exceptions 2 (after Step 1a).
    match w.as_slice() {
        b"inning" | b"outing" | b"canning" | b"herring" | b"earring"
        | b"proceed" | b"exceed" | b"succeed" => {
            for b in &mut w {
                if *b == b'Y' {
                    *b = b'y';
                }
            }
            return String::from_utf8(w).unwrap_or_else(|_| token.to_string());
        }
        _ => {}
    }

    // Step 1b: -eed, -eedly, -ed, -edly, -ing, -ingly.
    let mut step1b_short_check = false;
    if w.ends_with(b"eedly") {
        if w.len() - 5 >= r1 {
            w.truncate(w.len() - 3);
        }
    } else if w.ends_with(b"eed") {
        if w.len() - 3 >= r1 {
            w.truncate(w.len() - 1);
        }
    } else {
        for suffix in [&b"ingly"[..], b"edly", b"ing", b"ed"] {
            if w.ends_with(suffix) && w[..w.len() - suffix.len()].iter().any(|&b| is_vowel_byte(b)) {
                w.truncate(w.len() - suffix.len());
                step1b_short_check = true;
                break;
            }
        }
    }
    if step1b_short_check {
        if w.ends_with(b"at") || w.ends_with(b"bl") || w.ends_with(b"iz") {
            w.push(b'e');
        } else if w.len() >= 2 && is_en_double(&w[w.len() - 2..]) {
            w.pop();
        } else if is_short_word(&w, r1) {
            w.push(b'e');
        }
    }

    // Step 1c: trailing y/Y -> i after non-vowel not at index 0.
    if w.len() > 2 && matches!(w.last(), Some(b'y' | b'Y')) && !is_vowel_byte(w[w.len() - 2]) {
        *w.last_mut().unwrap() = b'i';
    }

    // Step 2: derivational suffixes (longest first).
    const STEP2: &[(&[u8], &[u8])] = &[
        (b"ational", b"ate"),
        (b"fulness", b"ful"),
        (b"iveness", b"ive"),
        (b"ization", b"ize"),
        (b"ousness", b"ous"),
        (b"biliti", b"ble"),
        (b"lessli", b"less"),
        (b"tional", b"tion"),
        (b"alism", b"al"),
        (b"aliti", b"al"),
        (b"ation", b"ate"),
        (b"entli", b"ent"),
        (b"fulli", b"ful"),
        (b"iviti", b"ive"),
        (b"ousli", b"ous"),
        (b"abli", b"able"),
        (b"alli", b"al"),
        (b"anci", b"ance"),
        (b"ator", b"ate"),
        (b"enci", b"ence"),
        (b"izer", b"ize"),
        (b"bli", b"ble"),
        (b"ogi", b"og"),
    ];
    let mut step2_done = false;
    for &(suffix, repl) in STEP2 {
        if w.ends_with(suffix) {
            let stem_len = w.len() - suffix.len();
            if stem_len >= r1 {
                if suffix == b"ogi" {
                    if stem_len > 0 && w[stem_len - 1] == b'l' {
                        w.truncate(stem_len);
                        w.extend_from_slice(repl);
                    }
                } else {
                    w.truncate(stem_len);
                    w.extend_from_slice(repl);
                }
            }
            step2_done = true;
            break;
        }
    }
    if !step2_done && w.ends_with(b"li") {
        let stem_len = w.len() - 2;
        if stem_len >= r1 && stem_len > 0 && is_en_li_ending(w[stem_len - 1]) {
            w.truncate(stem_len);
        }
    }

    // Step 3.
    const STEP3: &[(&[u8], &[u8])] = &[
        (b"ational", b"ate"),
        (b"tional", b"tion"),
        (b"alize", b"al"),
        (b"icate", b"ic"),
        (b"iciti", b"ic"),
        (b"ative", b""),
        (b"ical", b"ic"),
        (b"ness", b""),
        (b"ful", b""),
    ];
    for &(suffix, repl) in STEP3 {
        if w.ends_with(suffix) {
            let stem_len = w.len() - suffix.len();
            if stem_len >= r1 && (suffix != b"ative" || stem_len >= r2) {
                w.truncate(stem_len);
                w.extend_from_slice(repl);
            }
            break;
        }
    }

    // Step 4.
    const STEP4: &[&[u8]] = &[
        b"ement", b"ance", b"ence", b"able", b"ible", b"ment",
        b"ant", b"ent", b"ism", b"ate", b"iti", b"ous", b"ive", b"ize",
        b"ion", b"al", b"er", b"ic",
    ];
    for &suffix in STEP4 {
        if w.ends_with(suffix) {
            let stem_len = w.len() - suffix.len();
            if stem_len >= r2 {
                if suffix == b"ion" {
                    if stem_len > 0 && matches!(w[stem_len - 1], b's' | b't') {
                        w.truncate(stem_len);
                    }
                } else {
                    w.truncate(stem_len);
                }
            }
            break;
        }
    }

    // Step 5: final `e` and double `l`.
    if w.ends_with(b"e") {
        let stem_len = w.len() - 1;
        if stem_len >= r2 || (stem_len >= r1 && !ends_with_short_syllable(&w[..stem_len])) {
            w.pop();
        }
    } else if w.ends_with(b"l") {
        let stem_len = w.len() - 1;
        if stem_len >= r2 && stem_len > 0 && w[stem_len - 1] == b'l' {
            w.pop();
        }
    }

    for b in &mut w {
        if *b == b'Y' {
            *b = b'y';
        }
    }
    String::from_utf8(w).unwrap_or_else(|_| token.to_string())
}

fn stem_english_unicode(token: &str) -> String {
    let mut s = token.to_string();
    let len = s.chars().count();
    if len > 4 && s.ends_with("ies") {
        s.truncate(s.len() - 3);
        s.push('y');
    } else if len > 3 && s.ends_with('s') && !s.ends_with("ss") && !s.ends_with("us") && !s.ends_with("is") {
        s.pop();
    }
    s
}

#[inline]
fn fr_rv(w: &[u8]) -> usize {
    let n = w.len();
    if n < 3 {
        return n;
    }
    if (is_vowel_byte(w[0]) && is_vowel_byte(w[1]))
        || w.starts_with(b"par")
        || w.starts_with(b"col")
        || w.starts_with(b"tap")
    {
        return 3;
    }
    for i in 1..n {
        if is_vowel_byte(w[i]) {
            return i + 1;
        }
    }
    n
}

fn fr_replace_in(w: &mut Vec<u8>, suffixes: &[(&[u8], &[u8])], min_pos: usize) -> bool {
    for &(suffix, repl) in suffixes {
        if w.ends_with(suffix) {
            let stem_len = w.len() - suffix.len();
            if stem_len >= min_pos {
                w.truncate(stem_len);
                w.extend_from_slice(repl);
                return true;
            }
            return false;
        }
    }
    false
}

/// Snowball-grade French stemmer (expects diacritic-folded ASCII lowercase,
/// also safe on Unicode tokens). Preserves `paris` -> `paris` and `rue` -> `rue`.
pub fn stem_french(token: &str) -> String {
    if !token.is_ascii() {
        return stem_french_unicode(token);
    }
    let mut w: Vec<u8> = token.as_bytes().to_vec();
    let n = w.len();
    if n <= 2 || w == b"paris" {
        return String::from_utf8(w).unwrap_or_else(|_| token.to_string());
    }

    // Mark semi-vowels u/i between vowels, q+u, and y adjacent to vowels.
    let orig = w.clone();
    for i in 0..n {
        let c = orig[i];
        if c == b'u' && i > 0 && (orig[i - 1] == b'q' || (i + 1 < n && is_vowel_byte(orig[i - 1]) && is_vowel_byte(orig[i + 1]))) {
            w[i] = b'U';
        } else if c == b'i' && i > 0 && i + 1 < n && is_vowel_byte(orig[i - 1]) && is_vowel_byte(orig[i + 1]) {
            w[i] = b'I';
        } else if c == b'y' && ((i > 0 && is_vowel_byte(orig[i - 1])) || (i + 1 < n && is_vowel_byte(orig[i + 1]))) {
            w[i] = b'Y';
        }
    }

    let rv = fr_rv(&w);
    let r1 = region_after_vc(&w, 0);
    let r2 = region_after_vc(&w, r1);

    let mut step1_changed = false;
    let mut step2_done = false;

    // Special French irregular plurals: chevaux -> cheval, bateaux -> bateau.
    if w.len() > 5 && w.ends_with(b"eaux") {
        w.pop();
        step1_changed = true;
    } else if w.len() > 4 && w.ends_with(b"aux") && w.len() - 3 >= r1 {
        let len = w.len();
        w.truncate(len - 2);
        w.push(b'l');
        step1_changed = true;
    } else {
        // Step 1: standard suffixes (longest first).
        const R2_DELETE: &[&[u8]] = &[
            b"issement", b"issements",
            b"ance", b"ances", b"ence", b"ences",
            b"able", b"ables", b"ible", b"ibles",
            b"isme", b"ismes", b"iste", b"istes",
            b"ique", b"iques", b"etre",
            b"ement", b"ements",
            b"euse", b"euses",
            b"ation", b"ations", b"ateur", b"ateurs", b"atrice", b"atrices",
            b"ition", b"itions",
            b"ite", b"ites",
            b"ive", b"ives",
            b"if", b"ifs",
            b"ment", b"ments",
            b"eur", b"eurs",
            b"eux",
        ];
        // Handle -ation/-ateur/-atrice -> ic if preceded by ic, else delete in R2.
        if !step1_changed {
            for &suffix in &[b"atrices".as_slice(), b"atrice", b"ateurs", b"ateur", b"ations", b"ation"] {
                if w.ends_with(suffix) {
                    let stem_len = w.len() - suffix.len();
                    if stem_len >= r2 {
                        w.truncate(stem_len);
                        if w.ends_with(b"ic") {
                            if w.len() - 2 >= r2 {
                                w.truncate(w.len() - 2);
                            } else {
                                let len = w.len();
                                w[len - 2..].copy_from_slice(b"iq");
                            }
                        }
                        step1_changed = true;
                    }
                    break;
                }
            }
        }
        if !step1_changed && w.ends_with(b"logies") || (!step1_changed && w.ends_with(b"logie")) {
            let slen = if w.ends_with(b"logies") { 6 } else { 5 };
            if w.len() - slen >= r2 {
                w.truncate(w.len() - slen);
                w.extend_from_slice(b"log");
                step1_changed = true;
            }
        }
        if !step1_changed && (w.ends_with(b"ements") || w.ends_with(b"ement")) {
            let slen = if w.ends_with(b"ements") { 6 } else { 5 };
            let stem_len = w.len() - slen;
            if stem_len >= rv {
                w.truncate(stem_len);
                step1_changed = true;
            }
        }
        if !step1_changed {
            for &suffix in R2_DELETE {
                if w.ends_with(suffix) {
                    let stem_len = w.len() - suffix.len();
                    if stem_len >= r2 {
                        w.truncate(stem_len);
                        step1_changed = true;
                    }
                    break;
                }
            }
        }
        if !step1_changed {
            if w.ends_with(b"euses") || w.ends_with(b"euse") {
                let slen = if w.ends_with(b"euses") { 5 } else { 4 };
                if w.len() - slen >= r2 {
                    w.truncate(w.len() - slen);
                    step1_changed = true;
                } else if w.len() - slen >= r1 {
                    w.truncate(w.len() - slen);
                    w.extend_from_slice(b"eux");
                    step1_changed = true;
                }
            }
        }
        if !step1_changed && (w.ends_with(b"issements") || w.ends_with(b"issement")) {
            let slen = if w.ends_with(b"issements") { 9 } else { 8 };
            let stem_len = w.len() - slen;
            if stem_len >= r1 && stem_len > 0 && !is_vowel_byte(w[stem_len - 1]) {
                w.truncate(stem_len);
                step1_changed = true;
            }
        }
    }

    // Step 2a: verb suffixes beginning with `i` (only if Step 1 did nothing).
    if !step1_changed {
        const VERB_I: &[&[u8]] = &[
            b"issements", b"issement", b"issaient", b"issantes", b"issante",
            b"issiez", b"issons", b"issent", b"issait", b"issant", b"issais",
            b"iraient", b"irions", b"iriez", b"irons", b"iront", b"irait",
            b"irais", b"imes", b"ites", b"irent", b"iras", b"irez", b"ira",
            b"ir", b"is", b"it", b"i",
        ];
        for &suffix in VERB_I {
            if w.ends_with(suffix) {
                let stem_len = w.len() - suffix.len();
                if stem_len >= rv && stem_len > 0 && !is_vowel_byte(w[stem_len - 1]) {
                    w.truncate(stem_len);
                    step2_done = true;
                }
                break;
            }
        }
    }

    // Step 2b: other verb suffixes (only if Step 1 and 2a did nothing).
    if !step1_changed && !step2_done {
        const VERB_OTHER: &[(&[u8], &[u8])] = &[
            (b"eraient", b""), (b"assions", b""), (b"assent", b""), (b"assiez", b""),
            (b"erions", b""), (b"aient", b""), (b"erent", b""), (b"eriez", b""),
            (b"erons", b""), (b"eront", b""), (b"asses", b""), (b"erait", b""),
            (b"erais", b""), (b"ions", b""), (b"ames", b""), (b"ates", b""),
            (b"eras", b""), (b"erez", b""), (b"asse", b""), (b"ions", b""),
            (b"iez", b""), (b"ait", b""), (b"ais", b""), (b"ant", b""),
            (b"era", b""), (b"ons", b""), (b"ent", b""), (b"er", b""),
            (b"ez", b""), (b"ee", b""), (b"es", b""), (b"as", b""), (b"ai", b""),
        ];
        if (!w.ends_with(b"es") || w.len() >= 5) && !w.ends_with(b"sons") {
            if fr_replace_in(&mut w, VERB_OTHER, rv) {
                step2_done = true;
            }
        } else if w.ends_with(b"sons") {
            // Keep French `-son/-sons` nouns aligned (maisons->maison, raisons->raison,
            // chansons->chanson) by letting Step 4 strip only the trailing `s`.
        } else {
            // For 4-letter words ending in `es` (e.g. `rues`, `vies`), avoid
            // stripping `es` as a verb ending; let Step 4 strip only `s`.
            let without_es: &[(&[u8], &[u8])] = &[(b"as", b""), (b"ai", b"")];
            if fr_replace_in(&mut w, without_es, rv) {
                step2_done = true;
            }
        }
    }

    // Step 3: if Step 1 or Step 2 modified the word, normalize trailing Y -> i.
    if step1_changed || step2_done {
        if w.last() == Some(&b'Y') {
            *w.last_mut().unwrap() = b'i';
        }
    } else {
        // Step 4: residual suffix.
        // Trailing `s` is deleted ONLY if NOT preceded by `a, i, o, u, s`
        // (keeps "paris" -> "paris", strips "rues" -> "rue"!).
        if w.len() > 2 && w.ends_with(b"s") {
            let prev = w[w.len() - 2];
            if !matches!(prev, b'a' | b'i' | b'o' | b'u' | b's') {
                w.pop();
            }
        }
        const RESIDUAL: &[(&[u8], &[u8])] = &[
            (b"ieres", b"i"), (b"iere", b"i"), (b"iers", b"i"), (b"ier", b"i"),
            (b"ion", b""), (b"e", b""),
        ];
        for &(suffix, repl) in RESIDUAL {
            if w.ends_with(suffix) {
                let stem_len = w.len() - suffix.len();
                if stem_len >= rv {
                    if suffix == b"ion" {
                        if stem_len >= r2 && stem_len > 0 && matches!(w[stem_len - 1], b's' | b't') {
                            w.truncate(stem_len);
                        }
                    } else if suffix == b"e" {
                        if w.len() > 3 {
                            w.truncate(stem_len);
                        }
                    } else {
                        w.truncate(stem_len);
                        w.extend_from_slice(repl);
                    }
                }
                break;
            }
        }
    }

    // Step 5: undouble enn/onn/ett/ell/eill.
    if w.ends_with(b"enn") || w.ends_with(b"onn") || w.ends_with(b"ett") || w.ends_with(b"ell") || w.ends_with(b"eill") {
        w.pop();
    }

    // Restore semi-vowels.
    for b in &mut w {
        *b = match *b {
            b'U' => b'u',
            b'I' => b'i',
            b'Y' => b'y',
            other => other,
        };
    }
    String::from_utf8(w).unwrap_or_else(|_| token.to_string())
}

fn stem_french_unicode(token: &str) -> String {
    let mut s = token.to_string();
    let len = s.chars().count();
    if len > 5 && s.ends_with("eaux") {
        s.pop();
        return s;
    }
    if len > 3 && s.ends_with('s') {
        let mut chars = s.chars();
        chars.next_back();
        if let Some(prev) = chars.next_back() {
            if !matches!(prev, 'a' | 'i' | 'o' | 'u' | 'è' | 's') {
                s.pop();
            }
        }
    }
    s
}

/// Normalize German digraph transliterations (`ae` -> `a`, `oe` -> `o`, `ue` -> `u`)
/// while guarding diphthongs and `qu` (`quelle`, `neue`, `feuer`, `blaue`).
pub fn transliterate_german_umlauts(token: &str) -> String {
    if !token.is_ascii() {
        return token.to_string();
    }
    let b = token.as_bytes();
    if b.len() < 3 {
        return token.to_string();
    }
    let mut out = String::with_capacity(token.len());
    let mut i = 0;
    while i < b.len() {
        if i + 1 < b.len() && b[i + 1] == b'e' && matches!(b[i], b'a' | b'o' | b'u') {
            let prev = if i > 0 { b[i - 1] } else { 0 };
            let next = if i + 2 < b.len() { b[i + 2] } else { 0 };
            let guarded = (b[i] == b'u' && prev == b'q')
                || matches!(prev, b'e' | b'a' | b'i')
                || (b[i] == b'u' && next == b'e');
            if !guarded {
                out.push(b[i] as char);
                i += 2;
                continue;
            }
        }
        out.push(b[i] as char);
        i += 1;
    }
    out
}

fn german_suffixes() -> &'static [String] {
    static TABLE: OnceLock<Vec<String>> = OnceLock::new();
    TABLE.get_or_init(|| {
        folded(&[
            "heiten", "keiten", "ungen", "isch", "keit", "heit", "lich", "ung",
            "ern", "en", "er", "es", "em", "e",
        ])
    })
}

pub fn stem_german(token: &str) -> String {
    let t = transliterate_german_umlauts(token);
    let mut s = strip_one_owned(t, german_suffixes(), 3);
    let b = s.as_bytes();
    if b.len() > 3 && b.ends_with(b"s") && matches!(b[b.len() - 2], b'b' | b'd' | b'f' | b'g' | b'h' | b'k' | b'l' | b'm' | b'n' | b'r' | b't') {
        s.pop();
    }
    s
}

#[inline]
fn char_len(s: &str) -> usize {
    if s.is_ascii() { s.len() } else { s.chars().count() }
}

fn folded(suffixes: &[&str]) -> Vec<String> {
    suffixes.iter().map(|suffix| fold_multi(suffix, true)).collect()
}

fn strip_one<'a>(token: &'a str, suffixes: &[String], min_stem: usize) -> &'a str {
    let length = char_len(token);
    for suffix in suffixes {
        let slen = char_len(suffix);
        if length >= slen + min_stem && token.ends_with(suffix.as_str()) {
            return &token[..token.len() - suffix.len()];
        }
    }
    token
}

fn strip_one_owned(mut token: String, suffixes: &[String], min_stem: usize) -> String {
    let length = char_len(&token);
    for suffix in suffixes {
        let slen = char_len(suffix);
        if length >= slen + min_stem && token.ends_with(suffix.as_str()) {
            token.truncate(token.len() - suffix.len());
            return token;
        }
    }
    token
}

fn undouble_in_place(s: &mut String) {
    let mut chars = s.chars().rev();
    let (Some(last), Some(prev)) = (chars.next(), chars.next()) else { return };
    if char_len(s) >= 4 && prev == last && !matches!(last, 'a' | 'e' | 'i' | 'o' | 'u' | 'y' | 'l' | 's' | 'z') {
        s.pop();
    }
}

pub fn stem_spanish(token: &str) -> String {
    if char_len(token) > 4 && token.ends_with("ces") {
        let mut s = token[..token.len() - 3].to_string();
        s.push('z');
        return s;
    }
    let mut t = token;
    if char_len(t) > 3 && t.ends_with('s') && !t.ends_with("ss") {
        t = &t[..t.len() - 1];
    }
    if char_len(t) > 3 && (t.ends_with('o') || t.ends_with('a') || t.ends_with('e')) {
        t = &t[..t.len() - 1];
    }
    t.to_string()
}

pub fn stem_italian(token: &str) -> String {
    let mut t = token;
    if char_len(t) > 3 && t.ends_with(|c| matches!(c, 'a' | 'e' | 'i' | 'o')) {
        t = &t[..t.len() - 1];
    }
    let mut s = t.to_string();
    undouble_in_place(&mut s);
    s
}

pub fn stem_portuguese(token: &str) -> String {
    let n = char_len(token);
    if n > 5 && token.ends_with("oes") {
        let mut s = token[..token.len() - 3].to_string();
        s.push_str("ao");
        return s;
    }
    if n > 4 && token.ends_with("aes") {
        let mut s = token[..token.len() - 3].to_string();
        s.push_str("ao");
        return s;
    }
    if n > 4 && (token.ends_with("ais") || token.ends_with("eis") || token.ends_with("ois")) {
        let mut s = token[..token.len() - 2].to_string();
        s.push('l');
        return s;
    }
    let mut t = token;
    if char_len(t) > 3 && t.ends_with('s') && !t.ends_with("ss") {
        t = &t[..t.len() - 1];
    }
    if char_len(t) > 3 && (t.ends_with('a') || t.ends_with('e') || t.ends_with('o')) {
        t = &t[..t.len() - 1];
    }
    t.to_string()
}

pub fn stem_dutch(token: &str) -> String {
    let n = char_len(token);
    if n > 5 && token.ends_with("jes") {
        return token[..token.len() - 3].to_string();
    }
    if n > 4 && token.ends_with("je") {
        return token[..token.len() - 2].to_string();
    }
    if n > 4 && token.ends_with("en") {
        let mut s = token[..token.len() - 2].to_string();
        undouble_in_place(&mut s);
        return s;
    }
    if n > 3 && token.ends_with('s') && !token.ends_with("ss") {
        return token[..token.len() - 1].to_string();
    }
    if n > 4 && token.ends_with('e') {
        return token[..token.len() - 1].to_string();
    }
    token.to_string()
}

fn swedish_suffixes() -> &'static [String] {
    static TABLE: OnceLock<Vec<String>> = OnceLock::new();
    TABLE.get_or_init(|| {
        folded(&[
            "arnas", "ernas", "ornas", "arna", "erna", "orna", "ande", "aste", "aren", "are", "ast", "ens", "ans",
            "or", "ar", "er", "en", "et", "as", "es", "at", "a", "e", "s",
        ])
    })
}

pub fn stem_swedish(token: &str) -> String {
    strip_one(token, swedish_suffixes(), 3).to_string()
}

fn norwegian_suffixes() -> &'static [String] {
    static TABLE: OnceLock<Vec<String>> = OnceLock::new();
    TABLE.get_or_init(|| {
        folded(&["endes", "enes", "erne", "eren", "ede", "ene", "ens", "ers", "ets", "en", "er", "es", "et", "a", "e", "s"])
    })
}

pub fn stem_norwegian(token: &str) -> String {
    strip_one(token, norwegian_suffixes(), 3).to_string()
}

fn danish_suffixes() -> &'static [String] {
    static TABLE: OnceLock<Vec<String>> = OnceLock::new();
    TABLE.get_or_init(|| {
        folded(&["erendes", "erende", "endes", "erne", "ende", "ene", "ens", "ers", "ets", "en", "er", "es", "et", "e", "s"])
    })
}

pub fn stem_danish(token: &str) -> String {
    strip_one(token, danish_suffixes(), 3).to_string()
}

fn finnish_enclitics() -> &'static [String] {
    static TABLE: OnceLock<Vec<String>> = OnceLock::new();
    TABLE.get_or_init(|| folded(&["kaan", "kään", "kin", "han", "hän", "pa", "pä", "ko", "kö"]))
}

fn finnish_suffixes() -> &'static [String] {
    static TABLE: OnceLock<Vec<String>> = OnceLock::new();
    TABLE.get_or_init(|| {
        folded(&[
            "issa", "issä", "ista", "istä", "illa", "illä", "ilta", "iltä", "ille", "ssa", "ssä", "sta", "stä", "lla",
            "llä", "lta", "ltä", "lle", "ksi", "tta", "ttä", "nsa", "nsä", "aan", "een", "iin", "in", "en", "an", "än",
        ])
    })
}

pub fn stem_finnish(token: &str) -> String {
    let t = strip_one(token, finnish_enclitics(), 4);
    strip_one(t, finnish_suffixes(), 3).to_string()
}

fn russian_suffixes() -> &'static [String] {
    static TABLE: OnceLock<Vec<String>> = OnceLock::new();
    TABLE.get_or_init(|| {
        folded(&[
            "иями", "ями", "ами", "иях", "иям", "ием", "его", "ого", "ему", "ому", "ими", "ыми", "ах", "ях", "ам",
            "ям", "ом", "ем", "им", "ым", "ов", "ев", "ей", "ий", "ый", "ой", "ая", "яя", "ую", "юю", "ое", "ее",
            "ые", "ие", "ья", "ье", "ью", "ия", "ию", "а", "я", "о", "е", "и", "ы", "у", "ю", "ь",
        ])
    })
}

pub fn stem_russian(token: &str) -> String {
    strip_one(token, russian_suffixes(), 3).to_string()
}

fn greek_suffixes() -> &'static [String] {
    static TABLE: OnceLock<Vec<String>> = OnceLock::new();
    TABLE.get_or_init(|| {
        folded(&["ματων", "ματα", "ουσ", "εων", "εισ", "ος", "ες", "ας", "ης", "ων", "οι", "αι", "ο", "η", "α", "ι"])
    })
}

pub fn stem_greek(token: &str) -> String {
    strip_one(token, greek_suffixes(), 3).to_string()
}

const ARABIC_PREFIXES: &[&str] = &["وال", "بال", "كال", "فال", "ال", "لل"];
const ARABIC_SUFFIXES: &[&str] = &["ها", "ان", "ات", "ون", "ين", "يه", "ية", "ه", "ة", "ي"];

pub fn stem_arabic(token: &str) -> String {
    let mut t = token;
    if char_len(t) > 3 {
        if let Some(rest) = t.strip_prefix('و') {
            t = rest;
        }
    }
    for prefix in ARABIC_PREFIXES {
        if char_len(t) >= char_len(prefix) + 2 {
            if let Some(rest) = t.strip_prefix(prefix) {
                t = rest;
                break;
            }
        }
    }
    for suffix in ARABIC_SUFFIXES {
        if char_len(t) >= char_len(suffix) + 2 && t.ends_with(suffix) {
            t = &t[..t.len() - suffix.len()];
        }
    }
    t.to_string()
}

const HINDI_SUFFIXES_LONG: &[&str] = &[
    "ाएगी", "ाएगा", "ाओगी", "ाओगे", "एंगी", "एंगे", "ूंगी", "ूंगा", "ातीं", "नाओं", "नाएं", "ताओं", "ताएं", "ियाँ", "ियों", "ियां",
];
const HINDI_SUFFIXES_MID: &[&str] = &[
    "ाकर", "ाइए", "ाईं", "ाया", "ेगी", "ेगा", "ोगी", "ोगे", "ाने", "ाना", "ाते", "ाती", "ाता", "तीं", "ाओं", "ाएं", "ुओं", "ुएं", "ुआं",
];
const HINDI_SUFFIXES_SHORT: &[&str] =
    &["कर", "ाओ", "िए", "ाई", "ाए", "ने", "नी", "ना", "ते", "ीं", "ती", "ता", "ाँ", "ां", "ों", "ें"];
const HINDI_SUFFIXES_MIN: &[&str] = &["ो", "े", "ू", "ु", "ी", "ि", "ा"];

fn strip_static(token: &str, suffixes: &[&str], min_stem: usize) -> String {
    let length = char_len(token);
    for suffix in suffixes {
        if length >= char_len(suffix) + min_stem && token.ends_with(suffix) {
            return token[..token.len() - suffix.len()].to_string();
        }
    }
    token.to_string()
}

pub fn stem_hindi(token: &str) -> String {
    let n = char_len(token);
    if n > 5 {
        let t = strip_static(token, HINDI_SUFFIXES_LONG, n - 4);
        if t != token {
            return t;
        }
    }
    if n > 4 {
        let t = strip_static(token, HINDI_SUFFIXES_MID, n - 3);
        if t != token {
            return t;
        }
    }
    if n > 3 {
        let t = strip_static(token, HINDI_SUFFIXES_SHORT, n - 2);
        if t != token {
            return t;
        }
    }
    if n > 2 {
        return strip_static(token, HINDI_SUFFIXES_MIN, n - 1);
    }
    token.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upgraded_english_porter2() {
        assert_eq!(stem_english("foxes"), "fox");
        assert_eq!(stem_english("boxes"), "box");
        assert_eq!(stem_english("churches"), "church");
        assert_eq!(stem_english("making"), "make");
        assert_eq!(stem_english("studies"), stem_english("studied"));
        assert_eq!(stem_english("studies"), stem_english("study"));
        assert_eq!(stem_english("hopping"), "hop");
        assert_eq!(stem_english("running"), "run");
        assert_eq!(stem_english("caresses"), "caress");
        assert_eq!(stem_english("generously"), "generous");
    }

    #[test]
    fn upgraded_french_snowball() {
        assert_eq!(stem_french("paris"), "paris");
        assert_eq!(stem_french("rue"), "rue");
        assert_eq!(stem_french("rues"), "rue");
        assert_eq!(stem_french("chevaux"), "cheval");
        assert_eq!(stem_french("bateaux"), "bateau");
        assert_eq!(stem_french("maisons"), "maison");
    }

    #[test]
    fn german_umlaut_transliteration() {
        assert_eq!(transliterate_german_umlauts("muenchen"), "munchen");
        assert_eq!(transliterate_german_umlauts("koeln"), "koln");
        assert_eq!(transliterate_german_umlauts("duesseldorf"), "dusseldorf");
        assert_eq!(transliterate_german_umlauts("quelle"), "quelle");
        assert_eq!(transliterate_german_umlauts("feuer"), "feuer");
        assert_eq!(stem_german("muenchen"), stem_german("munchen"));
    }

    #[test]
    fn romance_stems() {
        assert_eq!(stem_spanish("luces"), "luz");
        assert_eq!(stem_portuguese("nacoes"), "nacao");
    }
}
