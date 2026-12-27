//! Fast Rayon-parallel single-pass HTML5 crawler & extractor for static sites.
//!
//! Features:
//! - Comprehensive HTML5 named + decimal/hex numeric entity decoding.
//! - Inline-safe word joining (`<em>Range</em>find` -> `Rangefind`).
//! - Strips `<script>`, `<style>`, `<noscript>`, `<svg>`, `<math>`, `<iframe>`,
//!   `<canvas>`, `<template>`, `<object>`, plus `aria-hidden="true"`, `inert`,
//!   `hidden`, `data-rangefind-ignore`, and inline `display:none`.
//! - Supports `data-rangefind-body` scoping (keeps `<head>` metadata).
//! - Extracts `h1`–`h6` + `#id` section anchors, separate `code` blocks,
//!   `og:title`, `description`, and `<html lang>`.
//! - Optional incremental `xxh3-64` hash cache to skip unchanged files.
use crate::{build_from_rows, Config, Field};
use anyhow::{ensure, Context, Result};
use rangefind::codec::object_store::xxh3_64;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

#[derive(Clone, Debug)]
pub struct HtmlBuildOptions {
    pub input: PathBuf,
    pub output: PathBuf,
    pub base_url: String,
    pub excludes: Vec<String>,
    pub cache: Option<PathBuf>,
    pub config: Option<Config>,
}

#[derive(Serialize, Deserialize)]
struct CacheEntry {
    xxh3: String,
    doc: Value,
}

fn default_html_config() -> Config {
    Config {
        id_path: "id".into(),
        url_path: "url".into(),
        fields: vec![
            Field {
                name: "title".into(),
                phrase: true,
                weight: 4.5,
                b: 0.55,
                ..Default::default()
            },
            Field {
                name: "headings".into(),
                phrase: true,
                weight: 2.5,
                b: 0.65,
                ..Default::default()
            },
            Field {
                name: "description".into(),
                weight: 1.5,
                b: 0.7,
                ..Default::default()
            },
            Field {
                name: "body".into(),
                weight: 1.0,
                b: 0.75,
                ..Default::default()
            },
            Field {
                name: "code".into(),
                weight: 0.4,
                b: 0.85,
                ..Default::default()
            },
        ],
        ..Default::default()
    }
}

/// Glob matching supporting `*`, `**`, and `?` over `/` paths.
fn glob_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    fn go(p: &[char], t: &[char]) -> bool {
        let (mut pi, mut ti) = (0usize, 0usize);
        let mut star: Option<(usize, usize, bool)> = None; // (next_pi, next_ti, cross_slash)
        while ti < t.len() {
            if pi < p.len() && p[pi] == '*' {
                let double = pi + 1 < p.len() && p[pi + 1] == '*';
                if double {
                    while pi < p.len() && p[pi] == '*' {
                        pi += 1;
                    }
                    if pi < p.len() && p[pi] == '/' {
                        pi += 1;
                    }
                    star = Some((pi, ti, true));
                } else {
                    pi += 1;
                    star = Some((pi, ti, false));
                }
            } else if pi < p.len() && (p[pi] == '?' && t[ti] != '/' || p[pi] == t[ti]) {
                pi += 1;
                ti += 1;
            } else if let Some((sp, st, cross)) = star {
                if !cross && t[st] == '/' {
                    return false;
                }
                let next_ti = st + 1;
                star = Some((sp, next_ti, cross));
                pi = sp;
                ti = next_ti;
            } else {
                return false;
            }
        }
        while pi < p.len() && (p[pi] == '*' || p[pi] == '/') {
            if p[pi] == '*' {
                pi += 1;
            } else {
                break;
            }
        }
        pi == p.len()
    }
    go(&p, &t)
}

fn collect_html_files(root: &Path, dir: &Path, excludes: &[String], out: &mut Vec<(String, PathBuf)>) -> Result<()> {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .with_context(|| format!("reading {}", dir.display()))?
        .collect::<std::io::Result<_>>()?;
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let path = entry.path();
        let file_type = entry.file_type()?;
        if file_type.is_symlink() {
            continue;
        }
        let rel = path
            .strip_prefix(root)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        if excludes.iter().any(|pat| glob_match(pat, &rel) || glob_match(pat, entry.file_name().to_string_lossy().as_ref())) {
            continue;
        }
        if file_type.is_dir() {
            collect_html_files(root, &path, excludes, out)?;
        } else if file_type.is_file() {
            let ext = path
                .extension()
                .and_then(|e| e.to_str())
                .map(|e| e.to_ascii_lowercase());
            if matches!(ext.as_deref(), Some("html" | "htm")) {
                out.push((rel, path));
            }
        }
    }
    Ok(())
}

fn rel_to_url(rel: &str, base_url: &str) -> String {
    let base = if base_url.is_empty() { "/" } else { base_url };
    let base = base.trim_end_matches('/');
    let trimmed = if rel == "index.html" || rel == "index.htm" {
        ""
    } else if let Some(prefix) = rel.strip_suffix("/index.html").or_else(|| rel.strip_suffix("/index.htm")) {
        prefix
    } else {
        rel
    };
    if trimmed.is_empty() {
        format!("{base}/")
    } else if rel.ends_with("/index.html") || rel.ends_with("/index.htm") {
        format!("{base}/{trimmed}/")
    } else {
        format!("{base}/{trimmed}")
    }
}

fn named_entity(name: &str) -> Option<&'static str> {
    Some(match name {
        "amp" => "&",
        "lt" => "<",
        "gt" => ">",
        "quot" => "\"",
        "apos" => "'",
        "nbsp" => " ",
        "ensp" | "emsp" | "thinsp" => " ",
        "shy" | "zwnj" | "zwj" => "",
        "copy" => "©",
        "reg" => "®",
        "trade" => "™",
        "euro" => "€",
        "pound" => "£",
        "yen" => "¥",
        "cent" => "¢",
        "deg" => "°",
        "times" => "×",
        "divide" => "÷",
        "plusmn" => "±",
        "middot" => "·",
        "bull" => "•",
        "hellip" => "…",
        "ndash" => "–",
        "mdash" => "—",
        "minus" => "−",
        "lsquo" => "‘",
        "rsquo" => "’",
        "ldquo" => "“",
        "rdquo" => "”",
        "sbquo" => "‚",
        "bdquo" => "„",
        "laquo" => "«",
        "raquo" => "»",
        "lsaquo" => "‹",
        "rsaquo" => "›",
        "sect" => "§",
        "para" => "¶",
        "dagger" => "†",
        "Dagger" => "‡",
        "larr" => "←",
        "rarr" => "→",
        "uarr" => "↑",
        "darr" => "↓",
        "harr" => "↔",
        "ne" => "≠",
        "le" => "≤",
        "ge" => "≥",
        "infin" => "∞",
        "frac12" => "½",
        "frac14" => "¼",
        "frac34" => "¾",
        // Latin-1 & French/European accented letters.
        "Agrave" => "À",
        "Aacute" => "Á",
        "Acirc" => "Â",
        "Atilde" => "Ã",
        "Auml" => "Ä",
        "Aring" => "Å",
        "AElig" => "Æ",
        "Ccedil" => "Ç",
        "Egrave" => "È",
        "Eacute" => "É",
        "Ecirc" => "Ê",
        "Euml" => "Ë",
        "Igrave" => "Ì",
        "Iacute" => "Í",
        "Icirc" => "Î",
        "Iuml" => "Ï",
        "ETH" => "Ð",
        "Ntilde" => "Ñ",
        "Ograve" => "Ò",
        "Oacute" => "Ó",
        "Ocirc" => "Ô",
        "Otilde" => "Õ",
        "Ouml" => "Ö",
        "Oslash" => "Ø",
        "OElig" => "Œ",
        "Ugrave" => "Ù",
        "Uacute" => "Ú",
        "Ucirc" => "Û",
        "Uuml" => "Ü",
        "Yacute" => "Ý",
        "Yuml" => "Ÿ",
        "THORN" => "Þ",
        "szlig" => "ß",
        "agrave" => "à",
        "aacute" => "á",
        "acirc" => "â",
        "atilde" => "ã",
        "auml" => "ä",
        "aring" => "å",
        "aelig" => "æ",
        "ccedil" => "ç",
        "egrave" => "è",
        "eacute" => "é",
        "ecirc" => "ê",
        "euml" => "ë",
        "igrave" => "ì",
        "iacute" => "í",
        "icirc" => "î",
        "iuml" => "ï",
        "eth" => "ð",
        "ntilde" => "ñ",
        "ograve" => "ò",
        "oacute" => "ó",
        "ocirc" => "ô",
        "otilde" => "õ",
        "ouml" => "ö",
        "oslash" => "ø",
        "oelig" => "œ",
        "ugrave" => "ù",
        "uacute" => "ú",
        "ucirc" => "û",
        "uuml" => "ü",
        "yacute" => "ý",
        "yuml" => "ÿ",
        "thorn" => "þ",
        "micro" => "µ",
        "iexcl" => "¡",
        "iquest" => "¿",
        "ordf" => "ª",
        "ordm" => "º",
        "not" => "¬",
        "macr" => "¯",
        "acute" => "´",
        "cedil" => "¸",
        "sup1" => "¹",
        "sup2" => "²",
        "sup3" => "³",
        "prime" => "′",
        "Prime" => "″",
        "permil" => "‰",
        _ => return None,
    })
}

fn decode_entities(input: &str) -> String {
    if !input.contains('&') {
        return input.to_owned();
    }
    let mut out = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'&' {
            if let Some(semi_rel) = bytes[i + 1..bytes.len().min(i + 16)]
                .iter()
                .position(|&b| b == b';')
            {
                let entity = &input[i + 1..i + 1 + semi_rel];
                if let Some(hex_str) = entity.strip_prefix("#x").or_else(|| entity.strip_prefix("#X")) {
                    if let Ok(code) = u32::from_str_radix(hex_str, 16) {
                        if let Some(ch) = char::from_u32(code) {
                            out.push(ch);
                            i += semi_rel + 2;
                            continue;
                        }
                    }
                } else if let Some(dec_str) = entity.strip_prefix('#') {
                    if let Ok(code) = dec_str.parse::<u32>() {
                        if let Some(ch) = char::from_u32(code) {
                            out.push(ch);
                            i += semi_rel + 2;
                            continue;
                        }
                    }
                } else if let Some(rep) = named_entity(entity) {
                    out.push_str(rep);
                    i += semi_rel + 2;
                    continue;
                }
            }
        }
        let ch = input[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn is_void_tag(tag: &str) -> bool {
    matches!(
        tag,
        "area"
            | "base"
            | "br"
            | "col"
            | "embed"
            | "hr"
            | "img"
            | "input"
            | "link"
            | "meta"
            | "param"
            | "source"
            | "track"
            | "wbr"
    )
}

fn is_raw_skip_tag(tag: &str) -> bool {
    matches!(
        tag,
        "script"
            | "style"
            | "noscript"
            | "svg"
            | "math"
            | "iframe"
            | "canvas"
            | "template"
            | "object"
    )
}

fn is_inline_tag(tag: &str) -> bool {
    matches!(
        tag,
        "a" | "abbr"
            | "b"
            | "bdi"
            | "bdo"
            | "cite"
            | "code"
            | "data"
            | "dfn"
            | "em"
            | "i"
            | "kbd"
            | "mark"
            | "q"
            | "rp"
            | "rt"
            | "ruby"
            | "s"
            | "samp"
            | "small"
            | "span"
            | "strong"
            | "sub"
            | "sup"
            | "time"
            | "u"
            | "var"
            | "wbr"
    )
}

fn heading_level(tag: &str) -> Option<u8> {
    match tag {
        "h1" => Some(1),
        "h2" => Some(2),
        "h3" => Some(3),
        "h4" => Some(4),
        "h5" => Some(5),
        "h6" => Some(6),
        _ => None,
    }
}

fn has_display_none(style: &str) -> bool {
    let compact: String = style
        .bytes()
        .filter(|b| !b.is_ascii_whitespace())
        .map(|b| b.to_ascii_lowercase() as char)
        .collect();
    compact.contains("display:none")
}

struct ParsedTag<'a> {
    closing: bool,
    self_closing: bool,
    name: String,
    attrs: Vec<(String, &'a str)>,
}

fn parse_tag(raw: &str) -> Option<ParsedTag<'_>> {
    let mut s = raw.trim();
    if s.is_empty() || s.starts_with('!') || s.starts_with('?') {
        return None;
    }
    let closing = if let Some(rest) = s.strip_prefix('/') {
        s = rest.trim_start();
        true
    } else {
        false
    };
    let self_closing = if let Some(rest) = s.strip_suffix('/') {
        s = rest.trim_end();
        true
    } else {
        false
    };
    let name_end = s
        .find(|c: char| c.is_ascii_whitespace() || c == '/')
        .unwrap_or(s.len());
    if name_end == 0 {
        return None;
    }
    let name = s[..name_end].to_ascii_lowercase();
    let mut attrs = Vec::new();
    let mut rest = &s[name_end..];
    while !closing {
        rest = rest.trim_start();
        if rest.is_empty() {
            break;
        }
        let k_end = rest
            .find(|c: char| c.is_ascii_whitespace() || c == '=')
            .unwrap_or(rest.len());
        if k_end == 0 {
            break;
        }
        let key = rest[..k_end].to_ascii_lowercase();
        rest = rest[k_end..].trim_start();
        let val = if let Some(after_eq) = rest.strip_prefix('=') {
            let v = after_eq.trim_start();
            if let Some(q) = v.chars().next().filter(|&c| c == '"' || c == '\'') {
                let inner = &v[1..];
                let q_end = inner.find(q).unwrap_or(inner.len());
                rest = if q_end < inner.len() {
                    &inner[q_end + 1..]
                } else {
                    ""
                };
                &inner[..q_end]
            } else {
                let v_end = v.find(|c: char| c.is_ascii_whitespace()).unwrap_or(v.len());
                rest = &v[v_end..];
                &v[..v_end]
            }
        } else {
            ""
        };
        attrs.push((key, val));
    }
    Some(ParsedTag {
        closing,
        self_closing,
        name,
        attrs,
    })
}

fn attr_value<'a>(attrs: &[(String, &'a str)], name: &str) -> Option<&'a str> {
    attrs
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| *v)
}

fn has_attr(attrs: &[(String, &str)], name: &str) -> bool {
    attrs.iter().any(|(k, _)| k == name)
}

fn append_text(target: &mut String, text: &str, need_space: &mut bool) {
    if text.is_empty() {
        return;
    }
    let decoded = decode_entities(text);
    let mut saw_ws = false;
    for ch in decoded.chars() {
        if ch.is_whitespace() {
            saw_ws = true;
            if !target.is_empty() && !target.ends_with(' ') {
                *need_space = true;
            }
        } else {
            if (*need_space || saw_ws) && !target.is_empty() && !target.ends_with(' ') {
                target.push(' ');
            }
            target.push(ch);
            *need_space = false;
            saw_ws = false;
        }
    }
}

struct StackFrame {
    tag: String,
    ignored: bool,
    scoped_body: bool,
    raw_skip: bool,
    in_pre: bool,
    in_title: bool,
    heading: Option<u8>,
    id: Option<String>,
}

/// Extract a structured document JSON object from raw HTML bytes.
pub fn extract_html_document(html: &str, url: &str, rel_path: &str) -> Value {
    let mut stack: Vec<StackFrame> = Vec::with_capacity(32);
    let mut ignore_depth = 0usize;
    let mut raw_skip_depth = 0usize;
    let mut raw_skip_tag: Option<String> = None;
    let mut scoped_depth = 0usize;
    let mut pre_depth = 0usize;
    let mut title_depth = 0usize;
    let mut heading_depth = 0usize;

    let mut html_lang = String::new();
    let mut doc_title = String::new();
    let mut og_title = String::new();
    let mut description = String::new();
    let mut headings_text = String::new();
    let mut body_text = String::new();
    let mut scoped_text = String::new();
    let mut code_text = String::new();
    let mut has_scoped_body = false;

    let mut body_space = false;
    let mut scoped_space = false;
    let mut code_space = false;
    let mut title_space = false;
    let mut heading_space = false;

    let mut sections: Vec<(String, u8, String, String)> = Vec::new(); // (id, level, title, body)
    let mut current_heading_title = String::new();
    let mut current_heading_id = String::new();
    let mut current_heading_level = 0u8;
    let mut current_section_body = String::new();
    let mut section_space = false;
    let mut in_head = false;

    let bytes = html.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'<' {
            // Comments.
            if html[i..].starts_with("<!--") {
                if let Some(end) = html[i + 4..].find("-->") {
                    i += 4 + end + 3;
                    continue;
                } else {
                    break;
                }
            }
            // Find closing `>` respecting quoted attributes.
            let mut j = i + 1;
            let mut quote: Option<u8> = None;
            while j < bytes.len() {
                let b = bytes[j];
                if let Some(q) = quote {
                    if b == q {
                        quote = None;
                    }
                } else if b == b'"' || b == b'\'' {
                    quote = Some(b);
                } else if b == b'>' {
                    break;
                }
                j += 1;
            }
            if j >= bytes.len() {
                break;
            }
            let inner = &html[i + 1..j];
            i = j + 1;

            let Some(parsed) = parse_tag(inner) else {
                continue;
            };

            // Inside `<script>`/`<style>`/`<svg>`/etc., only recognize matching closing tag.
            if let Some(ref skip_name) = raw_skip_tag {
                if parsed.closing && parsed.name == *skip_name {
                    raw_skip_tag = None;
                    raw_skip_depth = raw_skip_depth.saturating_sub(1);
                    if let Some(pos) = stack.iter().rposition(|f| f.tag == parsed.name && f.raw_skip) {
                        for popped in stack.drain(pos..) {
                            if popped.ignored {
                                ignore_depth = ignore_depth.saturating_sub(1);
                            }
                            if popped.scoped_body {
                                scoped_depth = scoped_depth.saturating_sub(1);
                            }
                            if popped.in_pre {
                                pre_depth = pre_depth.saturating_sub(1);
                            }
                        }
                    }
                }
                continue;
            }

            if parsed.closing {
                if parsed.name == "head" {
                    in_head = false;
                }
                if !is_inline_tag(&parsed.name) {
                    if body_text.len() > 0 && !body_text.ends_with(' ') {
                        body_space = true;
                    }
                    if scoped_text.len() > 0 && !scoped_text.ends_with(' ') {
                        scoped_space = true;
                    }
                    if !current_section_body.is_empty() && !current_section_body.ends_with(' ') {
                        section_space = true;
                    }
                }
                if let Some(pos) = stack.iter().rposition(|f| f.tag == parsed.name) {
                    for popped in stack.drain(pos..) {
                        if popped.ignored {
                            ignore_depth = ignore_depth.saturating_sub(1);
                        }
                        if popped.scoped_body {
                            scoped_depth = scoped_depth.saturating_sub(1);
                        }
                        if popped.raw_skip {
                            raw_skip_depth = raw_skip_depth.saturating_sub(1);
                        }
                        if popped.in_pre {
                            pre_depth = pre_depth.saturating_sub(1);
                        }
                        if popped.in_title {
                            title_depth = title_depth.saturating_sub(1);
                        }
                        if popped.heading.is_some() {
                            heading_depth = heading_depth.saturating_sub(1);
                            if heading_depth == 0 && !current_heading_title.trim().is_empty() {
                                if !headings_text.is_empty() {
                                    headings_text.push(' ');
                                }
                                headings_text.push_str(current_heading_title.trim());
                                current_section_body.clear();
                                section_space = false;
                            }
                        }
                    }
                }
                continue;
            }

            // Opening / void tag.
            match parsed.name.as_str() {
                "html" => {
                    if html_lang.is_empty() {
                        if let Some(lang) = attr_value(&parsed.attrs, "lang") {
                            html_lang = decode_entities(lang.trim());
                        }
                    }
                }
                "head" => in_head = true,
                "meta" => {
                    let name = attr_value(&parsed.attrs, "name")
                        .map(|s| s.to_ascii_lowercase());
                    let prop = attr_value(&parsed.attrs, "property")
                        .map(|s| s.to_ascii_lowercase());
                    if let Some(content) = attr_value(&parsed.attrs, "content") {
                        let val = decode_entities(content.trim());
                        if !val.is_empty() {
                            if prop.as_deref() == Some("og:title") && og_title.is_empty() {
                                og_title = val;
                            } else if (name.as_deref() == Some("description")
                                || prop.as_deref() == Some("og:description"))
                                && description.is_empty()
                            {
                                description = val;
                            }
                        }
                    }
                }
                _ => {}
            }

            if !is_inline_tag(&parsed.name) {
                if !body_text.is_empty() && !body_text.ends_with(' ') {
                    body_space = true;
                }
                if !scoped_text.is_empty() && !scoped_text.ends_with(' ') {
                    scoped_space = true;
                }
                if !current_section_body.is_empty() && !current_section_body.ends_with(' ') {
                    section_space = true;
                }
            }
            if is_void_tag(&parsed.name) || parsed.self_closing {
                if parsed.name == "br" && pre_depth > 0 {
                    code_text.push('\n');
                }
                continue;
            }

            let raw_skip = is_raw_skip_tag(&parsed.name);
            let ignored = has_attr(&parsed.attrs, "inert")
                || has_attr(&parsed.attrs, "hidden")
                || has_attr(&parsed.attrs, "data-rangefind-ignore")
                || attr_value(&parsed.attrs, "aria-hidden")
                    .is_some_and(|v| v.eq_ignore_ascii_case("true"))
                || attr_value(&parsed.attrs, "style").is_some_and(has_display_none);
            let scoped_body = has_attr(&parsed.attrs, "data-rangefind-body");
            if scoped_body {
                has_scoped_body = true;
            }
            let in_pre = parsed.name == "pre";
            let in_title = parsed.name == "title";
            let heading = heading_level(&parsed.name);
            let elem_id = attr_value(&parsed.attrs, "id")
                .map(|s| decode_entities(s.trim()))
                .filter(|s| !s.is_empty());

            if raw_skip {
                raw_skip_depth += 1;
                raw_skip_tag = Some(parsed.name.clone());
            }
            if ignored {
                ignore_depth += 1;
            }
            if scoped_body {
                scoped_depth += 1;
            }
            if in_pre {
                pre_depth += 1;
            }
            if in_title {
                title_depth += 1;
            }
            if let Some(level) = heading {
                if heading_depth == 0 && ignore_depth == 0 {
                    // Flush previous section before starting new one.
                    if !current_heading_title.trim().is_empty() {
                        sections.push((
                            current_heading_id.clone(),
                            current_heading_level,
                            current_heading_title.trim().to_owned(),
                            current_section_body.trim().to_owned(),
                        ));
                    }
                    let anchor = elem_id
                        .clone()
                        .or_else(|| stack.iter().rev().find_map(|f| f.id.clone()))
                        .unwrap_or_default();
                    current_heading_id = anchor;
                    current_heading_level = level;
                    current_heading_title.clear();
                    heading_space = false;
                }
                heading_depth += 1;
            }

            stack.push(StackFrame {
                tag: parsed.name,
                ignored,
                scoped_body,
                raw_skip,
                in_pre,
                in_title,
                heading,
                id: elem_id,
            });
        } else {
            let start = i;
            while i < bytes.len() && bytes[i] != b'<' {
                i += 1;
            }
            let text = &html[start..i];
            if text.is_empty() || raw_skip_depth > 0 {
                continue;
            }
            if title_depth > 0 {
                append_text(&mut doc_title, text, &mut title_space);
                continue;
            }
            if in_head || ignore_depth > 0 {
                continue;
            }
            if pre_depth > 0 {
                let decoded = decode_entities(text);
                if code_space && !code_text.is_empty() && !code_text.ends_with('\n') {
                    code_text.push(' ');
                }
                code_text.push_str(&decoded);
                code_space = true;
                continue;
            }
            if heading_depth > 0 {
                append_text(&mut current_heading_title, text, &mut heading_space);
                if scoped_depth > 0 {
                    append_text(&mut scoped_text, text, &mut scoped_space);
                }
                append_text(&mut body_text, text, &mut body_space);
                continue;
            }
            if scoped_depth > 0 {
                append_text(&mut scoped_text, text, &mut scoped_space);
            }
            append_text(&mut body_text, text, &mut body_space);
            if !current_heading_title.is_empty() {
                append_text(&mut current_section_body, text, &mut section_space);
            }
        }
    }

    if !current_heading_title.trim().is_empty() {
        sections.push((
            current_heading_id,
            current_heading_level,
            current_heading_title.trim().to_owned(),
            current_section_body.trim().to_owned(),
        ));
    }

    let final_title = if !og_title.is_empty() {
        og_title
    } else if !doc_title.trim().is_empty() {
        doc_title.trim().to_owned()
    } else if let Some((_, _, h, _)) = sections.first() {
        h.clone()
    } else {
        rel_path.to_owned()
    };

    let final_body = if has_scoped_body {
        scoped_text.trim().to_owned()
    } else {
        body_text.trim().to_owned()
    };

    let sections_json: Vec<Value> = sections
        .into_iter()
        .map(|(id, level, title, body)| {
            json!({ "id": id, "level": level, "title": title, "body": body })
        })
        .collect();

    let mut doc = json!({
        "id": rel_path,
        "url": url,
        "title": final_title,
        "headings": headings_text.trim(),
        "description": description,
        "body": final_body,
        "code": code_text.trim(),
        "sections": sections_json
    });
    if !html_lang.is_empty() {
        doc["lang"] = json!(html_lang);
    }
    doc
}

/// Crawl an HTML directory in parallel (with optional incremental `xxh3-64`
/// cache) and build a complete Rangefind 2.0 static search index.
pub fn build_html(opts: &HtmlBuildOptions) -> Result<Value> {
    ensure!(
        opts.input.is_dir(),
        "HTML input directory does not exist: {}",
        opts.input.display()
    );
    let mut files = Vec::new();
    collect_html_files(&opts.input, &opts.input, &opts.excludes, &mut files)?;
    ensure!(
        !files.is_empty(),
        "no HTML files found under {}",
        opts.input.display()
    );

    let prev_cache: BTreeMap<String, CacheEntry> = if let Some(cache_path) = &opts.cache {
        if cache_path.exists() {
            let bytes = fs::read(cache_path).unwrap_or_default();
            serde_json::from_slice(&bytes).unwrap_or_default()
        } else {
            BTreeMap::new()
        }
    } else {
        BTreeMap::new()
    };

    let extracted: Vec<(String, String, Value)> = files
        .par_iter()
        .map(|(rel, path)| -> Result<(String, String, Value)> {
            let raw_bytes =
                fs::read(path).with_context(|| format!("reading {}", path.display()))?;
            let hash_hex = format!("{:016x}", xxh3_64(&raw_bytes));
            if let Some(entry) = prev_cache.get(rel) {
                if entry.xxh3 == hash_hex {
                    return Ok((rel.clone(), hash_hex, entry.doc.clone()));
                }
            }
            let html = String::from_utf8_lossy(&raw_bytes);
            let url = rel_to_url(rel, &opts.base_url);
            let doc = extract_html_document(&html, &url, rel);
            Ok((rel.clone(), hash_hex, doc))
        })
        .collect::<Result<_>>()?;

    let mut next_cache: BTreeMap<String, CacheEntry> = BTreeMap::new();
    let mut rows = Vec::with_capacity(extracted.len());
    for (rel, hash_hex, doc) in extracted {
        if opts.cache.is_some() {
            next_cache.insert(
                rel,
                CacheEntry {
                    xxh3: hash_hex,
                    doc: doc.clone(),
                },
            );
        }
        rows.push(doc);
    }

    if let Some(cache_path) = &opts.cache {
        if let Some(parent) = cache_path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        let encoded = serde_json::to_vec(&next_cache)?;
        let tmp = cache_path.with_extension("tmp");
        fs::write(&tmp, encoded)?;
        fs::rename(&tmp, cache_path)?;
    }

    let cfg = opts.config.clone().unwrap_or_else(default_html_config);
    build_from_rows(rows, &opts.output, &cfg)
}
