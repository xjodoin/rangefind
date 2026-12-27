// Dependency-free HTML text extraction for static-site indexing.
//
// Rangefind ships with zero runtime dependencies, so this is a tolerant
// single-pass tokenizer over the raw HTML string rather than a full browser DOM.
// It handles raw-text/RCDATA modes (`<script>`, `<style>`, `<textarea>`,
// `<noscript>`, `<template>`, `<title>`) before comment handling, respects
// quoted `>` inside attributes, distinguishes inline vs block elements so
// inline markup never splits words, strips non-content subtrees (`<svg>`,
// `<math>`, `<iframe>`, `<canvas>`, `aria-hidden="true"`, `inert`, `hidden`,
// `display:none`), decodes HTML5 named and numeric entities, and runs in linear
// time without recursion or spread copies so 100k-node documents are safe.
//
// Attribute vocabulary:
//   data-rangefind-body     — index only the text inside these elements
//   data-rangefind-ignore   — drop this subtree (page-level on <html>/<body>)
//   data-rangefind-meta     — "name" (element text) or "name:attr" (attribute)
//   data-rangefind-filter   — multi-valued facet, value = element text
//   data-rangefind-sort     — sort value, value = element text

// Elements whose entire subtrees are never indexable content.
const STRIP_TAGS = new Set(["svg", "math", "iframe", "canvas"]);

// `<nav>`/`<aside>` are chrome even inside an article, so they are always
// excluded alongside STRIP_TAGS. `<header>`/`<footer>` are excluded only when
// the selected content region falls back to `<body>` (no `<main>`, `<article>`,
// or `data-rangefind-body`).
const ALWAYS_EXCLUDE_TAGS = new Set(["nav", "aside", ...STRIP_TAGS]);
const CHROME_EXCLUDE_TAGS = new Set(["nav", "aside", "header", "footer", ...STRIP_TAGS]);

// Void elements never have a closing tag.
const VOID_TAGS = new Set([
  "area", "base", "br", "col", "embed", "hr", "img", "input",
  "link", "meta", "param", "source", "track", "wbr"
]);

// Inline elements never introduce word boundaries on open/close, so
// `<strong>Rang</strong>efind` -> "Rangefind" and `<code>foo</code>.` -> "foo.".
const INLINE_TAGS = new Set([
  "a", "abbr", "acronym", "b", "bdi", "bdo", "big", "cite", "code", "data",
  "del", "dfn", "em", "font", "i", "ins", "kbd", "label", "mark", "q", "rb",
  "rp", "rt", "rtc", "ruby", "s", "samp", "small", "span", "strike", "strong",
  "sub", "sup", "time", "tt", "u", "var", "wbr"
]);

// Raw-text elements discarded before tokenizing inner markup.
const DROPPED_RAWTEXT_TAGS = new Set(["script", "style", "textarea", "noscript"]);

const HEADING_TAGS = new Set(["h1", "h2", "h3", "h4", "h5", "h6"]);

const NAMED_ENTITIES = {
  // Core XML/HTML & whitespace
  amp: "&", lt: "<", gt: ">", quot: "\"", apos: "'",
  nbsp: " ", ensp: " ", emsp: " ", thinsp: " ",
  zwnj: "\u200C", zwj: "\u200D", lrm: "\u200E", rlm: "\u200F", shy: "",
  // Legal, punctuation & typographic
  copy: "©", reg: "®", trade: "™", hellip: "…",
  mdash: "—", ndash: "–", horbar: "―",
  rsquo: "’", lsquo: "‘", sbquo: "‚",
  ldquo: "“", rdquo: "”", bdquo: "„",
  laquo: "«", raquo: "»", lsaquo: "‹", rsaquo: "›",
  dagger: "†", Dagger: "‡", bull: "•", middot: "·",
  prime: "′", Prime: "″", permil: "‰", pertenk: "‱",
  iexcl: "¡", iquest: "¿", sect: "§", para: "¶",
  deg: "°", micro: "µ", macr: "¯", acute: "´", cedil: "¸", uml: "¨",
  brvbar: "¦", not: "¬", ordf: "ª", ordm: "º",
  oline: "‾", frasl: "⁄", lowast: "∗", tilde: "˜", circ: "ˆ",
  // Currency
  euro: "€", pound: "£", yen: "¥", cent: "¢", curren: "¤", dollar: "$", fnof: "ƒ",
  // Math & fractions
  times: "×", divide: "÷", minus: "−", plusmn: "±",
  frac14: "¼", frac12: "½", frac34: "¾",
  sup1: "¹", sup2: "²", sup3: "³",
  ne: "≠", le: "≤", ge: "≥", equiv: "≡", asymp: "≈", approx: "≈", cong: "≅",
  sim: "∼", nsim: "≁", infin: "∞", sum: "∑", prod: "∏", radic: "√",
  int: "∫", part: "∂", nabla: "∇", empty: "∅",
  isin: "∈", notin: "∉", ni: "∋", sub: "⊂", sup: "⊃", nsub: "⊄",
  sube: "⊆", supe: "⊇", cap: "∩", cup: "∪", and: "∧", or: "∨",
  oplus: "⊕", otimes: "⊗", forall: "∀", exist: "∃", there4: "∴",
  propto: "∝", ang: "∠", perp: "⊥", sdot: "⋅",
  lang: "⟨", rang: "⟩", lceil: "⌈", rceil: "⌉", lfloor: "⌊", rfloor: "⌋",
  // Arrows & symbols
  rarr: "→", larr: "←", uarr: "↑", darr: "↓", harr: "↔", crarr: "↵",
  rArr: "⇒", lArr: "⇐", uArr: "⇑", dArr: "⇓", hArr: "⇔",
  loz: "◊", spades: "♠", clubs: "♣", hearts: "♥", diams: "♦",
  check: "✓", cross: "✗", star: "☆", starf: "★", malt: "✠",
  weierp: "℘", image: "ℑ", real: "ℜ", alefsym: "ℵ",
  // Latin-1 Supplement & Latin Extended-A (French, German, Spanish, Portuguese, Nordic, etc.)
  Agrave: "À", Aacute: "Á", Acirc: "Â", Atilde: "Ã", Auml: "Ä", Aring: "Å", AElig: "Æ",
  Ccedil: "Ç",
  Egrave: "È", Eacute: "É", Ecirc: "Ê", Euml: "Ë",
  Igrave: "Ì", Iacute: "Í", Icirc: "Î", Iuml: "Ï",
  ETH: "Ð", Ntilde: "Ñ",
  Ograve: "Ò", Oacute: "Ó", Ocirc: "Ô", Otilde: "Õ", Ouml: "Ö", Oslash: "Ø", OElig: "Œ",
  Ugrave: "Ù", Uacute: "Ú", Ucirc: "Û", Uuml: "Ü",
  Yacute: "Ý", Yuml: "Ÿ", THORN: "Þ", szlig: "ß", Scaron: "Š",
  agrave: "à", aacute: "á", acirc: "â", atilde: "ã", auml: "ä", aring: "å", aelig: "æ",
  ccedil: "ç",
  egrave: "è", eacute: "é", ecirc: "ê", euml: "ë",
  igrave: "ì", iacute: "í", icirc: "î", iuml: "ï",
  eth: "ð", ntilde: "ñ",
  ograve: "ò", oacute: "ó", ocirc: "ô", otilde: "õ", ouml: "ö", oslash: "ø", oelig: "œ",
  ugrave: "ù", uacute: "ú", ucirc: "û", uuml: "ü",
  yacute: "ý", yuml: "ÿ", thorn: "þ", scaron: "š",
  Scedil: "Ş", scedil: "ş", Cacute: "Ć", cacute: "ć",
  Lstrok: "Ł", lstrok: "ł", Zacute: "Ź", zacute: "ź", Zdot: "Ż", zdot: "ż",
  // Common Greek letters
  Alpha: "Α", Beta: "Β", Gamma: "Γ", Delta: "Δ", Epsilon: "Ε", Zeta: "Ζ",
  Eta: "Η", Theta: "Θ", Iota: "Ι", Kappa: "Κ", Lambda: "Λ", Mu: "Μ",
  Nu: "Ν", Xi: "Ξ", Omicron: "Ο", Pi: "Π", Rho: "Ρ", Sigma: "Σ",
  Tau: "Τ", Upsilon: "Υ", Phi: "Φ", Chi: "Χ", Psi: "Ψ", Omega: "Ω",
  alpha: "α", beta: "β", gamma: "γ", delta: "δ", epsilon: "ε", zeta: "ζ",
  eta: "η", theta: "θ", iota: "ι", kappa: "κ", lambda: "λ", mu: "μ",
  nu: "ν", xi: "ξ", omicron: "ο", pi: "π", rho: "ρ", sigmaf: "ς", sigma: "σ",
  tau: "τ", upsilon: "υ", phi: "φ", chi: "χ", psi: "ψ", omega: "ω",
  thetasym: "ϑ", upsih: "ϒ", piv: "ϖ"
};

const ENTITY_RE = /&(#x[0-9a-fA-F]+|#\d+|[a-zA-Z][a-zA-Z0-9]*);/g;

function decodeEntities(text) {
  if (text.indexOf("&") === -1) return text;
  return text.replace(ENTITY_RE, (match, body) => {
    if (body[0] === "#") {
      const code = body[1] === "x" || body[1] === "X"
        ? parseInt(body.slice(2), 16)
        : parseInt(body.slice(1), 10);
      if (!Number.isFinite(code) || code <= 0 || code > 0x10ffff || (code >= 0xd800 && code <= 0xdfff)) {
        return match;
      }
      return String.fromCodePoint(code);
    }
    const named = Object.prototype.hasOwnProperty.call(NAMED_ENTITIES, body)
      ? NAMED_ENTITIES[body]
      : undefined;
    return named === undefined ? match : named;
  });
}

function collapse(text) {
  return text.replace(/\s+/g, " ").trim();
}

function isWhitespaceCode(ch) {
  return ch === 32 || ch === 9 || ch === 10 || ch === 13 || ch === 12;
}

// Find closing `>` of a tag while ignoring `>` inside single/double quotes.
function findTagEnd(html, start) {
  const len = html.length;
  let quote = 0;
  for (let i = start; i < len; i++) {
    const ch = html.charCodeAt(i);
    if (quote) {
      if (ch === quote) quote = 0;
    } else if (ch === 34 || ch === 39) {
      quote = ch;
    } else if (ch === 62) {
      return i;
    }
  }
  return -1;
}

// Single-pass HTML attribute parser that also detects an unquoted trailing `/`
// self-closing marker accurately (without being fooled by `href=https://x/`).
function parseTagAttrs(source) {
  const attrs = {};
  const len = source.length;
  let i = 0;
  let selfClosed = false;

  while (i < len) {
    while (i < len && isWhitespaceCode(source.charCodeAt(i))) i++;
    if (i >= len) break;
    if (source.charCodeAt(i) === 47) { // '/'
      let j = i + 1;
      while (j < len && isWhitespaceCode(source.charCodeAt(j))) j++;
      if (j >= len) {
        selfClosed = true;
        break;
      }
      i++;
      continue;
    }

    const nameStart = i;
    while (i < len) {
      const ch = source.charCodeAt(i);
      if (isWhitespaceCode(ch) || ch === 61 || ch === 47) break;
      i++;
    }
    const name = source.slice(nameStart, i).toLowerCase();
    while (i < len && isWhitespaceCode(source.charCodeAt(i))) i++;

    let raw = "";
    if (i < len && source.charCodeAt(i) === 61) { // '='
      i++;
      while (i < len && isWhitespaceCode(source.charCodeAt(i))) i++;
      if (i < len) {
        const ch = source.charCodeAt(i);
        if (ch === 34 || ch === 39) { // '"' or "'"
          const quote = ch;
          i++;
          const valStart = i;
          while (i < len && source.charCodeAt(i) !== quote) i++;
          raw = source.slice(valStart, i);
          if (i < len) i++;
        } else {
          const valStart = i;
          while (i < len && !isWhitespaceCode(source.charCodeAt(i))) i++;
          raw = source.slice(valStart, i);
        }
      }
    }

    if (name && !Object.prototype.hasOwnProperty.call(attrs, name)) {
      attrs[name] = decodeEntities(raw);
    }
  }

  return { attrs, selfClosed };
}

// Find the next `</tagName` (case-insensitive) followed by whitespace, `/`, or `>`.
function findClosingRawTag(html, start, tagName) {
  const len = html.length;
  const tagLen = tagName.length;
  let pos = start;
  while (pos < len) {
    const lt = html.indexOf("</", pos);
    if (lt === -1) return null;
    const after = lt + 2;
    if (after + tagLen <= len && html.slice(after, after + tagLen).toLowerCase() === tagName) {
      const boundaryPos = after + tagLen;
      const boundary = boundaryPos < len ? html.charCodeAt(boundaryPos) : 62;
      if (boundary === 62 || boundary === 47 || isWhitespaceCode(boundary)) {
        const gt = findTagEnd(html, boundaryPos);
        if (gt === -1) return { contentEnd: lt, afterClose: len };
        return { contentEnd: lt, afterClose: gt + 1 };
      }
    }
    pos = lt + 2;
  }
  return null;
}

// Scan past `<template>...</template>` honoring nested `<template>` open tags.
function findTemplateEnd(html, start) {
  const len = html.length;
  let depth = 1;
  let pos = start;
  while (pos < len && depth > 0) {
    const lt = html.indexOf("<", pos);
    if (lt === -1) return len;
    if (html.startsWith("<!--", lt)) {
      if (html.startsWith("<!-->", lt)) { pos = lt + 5; continue; }
      if (html.startsWith("<!--->", lt)) { pos = lt + 6; continue; }
      const end = html.indexOf("-->", lt + 4);
      pos = end === -1 ? len : end + 3;
      continue;
    }
    const isClose = html.charCodeAt(lt + 1) === 47;
    const nameStart = lt + (isClose ? 2 : 1);
    if (nameStart + 8 <= len && html.slice(nameStart, nameStart + 8).toLowerCase() === "template") {
      const bPos = nameStart + 8;
      const boundary = bPos < len ? html.charCodeAt(bPos) : 62;
      if (boundary === 62 || boundary === 47 || isWhitespaceCode(boundary)) {
        const gt = findTagEnd(html, bPos);
        if (gt === -1) return len;
        if (isClose) {
          depth--;
        } else {
          const { selfClosed } = parseTagAttrs(html.slice(bPos, gt));
          if (!selfClosed) depth++;
        }
        pos = gt + 1;
        continue;
      }
    }
    pos = lt + 1;
  }
  return pos;
}

function isAsciiLetter(ch) {
  return (ch >= 65 && ch <= 90) || (ch >= 97 && ch <= 122);
}

function isTagNameChar(ch) {
  return isAsciiLetter(ch) || (ch >= 48 && ch <= 57) || ch === 45 || ch === 58 || ch === 95;
}

// Single-pass tokenizer handling raw-text/RCDATA modes before comments,
// quoted `>` inside attributes, and malformed markup.
function* tokenize(html, { parseAttrs = true } = {}) {
  let i = 0;
  const len = html.length;
  while (i < len) {
    const lt = html.indexOf("<", i);
    if (lt === -1) {
      if (parseAttrs) yield { type: "text", value: html.slice(i) };
      break;
    }
    if (parseAttrs && lt > i) yield { type: "text", value: html.slice(i, lt) };

    const next = html.charCodeAt(lt + 1);
    // Comments, CDATA, DOCTYPE, processing instructions.
    if (next === 33) { // '!'
      if (html.startsWith("<!--", lt)) {
        if (html.startsWith("<!-->", lt)) {
          i = lt + 5;
        } else if (html.startsWith("<!--->", lt)) {
          i = lt + 6;
        } else {
          const end = html.indexOf("-->", lt + 4);
          i = end === -1 ? len : end + 3;
        }
        continue;
      }
      if (html.startsWith("<![CDATA[", lt)) {
        const end = html.indexOf("]]>", lt + 9);
        i = end === -1 ? len : end + 3;
        continue;
      }
      const close = html.indexOf(">", lt + 2);
      if (close === -1) break;
      i = close + 1;
      continue;
    }
    if (next === 63) { // '?'
      const close = html.indexOf(">", lt + 2);
      if (close === -1) break;
      i = close + 1;
      continue;
    }

    const isClose = next === 47; // '/'
    const nameStart = lt + (isClose ? 2 : 1);
    if (nameStart >= len || !isAsciiLetter(html.charCodeAt(nameStart))) {
      if (parseAttrs) yield { type: "text", value: "<" };
      i = lt + 1;
      continue;
    }

    let nameEnd = nameStart + 1;
    while (nameEnd < len && isTagNameChar(html.charCodeAt(nameEnd))) nameEnd++;
    const name = html.slice(nameStart, nameEnd).toLowerCase();

    const close = findTagEnd(html, nameEnd);
    if (close === -1) {
      if (parseAttrs) yield { type: "text", value: html.slice(lt) };
      break;
    }
    i = close + 1;

    if (isClose) {
      yield { type: "close", name };
      continue;
    }

    const rawAttrs = html.slice(nameEnd, close);
    const { attrs, selfClosed } = parseTagAttrs(rawAttrs);

    if (!selfClosed && DROPPED_RAWTEXT_TAGS.has(name)) {
      const end = findClosingRawTag(html, i, name);
      i = end ? end.afterClose : len;
      if (parseAttrs) yield { type: "rawtext", name };
      continue;
    }
    if (!selfClosed && name === "template") {
      i = findTemplateEnd(html, i);
      if (parseAttrs) yield { type: "rawtext", name };
      continue;
    }
    if (!selfClosed && name === "title") {
      const end = findClosingRawTag(html, i, "title");
      const content = end ? html.slice(i, end.contentEnd) : html.slice(i);
      i = end ? end.afterClose : len;
      if (parseAttrs) yield { type: "title", attrs, value: content };
      continue;
    }

    yield { type: "open", name, attrs, selfClosed };
  }
}

// Flat linear-time accumulator that avoids spread copies and tracks inline vs
// block boundaries cleanly.
class TextAccumulator {
  constructor() {
    this.chunks = [];
    this.pendingSpace = false;
  }

  addInline(text) {
    if (!text) return;
    if (this.pendingSpace) {
      if (this.chunks.length && !/^\s/.test(text)) this.chunks.push(" ");
      this.pendingSpace = false;
    }
    this.chunks.push(text);
  }

  addBreak() {
    if (this.chunks.length) this.pendingSpace = true;
  }

  slice(start) {
    if (start >= this.chunks.length) return "";
    return collapse(this.chunks.slice(start).join(""));
  }

  toString() {
    if (!this.chunks.length) return "";
    return collapse(this.chunks.join(""));
  }

  reset() {
    this.chunks.length = 0;
    this.pendingSpace = false;
  }
}

const NOISY_IMAGE_STEM_RE = /^(?:img[_-]?\d[\w-]*|dscn?[_-]?\d[\w-]*|pxl[_-]?\d[\w-]*|dcim[_-]?\d[\w-]*|sam[_-]?\d[\w-]*|dji[_-]?\d[\w-]*|mvi[_-]?\d[\w-]*|mov[_-]?\d[\w-]*|wp[_-]?\d{6,}[\w-]*|screenshot(?:[_-\s]+\d[\w-]*)?|image[_-]?\d+|photo[_-]?\d+|untitled(?:[_-]?\d+)?|\d+|\d+x\d+|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|[0-9a-f]{16,})$/i;

function isNoisyImageToken(token) {
  if (/^\d+$/.test(token)) return true;
  if (/^\d+x\d+$/i.test(token)) return true;
  if (token.length >= 16 && /^[0-9a-f]+$/i.test(token)) return true;
  if (token.length >= 8 && /^[0-9a-f]+$/i.test(token) && (token.match(/\d/g)?.length ?? 0) >= 2) {
    return true;
  }
  if (token.length >= 20 && /\d/.test(token) && /[a-z]/i.test(token)) return true;
  return false;
}

// Index descriptive text and only meaningful words of an ordinary image URL.
// Drop directories, query strings, fragments, extensions, repeated words,
// camera defaults (IMG_*, DSC_*, Screenshot_*), UUIDs, and hash filenames.
function imageText({ src = "", alt = "", title = "" }) {
  const labels = new Set([collapse(alt), collapse(title)].filter(Boolean));
  try {
    const url = new URL(src, "https://example.invalid/");
    if (/^https?:$/.test(url.protocol)) {
      const name = decodeURIComponent(url.pathname.split("/").pop() || "").replace(/\.[a-z0-9]+$/i, "");
      if (name && !NOISY_IMAGE_STEM_RE.test(name)) {
        const words = new Set([...labels].join(" ").toLowerCase().match(/[\p{L}\p{M}\p{N}]+/gu) ?? []);
        for (const word of name.toLowerCase().match(/[\p{L}\p{M}\p{N}]+/gu) ?? []) {
          if (!words.has(word) && !isNoisyImageToken(word)) labels.add(word);
        }
      }
    }
  } catch { /* A malformed URL does not invalidate the accessible text. */ }
  return [...labels].join(" ");
}

function isDisplayNone(style) {
  if (!style) return false;
  return /(?:^|;)\s*display\s*:\s*none\s*(?:!important)?\s*(?:;|$)/i.test(style);
}

function isIgnored(attrs) {
  if ("data-rangefind-ignore" in attrs) return true;
  if ("hidden" in attrs) return true;
  if ("inert" in attrs) return true;
  const ariaHidden = attrs["aria-hidden"];
  if (typeof ariaHidden === "string" && ariaHidden.trim().toLowerCase() === "true") return true;
  if (isDisplayNone(attrs.style)) return true;
  return false;
}

function primaryLang(value) {
  return String(value || "").trim().toLowerCase().split(/[-_]/)[0];
}

function pushUniqueInsensitive(list, seen, value) {
  const clean = collapse(value);
  if (!clean) return;
  const key = clean.toLowerCase();
  if (seen.has(key)) return;
  seen.add(key);
  list.push(clean);
}

// Pass 1: detect content-region structural flags from parsed DOM tags and
// attributes after raw-text/comment/stripped-subtree exclusion — never regex.
function detectRegions(source) {
  let hasExplicitBody = false;
  let hasMain = false;
  let hasArticle = false;
  let hasBodyTag = false;
  let skip = false;
  let excludeDepth = 0;

  const stack = [];
  const tagCounts = new Map();

  for (const token of tokenize(source, { parseAttrs: false })) {
    if (token.type === "open") {
      const { name, attrs, selfClosed } = token;
      if ((name === "html" || name === "body") && "data-rangefind-ignore" in attrs) {
        skip = true;
        break;
      }
      const selfExcluded = ALWAYS_EXCLUDE_TAGS.has(name) || isIgnored(attrs);
      if (excludeDepth === 0 && !selfExcluded) {
        if ("data-rangefind-body" in attrs) hasExplicitBody = true;
        if (name === "main") hasMain = true;
        else if (name === "article") hasArticle = true;
        else if (name === "body") hasBodyTag = true;
      }
      if (selfClosed || VOID_TAGS.has(name)) continue;
      if (selfExcluded) excludeDepth++;
      stack.push({ name, selfExcluded });
      tagCounts.set(name, (tagCounts.get(name) || 0) + 1);
    } else if (token.type === "close") {
      const count = tagCounts.get(token.name) || 0;
      if (count === 0) continue;
      for (let s = stack.length - 1; s >= 0; s--) {
        const frame = stack.pop();
        const nextCount = (tagCounts.get(frame.name) || 1) - 1;
        if (nextCount === 0) tagCounts.delete(frame.name);
        else tagCounts.set(frame.name, nextCount);
        if (frame.selfExcluded) excludeDepth--;
        if (frame.name === token.name) break;
      }
    }
  }

  return { skip, hasExplicitBody, hasMain, hasArticle, hasBodyTag };
}

// Extract structured, indexable content from an HTML document string. Returns
// `{ skip: true }` when the page opts out via a page-level data-rangefind-ignore
// on <html> or <body>.
export function extractHtml(html) {
  const source = String(html || "");
  const regions = detectRegions(source);
  if (regions.skip) return { skip: true };

  const { hasExplicitBody, hasMain, hasArticle, hasBodyTag } = regions;
  const regionTag = hasMain ? "main" : hasArticle ? "article" : "body";
  const excludeTags = (regionTag === "body" && !hasExplicitBody)
    ? CHROME_EXCLUDE_TAGS
    : ALWAYS_EXCLUDE_TAGS;

  const meta = {};
  const filters = {};
  const sorts = {};
  const headingParts = [];
  const sections = [];
  const codeBlocks = [];
  const keywords = [];
  const keywordSeen = new Set();
  const tags = [];
  const tagSeen = new Set();
  const links = [];

  const bodyAcc = new TextAccumulator();
  const sectionAcc = new TextAccumulator();
  const capAcc = new TextAccumulator();
  const preChunks = [];

  let titleTag = "";
  let ogTitle = "";
  let canonical = "";
  let firstH1 = "";
  let lang = "";
  let description = "";
  let currentSection = null;

  const stack = [];
  const tagCounts = new Map();
  let excludeDepth = 0;
  let regionDepth = 0;
  let explicitBodyDepth = 0;
  let headDepth = 0;
  let preDepth = 0;
  let captureCount = 0;
  let headingDepth = 0;
  let headingAnchorFallback = "";

  const inBody = () => (hasExplicitBody
    ? explicitBodyDepth > 0
    : regionDepth > 0 || (regionTag === "body" && !hasBodyTag))
    && excludeDepth === 0
    && headDepth === 0;

  const flushSection = () => {
    if (!currentSection) return;
    currentSection.text = sectionAcc.toString();
    sectionAcc.reset();
    currentSection = null;
  };

  const findNearestSectionAnchor = () => {
    for (let s = stack.length - 1; s >= 0; s--) {
      const f = stack[s];
      if ((f.name === "section" || f.name === "article") && f.sectionAnchorId) {
        const id = f.sectionAnchorId;
        f.sectionAnchorId = "";
        return id;
      }
    }
    return "";
  };

  const addProseBreak = () => {
    if (inBody() && preDepth === 0) {
      bodyAcc.addBreak();
      if (currentSection) sectionAcc.addBreak();
    }
    if (captureCount > 0 && excludeDepth === 0) capAcc.addBreak();
  };

  for (const token of tokenize(source)) {
    if (token.type === "rawtext") {
      addProseBreak();
      continue;
    }

    if (token.type === "title") {
      if (excludeDepth === 0 && !isIgnored(token.attrs) && !titleTag) {
        titleTag = collapse(decodeEntities(token.value));
      }
      continue;
    }

    if (token.type === "text") {
      const value = decodeEntities(token.value);
      if (excludeDepth > 0) continue;
      if (captureCount > 0) capAcc.addInline(value);
      if (inBody()) {
        if (preDepth > 0) {
          preChunks.push(value);
        } else {
          bodyAcc.addInline(value);
          if (currentSection) sectionAcc.addInline(value);
        }
      }
      continue;
    }

    if (token.type === "open") {
      const { name, attrs } = token;
      const isInline = INLINE_TAGS.has(name);
      const isHeading = HEADING_TAGS.has(name);
      const isPre = name === "pre";
      const selfExcluded = excludeTags.has(name) || isIgnored(attrs);
      const outerExcluded = excludeDepth > 0;

      if (!outerExcluded && !selfExcluded) {
        if (name === "html" && attrs.lang) lang = primaryLang(attrs.lang);
        if (name === "meta" && attrs.content) {
          const metaName = (attrs.name || "").trim().toLowerCase();
          const metaProp = (attrs.property || "").trim().toLowerCase();
          if (metaName === "description" && !description) {
            description = collapse(attrs.content);
          } else if ((metaProp === "og:title" || metaName === "og:title") && !ogTitle) {
            ogTitle = collapse(attrs.content);
          } else if (metaName === "keywords") {
            for (const part of attrs.content.split(",")) {
              pushUniqueInsensitive(keywords, keywordSeen, part);
            }
          } else if (metaProp === "article:tag") {
            pushUniqueInsensitive(tags, tagSeen, attrs.content);
          }
        }
        if (name === "link" && attrs.rel && attrs.href && !canonical) {
          const rels = attrs.rel.toLowerCase().split(/\s+/);
          if (rels.includes("canonical")) canonical = attrs.href.trim();
        }
        if (name === "img" && inBody() && preDepth === 0) {
          const text = imageText(attrs);
          if (text) {
            bodyAcc.addBreak();
            bodyAcc.addInline(text);
            bodyAcc.addBreak();
            if (currentSection) {
              sectionAcc.addBreak();
              sectionAcc.addInline(text);
              sectionAcc.addBreak();
            }
          }
        }
        if (name === "a") {
          if (attrs.href && inBody() && preDepth === 0) {
            const href = attrs.href.trim();
            if (href) links.push(href);
          }
          if (headingDepth > 0 && !headingAnchorFallback) {
            const anchor = (attrs.id || attrs.name || "").trim();
            if (anchor) headingAnchorFallback = anchor;
          }
        }
      }

      if (!isInline && name !== "img") {
        if (preDepth > 0) {
          if (name === "br" || name === "div" || name === "p" || name === "li") {
            preChunks.push("\n");
          }
        } else {
          addProseBreak();
        }
      }

      // Resolve attribute-form meta captures now.
      const metaSpec = attrs["data-rangefind-meta"];
      let captureMeta = null;
      if (metaSpec && !outerExcluded && !selfExcluded) {
        const colon = metaSpec.indexOf(":");
        if (colon !== -1) {
          const metaKey = metaSpec.slice(0, colon).trim();
          const attrName = metaSpec.slice(colon + 1).trim().toLowerCase();
          const value = collapse(attrs[attrName] || "");
          if (metaKey && value && meta[metaKey] === undefined) meta[metaKey] = value;
        } else {
          const trimmed = metaSpec.trim();
          if (trimmed && meta[trimmed] === undefined) captureMeta = trimmed;
        }
      }

      const filterKey = !outerExcluded && !selfExcluded ? (attrs["data-rangefind-filter"] || "").trim() : "";
      const sortKey = !outerExcluded && !selfExcluded ? (attrs["data-rangefind-sort"] || "").trim() : "";

      if (token.selfClosed || VOID_TAGS.has(name)) {
        continue;
      }

      if (isHeading && !outerExcluded && !selfExcluded && inBody()) {
        flushSection();
        headingDepth++;
        headingAnchorFallback = "";
      }

      const entersPre = isPre && !outerExcluded && !selfExcluded && inBody();
      if (entersPre) preDepth++;

      const suppressed = outerExcluded || selfExcluded;
      const trackHeading = isHeading && !suppressed;
      const needsText = !suppressed && Boolean(captureMeta || filterKey || sortKey || trackHeading);
      const capStart = needsText ? capAcc.chunks.length : -1;
      if (needsText) captureCount++;

      if (selfExcluded) excludeDepth++;
      if (name === regionTag) regionDepth++;
      if (name === "head") headDepth++;
      if ("data-rangefind-body" in attrs) explicitBodyDepth++;

      const frame = {
        name,
        id: (attrs.id || "").trim(),
        sectionAnchorId: (name === "section" || name === "article") ? (attrs.id || "").trim() : "",
        isInline,
        selfExcluded,
        outerExcluded,
        regionMatch: name === regionTag,
        headMatch: name === "head",
        explicitBody: "data-rangefind-body" in attrs,
        enteredPre: entersPre,
        headingInBody: isHeading && !suppressed && inBody(),
        captureMeta,
        filterKey,
        sortKey,
        heading: trackHeading,
        needsText,
        capStart
      };
      stack.push(frame);
      tagCounts.set(name, (tagCounts.get(name) || 0) + 1);
      continue;
    }

    // Close tag: skip in O(1) if the tag is not currently open.
    if ((tagCounts.get(token.name) || 0) === 0) continue;

    while (stack.length) {
      const frame = stack.pop();
      const nextCount = (tagCounts.get(frame.name) || 1) - 1;
      if (nextCount === 0) tagCounts.delete(frame.name);
      else tagCounts.set(frame.name, nextCount);

      if (frame.needsText) {
        const text = capAcc.slice(frame.capStart);
        captureCount--;
        if (text) {
          if (frame.captureMeta && meta[frame.captureMeta] === undefined) meta[frame.captureMeta] = text;
          if (frame.filterKey) (filters[frame.filterKey] ||= []).push(text);
          if (frame.sortKey && sorts[frame.sortKey] === undefined) sorts[frame.sortKey] = text;
          if (frame.heading) {
            headingParts.push(text);
            if (frame.name === "h1" && !firstH1) firstH1 = text;
            if (frame.headingInBody) {
              const id = frame.id || headingAnchorFallback || findNearestSectionAnchor();
              currentSection = { id, heading: text, level: Number(frame.name[1]), text: "" };
              sections.push(currentSection);
            }
          }
        }
        if (captureCount === 0) capAcc.reset();
      }

      if (frame.headingInBody) {
        headingDepth = Math.max(0, headingDepth - 1);
        headingAnchorFallback = "";
      }

      if (frame.enteredPre) {
        preDepth--;
        if (preDepth === 0) {
          const code = preChunks.join("").replace(/^\r?\n+|\s+$/g, "");
          preChunks.length = 0;
          if (code) codeBlocks.push(code);
        }
      }

      if (frame.selfExcluded) excludeDepth--;
      if (frame.regionMatch) regionDepth--;
      if (frame.headMatch) headDepth--;
      if (frame.explicitBody) explicitBodyDepth--;

      if (!frame.isInline && preDepth === 0) {
        addProseBreak();
      }

      if (frame.name === token.name) break;
    }
  }

  // Flush any unclosed <pre> block or final section cleanly.
  if (preChunks.length) {
    const code = preChunks.join("").replace(/^\r?\n+|\s+$/g, "");
    if (code) codeBlocks.push(code);
  }
  flushSection();

  const title = collapse(meta.title || firstH1 || ogTitle || titleTag || "");
  return {
    skip: false,
    title,
    headings: collapse(headingParts.join(" ")),
    body: bodyAcc.toString(),
    lang,
    description,
    ogTitle,
    keywords,
    tags,
    canonical,
    sections,
    codeBlocks,
    meta,
    filters,
    sorts,
    links
  };
}
