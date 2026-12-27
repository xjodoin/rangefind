// Pure, DOM-free helpers for <rangefind-search>. Kept separate from the custom
// element so the branching logic (attribute parsing, class merging, safe URL
// validation, highlight segmentation, client highlighting, snippet selection,
// keyboard navigation) is unit-testable under plain `node --test`.

// Namespaced class hooks for every rendered part. Light DOM means the host
// page's CSS (Tailwind, global stylesheets, the optional theme) applies
// directly, and these stable hooks give authors something to target.
export const PART_HOOKS = {
  root: "rf-search",
  field: "rf-search__field",
  input: "rf-search__input",
  clear: "rf-search__clear",
  panel: "rf-search__panel",
  listbox: "rf-search__listbox",
  list: "rf-search__list",
  option: "rf-search__option",
  optionTitle: "rf-search__option-title",
  optionSnippet: "rf-search__option-snippet",
  optionUrl: "rf-search__option-url",
  empty: "rf-search__empty",
  status: "rf-search__status",
  suggest: "rf-search__suggest",
  suggestItem: "rf-search__suggest-item",
  suggestText: "rf-search__suggest-text",
  suggestCount: "rf-search__suggest-count",
  mark: "rf-search__mark"
};

export const PART_CLASS_ATTRS = {
  root: "root-class",
  field: "field-class",
  input: "input-class",
  clear: "clear-class",
  panel: "panel-class",
  listbox: "listbox-class",
  list: "list-class",
  option: "option-class",
  optionTitle: "option-title-class",
  optionSnippet: "option-snippet-class",
  optionUrl: "option-url-class",
  empty: "empty-class",
  status: "status-class",
  suggest: "suggest-class",
  suggestItem: "suggest-item-class",
  suggestText: "suggest-text-class",
  suggestCount: "suggest-count-class",
  mark: "mark-class"
};

export const SNIPPET_FIELDS = ["excerpt", "summary", "description", "body", "content", "text", "snippet"];
export const TITLE_FIELDS = ["title", "name", "heading", "label"];

/**
 * Strictly validate a link target before writing it to `href`.
 * Allows only `http:`, `https:`, and safe relative URLs starting with `/`,
 * `./`, `../`, `#`, or `?`. Blocks `javascript:`, `data:`, `vbscript:`,
 * control-character tricks, backslashes, and protocol-relative (`//`) spoofs.
 */
export function safeHref(url) {
  const value = String(url ?? "").trim();
  if (!value) return null;
  // Reject ASCII control characters (tabs/newlines can obfuscate schemes).
  if (/[\u0000-\u001F\u007F]/u.test(value)) return null;
  // Reject protocol-relative and backslash-spoofed URLs (`//evil`, `/\evil`, `\\evil`).
  if (value.startsWith("//") || value.startsWith("/\\") || value.startsWith("\\\\")) return null;
  if (value.startsWith("/") || value.startsWith("./") || value.startsWith("../") ||
      value.startsWith("#") || value.startsWith("?")) {
    return value;
  }
  try {
    const parsed = new URL(value);
    if (parsed.protocol === "http:" || parsed.protocol === "https:") return value;
    return null;
  } catch {
    return null;
  }
}

export function mergeClassNames(...parts) {
  const seen = new Set();
  const out = [];
  for (const part of parts) {
    if (part == null) continue;
    for (const token of String(part).split(/\s+/u)) {
      if (!token || seen.has(token)) continue;
      seen.add(token);
      out.push(token);
    }
  }
  return out.join(" ");
}

export function partClass(part, { attrs = {}, classNames = {} } = {}) {
  const hook = PART_HOOKS[part];
  if (!hook) return "";
  const attrName = PART_CLASS_ATTRS[part];
  const fromAttr = attrName ? attrs[attrName] : "";
  return mergeClassNames(hook, fromAttr, classNames[part]);
}

export function parseBoolAttr(value, fallback = false) {
  if (value == null) return fallback;
  const v = String(value).trim().toLowerCase();
  if (v === "") return true;
  if (v === "false" || v === "0" || v === "off" || v === "no") return false;
  if (v === "true" || v === "1" || v === "on" || v === "yes") return true;
  return fallback;
}

export function parseIntAttr(value, fallback, { min = -Infinity, max = Infinity } = {}) {
  if (value == null || String(value).trim() === "") return fallback;
  const n = Math.floor(Number(value));
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, n));
}

export function parseSuggestAttr(value) {
  if (value == null) return "auto";
  const v = String(value).trim().toLowerCase();
  if (v === "" || v === "auto") return "auto";
  if (v === "false" || v === "0" || v === "off" || v === "no") return false;
  if (v === "true" || v === "1" || v === "on" || v === "yes") return true;
  return "auto";
}

export function resolveConfig(attrs = {}) {
  const get = name => (name in attrs ? attrs[name] : null);
  return {
    src: get("src") || "",
    placeholder: get("placeholder") ?? "Search",
    label: get("label") || "Search",
    pageSize: parseIntAttr(get("page-size"), 8, { min: 1, max: 100 }),
    debounce: parseIntAttr(get("debounce"), 150, { min: 0, max: 5000 }),
    minLength: parseIntAttr(get("min-length"), 1, { min: 0, max: 100 }),
    highlight: parseBoolAttr(get("highlight"), true),
    suggest: parseSuggestAttr(get("suggest")),
    router: parseBoolAttr(get("router"), false),
    openOnFocus: parseBoolAttr(get("open-on-focus"), false),
    hotkey: parseBoolAttr(get("hotkey"), false),
    emptyText: get("empty-text") ?? "No results",
    loadingText: get("loading-text") ?? "Searching…",
    errorText: get("error-text") ?? "Search is unavailable."
  };
}

export function buildHighlightSegments(highlight) {
  const text = typeof highlight?.text === "string" ? highlight.text : "";
  if (!text) return [];
  const len = text.length;
  const raw = Array.isArray(highlight?.ranges) ? highlight.ranges : [];
  const clean = [];
  for (const range of raw) {
    if (!Array.isArray(range)) continue;
    let start = Math.floor(Number(range[0]));
    let end = Math.floor(Number(range[1]));
    if (!Number.isFinite(start) || !Number.isFinite(end)) continue;
    start = Math.max(0, Math.min(len, start));
    end = Math.max(0, Math.min(len, end));
    if (end <= start) continue;
    clean.push([start, end]);
  }
  clean.sort((a, b) => a[0] - b[0] || a[1] - b[1]);
  const merged = [];
  for (const [start, end] of clean) {
    const last = merged[merged.length - 1];
    if (last && start <= last[1]) last[1] = Math.max(last[1], end);
    else merged.push([start, end]);
  }
  const segments = [];
  let cursor = 0;
  for (const [start, end] of merged) {
    if (start > cursor) segments.push({ text: text.slice(cursor, start), mark: false });
    segments.push({ text: text.slice(start, end), mark: true });
    cursor = end;
  }
  if (cursor < len) segments.push({ text: text.slice(cursor), mark: false });
  return segments;
}

function foldWord(raw) {
  let out = "";
  for (const ch of raw.normalize("NFKD").toLowerCase()) {
    if (ch >= "\u0300" && ch <= "\u036f") continue;
    if (ch === "œ") out += "oe";
    else if (ch === "æ") out += "ae";
    else if (ch === "ß") out += "ss";
    else if (ch === "ø") out += "o";
    else if (ch === "đ") out += "d";
    else if (ch === "ł") out += "l";
    else if (ch === "ı") out += "i";
    else out += ch;
  }
  return out;
}

/**
 * Compute lightweight `{ text, ranges }` highlights client-side so `<mark>`
 * rendering works even when the compact zero-WASM fast path omits `highlight`
 * on the request. Never emits HTML markup.
 */
export function computeHighlight(rawText, query, maxLength = 200) {
  const text = typeof rawText === "string" ? rawText : "";
  const q = typeof query === "string" ? query : "";
  if (!text || !q.trim()) return null;
  const queryTerms = [];
  const qRe = /[\p{L}\p{N}]+/gu;
  let m;
  while ((m = qRe.exec(q)) !== null) {
    const folded = foldWord(m[0]);
    if (folded) queryTerms.push(folded);
  }
  if (!queryTerms.length) return null;
  const exact = new Set(queryTerms);
  const hits = [];
  const wRe = /[\p{L}\p{N}]+/gu;
  while ((m = wRe.exec(text)) !== null) {
    const folded = foldWord(m[0]);
    if (!folded) continue;
    let matched = exact.has(folded);
    if (!matched && folded.length >= 3) {
      for (const term of queryTerms) {
        if (term.length >= 3 && (folded.startsWith(term) || (term.length >= 4 && folded.length >= 4 && term.startsWith(folded)))) {
          matched = true;
          break;
        }
      }
    }
    if (matched) hits.push([m.index, m.index + m[0].length]);
  }
  if (!hits.length) return null;

  let start = 0;
  let end = text.length;
  if (text.length > maxLength) {
    const first = hits[0][0];
    start = Math.max(0, first - Math.floor(maxLength * 0.3));
    if (start > 0) {
      const space = text.indexOf(" ", start);
      if (space >= 0 && space < first) start = space + 1;
    }
    end = Math.min(text.length, start + maxLength);
    if (end < text.length) {
      const space = text.lastIndexOf(" ", end);
      if (space > first) end = space;
    }
  }
  const ranges = [];
  for (const [s, e] of hits) {
    if (e <= start || s >= end) continue;
    ranges.push([Math.max(0, s - start), Math.min(end - start, e - start)]);
  }
  if (!ranges.length) return null;
  let slice = text.slice(start, end);
  let shift = 0;
  if (start > 0) {
    slice = `…${slice}`;
    shift = 1;
  }
  if (end < text.length) slice += "…";
  return { text: slice, ranges: shift ? ranges.map(([a, b]) => [a + shift, b + shift]) : ranges };
}

export function truncate(text, maxLength = 200) {
  const s = String(text ?? "");
  if (s.length <= maxLength) return s;
  const slice = s.slice(0, maxLength);
  const lastSpace = slice.lastIndexOf(" ");
  const cut = lastSpace > maxLength * 0.6 ? slice.slice(0, lastSpace) : slice;
  return `${cut.replace(/[\s,.;:!?–—-]+$/u, "")}…`;
}

export function pickTitleField(result, preferred = TITLE_FIELDS) {
  for (const field of preferred) {
    if (typeof result?.[field] === "string" && result[field]) return field;
  }
  return null;
}

export function pickSnippet(result, { titleField = null, preferred = SNIPPET_FIELDS, maxLength = 200, query = "" } = {}) {
  const highlights = result?.highlights && typeof result.highlights === "object" ? result.highlights : {};
  const highlightOrder = [...preferred, ...Object.keys(highlights)];
  const seen = new Set();
  for (const field of highlightOrder) {
    if (field === titleField || seen.has(field)) continue;
    seen.add(field);
    const hit = highlights[field];
    if (hit && typeof hit.text === "string" && hit.text) {
      return { field, text: hit.text, ranges: Array.isArray(hit.ranges) ? hit.ranges : [], highlighted: true };
    }
  }
  for (const field of preferred) {
    if (field === titleField) continue;
    const value = result?.[field];
    if (typeof value === "string" && value) {
      if (query) {
        const clientHit = computeHighlight(value, query, maxLength);
        if (clientHit) return { field, ...clientHit, highlighted: true };
      }
      return { field, text: truncate(value, maxLength), ranges: [], highlighted: false };
    }
  }
  return null;
}

export function reduceNav(state, key) {
  const count = Math.max(0, Math.floor(Number(state?.count) || 0));
  const open = Boolean(state?.open);
  const active = Number.isInteger(state?.active) ? state.active : -1;
  if (key === "Escape") return { active: -1, open: false };
  if (count === 0) return { active: -1, open };
  switch (key) {
    case "ArrowDown":
      return { active: active < 0 ? 0 : (active + 1) % count, open: true };
    case "ArrowUp":
      return { active: active <= 0 ? count - 1 : active - 1, open: true };
    case "Home":
      return { active: 0, open: true };
    case "End":
      return { active: count - 1, open: true };
    default:
      return { active: Math.min(active, count - 1), open };
  }
}
