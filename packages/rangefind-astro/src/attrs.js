// Pure attribute normalization helpers for <RangefindSearch />.

export const CONFIG_ATTRS = [
  "placeholder", "page-size", "debounce", "min-length", "highlight",
  "suggest", "router", "open-on-focus", "hotkey", "label", "empty-text",
  "loading-text", "error-text"
];

export const PART_CLASS_ATTRS = [
  "root-class", "input-class", "panel-class", "list-class", "option-class",
  "option-title-class", "option-snippet-class", "option-url-class",
  "empty-class", "status-class", "suggest-class", "suggest-item-class",
  "suggest-text-class", "suggest-count-class", "mark-class"
];

export const KNOWN_ATTRS = new Set([...CONFIG_ATTRS, ...PART_CLASS_ATTRS]);

export function toKebab(name) {
  return String(name)
    .replace(/([a-z0-9])([A-Z])/g, "$1-$2")
    .replace(/_/g, "-")
    .toLowerCase();
}

export function buildElementAttrs({ src = "/rangefind/", placeholder, ...rest } = {}) {
  const attrs = { src };
  if (placeholder !== undefined && placeholder !== null) attrs.placeholder = String(placeholder);
  for (const [rawKey, value] of Object.entries(rest)) {
    if (value === undefined || value === null) continue;
    const key = toKebab(rawKey);
    if (!KNOWN_ATTRS.has(key)) continue;
    if (value === true) attrs[key] = "";
    else if (value === false) attrs[key] = "false";
    else attrs[key] = String(value);
  }
  return attrs;
}

export function normalizeBaseUrl(base, site) {
  if (typeof base === "string" && base.trim()) {
    const value = base.trim();
    if (/^https?:\/\//i.test(value)) {
      const parsed = new URL(value);
      if (!parsed.pathname.endsWith("/")) parsed.pathname += "/";
      return parsed.href;
    }
    const withLeading = value.startsWith("/") ? value : `/${value}`;
    return withLeading.endsWith("/") ? withLeading : `${withLeading}/`;
  }
  if (typeof site === "string" && site.trim()) {
    const parsed = new URL(site.trim());
    if (!parsed.pathname.endsWith("/")) parsed.pathname += "/";
    return parsed.href;
  }
  return "/";
}
