// <rangefind-search> — a drop-in, framework-agnostic search box.
//
// Light DOM + headless: renders into the host page's DOM with no visual CSS
// injected so TailwindCSS or any stylesheet applies directly. Implements the
// WAI-ARIA 1.2 combobox pattern (single `role="listbox"` containing labeled
// `role="group"` sections).

import { createSearch } from "../rust/rangefind/js/rangefind_wasm.mjs";
import {
  PART_CLASS_ATTRS,
  resolveConfig,
  partClass,
  safeHref,
  computeHighlight,
  buildHighlightSegments,
  pickSnippet,
  pickTitleField,
  reduceNav
} from "./element_util.js";

const CONFIG_ATTRS = [
  "src", "placeholder", "page-size", "debounce", "min-length", "highlight",
  "suggest", "router", "open-on-focus", "hotkey", "label", "empty-text",
  "loading-text", "error-text"
];
const OBSERVED_ATTRS = [...CONFIG_ATTRS, ...Object.values(PART_CLASS_ATTRS)];
const ROUTER_DEBOUNCE_MS = 250;
const PANEL_FLIP_THRESHOLD_PX = 260;

let instanceSeq = 0;

export class RangefindSearchElement extends HTMLElement {
  static get observedAttributes() {
    return OBSERVED_ATTRS;
  }

  constructor() {
    super();
    this._uid = `rf-${++instanceSeq}`;
    this._config = resolveConfig({});
    this._classNames = {};
    this._searchOptions = {};
    this._engine = null;
    this._enginePromise = null;
    this._engineSeq = 0;
    this._token = 0;
    this._open = false;
    this._active = -1;
    this._options = [];
    this._resultByOption = new WeakMap();
    this._debounceTimer = 0;
    this._routerTimer = 0;
    this._pointerDownInPanel = false;
    this._activeAbort = null;
    this._built = false;
    this._connected = false;
    this._currentQuery = "";
    this._searchCache = new Map();

    this._onInput = this._onInput.bind(this);
    this._onKeydown = this._onKeydown.bind(this);
    this._onFocus = this._onFocus.bind(this);
    this._onFocusOut = this._onFocusOut.bind(this);
    this._onDocKeydown = this._onDocKeydown.bind(this);
    this._onPanelPointerDown = this._onPanelPointerDown.bind(this);
    this._onPanelPointerUp = this._onPanelPointerUp.bind(this);
    this._onClearClick = this._onClearClick.bind(this);
  }

  get classNames() {
    return this._classNames;
  }

  set classNames(value) {
    this._classNames = value && typeof value === "object" ? value : {};
    if (this._built) this._applyClasses();
  }

  get searchOptions() {
    return this._searchOptions;
  }

  set searchOptions(value) {
    this._searchOptions = value && typeof value === "object" ? value : {};
    this._searchCache.clear();
  }

  // --- Lifecycle ------------------------------------------------------------

  connectedCallback() {
    this._connected = true;
    this._config = this._readConfig();
    if (!this._built) this._build();
    this._applyConfig();
    this._syncClearButton();
    if (this._config.hotkey) document.addEventListener("keydown", this._onDocKeydown);
    document.addEventListener("pointerup", this._onPanelPointerUp);
    document.addEventListener("pointercancel", this._onPanelPointerUp);
    if (this._config.router) {
      const q = new URLSearchParams(location.search).get("q");
      if (q) {
        this._input.value = q;
        this._syncClearButton();
        this._scheduleSearch(0);
      }
    }
    if (this._config.src) this._ensureEngine();
  }

  disconnectedCallback() {
    this._connected = false;
    clearTimeout(this._debounceTimer);
    clearTimeout(this._routerTimer);
    this._debounceTimer = 0;
    this._routerTimer = 0;
    this._activeAbort?.abort();
    this._activeAbort = null;
    this._pointerDownInPanel = false;
    document.removeEventListener("keydown", this._onDocKeydown);
    document.removeEventListener("pointerup", this._onPanelPointerUp);
    document.removeEventListener("pointercancel", this._onPanelPointerUp);
    this._token++;
    this._setLoading(false);
  }

  attributeChangedCallback(name, oldValue, newValue) {
    if (oldValue === newValue || !this._built) return;
    const previousSrc = this._config.src;
    const wasHotkey = this._config.hotkey;
    this._config = this._readConfig();
    this._applyConfig();
    if (this._config.hotkey !== wasHotkey) {
      document.removeEventListener("keydown", this._onDocKeydown);
      if (this._connected && this._config.hotkey) document.addEventListener("keydown", this._onDocKeydown);
    }
    if (name === "src" && this._config.src !== previousSrc) {
      this._resetEngine();
      if (this._connected && this._config.src) this._ensureEngine();
    }
  }

  _resetEngine() {
    clearTimeout(this._debounceTimer);
    this._debounceTimer = 0;
    this._activeAbort?.abort();
    this._activeAbort = null;
    this._token++;
    this._engineSeq++;
    const oldEngine = this._engine;
    this._engine = null;
    this._enginePromise = null;
    this._searchCache.clear();
    this._setLoading(false);
    this._close();
    try {
      oldEngine?.close?.();
    } catch {
      // Ignore errors closing an already-released engine.
    }
  }

  // --- DOM construction (light DOM, WAI-ARIA 1.2) ---------------------------

  _build() {
    const listId = `${this._uid}-listbox`;

    const field = document.createElement("div");

    const input = document.createElement("input");
    input.type = "search";
    input.autocomplete = "off";
    input.autocapitalize = "none";
    input.spellcheck = false;
    input.setAttribute("role", "combobox");
    input.setAttribute("aria-autocomplete", "list");
    input.setAttribute("aria-expanded", "false");
    input.setAttribute("aria-haspopup", "listbox");
    input.setAttribute("aria-controls", listId);
    input.setAttribute("aria-busy", "false");

    const clear = document.createElement("button");
    clear.type = "button";
    clear.setAttribute("aria-label", "Clear search");
    clear.hidden = true;
    clear.textContent = "×";

    field.append(input, clear);

    const status = document.createElement("div");
    status.setAttribute("role", "status");
    status.setAttribute("aria-live", "polite");
    status.style.cssText = "position:absolute;width:1px;height:1px;padding:0;margin:-1px;overflow:hidden;clip:rect(0 0 0 0);white-space:nowrap;border:0;";

    const panel = document.createElement("div");
    panel.hidden = true;
    panel.dataset.placement = "bottom";

    // WAI-ARIA 1.2 combobox: a single role="listbox" popup containing labeled role="group" sections.
    const listbox = document.createElement("div");
    listbox.id = listId;
    listbox.setAttribute("role", "listbox");
    listbox.setAttribute("aria-busy", "false");

    const suggest = document.createElement("div");
    suggest.setAttribute("role", "group");
    suggest.setAttribute("aria-label", "Suggestions");
    suggest.hidden = true;

    const list = document.createElement("div");
    list.setAttribute("role", "group");
    list.setAttribute("aria-label", "Results");
    list.hidden = true;

    const empty = document.createElement("div");
    empty.hidden = true;

    listbox.append(suggest, list);
    panel.append(listbox, empty);
    this.append(field, status, panel);

    this._field = field;
    this._input = input;
    this._clear = clear;
    this._status = status;
    this._panel = panel;
    this._listbox = listbox;
    this._suggest = suggest;
    this._list = list;
    this._empty = empty;

    input.addEventListener("input", this._onInput);
    input.addEventListener("keydown", this._onKeydown);
    input.addEventListener("focus", this._onFocus);
    clear.addEventListener("mousedown", event => event.preventDefault());
    clear.addEventListener("click", this._onClearClick);
    panel.addEventListener("pointerdown", this._onPanelPointerDown);
    panel.addEventListener("mousedown", this._onPanelPointerDown);
    this.addEventListener("focusout", this._onFocusOut);

    this._built = true;
  }

  _applyConfig() {
    this._applyClasses();
    this._input.placeholder = this._config.placeholder;
    this._input.setAttribute("aria-label", this._config.label);
    this._listbox.setAttribute("aria-label", this._config.label);
    this._searchCache.clear();
  }

  _applyClasses() {
    const ctx = { attrs: this._attrMap(), classNames: this._classNames };
    this.className = partClass("root", ctx);
    this._field.className = partClass("field", ctx);
    this._input.className = partClass("input", ctx);
    this._clear.className = partClass("clear", ctx);
    this._panel.className = partClass("panel", ctx);
    this._listbox.className = partClass("listbox", ctx);
    this._suggest.className = partClass("suggest", ctx);
    this._list.className = partClass("list", ctx);
    this._empty.className = partClass("empty", ctx);
    this._status.className = partClass("status", ctx);
  }

  _attrMap() {
    const attrs = {};
    for (const name of OBSERVED_ATTRS) {
      if (this.hasAttribute(name)) attrs[name] = this.getAttribute(name);
    }
    return attrs;
  }

  _readConfig() {
    return resolveConfig(this._attrMap());
  }

  _syncClearButton() {
    if (this._clear) this._clear.hidden = !this._input.value.length;
  }

  _setLoading(loading) {
    if (loading) {
      this.dataset.loading = "true";
      this._input?.setAttribute("aria-busy", "true");
      this._listbox?.setAttribute("aria-busy", "true");
    } else {
      delete this.dataset.loading;
      this._input?.setAttribute("aria-busy", "false");
      this._listbox?.setAttribute("aria-busy", "false");
    }
  }

  // --- Engine ---------------------------------------------------------------

  async _ensureEngine() {
    if (this._engine) return this._engine;
    if (this._enginePromise) return this._enginePromise;
    const src = this._config.src;
    if (!src) return null;
    const seq = this._engineSeq;
    const baseUrl = new URL(src, document.baseURI).href;
    const promise = createSearch({ baseUrl, ...(this._searchOptions.create || {}) })
      .then(engine => {
        if (seq !== this._engineSeq || !this._connected) {
          try { engine?.close?.(); } catch {}
          return null;
        }
        this._engine = engine;
        return engine;
      })
      .catch(error => {
        if (seq !== this._engineSeq || !this._connected) return null;
        this._enginePromise = null;
        this._showError(error);
        this._emit("rangefind:error", { error });
        return null;
      });
    this._enginePromise = promise;
    return promise;
  }

  _suggestEnabled() {
    const cfg = this._config.suggest;
    if (cfg === false) return false;
    if (cfg === true) return true;
    const manifest = this._engine?.manifest;
    const hasAuthorityTitles = manifest?.authority?.fields?.length === 1
      && manifest.authority.fields[0].path === "title"
      && manifest.authority.fields[0].exact !== false;
    return Boolean(manifest?.features?.suggest || hasAuthorityTitles);
  }

  // --- Query flow -----------------------------------------------------------

  _onInput() {
    this._syncClearButton();
    const query = this._input.value.trim();
    if (this._config.router) this._syncRouter(query, false);
    if (query.length < this._config.minLength) {
      clearTimeout(this._debounceTimer);
      this._debounceTimer = 0;
      this._activeAbort?.abort();
      this._activeAbort = null;
      this._token++;
      this._setLoading(false);
      this._close();
      this._setStatus("");
      return;
    }
    this._scheduleSearch(this._config.debounce);
  }

  _scheduleSearch(delay) {
    clearTimeout(this._debounceTimer);
    this._activeAbort?.abort();
    const token = ++this._token;
    this._setLoading(true);
    this._setStatus(this._config.loadingText);
    this._debounceTimer = setTimeout(() => {
      this._debounceTimer = 0;
      this._dispatch(token);
    }, Math.max(0, delay));
  }

  _dispatch(token) {
    const query = this._input.value.trim();
    if (query.length < this._config.minLength) {
      this._setLoading(false);
      this._close();
      this._setStatus("");
      return;
    }
    this._currentQuery = query;
    const controller = typeof AbortController === "function" ? new AbortController() : null;
    this._activeAbort = controller;
    this._runSearch(query, token, controller?.signal);
    this._runSuggest(query, token, controller?.signal);
  }

  _searchResponse(query, engine, { speculative = false, signal } = {}) {
    // Do not invoke a user-supplied async transform (e.g. embedding API) speculatively.
    if (speculative && typeof this._searchOptions.transform === "function") {
      return Promise.resolve(null);
    }
    const cached = this._searchCache.get(query);
    if (cached) {
      this._searchCache.delete(query);
      this._searchCache.set(query, cached);
      return cached;
    }
    const promise = (async () => {
      let params = {
        q: query,
        page: 1,
        size: this._config.pageSize,
        ...(this._searchOptions.search || {})
      };
      // Only send `highlight` if explicitly configured in searchOptions so
      // compact zero-WASM indexes stay on the fast path; <mark> highlights are
      // rendered client-side when the engine omits `result.highlights`.
      if (typeof this._searchOptions.transform === "function") {
        params = (await this._searchOptions.transform(params)) || params;
      }
      if (signal && params.signal === undefined && !speculative) {
        params = { ...params, signal };
      }
      return engine.search(params);
    })();
    promise.catch(() => {
      if (this._searchCache.get(query) === promise) this._searchCache.delete(query);
    });
    this._searchCache.set(query, promise);
    while (this._searchCache.size > 16) this._searchCache.delete(this._searchCache.keys().next().value);
    return promise;
  }

  async _runSearch(query, token, signal) {
    const engine = await this._ensureEngine();
    if (token !== this._token) return;
    if (!engine) {
      this._setLoading(false);
      return;
    }
    try {
      const response = await this._searchResponse(query, engine, { signal });
      if (token !== this._token) return;
      this._setLoading(false);
      this._renderResults(query, response);
      this._emit("rangefind:search", { query, response });
    } catch (error) {
      if (token !== this._token || error?.name === "AbortError") return;
      this._setLoading(false);
      this._showError(error);
      this._emit("rangefind:error", { error });
    }
  }

  async _runSuggest(query, token, signal) {
    if (!this._suggestEnabled()) {
      if (token === this._token) this._renderSuggestions([]);
      return;
    }
    const engine = await this._ensureEngine();
    if (token !== this._token || !engine || typeof engine.suggest !== "function") return;
    try {
      const params = { q: query, size: 6, hydrate: true };
      if (signal) params.signal = signal;
      const response = await engine.suggest(params);
      if (token !== this._token) return;
      const suggestions = response?.suggestions || [];
      this._renderSuggestions(suggestions, query);
      const top = suggestions.find(item => typeof item?.text === "string" && item.text.trim() && item.text.trim() !== query);
      if (top) this._searchResponse(top.text.trim(), engine, { speculative: true }).catch(() => {});
    } catch {
      if (token !== this._token) return;
      this._renderSuggestions([]);
    }
  }

  // --- Rendering ------------------------------------------------------------

  _renderResults(query, response) {
    const ctx = { attrs: this._attrMap(), classNames: this._classNames };
    const results = Array.isArray(response?.results) ? response.results : [];
    this._list.replaceChildren();

    if (!results.length) {
      this._list.hidden = true;
      this._empty.hidden = false;
      this._empty.textContent = this._config.emptyText;
      this._setStatus(`No results for “${query}”.`);
      this._openPanel();
      this._rebuildOptions();
      return;
    }

    this._empty.hidden = true;
    this._list.hidden = false;
    for (const result of results) {
      this._list.append(this._buildResultOption(result, ctx, query));
    }
    const total = response.approximate ? `${response.total}+` : response.total;
    this._setStatus(`${total} result${Number(response.total) === 1 ? "" : "s"} for “${query}”.`);
    this._openPanel();
    this._rebuildOptions();
  }

  _buildResultOption(result, ctx, query) {
    const option = document.createElement("a");
    option.className = partClass("option", ctx);
    option.setAttribute("role", "option");
    option.setAttribute("aria-selected", "false");
    option.dataset.rfKind = "result";
    option.dataset.rfKey = `r:${result.id ?? result.url ?? ""}`;
    const href = safeHref(result.url);
    if (href) option.href = href;

    const titleField = pickTitleField(result);
    const titleText = (titleField && result[titleField]) || result.title || result.url || result.id || "Untitled";
    const titleEl = document.createElement("span");
    titleEl.className = partClass("optionTitle", ctx);
    const serverTitleHl = result.highlights?.[titleField];
    const titleHl = this._config.highlight
      ? (serverTitleHl || computeHighlight(titleText, query, 200))
      : null;
    if (titleHl) this._renderHighlight(titleEl, titleHl, ctx);
    else titleEl.textContent = titleText;
    option.append(titleEl);

    const snippet = pickSnippet(result, {
      titleField,
      query: this._config.highlight ? query : ""
    });
    if (snippet) {
      const snippetEl = document.createElement("span");
      snippetEl.className = partClass("optionSnippet", ctx);
      if (this._config.highlight && snippet.highlighted) this._renderHighlight(snippetEl, snippet, ctx);
      else snippetEl.textContent = snippet.text;
      option.append(snippetEl);
    }

    if (href) {
      const urlEl = document.createElement("span");
      urlEl.className = partClass("optionUrl", ctx);
      urlEl.textContent = href;
      option.append(urlEl);
    }

    this._resultByOption.set(option, result);
    option.addEventListener("click", () => {
      this._pointerDownInPanel = false;
      this._emit("rangefind:select", { result });
    });
    return option;
  }

  _renderSuggestions(suggestions, query = this._currentQuery) {
    const ctx = { attrs: this._attrMap(), classNames: this._classNames };
    this._suggest.replaceChildren();
    const items = Array.isArray(suggestions) ? suggestions : [];
    if (!items.length) {
      this._suggest.hidden = true;
      this._rebuildOptions();
      return;
    }
    for (const item of items) {
      const text = String(item?.text ?? "");
      if (!text) continue;
      const result = item?.result;
      if (result && Number(item.count) === 1 && safeHref(result.url)) {
        this._suggest.append(this._buildResultOption(result, ctx, query));
        continue;
      }
      const row = document.createElement("div");
      row.className = partClass("suggestItem", ctx);
      row.setAttribute("role", "option");
      row.setAttribute("aria-selected", "false");
      row.dataset.rfKind = "suggest";
      row.dataset.rfText = text;
      row.dataset.rfKey = `s:${text}`;
      const textEl = document.createElement("span");
      textEl.className = partClass("suggestText", ctx);
      textEl.textContent = text;
      row.append(textEl);
      const count = Number(item?.count);
      if (Number.isFinite(count) && count > 1) {
        const countEl = document.createElement("span");
        countEl.className = partClass("suggestCount", ctx);
        countEl.textContent = count.toLocaleString();
        row.append(countEl);
      }
      row.addEventListener("mousedown", event => {
        event.preventDefault();
        this._pointerDownInPanel = false;
        this._acceptSuggestion(text);
      });
      this._suggest.append(row);
    }
    this._suggest.hidden = this._suggest.children.length === 0;
    if (!this._suggest.hidden) this._openPanel();
    this._rebuildOptions();
  }

  _renderHighlight(node, highlight, ctx) {
    node.replaceChildren();
    const segments = buildHighlightSegments(highlight);
    if (!segments.length) {
      node.textContent = highlight?.text || "";
      return;
    }
    const markClass = partClass("mark", ctx);
    for (const segment of segments) {
      if (segment.mark) {
        const mark = document.createElement("mark");
        mark.className = markClass;
        mark.textContent = segment.text;
        node.append(mark);
      } else {
        node.append(document.createTextNode(segment.text));
      }
    }
  }

  _showError(error) {
    this._list.hidden = true;
    this._list.replaceChildren();
    this._suggest.hidden = true;
    this._suggest.replaceChildren();
    this._empty.hidden = false;
    this._empty.textContent = this._config.errorText;
    this._setStatus(this._config.errorText);
    this._openPanel();
    this._rebuildOptions();
    if (error) console.warn("rangefind-search:", error?.message || error);
  }

  // --- Panel / navigation ---------------------------------------------------

  _rebuildOptions() {
    const prevKey = this._active >= 0 ? this._options[this._active]?.dataset?.rfKey : null;
    const nodes = [];
    if (!this._suggest.hidden) nodes.push(...this._suggest.querySelectorAll('[role="option"]'));
    if (!this._list.hidden) nodes.push(...this._list.querySelectorAll('[role="option"]'));
    this._options = nodes;
    let restored = -1;
    nodes.forEach((node, index) => {
      node.id = `${this._uid}-opt-${index}`;
      node.setAttribute("aria-selected", "false");
      if (prevKey && node.dataset.rfKey === prevKey && restored === -1) restored = index;
    });
    if (this._open && restored >= 0) {
      this._setActive(restored);
    } else {
      this._active = -1;
      this._input.removeAttribute("aria-activedescendant");
    }
  }

  _updatePlacement() {
    if (typeof this.getBoundingClientRect !== "function" || typeof window === "undefined") return;
    const rect = this.getBoundingClientRect();
    const spaceBelow = window.innerHeight - rect.bottom;
    const spaceAbove = rect.top;
    this._panel.dataset.placement = (spaceBelow < PANEL_FLIP_THRESHOLD_PX && spaceAbove > spaceBelow)
      ? "top"
      : "bottom";
  }

  _openPanel() {
    this._updatePlacement();
    this._panel.hidden = false;
    this._open = true;
    this._input.setAttribute("aria-expanded", "true");
  }

  _close() {
    this._panel.hidden = true;
    this._open = false;
    this._active = -1;
    this._input.setAttribute("aria-expanded", "false");
    this._input.removeAttribute("aria-activedescendant");
    for (const node of this._options) node.setAttribute("aria-selected", "false");
  }

  _setActive(index) {
    for (const node of this._options) node.setAttribute("aria-selected", "false");
    this._active = index;
    const node = this._options[index];
    if (!node) {
      this._input.removeAttribute("aria-activedescendant");
      return;
    }
    node.setAttribute("aria-selected", "true");
    this._input.setAttribute("aria-activedescendant", node.id);
    if (typeof node.scrollIntoView === "function") node.scrollIntoView({ block: "nearest" });
  }

  _activate(index) {
    const node = this._options[index];
    if (!node) return;
    if (node.dataset.rfKind === "suggest") {
      this._acceptSuggestion(node.dataset.rfText || node.textContent || "");
      return;
    }
    const result = this._resultByOption.get(node);
    if (result) this._emit("rangefind:select", { result });
    const href = safeHref(node.getAttribute("href"));
    this._close();
    if (href) window.location.assign(href);
  }

  _acceptSuggestion(text) {
    this._input.value = text;
    this._syncClearButton();
    this._close();
    if (this._config.router) this._syncRouter(text.trim(), true);
    this._scheduleSearch(0);
  }

  _clearInput() {
    clearTimeout(this._debounceTimer);
    this._debounceTimer = 0;
    this._activeAbort?.abort();
    this._activeAbort = null;
    this._token++;
    this._input.value = "";
    this._currentQuery = "";
    this._syncClearButton();
    this._setLoading(false);
    this._close();
    this._setStatus("");
    if (this._config.router) this._syncRouter("", true);
    this._input.focus();
  }

  _setStatus(message) {
    this._status.textContent = message || "";
  }

  _syncRouter(query, immediate = false) {
    const write = () => {
      try {
        const params = new URLSearchParams(location.search);
        if (query) params.set("q", query);
        else params.delete("q");
        const qs = params.toString();
        history.replaceState(history.state, "", `${location.pathname}${qs ? `?${qs}` : ""}${location.hash}`);
      } catch {
        // Ignore SecurityError in sandboxed frames or Safari rate limits.
      }
    };
    clearTimeout(this._routerTimer);
    this._routerTimer = 0;
    if (immediate) write();
    else this._routerTimer = setTimeout(write, ROUTER_DEBOUNCE_MS);
  }

  // --- Event helpers --------------------------------------------------------

  _emit(type, detail) {
    this.dispatchEvent(new CustomEvent(type, { detail, bubbles: true, composed: true }));
  }

  _onClearClick() {
    this._clearInput();
  }

  _onPanelPointerDown() {
    this._pointerDownInPanel = true;
  }

  _onPanelPointerUp() {
    if (!this._pointerDownInPanel) return;
    setTimeout(() => {
      this._pointerDownInPanel = false;
    }, 0);
  }

  _onKeydown(event) {
    // Do not intercept IME composition confirmation/navigation keys (CJK, etc.).
    if (event.isComposing || event.keyCode === 229) return;
    const { key } = event;
    if (key === "Tab") {
      this._close();
      return;
    }
    if (key === "Enter") {
      if (this._open && this._active >= 0) {
        event.preventDefault();
        this._activate(this._active);
      } else {
        event.preventDefault();
        this._scheduleSearch(0);
      }
      return;
    }
    if (key === "Escape") {
      if (this._open) {
        event.preventDefault();
        this._close();
      } else if (this._input.value) {
        event.preventDefault();
        this._clearInput();
      }
      return;
    }
    if (!["ArrowDown", "ArrowUp", "Home", "End"].includes(key)) return;
    if (!this._open && this._options.length && (key === "ArrowDown" || key === "ArrowUp")) {
      this._openPanel();
    }
    if (!this._options.length) return;
    event.preventDefault();
    const next = reduceNav({ active: this._active, count: this._options.length, open: this._open }, key);
    if (!next.open) this._close();
    else this._setActive(next.active);
  }

  _onFocus() {
    if (this._config.openOnFocus && this._input.value.trim().length >= this._config.minLength) {
      if (this._options.length) this._openPanel();
      else this._scheduleSearch(0);
    }
  }

  _onFocusOut(event) {
    if (this._pointerDownInPanel) return;
    const next = event.relatedTarget;
    if (next && this.contains(next)) return;
    this._close();
  }

  _onDocKeydown(event) {
    if (event.key !== "/" || event.defaultPrevented || event.metaKey || event.ctrlKey || event.altKey) return;
    const target = event.target;
    const tag = target?.tagName;
    const typing = tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT" || target?.isContentEditable;
    if (typing) return;
    event.preventDefault();
    this._input.focus();
  }
}

if (typeof customElements !== "undefined" && !customElements.get("rangefind-search")) {
  customElements.define("rangefind-search", RangefindSearchElement);
}
