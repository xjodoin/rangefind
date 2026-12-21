// Rangefind WebAssembly engine — JavaScript glue.
//
// Loads the Rust query engine compiled to wasm32-unknown-unknown and
// exposes the same surface as `createSearch()` from `rangefind`:
//
//   import { createWasmSearch } from "rangefind/wasm";
//   const engine = await createWasmSearch({ baseUrl: "/rangefind/" });
//   const response = await engine.search({ q: "static search", size: 10 });
//
// The engine itself never touches the network: it asks for byte ranges and
// this glue performs them with `fetch` (or a caller-supplied transport), so
// the module runs unchanged in browsers, workers, Node, Deno, Bun and
// edge runtimes. Inflation and SHA-256 verification happen inside the
// module, so hosts without DecompressionStream or crypto.subtle work too.
//
// Node-only modules are imported through a computed specifier so browser
// bundlers (esbuild, webpack, Vite) never try to resolve them; they are only
// loaded for `file:` URLs.

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const NODE_FS = "node:fs/promises";
const NODE_URL = "node:url";

function nodeImport(specifier) {
  return import(/* webpackIgnore: true */ /* @vite-ignore */ specifier);
}

let modulePromise = null;

async function readFileUrl(url) {
  const { readFile } = await nodeImport(NODE_FS);
  const { fileURLToPath } = await nodeImport(NODE_URL);
  return readFile(fileURLToPath(url));
}

async function wasmBytesFrom(source) {
  const url = source instanceof URL ? source : new URL(String(source), globalThis.location?.href || import.meta.url);
  if (url.protocol === "file:") return readFileUrl(url);
  const response = await fetch(url);
  if (!response.ok) throw new Error(`Rangefind could not load ${url} (HTTP ${response.status})`);
  return response.arrayBuffer();
}

/**
 * Platform services the module cannot provide itself on
 * wasm32-unknown-unknown: a clock and IANA time zones (opening-hours
 * evaluation for "open now" constraints). Using `Intl` here keeps zone
 * handling identical to the JavaScript OSM layer.
 */
function hostImports() {
  let exports = null;
  const formats = new Map();
  function format(zone) {
    let entry = formats.get(zone);
    if (entry === undefined) {
      try {
        entry = new Intl.DateTimeFormat("en-US", {
          timeZone: zone || undefined,
          hourCycle: "h23",
          year: "numeric",
          month: "numeric",
          day: "numeric",
          hour: "numeric",
          minute: "numeric",
          second: "numeric",
          era: "short"
        });
      } catch {
        entry = null;
      }
      formats.set(zone, entry);
    }
    return entry;
  }
  return {
    bind(instanceExports) {
      exports = instanceExports;
    },
    imports: {
      host_now_ms: () => Date.now(),
      host_zone_offset_minutes(ptr, len, atMs) {
        const zone = len ? decoder.decode(new Uint8Array(exports.memory.buffer, ptr >>> 0, len >>> 0)) : "";
        const formatter = format(zone);
        if (!formatter || !Number.isFinite(atMs)) return NaN;
        const parts = {};
        for (const part of formatter.formatToParts(new Date(atMs))) parts[part.type] = part.value;
        const year = parts.era === "BC" || parts.era === "B" ? 1 - Number(parts.year) : Number(parts.year);
        const utc = new Date(0);
        utc.setUTCFullYear(year, Number(parts.month) - 1, Number(parts.day));
        utc.setUTCHours(Number(parts.hour), Number(parts.minute), Number(parts.second), 0);
        // Whole-second instant, so sub-second `atMs` does not skew the offset.
        return (utc.getTime() - Math.floor(atMs / 1000) * 1000) / 60000;
      }
    }
  };
}

// Geometry and directory helpers do no I/O. A separate session keeps
// their temporary result buffers independent of every async search pump.
let syncExports;
let syncSession;

function defaultModuleUrl() {
  const url = new URL("./rangefind_wasm.wasm", import.meta.url);
  const version = new URL(import.meta.url).searchParams.get("v");
  if (version != null) url.searchParams.set("v", version);
  return url;
}

/** Compile (once) and instantiate the engine module. */
export async function loadRangefindWasm(source) {
  if (!source && modulePromise) return modulePromise;
  const promise = (async () => {
    let bytes = source || defaultModuleUrl();
    if (bytes instanceof URL || typeof bytes === "string") bytes = await wasmBytesFrom(bytes);
    const module = bytes instanceof WebAssembly.Module ? bytes : await WebAssembly.compile(bytes);
    const host = hostImports();
    const instance = await WebAssembly.instantiate(module, { rangefind: host.imports });
    host.bind(instance.exports);
    if (!syncExports && instance.exports.rf_sync) syncExports = instance.exports;
    return instance.exports;
  })();
  if (!source) {
    modulePromise = promise;
    // A transient failure must not poison every later load.
    promise.catch(() => {
      if (modulePromise === promise) modulePromise = null;
    });
  }
  return promise;
}

function writeBytes(exports, bytes) {
  if (!bytes.length) return [0, 0];
  // Pointers above 2 GiB arrive as negative i32: read them unsigned.
  const ptr = exports.rf_alloc(bytes.length) >>> 0;
  // Create the view after rf_alloc: allocation can grow (and detach) memory.
  new Uint8Array(exports.memory.buffer, ptr, bytes.length).set(bytes);
  return [ptr, bytes.length];
}

/** JSON for the engine: typed arrays (e.g. Float32Array vectors) become arrays. */
function engineJson(value) {
  return JSON.stringify(value ?? {}, (key, item) => (ArrayBuffer.isView(item) && !(item instanceof DataView) ? Array.from(item) : item));
}

/** Call an I/O-free Rust helper after loadRangefindWasm() or opening an index. */
export function syncRust(method, params = {}) {
  const wasm = syncExports;
  if (!wasm) throw new Error("Load Rangefind with await loadRangefindWasm() before using synchronous helpers.");
  syncSession ??= wasm.rf_session_new();
  const [ptr, len] = writeBytes(wasm, encoder.encode(engineJson({ method, params })));
  try {
    const output = wasm.rf_sync(syncSession, ptr, len) >>> 0;
    const size = wasm.rf_result_len(syncSession) >>> 0;
    if (!output || !size) throw new Error("Rangefind did not return a synchronous result.");
    const response = JSON.parse(decoder.decode(new Uint8Array(wasm.memory.buffer, output, size)));
    if (!response.ok) throw new RangeError(response.error);
    return response.value;
  } finally {
    wasm.rf_free(ptr, len);
  }
}

// ------------------------------------------------------------------ file://

const FILE_HANDLE_LIMIT = 32;

/**
 * A `file:` fetch with its own bounded pool of open handles. Each engine owns
 * one, so `close()` releases its descriptors and a rebuilt index is reopened
 * from disk. Handles are closed only after their in-flight reads finish.
 */
function createFileFetch() {
  // path -> { handle: Promise<FileHandle>, users, evicted }
  const handles = new Map();
  let closed = false;
  let fsPromises = null;
  let urlModule = null;

  const closeEntry = entry => entry.handle.then(handle => handle.close(), () => {});
  const release = entry => {
    entry.users--;
    if (entry.evicted && entry.users === 0) closeEntry(entry);
  };
  // Synchronous registration: concurrent reads of one file must share a
  // single open() or the losing handle leaks until GC.
  const acquire = path => {
    let entry = handles.get(path);
    if (entry) {
      handles.delete(path);
    } else {
      fsPromises ||= nodeImport(NODE_FS);
      entry = { handle: fsPromises.then(({ open }) => open(path, "r")), users: 0, evicted: false };
      entry.handle.catch(() => {
        if (handles.get(path) === entry) handles.delete(path);
      });
    }
    handles.set(path, entry);
    entry.users++;
    while (handles.size > FILE_HANDLE_LIMIT) {
      const [oldPath, oldest] = handles.entries().next().value;
      handles.delete(oldPath);
      oldest.evicted = true;
      if (oldest.users === 0) closeEntry(oldest);
    }
    return entry;
  };

  async function fileFetch(url, init = {}) {
    if (closed) throw new Error("Rangefind engine is closed.");
    urlModule ||= nodeImport(NODE_URL);
    const path = (await urlModule).fileURLToPath(url);
    const entry = acquire(path);
    try {
      let handle;
      try {
        handle = await entry.handle;
      } catch (error) {
        if (error?.code === "ENOENT") return { status: 404, ok: false, headers: new Map() };
        throw error;
      }
      const range = /^bytes=(\d+)-(\d+)$/u.exec(init.headers?.Range || "");
      if (range) {
        const start = Number(range[1]);
        const { size } = await handle.stat();
        if (start >= size) return { status: 416, ok: false, headers: new Map() };
        const length = Math.min(Number(range[2]) - start + 1, size - start);
        const buffer = new Uint8Array(length);
        const { bytesRead } = await handle.read(buffer, 0, length, start);
        return { status: 206, ok: true, headers: new Map(), arrayBuffer: async () => buffer.subarray(0, bytesRead) };
      }
      const { size } = await handle.stat();
      const data = new Uint8Array(size);
      const { bytesRead } = await handle.read(data, 0, size, 0);
      return { status: 200, ok: true, headers: new Map(), arrayBuffer: async () => data.subarray(0, bytesRead) };
    } finally {
      release(entry);
    }
  }

  fileFetch.close = () => {
    closed = true;
    for (const entry of handles.values()) {
      entry.evicted = true;
      if (entry.users === 0) closeEntry(entry);
    }
    handles.clear();
  };
  return fileFetch;
}

function headerValue(headers, name) {
  return headers?.get?.(name) ?? headers?.get?.(name.toLowerCase()) ?? null;
}

async function cancelBody(response) {
  try {
    await response.body?.cancel?.();
  } catch {
    // Best effort; some transports have no body stream.
  }
}

/**
 * Byte transport over a fetch-compatible function. Each planned span is one
 * `Range: bytes=a-b` request. Like the JS runtime, a server that ignores
 * Range (HTTP 200) is salvaged by slicing only when the whole object is
 * small (≤ max(4× the range, 1 MiB)); larger bodies are cancelled unread and
 * the request retried, so a multi-hundred-MB file is never pulled down for
 * one range.
 */
export function fetchTransport(fetchFn) {
  const fileFetch = fetchFn ? null : createFileFetch();
  const doFetch = fetchFn || ((url, init) => (String(url).startsWith("file:") ? fileFetch(url, init) : fetch(url, init)));

  async function range(url, offset, length, merged = false) {
    for (let attempt = 0; ; attempt++) {
      const response = await doFetch(url, { headers: { Range: `bytes=${offset}-${offset + length - 1}` } });
      if (merged && (response.status === 413 || response.status === 416)) {
        await cancelBody(response);
        return null;
      }
      if (response.status === 206) {
        const contentRange = headerValue(response.headers, "Content-Range");
        const match = contentRange && /^bytes\s+(\d+)-/iu.exec(contentRange);
        if (match && Number(match[1]) !== offset) throw new Error(`Range request failed for ${url}: server returned ${contentRange}`);
        return new Uint8Array(await response.arrayBuffer());
      }
      if (response.status === 200) {
        const total = Number(headerValue(response.headers, "Content-Length") || 0);
        if (total > 0 && total <= Math.max(length * 4, 1 << 20)) {
          const body = new Uint8Array(await response.arrayBuffer());
          return body.subarray(offset, offset + length);
        }
        await cancelBody(response);
        if (attempt < 2) {
          await new Promise(done => setTimeout(done, 150 * (attempt + 1)));
          continue;
        }
      }
      throw new Error(`Range request failed for ${url}`);
    }
  }

  // Rust annotates ranges that can share one GET. Scope the promises to a
  // single poll so a completed or failed read is never cached across queries.
  async function read(url, [offset, length, start, span], shared) {
    if (span === undefined || !shared) return range(url, offset, length);
    const key = `${start}:${span}:${url}`;
    if (!shared.has(key)) shared.set(key, range(url, start, span, true));
    const data = await shared.get(key);
    // Retry exact reads only for a rejected span or a short/oversized body.
    // A network failure or a rate limit must not fan out into more traffic.
    if (data?.length !== span) return range(url, offset, length);
    return data.subarray(offset - start, offset - start + length);
  }

  async function transport(url, ranges, shared) {
    if (!ranges.length) {
      const response = await doFetch(url);
      if (response.status === 404 || response.status === 410) return null;
      if (!response.ok) throw new Error(`Unable to fetch ${url}`);
      return [new Uint8Array(await response.arrayBuffer())];
    }
    return Promise.all(ranges.map(part => read(url, part, shared)));
  }
  transport.close = () => fileFetch?.close();
  return transport;
}

// ------------------------------------------------------------------ session

class Session {
  constructor(exports, transport, builtin) {
    this.pollHttp = builtin && exports.rf_poll_http;
    this.exports = exports;
    this.transport = transport;
    this.id = exports.rf_session_new();
    this.waiters = new Map();
    this.pumping = false;
    this.freed = false;
    this.closing = false;
    // Strong reference to the public handle while work is pending, so a
    // FinalizationRegistry cannot free the session under an in-flight query.
    this.owner = null;
  }

  start(op) {
    if (this.freed) return Promise.reject(new Error("Rangefind engine is closed."));
    return new Promise((resolve, reject) => {
      this.waiters.set(op, { resolve, reject });
      this.pump();
    });
  }

  poll() {
    const { exports } = this;
    const ptr = (this.pollHttp || exports.rf_poll)(this.id) >>> 0;
    const len = exports.rf_result_len(this.id) >>> 0;
    if (!ptr && !len) throw new Error("Rangefind session is no longer available.");
    return JSON.parse(decoder.decode(new Uint8Array(exports.memory.buffer, ptr, len)));
  }

  pump() {
    if (this.pumping || this.freed) return;
    this.pumping = true;
    try {
      const events = this.poll();
      for (const item of events.done) {
        const waiter = this.waiters.get(item.op);
        if (!waiter) continue;
        this.waiters.delete(item.op);
        if (item.ok) waiter.resolve(item.value);
        else {
          const error = new Error(item.error);
          if (item.code) error.code = item.code;
          if (item.minimumVersion) error.minimumVersion = item.minimumVersion;
          waiter.reject(error);
        }
      }
      const shared = this.pollHttp && events.requests.length ? new Map() : null;
      for (const request of events.requests) this.perform(request, shared);
    } catch (error) {
      this.fail(error);
    } finally {
      this.pumping = false;
    }
    if (!this.waiters.size) {
      this.owner = null;
      if (this.closing) this.free();
    }
  }

  /** Reject every pending operation (the module trapped or the session died). */
  fail(error) {
    for (const waiter of this.waiters.values()) waiter.reject(error);
    this.waiters.clear();
    this.free();
  }

  free() {
    if (this.freed) return;
    this.freed = true;
    this.owner = null;
    for (const waiter of this.waiters.values()) waiter.reject(new Error("Rangefind engine is closed."));
    this.waiters.clear();
    try {
      this.exports.rf_session_free(this.id);
    } catch {
      // The instance may already have trapped; nothing left to release.
    }
    this.transport.close?.();
  }

  /** Close once in-flight operations settle (they still complete normally). */
  close() {
    this.closing = true;
    if (!this.waiters.size) this.free();
  }

  complete(request, parts) {
    const { exports } = this;
    if (parts == null) {
      exports.rf_complete_missing(this.id, request.id);
      return;
    }
    if (!Array.isArray(parts) || !parts.every(part => part instanceof Uint8Array)) {
      throw new TypeError("Rangefind transport must resolve to an array of Uint8Array (or null when missing).");
    }
    const expected = request.ranges.length || 1;
    if (parts.length !== expected) throw new Error(`Rangefind transport returned ${parts.length} parts for ${expected} ranges of ${request.url}.`);
    const total = parts.reduce((sum, part) => sum + part.length, 0);
    const data = new Uint8Array(total);
    let at = 0;
    for (const part of parts) {
      data.set(part, at);
      at += part.length;
    }
    const lengths = new Uint32Array(parts.map(part => part.length));
    const [dataPtr, dataLen] = writeBytes(exports, data);
    const [lenPtr] = writeBytes(exports, new Uint8Array(lengths.buffer));
    try {
      exports.rf_complete(this.id, request.id, dataPtr, dataLen, lenPtr, request.ranges.length ? parts.length : 0);
    } finally {
      if (dataLen) exports.rf_free(dataPtr, dataLen);
      if (lenPtr) exports.rf_free(lenPtr, lengths.byteLength);
    }
  }

  completeError(request, error) {
    const [ptr, len] = writeBytes(this.exports, encoder.encode(String(error?.message || error)));
    try {
      this.exports.rf_complete_error(this.id, request.id, ptr, len);
    } finally {
      if (len) this.exports.rf_free(ptr, len);
    }
  }

  perform(request, shared) {
    Promise.resolve()
      .then(() => shared
        ? this.transport(request.url, request.ranges, shared)
        : this.transport(request.url, request.ranges))
      .then(parts => {
        if (this.freed) return;
        try {
          this.complete(request, parts);
        } catch (error) {
          // Bad transport output or an engine trap: fail this request so the
          // operation settles instead of hanging.
          this.completeError(request, error);
        }
      }, error => {
        if (!this.freed) this.completeError(request, error);
      })
      .catch(error => this.fail(error))
      .finally(() => this.pump());
  }

  invoke(start) {
    if (this.freed || this.closing) return Promise.reject(new Error("Rangefind engine is closed."));
    let op;
    try {
      op = start();
    } catch (error) {
      return Promise.reject(error);
    }
    return this.start(op);
  }

  open(baseUrl, options) {
    return this.invoke(() => {
      const { exports } = this;
      const optionsJson = encoder.encode(engineJson(options));
      const [urlPtr, urlLen] = writeBytes(exports, encoder.encode(baseUrl));
      const [optPtr, optLen] = writeBytes(exports, optionsJson);
      try {
        return exports.rf_open(this.id, urlPtr, urlLen, optPtr, optLen);
      } finally {
        if (urlLen) exports.rf_free(urlPtr, urlLen);
        if (optLen) exports.rf_free(optPtr, optLen);
      }
    });
  }

  call(engine, method, params) {
    return this.invoke(() => {
      const { exports } = this;
      // Serialize before allocating so a non-JSON value cannot leak memory.
      const paramsJson = encoder.encode(engineJson(params));
      const [methodPtr, methodLen] = writeBytes(exports, encoder.encode(method));
      const [paramPtr, paramLen] = writeBytes(exports, paramsJson);
      try {
        return exports.rf_call(this.id, engine, methodPtr, methodLen, paramPtr, paramLen);
      } finally {
        if (methodLen) exports.rf_free(methodPtr, methodLen);
        if (paramLen) exports.rf_free(paramPtr, paramLen);
      }
    });
  }
}

function absoluteBase(baseUrl) {
  const base = baseUrl || "./rangefind/";
  try {
    return new URL(base).href;
  } catch {
    const origin = globalThis.location?.href;
    return origin ? new URL(base, origin).href : base;
  }
}

// Engines dropped without close() still release their wasm memory. The
// registry holds the session (not the handle); in-flight work keeps the
// handle reachable through `session.owner`, so collection only happens when
// the engine is idle.
const sessionRegistry = typeof FinalizationRegistry === "function"
  ? new FinalizationRegistry(session => session.free())
  : null;

/**
 * Open a Rangefind index with the wasm engine. Options mirror
 * `createSearch()`; additionally `wasm` (bytes, URL or WebAssembly.Module),
 * `fetch` (a fetch-compatible function) or `transport`
 * (`(url, ranges) => Promise<Uint8Array[] | null>`).
 */
export async function createWasmSearch(options = {}) {
  return (await openSession(options)).handle;
}

async function openSession(options) {
  const { wasm, fetch: fetchFn, transport, baseUrl, ...engineOptions } = options;
  const exports = await loadRangefindWasm(wasm);
  const session = new Session(exports, transport || fetchTransport(fetchFn), !transport);
  let opened;
  try {
    opened = await session.open(absoluteBase(baseUrl), engineOptions);
  } catch (error) {
    session.free();
    throw error;
  }
  const engineId = opened.engine;
  let closed = false;
  let handle = null;
  const call = (method, params) => {
    if (closed) return Promise.reject(new Error("Rangefind engine is closed."));
    const pending = session.call(engineId, method, params);
    // Serialization can reject before a waiter exists and pump() runs.
    // Pin the handle only for operations that still need a completion.
    if (session.waiters.size) session.owner = handle;
    return pending;
  };

  handle = searchHandle(opened, call, () => {
    if (closed) return;
    closed = true;
    sessionRegistry?.unregister(session);
    session.close();
  });
  sessionRegistry?.register(handle, session, session);
  return { handle, call };
}

function searchHandle(opened, call, close) {
  return {
    summary: opened.summary,
    ...(opened.manifest ? { manifest: opened.manifest, shards: opened.manifest.shards } : {}),
    search: params => call("search", params),
    count: params => call("count", params),
    suggest: params => call("suggest", params),
    vectorSearch: params => call("vectorSearch", params),
    geoContains: params => call("geoContains", params),
    geoIntersects: params => call("geoIntersects", params),
    authorityLookup: (surface, params = {}) => call("authorityLookup", typeof surface === "string" ? { ...params, surface } : surface),
    searchAddressAuthority: params => call("searchAddressAuthority", params),
    loadFacetValues: field => call("loadFacetValues", { field }),
    loadDocValues: (fields, indexes) => call("loadDocValues", { fields, indexes }),
    hydrateRows: (rows, context) => call("hydrateRows", { rows, context }),
    stats: () => call("stats", {}),
    /** OSM query layer (`rangefind/osm` functions, bound to this engine). */
    osm: {
      search: params => call("osm.search", params),
      suggest: params => call("osm.suggest", params),
      reverseGeocode: params => call("osm.reverseGeocode", params),
      searchAlongRoute: params => call("osm.searchAlongRoute", params),
      resolveSuggestion: suggestion => call("osm.resolveSuggestion", suggestion),
      /** Apply deferred display fields to the selected hits without replacing their ranking metadata. */
      hydrateDetails: async rows => {
        const hydrated = await call("osm.hydrateDetails", { results: rows });
        for (const [index, hit] of hydrated.entries()) {
          const row = rows[index];
          if (!row?.detailsPending || row.id !== hit?.id || hit.detailsPending) continue;
          if (hit.details != null) row.details = hit.details;
          if (hit.geometry != null) row.geometry = hit.geometry;
          delete row.detailsPending;
        }
      },
      /** Like the JS function, fills `result` on the given suggestion objects in place. */
      hydrateSuggestions: async suggestions => {
        const hydrated = await call("osm.hydrateSuggestions", { suggestions });
        if (Array.isArray(suggestions) && Array.isArray(hydrated)) {
          hydrated.forEach((item, index) => {
            if (suggestions[index] && item && "result" in item) suggestions[index].result = item.result;
          });
        }
        return suggestions;
      },
      collapseStreetSuggestions: (response, params = {}) => call("osm.collapseStreetSuggestions", { response, params }),
      /** `lexicon: "default"` uses the built-in lexicon instead of the index's own (JS default argument). */
      parseQueryIntent: (q, options = {}) => call("osm.parseQueryIntent", { q, ...options }),
      parseNearbyCategoryIntent: (q, options = {}) => call("osm.parseNearbyCategoryIntent", { q, ...options }),
      parseCoordinateIntent: q => call("osm.parseCoordinateIntent", { q }),
      /** Google Maps-style adapter (`createRangefindMapsAdapter`). */
      maps: {
        configure: defaults => call("osm.maps.configure", { defaults }),
        autocomplete: request => call("osm.maps.autocomplete", request),
        textSearch: request => call("osm.maps.textSearch", request),
        nearbySearch: request => call("osm.maps.nearbySearch", request),
        geocode: request => call("osm.maps.geocode", request),
        reverseGeocode: request => call("osm.maps.reverseGeocode", request),
        searchAlongRoute: request => call("osm.maps.searchAlongRoute", request),
        placeDetails: request => call("osm.maps.placeDetails", request),
        clearPlaceCache: () => call("osm.maps.clearPlaceCache", {})
      }
    },
    /** Release the engine, its wasm memory and its file handles. In-flight calls still settle. */
    close
  };
}

// A compact reader for the standalone builder's default bilingual text index.
// Use the same stems, phrase impacts, document pointers and checksums as Rust.
// Delegate other profiles, unknown words and advanced requests to Wasm.
function compactReader(base, manifest, transport) {
  const parts = new Map(), docs = new Map();
  const { hashes, stopwords, version } = manifest.browserText;
  const hex = bytes => Array.from(bytes, x => x.toString(16).padStart(2, "0")).join("");
  function cached(cache, key, read) {
    if (!cache.has(key)) {
      if (cache.size >= 64) cache.delete(cache.keys().next().value);
      const task = read().catch(error => { cache.delete(key); throw error; });
      cache.set(key, task);
    }
    return cache.get(key);
  }
  async function unpack(bytes, digest, binary = false) {
    const sum = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
    if (hex(sum) !== digest) throw Error("Rangefind browser index checksum mismatch");
    const stream = new Blob([bytes]).stream().pipeThrough(new DecompressionStream("gzip"));
    return binary ? new Response(stream).arrayBuffer() : new Response(stream).json();
  }
  function bucket(key) {
    let hash = 2166136261;
    for (let i = 0; i < key.length; i++) hash = Math.imul(hash ^ key.charCodeAt(i), 16777619);
    const keyHash = hashes[(hash >>> 0) % hashes.length];
    return cached(parts, keyHash, async () => {
      const digest = version === 1 ? keyHash : hex(Uint8Array.from(atob(keyHash), ch => ch.charCodeAt(0)));
      const [bytes] = await transport(base + "browser/" + digest + ".bin", []);
      return unpack(bytes, digest);
    });
  }
  function documentAt(index) {
    return cached(docs, index, async () => {
      const ptr = manifest.docs.pointers;
      const [bytes] = await transport(base + ptr.file, [[ptr.dataOffset + 48 * index, 48]]);
      const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
      const pack = ptr.pack_table[view.getUint32(0, true)];
      const [body] = await transport(base + "docs/packs/" + pack,
        [[view.getUint32(4, true), view.getUint32(8, true)]]);
      const digest = hex(bytes.subarray(16));
      const row = await unpack(body, digest);
      if (row.index !== index) throw Error("Rangefind document index mismatch");
      return row;
    });
  }
  // RFVB v2 columns are already independently compressed and checksummed.
  // Keep each decoded view once, even across different filter selections.
  const columns = new Map(), rankings = new Map();
  function column(chunk, name, kind) {
    const digest = chunk.checksum.value;
    return cached(columns, digest, async () => {
      const [bytes] = await transport(base + "doc-values/packs/" + chunk.pack, [[chunk.offset, chunk.length]]);
      const view = new DataView(await unpack(bytes, digest, true));
      let pos = 5;
      function uint() {
        let n = 0, scale = 1;
        for (;;) {
          const byte = view.getUint8(pos++);
          n += (byte & 127) * scale;
          if (byte < 128) return n;
          scale *= 128;
        }
      }
      const length = uint();
      const field = decoder.decode(new Uint8Array(view.buffer, pos, length));
      pos += length;
      const tag = view.getUint8(pos + 1);
      if (view.getUint32(0) !== 0x52465642 || view.getUint8(4) !== 2 || field !== name ||
          view.getUint8(pos) !== kind || view.getUint8(pos + 2) !== chunk.width)
        throw Error("Invalid Rangefind filter column");
      pos += 3;
      if (uint() || uint() !== +(kind === 1) || uint() !== chunk.start || uint() !== chunk.count)
        throw Error("Invalid Rangefind filter range");
      const min = view.getFloat64(pos, true), data = pos + 8;
      if (kind === 1) {
        const codes = data + 4 * (chunk.count + 1);
        return (i, selected) => {
          pos = codes + view.getUint32(data + 4 * i, true);
          let code = 0;
          for (let n = uint(); n; n--) if (selected.has(code += uint())) return true;
          return false;
        };
      }
      if (kind === 3) return (i, expected) => view.getUint8(data + i) === expected;
      const number = tag === 4 || tag === 5 ? i => view.getFloat64(data + 8 * i, true) : i => {
        const code = Number(view.getBigUint64(data + 8 * i, true));
        return code ? min + (code - 1) : NaN;
      };
      return (i, range) => {
        const value = number(i);
        return value >= range.min && value <= range.max;
      };
    });
  }
  // Intersect only candidate rows, testing cheap ranges before facet lists.
  // Skip entire chunks outside the requested interval before issuing I/O.
  async function intersect(rows, filters) {
    const dv = manifest.doc_values;
    if (dv?.format !== "rfdocvalues-v2" || !filters || typeof filters !== "object" ||
        Object.keys(filters).some(k => !["numbers", "booleans", "facets"].includes(k))) return;
    for (const [group, kind] of [["numbers", 2], ["booleans", 3], ["facets", 1]]) {
      for (const [name, value] of Object.entries(filters[group] ?? {})) {
        const field = dv.fields[name];
        if (field?.kind !== group.slice(0, -1)) return;
        let test;
        if (kind === 2) {
          if (!value || typeof value !== "object" ||
              Object.entries(value).some(([k, v]) => !["min", "max"].includes(k) || !Number.isFinite(v))) return;
          if (!Object.keys(value).length) continue;
          test = { min: value.min ?? -Infinity, max: value.max ?? Infinity };
        } else if (kind === 3) {
          if (typeof value !== "boolean") return;
          test = value ? 2 : 1;
        } else {
          if (!Array.isArray(value) || value.some(v => typeof v !== "string")) return;
          const wanted = new Set(value);
          test = new Set();
          manifest.facets[name].forEach(({ value, label }, i) => {
            if (wanted.has(value) || wanted.has(label)) test.add(i);
          });
          if (!test.size) continue;
        }
        const size = dv.chunk_size;
        const needed = new Set(rows.map(([id]) => Math.floor(id / size)));
        const readers = [];
        await Promise.all([...needed].map(async index => {
          const chunk = field.chunks[index];
          if (kind === 2 && (chunk.min == null || chunk.max < test.min || chunk.min > test.max)) return;
          readers[index] = await column(chunk, name, kind);
        }));
        rows = rows.filter(([id]) => readers[Math.floor(id / size)]?.(id % size, test));
      }
    }
    return rows;
  }
  async function rank(query) {
    const surface = query.normalize("NFKD").toLowerCase().replaceAll("œ", "oe").replaceAll("æ", "ae")
      .replaceAll("ß", "ss").replaceAll("ø", "o").replaceAll("đ", "d").replaceAll("ł", "l").replaceAll("ı", "i");
    if (/[^\x00-\x7F\u0300-\u036f]/.test(surface)) return;
    const tokens = surface.match(/[a-z0-9][a-z0-9\u0300-\u036f]*/g);
    if (!tokens || tokens.length > 10) return;
    const words = tokens.map(word => word.replace(/[\u0300-\u036f]/g, ""));
    const forms = await Promise.all(words.map(async word => (await bucket(word))["w" + word]));
    if (forms.some(pair => !pair)) return;
    const plans = [0, 1].map(i => [...new Set(forms.map(pair => pair[i]).filter(Boolean))]);
    const votes = stopwords.map(list => words.filter(word => list.includes(word)).length);
    if (votes[1] >= 2 && votes[1] > votes[0]) plans.reverse();
    if (!plans[0].length) return;
    const terms = new Set();
    for (const plan of plans) {
      for (const n of [1, 2, 3]) {
        for (let i = 0; i + n <= plan.length && terms.size < 30; i++) terms.add(plan.slice(i, i + n).join("_"));
      }
    }
    // Rust caps optional expansions at 30. All base stems must fit.
    if (plans.some(plan => plan.some(term => !terms.has(term)))) return;
    if (manifest.search?.exactSpelling)
      tokens.forEach((token, i) => terms.add(words[i] + "~" + token));
    const postings = new Map(await Promise.all([...terms].map(async term => {
      const key = version === 1 ? term : term.split("~", 1)[0].split("_").reduce((a, b) => a.length > b.length ? a : b);
      const list = (await bucket(key))["p" + term] || [];
      if (version === 1) return [term, list];
      const pairs = [];
      for (let i = 0, id = 0; i < list.length; i += 2) pairs.push([id += list[i], list[i + 1]]);
      return [term, pairs];
    })));
    // Evaluate each language independently. An English stem elsewhere in
    // the index must not prevent a complete French match.
    let matches;
    for (const plan of plans) {
      if (!plan.length) continue;
      const minimum = plan.length <= 4 ? plan.length : plan.length - Math.floor(plan.length / 4);
      const counts = new Map();
      for (const term of plan) {
        for (const [id] of postings.get(term)) counts.set(id, (counts.get(id) || 0) + 1);
      }
      matches = new Map();
      for (const [id, count] of counts) if (count >= minimum) matches.set(id, 0);
      if (matches.size) break;
    }
    if (!matches.size) return; // Rust handles spelling corrections.
    for (const list of postings.values()) {
      for (const [id, impact] of list) if (matches.has(id)) matches.set(id, matches.get(id) + impact);
    }
    return [...matches].sort(([a, x], [b, y]) => y - x || a - b);
  }
  return async function search(params) {
    if (typeof params?.q !== "string" || (params.typo !== undefined && params.typo !== false) ||
        Object.keys(params).some(k => !["q", "page", "size", "filters", "typo"].includes(k))) return;
    const { page = 1, size = 10 } = params;
    if (!Number.isSafeInteger(page) || page < 1 || !Number.isInteger(size) || size < 1 || size > 100) return;
    // A bounded pool of scored IDs can serve different filters and pages.
    // Never cache caller-visible documents or filtered responses.
    let ranked = rankings.get(params.q);
    if (!ranked) {
      ranked = await rank(params.q);
      if (!ranked) return;
      if (ranked.length <= 4096 && params.q.length <= 512) {
        if (rankings.size >= 16) rankings.delete(rankings.keys().next().value);
        rankings.set(params.q, ranked);
      }
    }
    if (params.filters) {
      ranked = await intersect(ranked, params.filters);
      // Rust can retry a corrected spelling when filters remove every hit.
      if (!ranked || (!ranked.length && page === 1 && params.typo !== false)) return;
    }
    const start = (page - 1) * size;
    const results = await Promise.all(ranked.slice(start, start + size).map(async ([index, score]) =>
      ({ ...structuredClone(await documentAt(index)), score })));
    return { total: ranked.length, page, size, approximate: false, results,
      stats: { exact: true, totalExact: true, topKProven: true, plannerLane: "browserText" } };
  };
}

/** Map-compatible open: also expose the root manifest and shard descriptors. */
export async function createSearch(options = {}) {
  const base = absoluteBase(options.baseUrl);
  const open = () => createWasmSearch({ ...options, includeManifest: true });
  if (!globalThis.crypto?.subtle || !globalThis.DecompressionStream || !globalThis.structuredClone ||
      !/^(?:https?|file):\/\/.*\/$/.test(base) || Object.keys(options).some(k => k !== "baseUrl")) return open();
  const transport = fetchTransport();
  const response = await transport(base + "manifest.min.json", []);
  if (!response) {
    transport.close();
    return createWasmSearch({ ...options, manifestName: "manifest.json", includeManifest: true });
  }
  const manifest = JSON.parse(decoder.decode(response[0]));
  const sessionOptions = { ...options, manifest, includeManifest: true };
  if ((manifest.geoPolygons && !manifest.directory) || ![1, 2].includes(manifest?.browserText?.version) ||
      "min_rangefind_version" in manifest || manifest.shards || manifest.generations ||
      manifest.docs?.pointers?.recordBytes !== 48) {
    transport.close();
    return createWasmSearch(sessionOptions);
  }
  const read = compactReader(base, structuredClone(manifest), transport);
  const summary = { total: manifest.total, features: manifest.features, facets: Object.keys(manifest.facets ?? {}), kind: "single" };
  let fallback, closed = false;
  const call = async (method, params) => {
    if (closed) throw Error("Rangefind engine is closed.");
    active++;
    try {
      if (method === "search") {
        const result = await read(params);
        if (result) return result;
      }
      // Pass the original manifest and raw ABI call through unchanged, even
      // for methods whose public signature takes more than one argument.
      fallback ??= openSession(sessionOptions).catch(error => {
        fallback = undefined;
        throw error;
      });
      return await (await fallback).call(method, params);
    } finally {
      active--;
      if (closed && !active) release();
    }
  };
  let active = 0;
  function release() {
    transport.close();
    fallback?.then(({ handle }) => handle.close(), () => {});
  }
  return searchHandle({ summary, manifest }, call, () => {
    if (closed) return;
    closed = true;
    if (!active) release();
  });
}

export default createWasmSearch;

// Accept filesystem paths at the Node entry point. Range reads and query
// execution still go through the same transport and Rust engine.
export async function createNodeSearch(options = {}) {
  const { source, baseUrl = source || "./rangefind/", ...rest } = options;
  if (/^(?:https?|file):/i.test(baseUrl)) return createSearch({ ...rest, baseUrl: String(baseUrl) });
  const { pathToFileURL } = await nodeImport(NODE_URL);
  return createSearch({ ...rest, baseUrl: pathToFileURL(String(baseUrl) + "/").href });
}
