// Rangefind WebAssembly engine — JavaScript glue & compact browser reader v3.
//
// Loads the Rust query engine compiled to wasm32-unknown-unknown and
// exposes the same surface as `createSearch()` from `rangefind`:
//
//   import { createWasmSearch } from "rangefind/wasm";
//   const engine = await createWasmSearch({ baseUrl: "/rangefind/" });
//   const response = await engine.search({ q: "static search", size: 10 });
//
// For default bilingual text indexes (`browserText` v1/v2/v3), `createSearch()`
// serves plain text, filter, highlight, and initial-result queries directly in
// JavaScript without downloading WebAssembly, falling back seamlessly to WASM
// for advanced queries, typos, vectors, geo, or suggestions.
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

const modulePromises = new Map();
const syncSessions = new WeakMap();

async function readFileUrl(url) {
  const { readFile } = await nodeImport(NODE_FS);
  const { fileURLToPath } = await nodeImport(NODE_URL);
  return readFile(fileURLToPath(url));
}

function resolveSourceUrl(source) {
  return source instanceof URL ? source : new URL(String(source), globalThis.location?.href || import.meta.url);
}

async function wasmBytesFrom(source) {
  const url = resolveSourceUrl(source);
  if (url.protocol === "file:") return readFileUrl(url);
  const response = await fetch(url);
  if (!response.ok) throw new Error(`Rangefind could not load ${url} (HTTP ${response.status})`);
  return response.arrayBuffer();
}

function isAbortError(error) {
  return error?.name === "AbortError";
}

function abortError(reason) {
  if (reason instanceof Error) return reason;
  if (typeof DOMException === "function") return new DOMException(String(reason ?? "The operation was aborted."), "AbortError");
  const error = new Error(String(reason ?? "The operation was aborted."));
  error.name = "AbortError";
  return error;
}

// ------------------------------------------------------------------ LRU helper

function lruGet(cache, key) {
  if (!cache.has(key)) return undefined;
  const value = cache.get(key);
  cache.delete(key);
  cache.set(key, value);
  return value;
}

function lruSet(cache, key, value, max) {
  if (cache.has(key)) cache.delete(key);
  while (cache.size >= max) cache.delete(cache.keys().next().value);
  cache.set(key, value);
  return value;
}

// ------------------------------------------------------------------ host imports

const ZONE_BUCKET_MS = 30 * 60 * 1000;
const ZONE_CACHE_LIMIT = 256;

/**
 * Platform services the module cannot provide itself on
 * wasm32-unknown-unknown: a clock and IANA time zones (opening-hours
 * evaluation for "open now" constraints). Zone offsets are memoized by
 * 30-minute UTC bucket to avoid repeated `Intl.DateTimeFormat` work.
 */
function hostImports() {
  let exports = null;
  const formats = new Map();
  const offsetCache = new Map();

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
        if (!Number.isFinite(atMs)) return NaN;
        const zone = len ? decoder.decode(new Uint8Array(exports.memory.buffer, ptr >>> 0, len >>> 0)) : "";
        const bucket = Math.floor(atMs / ZONE_BUCKET_MS);
        const key = `${zone}\0${bucket}`;
        const hit = lruGet(offsetCache, key);
        if (hit !== undefined) return hit;

        const formatter = format(zone);
        if (!formatter) {
          lruSet(offsetCache, key, NaN, ZONE_CACHE_LIMIT);
          return NaN;
        }
        const sampleMs = bucket * ZONE_BUCKET_MS;
        const parts = {};
        for (const part of formatter.formatToParts(new Date(sampleMs))) parts[part.type] = part.value;
        const year = parts.era === "BC" || parts.era === "B" ? 1 - Number(parts.year) : Number(parts.year);
        const utc = new Date(0);
        utc.setUTCFullYear(year, Number(parts.month) - 1, Number(parts.day));
        utc.setUTCHours(Number(parts.hour), Number(parts.minute), Number(parts.second), 0);
        const offset = (utc.getTime() - Math.floor(sampleMs / 1000) * 1000) / 60000;
        lruSet(offsetCache, key, offset, ZONE_CACHE_LIMIT);
        return offset;
      }
    }
  };
}

// Geometry and directory helpers do no I/O. Track the preferred exports
// without locking permanently onto a stripped core module if full WASM loads later.
let syncExports;

function recordSyncExports(exports) {
  if (!exports?.rf_sync) return;
  if (!syncExports || (exports.rf_places_open && !syncExports.rf_places_open)) {
    syncExports = exports;
  }
}

function getSyncSession(wasm) {
  let session = syncSessions.get(wasm);
  if (!session) {
    session = wasm.rf_session_new();
    syncSessions.set(wasm, session);
  }
  return session;
}

function defaultModuleUrl(file = "rangefind_wasm.wasm") {
  const url = new URL(`./${file}`, import.meta.url);
  const version = new URL(import.meta.url).searchParams.get("v");
  if (version != null) url.searchParams.set("v", version);
  return url;
}

async function instantiateFromUrl(url, imports) {
  if (url.protocol === "file:") {
    const bytes = await readFileUrl(url);
    return WebAssembly.instantiate(bytes, imports);
  }
  const response = await fetch(url);
  if (!response.ok) throw new Error(`Rangefind could not load ${url} (HTTP ${response.status})`);
  const contentType = headerValue(response.headers, "Content-Type") || "";
  if (typeof WebAssembly.instantiateStreaming === "function" && /\bapplication\/wasm\b/iu.test(contentType)) {
    const fallback = typeof response.clone === "function" ? response.clone() : null;
    try {
      return await WebAssembly.instantiateStreaming(response, imports);
    } catch {
      if (fallback) {
        const bytes = await fallback.arrayBuffer();
        return WebAssembly.instantiate(bytes, imports);
      }
      const retry = await fetch(url);
      if (!retry.ok) throw new Error(`Rangefind could not load ${url} (HTTP ${retry.status})`);
      return WebAssembly.instantiate(await retry.arrayBuffer(), imports);
    }
  }
  return WebAssembly.instantiate(await response.arrayBuffer(), imports);
}

/** Compile (once per source key) and instantiate the engine module. */
export async function loadRangefindWasm(source) {
  const cacheKey = !source ? "__default__" : (source instanceof URL ? source.href : typeof source === "string" ? source : null);
  if (cacheKey && modulePromises.has(cacheKey)) return modulePromises.get(cacheKey);
  const promise = (async () => {
    const host = hostImports();
    const imports = { rangefind: host.imports };
    let instantiated;
    const target = source || defaultModuleUrl();
    if (target instanceof WebAssembly.Module) {
      const instance = await WebAssembly.instantiate(target, imports);
      instantiated = { instance };
    } else if (target instanceof URL || typeof target === "string") {
      instantiated = await instantiateFromUrl(resolveSourceUrl(target), imports);
    } else {
      instantiated = await WebAssembly.instantiate(target, imports);
    }
    const { exports } = instantiated.instance;
    host.bind(exports);
    recordSyncExports(exports);
    return exports;
  })();
  if (cacheKey) {
    modulePromises.set(cacheKey, promise);
    promise.catch(() => {
      if (modulePromises.get(cacheKey) === promise) modulePromises.delete(cacheKey);
    });
  }
  return promise;
}

function writeBytes(exports, bytes) {
  if (!bytes.length) return [0, 0];
  // Pointers above 2 GiB arrive as negative i32: read them unsigned.
  const ptr = exports.rf_alloc(bytes.length) >>> 0;
  if (!ptr) throw new Error("Rangefind WASM allocation failed.");
  try {
    // Create the view after rf_alloc: allocation can grow (and detach) memory.
    new Uint8Array(exports.memory.buffer, ptr, bytes.length).set(bytes);
  } catch (error) {
    exports.rf_free(ptr, bytes.length);
    throw error;
  }
  return [ptr, bytes.length];
}

function writeOwnedBytes(exports, bytes) {
  if (!bytes.length) return [0, 0];
  const ptr = exports.rf_alloc_bytes(bytes.length) >>> 0;
  if (!ptr) throw new Error("Rangefind WASM allocation failed.");
  try {
    new Uint8Array(exports.memory.buffer, ptr, bytes.length).set(bytes);
  } catch (error) {
    exports.rf_free_bytes(ptr, bytes.length);
    throw error;
  }
  return [ptr, bytes.length];
}

function readResultJson(wasm, session, ptr, len) {
  if (!ptr || !len) throw new Error("Rangefind did not return a synchronous result.");
  return JSON.parse(decoder.decode(new Uint8Array(wasm.memory.buffer, ptr >>> 0, len >>> 0)));
}

function containsTypedArray(value) {
  if (!value || typeof value !== "object") return false;
  if (ArrayBuffer.isView(value)) return !(value instanceof DataView);
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      if (containsTypedArray(value[i])) return true;
    }
    return false;
  }
  for (const key in value) {
    if (Object.prototype.hasOwnProperty.call(value, key) && containsTypedArray(value[key])) return true;
  }
  return false;
}

/**
 * JSON for the engine. Fast-paths plain objects/arrays straight through V8's
 * native `JSON.stringify` without allocating a replacer closure; falls back
 * only when a typed array (e.g. `Float32Array` vector) is present.
 */
function engineJson(value) {
  const input = value ?? {};
  if (!containsTypedArray(input)) return JSON.stringify(input);
  return JSON.stringify(input, (_key, item) => (ArrayBuffer.isView(item) && !(item instanceof DataView) ? Array.from(item) : item));
}

function requireSyncExports(override) {
  const wasm = override || syncExports;
  if (!wasm) throw new Error("Load Rangefind with await loadRangefindWasm() before using synchronous helpers.");
  return wasm;
}

/** Call an I/O-free Rust helper after loadRangefindWasm() or opening an index. */
export function syncRust(method, params = {}, exportsOverride) {
  const wasm = requireSyncExports(exportsOverride);
  const session = getSyncSession(wasm);
  const [ptr, len] = writeBytes(wasm, encoder.encode(engineJson({ method, params })));
  try {
    const output = wasm.rf_sync(session, ptr, len) >>> 0;
    const size = wasm.rf_result_len(session) >>> 0;
    const response = readResultJson(wasm, session, output, size);
    if (!response.ok) throw new RangeError(response.error);
    return response.value;
  } finally {
    if (len) wasm.rf_free(ptr, len);
  }
}

// ------------------------------------------------------------------ binary route & places helpers

const routeRegistry = typeof FinalizationRegistry === "function"
  ? /*#__PURE__*/ new FinalizationRegistry(({ wasm, session, handle }) => {
    try {
      wasm.rf_route_close?.(session, handle);
    } catch {
      // Module may already be torn down.
    }
  })
  : null;

const routeHandles = new WeakMap();

/**
 * Prepare a route once in Rust and bind its opaque handle to the returned
 * object so interleaved `matchPointToRouteBinary` calls never go stale and
 * GPS ticks bypass JSON completely.
 */
export function prepareRouteHandle(route, options = {}, exportsOverride) {
  const wasm = requireSyncExports(exportsOverride);
  if (typeof wasm.rf_route_prepare !== "function" || typeof wasm.rf_match_point !== "function") {
    return syncRust("geo.prepareRoute", { route, options }, wasm);
  }
  const session = getSyncSession(wasm);
  const [ptr, len] = writeBytes(wasm, encoder.encode(engineJson({ route, options })));
  let handle;
  let response;
  try {
    handle = wasm.rf_route_prepare(session, ptr, len) >>> 0;
    const outPtr = wasm.rf_result_ptr(session) >>> 0;
    const outLen = wasm.rf_result_len(session) >>> 0;
    response = readResultJson(wasm, session, outPtr, outLen);
  } finally {
    if (len) wasm.rf_free(ptr, len);
  }
  if (!handle || !response.ok) throw new RangeError(response.error || "Failed to prepare route.");
  const value = response.value;
  const meta = { wasm, session, handle };
  routeHandles.set(value, meta);
  routeRegistry?.register(value, meta, value);
  return value;
}

/**
 * Match a GPS fix against a prepared route over the binary `rf_match_point`
 * ABI (zero JSON). Falls back to `syncRust` if `prepared` is a plain clone.
 */
export function matchPointToRouteBinary(prepared, lat, lon, exportsOverride) {
  const meta = prepared && typeof prepared === "object" ? routeHandles.get(prepared) : undefined;
  if (meta && typeof meta.wasm.rf_match_point === "function") {
    const { wasm, session, handle } = meta;
    const outPtr = wasm.rf_alloc(64) >>> 0;
    if (!outPtr) throw new Error("Rangefind WASM allocation failed.");
    try {
      const status = wasm.rf_match_point(session, handle, Number(lat), Number(lon), outPtr);
      if (status === 0) return null;
      if (status === -2) throw new RangeError("Rangefind: route coordinates require latitude in [-90, 90] and longitude in [-180, 180].");
      if (status < 0) throw new RangeError("Rangefind: route handle is not valid.");
      const view = new Float64Array(wasm.memory.buffer, outPtr, 8);
      return {
        distanceMeters: view[0],
        progressMeters: view[1],
        progressRatio: view[2],
        segmentIndex: view[3],
        segmentProgress: view[4],
        bearingDegrees: view[5],
        rejoinPoint: { lat: view[6], lon: view[7] }
      };
    } finally {
      wasm.rf_free(outPtr, 64);
    }
  }
  return syncRust("geo.matchPointToRoute", {
    points: prepared?.points,
    corridorMeters: prepared?.corridorMeters,
    lat,
    lon
  }, exportsOverride);
}

/** Open an OSM place index from raw UTF-8 JSON bytes without JS parse/stringify. */
export function openPlacesBytes(handle, indexBytes, aliases = {}, exportsOverride) {
  const wasm = requireSyncExports(exportsOverride);
  if (typeof wasm.rf_places_open !== "function") {
    throw new Error("This Rangefind WASM build does not include OSM directory support.");
  }
  const session = getSyncSession(wasm);
  const aliasBytes = aliases && Object.keys(aliases).length ? encoder.encode(JSON.stringify(aliases)) : new Uint8Array(0);
  const [idxPtr, idxLen] = writeBytes(wasm, indexBytes);
  let aliasPtr = 0;
  let aliasLen = 0;
  try {
    [aliasPtr, aliasLen] = writeBytes(wasm, aliasBytes);
    const ok = wasm.rf_places_open(session, handle >>> 0, idxPtr, idxLen, aliasPtr, aliasLen);
    if (!ok) {
      const errPtr = wasm.rf_result_ptr(session) >>> 0;
      const errLen = wasm.rf_result_len(session) >>> 0;
      const message = errPtr && errLen
        ? decoder.decode(new Uint8Array(wasm.memory.buffer, errPtr, errLen))
        : "Failed to open place index.";
      throw new RangeError(message);
    }
  } finally {
    if (aliasLen) wasm.rf_free(aliasPtr, aliasLen);
    if (idxLen) wasm.rf_free(idxPtr, idxLen);
  }
}

// ------------------------------------------------------------------ file://

const FILE_HANDLE_LIMIT = 32;

function createFileFetch() {
  const handles = new Map();
  let closed = false;
  let fsPromises = null;
  let urlModule = null;

  const closeEntry = entry => entry.handle.then(handle => handle.close(), () => {});
  const release = entry => {
    entry.users--;
    if (entry.evicted && entry.users === 0) closeEntry(entry);
  };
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
    if (init.signal?.aborted) throw abortError(init.signal.reason);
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
      if (init.signal?.aborted) throw abortError(init.signal.reason);
      const range = /^bytes=(\d+)-(\d+)$/u.exec(init.headers?.Range || "");
      if (range) {
        const start = Number(range[1]);
        const { size } = await handle.stat();
        if (start >= size) return { status: 416, ok: false, headers: new Map() };
        const length = Math.min(Number(range[2]) - start + 1, size - start);
        const buffer = new Uint8Array(length);
        const { bytesRead } = await handle.read(buffer, 0, length, start);
        return {
          status: 206,
          ok: true,
          headers: new Map([["content-range", `bytes ${start}-${start + bytesRead - 1}/${size}`], ["content-length", String(bytesRead)]]),
          arrayBuffer: async () => buffer.subarray(0, bytesRead)
        };
      }
      const { size } = await handle.stat();
      const data = new Uint8Array(size);
      const { bytesRead } = await handle.read(data, 0, size, 0);
      return {
        status: 200,
        ok: true,
        headers: new Map([["content-length", String(bytesRead)]]),
        arrayBuffer: async () => data.subarray(0, bytesRead)
      };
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

// ------------------------------------------------------------------ HTTP transport

const RETRYABLE_STATUSES = new Set([429, 502, 503, 504]);
const MAX_TRANSIENT_RETRIES = 2;
const DEFAULT_CACHE_NAME = "rangefind-immutable-v1";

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

function isImmutableAsset(url) {
  return /\/(?:browser\/[0-9a-f]{64}\.bin|(?:docs|doc-values|terms|postings|vectors)\/packs\/)/iu.test(url);
}

function parseRetryAfterMs(response, attempt) {
  const header = headerValue(response.headers, "Retry-After");
  if (header) {
    const seconds = Number(header);
    if (Number.isFinite(seconds) && seconds >= 0) return Math.min(2000, seconds * 1000);
  }
  const base = attempt === 0 ? 150 : 400;
  return base + Math.floor(Math.random() * 60);
}

function abortableDelay(ms, signal) {
  if (!ms) return Promise.resolve();
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(abortError(signal.reason));
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(abortError(signal.reason));
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

function parseContentRange(header) {
  if (!header) return null;
  const match = /^bytes\s+(\d+)-(\d+)\/(\d+|\*)$/iu.exec(header.trim());
  if (!match) return null;
  return {
    start: Number(match[1]),
    end: Number(match[2]),
    total: match[3] === "*" ? null : Number(match[3])
  };
}

/**
 * Byte transport over a fetch-compatible function.
 * - Supports `AbortSignal` end-to-end.
 * - Retries transient `429`/`502`/`503`/`504` responses with bounded backoff.
 * - Fails fast on non-Range HTTP 200 responses that exceed the salvage cap.
 * - Validates HTTP 206 `Content-Range` and `Content-Length` spans.
 * - Optional opt-in `Cache API` persistence (`options.cache = true | name`).
 */
export function fetchTransport(fetchFn, options = {}) {
  const fileFetch = fetchFn ? null : createFileFetch();
  const doFetch = fetchFn || ((url, init) => (String(url).startsWith("file:") ? fileFetch(url, init) : fetch(url, init)));
  const cacheOpt = options?.cache;
  const cacheName = cacheOpt === true ? DEFAULT_CACHE_NAME : (typeof cacheOpt === "string" && cacheOpt ? cacheOpt : (cacheOpt?.name || null));
  let cachePromise = null;

  function getCache() {
    if (!cacheName || typeof globalThis.caches?.open !== "function") return Promise.resolve(null);
    cachePromise ||= globalThis.caches.open(cacheName).catch(() => null);
    return cachePromise;
  }

  async function cacheRead(cacheKey) {
    const cache = await getCache();
    if (!cache) return null;
    try {
      const hit = await cache.match(cacheKey);
      if (!hit) return null;
      return new Uint8Array(await hit.arrayBuffer());
    } catch {
      return null;
    }
  }

  function cacheWrite(cacheKey, bytes) {
    getCache().then(cache => {
      if (!cache) return;
      cache.put(cacheKey, new Response(bytes, { status: 200, headers: { "Content-Length": String(bytes.byteLength) } })).catch(() => {});
    }, () => {});
  }

  async function range(url, offset, length, merged = false, signal = undefined) {
    const canCache = cacheName && /^https?:/i.test(url) && isImmutableAsset(url);
    const cacheKey = canCache ? `${url}#rf-range=${offset}-${offset + length - 1}` : null;
    if (cacheKey) {
      const cached = await cacheRead(cacheKey);
      if (cached && cached.byteLength === length) return cached;
    }

    const endByte = offset + length - 1;
    for (let attempt = 0; ; attempt++) {
      if (signal?.aborted) throw abortError(signal.reason);
      const init = { headers: { Range: `bytes=${offset}-${endByte}` } };
      if (signal) init.signal = signal;
      const response = await doFetch(url, init);
      if (merged && (response.status === 413 || response.status === 416)) {
        await cancelBody(response);
        return null;
      }
      if (response.status === 206) {
        const crHeader = headerValue(response.headers, "Content-Range");
        const parsed = parseContentRange(crHeader);
        if (parsed && parsed.start !== offset) {
          await cancelBody(response);
          throw new Error(`Range request failed for ${url}: server returned ${crHeader}`);
        }
        const clHeader = headerValue(response.headers, "Content-Length");
        const expectedLen = clHeader != null && clHeader !== "" ? Number(clHeader) : null;
        const body = new Uint8Array(await response.arrayBuffer());
        if (parsed) {
          const spanLen = parsed.end - parsed.start + 1;
          const clampedAtEof = parsed.total != null && parsed.end === parsed.total - 1;
          if (body.byteLength !== spanLen || (!merged && !clampedAtEof && spanLen < length)) {
            if (merged) return null;
            throw new Error(`Range request failed for ${url}: truncated 206 response (${body.byteLength}/${length} bytes)`);
          }
        }
        if (expectedLen != null && Number.isFinite(expectedLen) && body.byteLength !== expectedLen) {
          if (merged) return null;
          throw new Error(`Range request failed for ${url}: Content-Length mismatch (${body.byteLength}/${expectedLen})`);
        }
        if (cacheKey && body.byteLength === length) cacheWrite(cacheKey, body);
        return body;
      }
      if (response.status === 200) {
        const total = Number(headerValue(response.headers, "Content-Length") || 0);
        if (total > 0 && total <= Math.max(length * 4, 1 << 20)) {
          const body = new Uint8Array(await response.arrayBuffer());
          const sliced = body.subarray(offset, offset + length);
          if (cacheKey && sliced.byteLength === length) cacheWrite(cacheKey, sliced);
          return sliced;
        }
        await cancelBody(response);
        // Fail fast instead of sleeping on a server that ignores Range headers.
        throw new Error(`Range request failed for ${url}: server returned HTTP 200 instead of 206 Partial Content`);
      }
      if (RETRYABLE_STATUSES.has(response.status) && attempt < MAX_TRANSIENT_RETRIES) {
        const delayMs = parseRetryAfterMs(response, attempt);
        await cancelBody(response);
        await abortableDelay(delayMs, signal);
        continue;
      }
      await cancelBody(response);
      throw new Error(`Range request failed for ${url} (HTTP ${response.status})`);
    }
  }

  // Rust annotates ranges that can share one GET. Scope the promises to a
  // single poll so a completed or failed read is never cached across queries.
  async function read(url, [offset, length, start, span], shared, signal) {
    if (span === undefined || !shared) return range(url, offset, length, false, signal);
    const key = `${start}:${span}:${url}`;
    if (!shared.has(key)) shared.set(key, range(url, start, span, true, signal));
    const data = await shared.get(key);
    // Retry exact reads only for a rejected span or a short/oversized body.
    if (data?.length !== span) return range(url, offset, length, false, signal);
    return data.subarray(offset - start, offset - start + length);
  }

  async function transport(url, ranges, shared, signal) {
    if (!ranges.length) {
      const canCache = cacheName && /^https?:/i.test(url) && isImmutableAsset(url);
      if (canCache) {
        const cached = await cacheRead(url);
        if (cached) return [cached];
      }
      for (let attempt = 0; ; attempt++) {
        if (signal?.aborted) throw abortError(signal.reason);
        const init = signal ? { signal } : undefined;
        const response = await doFetch(url, init);
        if (response.status === 404 || response.status === 410) {
          await cancelBody(response);
          return null;
        }
        if (response.ok) {
          const body = new Uint8Array(await response.arrayBuffer());
          if (canCache) cacheWrite(url, body);
          return [body];
        }
        if (RETRYABLE_STATUSES.has(response.status) && attempt < MAX_TRANSIENT_RETRIES) {
          const delayMs = parseRetryAfterMs(response, attempt);
          await cancelBody(response);
          await abortableDelay(delayMs, signal);
          continue;
        }
        await cancelBody(response);
        throw new Error(`Unable to fetch ${url} (HTTP ${response.status})`);
      }
    }
    return Promise.all(ranges.map(part => read(url, part, shared, signal)));
  }

  transport.close = () => fileFetch?.close();
  return transport;
}

// ------------------------------------------------------------------ session

function extractSignal(params, explicit) {
  if (explicit) return { signal: explicit, cleanParams: params };
  if (params && typeof params === "object" && typeof params.signal?.addEventListener === "function") {
    const { signal, ...cleanParams } = params;
    return { signal, cleanParams };
  }
  return { signal: undefined, cleanParams: params };
}

class Session {
  constructor(exports, transport, builtin, ownsTransport = true) {
    this.pollHttp = builtin && exports.rf_poll_http;
    this.exports = exports;
    this.transport = transport;
    this.ownsTransport = ownsTransport;
    this.id = exports.rf_session_new();
    this.waiters = new Map();
    this.inFlightControllers = new Set();
    this.pumping = false;
    this.pumpScheduled = false;
    this.freed = false;
    this.closing = false;
    this.owner = null;
  }

  start(op, signal) {
    if (this.freed) return Promise.reject(new Error("Rangefind engine is closed."));
    if (signal?.aborted) {
      this.exports.rf_cancel?.(this.id, op);
      return Promise.reject(abortError(signal.reason));
    }
    return new Promise((resolve, reject) => {
      const entry = { resolve, reject, cleanup: null };
      if (signal) {
        const onAbort = () => {
          if (!this.waiters.has(op)) return;
          this.waiters.delete(op);
          try {
            this.exports.rf_cancel?.(this.id, op);
          } catch {
            // Module may already be closed/trapped.
          }
          // Only abort shared HTTP fetches when no other op remains active.
          if (!this.waiters.size) {
            for (const controller of this.inFlightControllers) controller.abort(signal.reason);
            this.inFlightControllers.clear();
          }
          reject(abortError(signal.reason));
          this.schedulePump();
        };
        signal.addEventListener("abort", onAbort, { once: true });
        entry.cleanup = () => signal.removeEventListener("abort", onAbort);
      }
      this.waiters.set(op, entry);
      this.pump();
    });
  }

  schedulePump() {
    if (this.pumpScheduled || this.freed) return;
    this.pumpScheduled = true;
    queueMicrotask(() => {
      this.pumpScheduled = false;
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
        waiter.cleanup?.();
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

  fail(error) {
    for (const waiter of this.waiters.values()) {
      waiter.cleanup?.();
      waiter.reject(error);
    }
    this.waiters.clear();
    this.free();
  }

  free() {
    if (this.freed) return;
    this.freed = true;
    this.owner = null;
    for (const controller of this.inFlightControllers) controller.abort();
    this.inFlightControllers.clear();
    for (const waiter of this.waiters.values()) {
      waiter.cleanup?.();
      waiter.reject(new Error("Rangefind engine is closed."));
    }
    this.waiters.clear();
    try {
      this.exports.rf_session_free(this.id);
    } catch {
      // The instance may already have trapped; nothing left to release.
    }
    if (this.ownsTransport) this.transport.close?.();
  }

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

    // Zero-copy single-buffer handoff: one JS->WASM copy, zero Rust to_vec().
    if (parts.length === 1 && typeof exports.rf_complete_single === "function" && typeof exports.rf_alloc_bytes === "function") {
      const [ptr, len] = writeOwnedBytes(exports, parts[0]);
      exports.rf_complete_single(this.id, request.id, ptr, len);
      return;
    }

    const total = parts.reduce((sum, part) => sum + part.length, 0);
    const dataPtr = total ? (exports.rf_alloc(total) >>> 0) : 0;
    if (total && !dataPtr) throw new Error("Rangefind WASM allocation failed.");
    let lenPtr = 0;
    const lengthsByteLen = parts.length * 4;
    try {
      if (total) {
        const dest = new Uint8Array(exports.memory.buffer, dataPtr, total);
        let at = 0;
        for (const part of parts) {
          dest.set(part, at);
          at += part.length;
        }
      }
      if (request.ranges.length) {
        lenPtr = exports.rf_alloc(lengthsByteLen) >>> 0;
        if (!lenPtr) throw new Error("Rangefind WASM allocation failed.");
        const lenView = new Uint32Array(exports.memory.buffer, lenPtr, parts.length);
        for (let i = 0; i < parts.length; i++) lenView[i] = parts[i].length;
      }
      exports.rf_complete(this.id, request.id, dataPtr, total, lenPtr, request.ranges.length ? parts.length : 0);
    } finally {
      if (lenPtr) exports.rf_free(lenPtr, lengthsByteLen);
      if (dataPtr) exports.rf_free(dataPtr, total);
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
    const controller = typeof AbortController === "function" ? new AbortController() : null;
    if (controller) this.inFlightControllers.add(controller);
    const signal = controller?.signal;
    Promise.resolve()
      .then(() => shared
        ? this.transport(request.url, request.ranges, shared, signal)
        : this.transport(request.url, request.ranges, undefined, signal))
      .then(parts => {
        if (this.freed) return;
        try {
          this.complete(request, parts);
        } catch (error) {
          if (typeof WebAssembly !== "undefined" && error instanceof WebAssembly.RuntimeError) {
            this.fail(error);
            return;
          }
          this.completeError(request, error);
        }
      }, error => {
        if (!this.freed) this.completeError(request, error);
      })
      .catch(error => this.fail(error))
      .finally(() => {
        if (controller) this.inFlightControllers.delete(controller);
        this.schedulePump();
      });
  }

  invoke(start, signal) {
    if (this.freed || this.closing) return Promise.reject(new Error("Rangefind engine is closed."));
    if (signal?.aborted) return Promise.reject(abortError(signal.reason));
    let op;
    try {
      op = start();
    } catch (error) {
      return Promise.reject(error);
    }
    return this.start(op, signal);
  }

  open(baseUrl, options, signal) {
    return this.invoke(() => {
      const { exports } = this;
      const optionsJson = encoder.encode(engineJson(options));
      const urlBytes = encoder.encode(baseUrl);
      const [urlPtr, urlLen] = writeBytes(exports, urlBytes);
      let optPtr = 0;
      let optLen = 0;
      try {
        [optPtr, optLen] = writeBytes(exports, optionsJson);
        return exports.rf_open(this.id, urlPtr, urlLen, optPtr, optLen);
      } finally {
        if (optLen) exports.rf_free(optPtr, optLen);
        if (urlLen) exports.rf_free(urlPtr, urlLen);
      }
    }, signal);
  }

  call(engine, method, params, signal) {
    return this.invoke(() => {
      const { exports } = this;
      const paramsJson = encoder.encode(engineJson(params));
      const methodBytes = encoder.encode(method);
      const [methodPtr, methodLen] = writeBytes(exports, methodBytes);
      let paramPtr = 0;
      let paramLen = 0;
      try {
        [paramPtr, paramLen] = writeBytes(exports, paramsJson);
        return exports.rf_call(this.id, engine, methodPtr, methodLen, paramPtr, paramLen);
      } finally {
        if (paramLen) exports.rf_free(paramPtr, paramLen);
        if (methodLen) exports.rf_free(methodPtr, methodLen);
      }
    }, signal);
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

const sessionRegistry = typeof FinalizationRegistry === "function"
  ? new FinalizationRegistry(session => session.free())
  : null;

/**
 * Open a Rangefind index with the wasm engine.
 */
export async function createWasmSearch(options = {}) {
  return (await openSession(options)).handle;
}

async function openSession(options) {
  const { wasm, fetch: fetchFn, transport, cache, signal, allowCompact: _ac, baseUrl, _builtinTransport, ...engineOptions } = options;
  const exports = await loadRangefindWasm(wasm);
  const resolvedTransport = transport || fetchTransport(fetchFn, { cache });
  const isBuiltin = Boolean(_builtinTransport) || !transport;
  const ownsTransport = !transport;
  const session = new Session(exports, resolvedTransport, isBuiltin, ownsTransport);
  let opened;
  try {
    opened = await session.open(absoluteBase(baseUrl), engineOptions, signal);
  } catch (error) {
    session.free();
    throw error;
  }
  const engineId = opened.engine;
  let closed = false;
  let handle = null;
  const call = (method, params, explicitSignal) => {
    if (closed) return Promise.reject(new Error("Rangefind engine is closed."));
    const { signal: callSignal, cleanParams } = extractSignal(params, explicitSignal);
    const pending = session.call(engineId, method, cleanParams, callSignal);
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
  const base = {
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
    close
  };
  if (typeof __RANGEFIND_OSM__ === "undefined" || __RANGEFIND_OSM__) {
    base.osm = {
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
      /** Fills `result` on the given suggestion objects in place and returns them. */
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
      parseQueryIntent: (q, options = {}) => call("osm.parseQueryIntent", { q, ...options }),
      parseNearbyCategoryIntent: (q, options = {}) => call("osm.parseNearbyCategoryIntent", { q, ...options }),
      parseCoordinateIntent: q => call("osm.parseCoordinateIntent", { q }),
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
    };
  }
  return base;
}

// ------------------------------------------------------------------ compact reader v1/v2/v3

const RANGE_GAP_BYTES = 4096;
const RANGE_MAX_MERGED_BYTES = 256 * 1024;
const HIGHLIGHT_TITLE_FIELDS = ["title", "name", "heading", "label"];
const HIGHLIGHT_BODY_FIELDS = ["excerpt", "summary", "description", "body", "content", "text", "snippet"];

function foldChar(ch) {
  switch (ch) {
    case "œ": return "oe";
    case "æ": return "ae";
    case "ß": return "ss";
    case "ø": return "o";
    case "đ": return "d";
    case "ł": return "l";
    case "ı": return "i";
    default: return ch;
  }
}

function normalizeQueryText(query) {
  return query
    .replace(/[\u2018\u2019\u201A\u201B\u2032]/g, "'")
    .replace(/[\u201C\u201D\u201E\u201F\u00AB\u00BB]/g, '"')
    .replace(/[\u2010-\u2015\u2212]/g, "-")
    .replace(/\u2026/g, "...")
    .replace(/[\u00A0\u20AC]/g, " ")
    .normalize("NFKD")
    .toLowerCase()
    .replaceAll("œ", "oe")
    .replaceAll("æ", "ae")
    .replaceAll("ß", "ss")
    .replaceAll("ø", "o")
    .replaceAll("đ", "d")
    .replaceAll("ł", "l")
    .replaceAll("ı", "i");
}

function coalesceRanges(items, maxGap = RANGE_GAP_BYTES, maxMerged = RANGE_MAX_MERGED_BYTES) {
  if (!items.length) return [];
  const sorted = [...items].sort((a, b) => a.offset - b.offset || a.length - b.length);
  const groups = [];
  for (const item of sorted) {
    const end = item.offset + item.length;
    const current = groups[groups.length - 1];
    if (current) {
      const mergedEnd = Math.max(current.end, end);
      const mergedLen = mergedEnd - current.start;
      const gap = item.offset - current.end;
      const sumLen = current.sumLen + item.length;
      if (mergedLen <= maxMerged && (gap <= maxGap || mergedLen <= sumLen * 1.2)) {
        current.end = mergedEnd;
        current.sumLen = sumLen;
        current.items.push(item);
        continue;
      }
    }
    groups.push({ start: item.offset, end, sumLen: item.length, items: [item] });
  }
  return groups;
}

function buildFieldHighlight(rawText, queryWords, maxLength = 220) {
  if (typeof rawText !== "string" || !rawText || !queryWords.length) return null;
  const tokens = [];
  const wordSet = new Set(queryWords);
  // Track original UTF-16 spans for folded alphanumeric words.
  const wordRe = /[\p{L}\p{N}]+/gu;
  let match;
  while ((match = wordRe.exec(rawText)) !== null) {
    let folded = "";
    for (const ch of match[0].normalize("NFKD").toLowerCase()) {
      if (ch >= "\u0300" && ch <= "\u036f") continue;
      folded += foldChar(ch);
    }
    if (!folded) continue;
    let matched = wordSet.has(folded);
    if (!matched && folded.length >= 3) {
      for (const q of queryWords) {
        if (q.length >= 3 && (folded.startsWith(q) || (q.length >= 4 && folded.length >= 4 && q.startsWith(folded)))) {
          matched = true;
          break;
        }
      }
    }
    if (matched) tokens.push([match.index, match.index + match[0].length]);
  }
  if (!tokens.length) return null;
  let windowStart = 0;
  let windowEnd = rawText.length;
  if (rawText.length > maxLength) {
    const first = tokens[0][0];
    windowStart = Math.max(0, first - Math.floor(maxLength * 0.3));
    if (windowStart > 0) {
      const space = rawText.indexOf(" ", windowStart);
      if (space >= 0 && space < first) windowStart = space + 1;
    }
    windowEnd = Math.min(rawText.length, windowStart + maxLength);
    if (windowEnd < rawText.length) {
      const space = rawText.lastIndexOf(" ", windowEnd);
      if (space > first) windowEnd = space;
    }
  }
  const ranges = [];
  for (const [s, e] of tokens) {
    if (e <= windowStart || s >= windowEnd) continue;
    const cs = Math.max(0, s - windowStart);
    const ce = Math.min(windowEnd - windowStart, e - windowStart);
    if (ce > cs) {
      const prev = ranges[ranges.length - 1];
      if (prev && cs <= prev[1]) prev[1] = Math.max(prev[1], ce);
      else ranges.push([cs, ce]);
    }
  }
  if (!ranges.length) return null;
  let text = rawText.slice(windowStart, windowEnd);
  let shift = 0;
  if (windowStart > 0) {
    text = "…" + text;
    shift = 1;
  }
  if (windowEnd < rawText.length) text += "…";
  return {
    text,
    ranges: shift ? ranges.map(([a, b]) => [a + shift, b + shift]) : ranges,
    matches: ranges.length
  };
}

function buildClientHighlights(doc, queryWords) {
  const highlights = {};
  for (const field of HIGHLIGHT_TITLE_FIELDS) {
    const hit = buildFieldHighlight(doc[field], queryWords, 200);
    if (hit) highlights[field] = hit;
  }
  for (const field of HIGHLIGHT_BODY_FIELDS) {
    const hit = buildFieldHighlight(doc[field], queryWords, 220);
    if (hit) highlights[field] = hit;
  }
  return highlights;
}

function readVarintFrom(bytes, posObj) {
  let value = 0;
  let scale = 1;
  for (;;) {
    if (posObj.pos >= bytes.length) throw new Error("Rangefind binary buffer truncated while reading varint");
    const byte = bytes[posObj.pos++];
    value += (byte & 0x7f) * scale;
    if (!Number.isSafeInteger(value)) throw new Error("Rangefind varint overflow");
    if (byte < 0x80) return value;
    scale *= 128;
    if (scale > 2 ** 53) throw new Error("Rangefind varint overflow");
  }
}

function readFixedUint(view, offset, width) {
  if (offset < 0 || offset + width > view.byteLength) {
    throw new Error("Rangefind filter column read out of bounds");
  }
  switch (width) {
    case 0: return 0;
    case 1: return view.getUint8(offset);
    case 2: return view.getUint16(offset, true);
    case 4: return view.getUint32(offset, true);
    case 8: return Number(view.getBigUint64(offset, true));
    default: {
      let value = 0;
      let scale = 1;
      for (let i = 0; i < width; i++) {
        value += view.getUint8(offset + i) * scale;
        scale *= 256;
      }
      return value;
    }
  }
}

/**
 * Parse an uncompressed Compact Browser Bucket v3 (`RFBT\x03`) binary buffer.
 * Postings stay compressed in place and are lazily decoded per queried term.
 */
export function parseCompactBucketV3(bytes) {
  if (bytes.length < 6 ||
      bytes[0] !== 0x52 || bytes[1] !== 0x46 || bytes[2] !== 0x42 || bytes[3] !== 0x54 || bytes[4] !== 0x03) {
    throw new Error("Invalid Rangefind compact bucket v3 magic");
  }
  const flags = bytes[5];
  const hasWordMap = (flags & 1) !== 0;
  const hasBlockMax = (flags & 2) !== 0;
  const cursor = { pos: 6 };

  const wordCount = readVarintFrom(bytes, cursor);
  const rawWords = [];
  let prev = new Uint8Array(0);
  for (let i = 0; i < wordCount; i++) {
    const shared = readVarintFrom(bytes, cursor);
    const suffixLen = readVarintFrom(bytes, cursor);
    if (shared > prev.length || cursor.pos + suffixLen > bytes.length) {
      throw new Error("Corrupt RFBT v3 word entry");
    }
    const full = new Uint8Array(shared + suffixLen);
    if (shared) full.set(prev.subarray(0, shared), 0);
    full.set(bytes.subarray(cursor.pos, cursor.pos + suffixLen), shared);
    cursor.pos += suffixLen;
    prev = full;
    const enIdx = readVarintFrom(bytes, cursor);
    const frIdx = readVarintFrom(bytes, cursor);
    if (hasWordMap) rawWords.push([decoder.decode(full), enIdx, frIdx]);
  }

  const termCount = readVarintFrom(bytes, cursor);
  const termNames = new Array(termCount);
  const terms = new Map();
  const pendingMeta = new Array(termCount);
  prev = new Uint8Array(0);
  for (let i = 0; i < termCount; i++) {
    const shared = readVarintFrom(bytes, cursor);
    const suffixLen = readVarintFrom(bytes, cursor);
    if (shared > prev.length || cursor.pos + suffixLen > bytes.length) {
      throw new Error("Corrupt RFBT v3 term entry");
    }
    const full = new Uint8Array(shared + suffixLen);
    if (shared) full.set(prev.subarray(0, shared), 0);
    full.set(bytes.subarray(cursor.pos, cursor.pos + suffixLen), shared);
    cursor.pos += suffixLen;
    prev = full;
    const maxImpact = readVarintFrom(bytes, cursor);
    const docFreq = readVarintFrom(bytes, cursor);
    const postingByteLen = readVarintFrom(bytes, cursor);
    const name = decoder.decode(full);
    termNames[i] = name;
    pendingMeta[i] = { name, maxImpact, docFreq, postingByteLen };
  }

  let payloadAt = cursor.pos;
  for (let i = 0; i < termCount; i++) {
    const meta = pendingMeta[i];
    if (payloadAt + meta.postingByteLen > bytes.length) {
      throw new Error("Corrupt RFBT v3 posting section bounds");
    }
    terms.set(meta.name, {
      maxImpact: meta.maxImpact,
      docFreq: meta.docFreq,
      offset: payloadAt,
      byteLen: meta.postingByteLen
    });
    payloadAt += meta.postingByteLen;
  }

  const words = new Map();
  for (const [word, enIdx, frIdx] of rawWords) {
    if (enIdx > termCount || frIdx > termCount) {
      throw new Error("Corrupt RFBT v3 word stem index");
    }
    words.set(word, [enIdx ? termNames[enIdx - 1] : null, frIdx ? termNames[frIdx - 1] : null]);
  }

  const decodedPostings = new Map();

  function getPostings(term) {
    const existing = decodedPostings.get(term);
    if (existing) return existing;
    const meta = terms.get(term);
    if (!meta) return null;
    const pairs = [];
    const pCursor = { pos: meta.offset };
    const end = meta.offset + meta.byteLen;
    if (!hasBlockMax) {
      let id = 0;
      for (let i = 0; i < meta.docFreq; i++) {
        if (pCursor.pos >= end) throw new Error("Corrupt RFBT v3 posting list");
        id += readVarintFrom(bytes, pCursor);
        const impact = readVarintFrom(bytes, pCursor);
        pairs.push([id, impact]);
      }
      if (pCursor.pos !== end) throw new Error("Corrupt RFBT v3 posting list trailing bytes");
    } else {
      let decoded = 0;
      while (decoded < meta.docFreq && pCursor.pos < end) {
        const blockDocCount = readVarintFrom(bytes, pCursor);
        readVarintFrom(bytes, pCursor); // block_max_impact
        const blockByteLen = readVarintFrom(bytes, pCursor);
        const blockEnd = pCursor.pos + blockByteLen;
        if (blockEnd > end) throw new Error("Corrupt RFBT v3 posting block bounds");
        let id = 0;
        for (let i = 0; i < blockDocCount; i++) {
          id += readVarintFrom(bytes, pCursor);
          const impact = readVarintFrom(bytes, pCursor);
          pairs.push([id, impact]);
        }
        if (pCursor.pos !== blockEnd) throw new Error("Corrupt RFBT v3 posting block length");
        decoded += blockDocCount;
      }
      if (decoded !== meta.docFreq || pCursor.pos !== end) {
        throw new Error("Corrupt RFBT v3 block posting count");
      }
    }
    decodedPostings.set(term, pairs);
    return pairs;
  }

  return { version: 3, words, terms, hasWordMap, hasBlockMax, getPostings };
}

function hexOf(bytes) {
  let out = "";
  for (let i = 0; i < bytes.length; i++) out += bytes[i].toString(16).padStart(2, "0");
  return out;
}

function bucketMeta(entry, defaultEncoding, version) {
  if (entry && typeof entry === "object") {
    const digest = String(entry.sha256 || "").toLowerCase();
    return {
      digest,
      file: entry.file ? String(entry.file) : (digest ? "browser/" + digest + ".bin" : ""),
      encoding: entry.encoding || defaultEncoding || "gzip"
    };
  }
  const str = String(entry || "");
  if (version === 1 || /^[0-9a-f]{64}$/i.test(str)) {
    const digest = str.toLowerCase();
    const file = version === 3 ? "browser/" + digest.slice(0, 16) + ".bin" : "browser/" + digest + ".bin";
    return { digest, file, encoding: defaultEncoding || "gzip" };
  }
  const raw = Uint8Array.from(atob(str), ch => ch.charCodeAt(0));
  const digest = hexOf(raw);
  const file = version === 3 ? "browser/" + digest.slice(0, 16) + ".bin" : "browser/" + digest + ".bin";
  return { digest, file, encoding: defaultEncoding || "gzip" };
}

// Decode an RFPC v4 columnar typed binary doc page (all 8 column tags).
function readZigzagBig(bytes, cursor) {
  let z = 0n;
  let shift = 0n;
  while (cursor.pos < bytes.length) {
    const b = BigInt(bytes[cursor.pos++]);
    z |= (b & 0x7fn) << shift;
    if ((b & 0x80n) === 0n) {
      return (z >> 1n) ^ -(z & 1n);
    }
    shift += 7n;
    if (shift > 70n) throw new Error("Corrupt RFPC v4 zigzag varint");
  }
  throw new Error("Truncated RFPC v4 zigzag varint");
}

function readBitmapBytes(bytes, cursor, count) {
  const len = (count + 7) >> 3;
  if (cursor.pos + len > bytes.length) throw new Error("Truncated RFPC v4 bitmap");
  const slice = bytes.subarray(cursor.pos, cursor.pos + len);
  cursor.pos += len;
  return slice;
}

function bitmapBit(slice, i) {
  return ((slice[i >> 3] >> (i & 7)) & 1) !== 0;
}

function readU32Array(bytes, view, cursor, count) {
  if (cursor.pos + count * 4 > bytes.length) throw new Error("Truncated RFPC v4 u32 array");
  const out = new Array(count);
  for (let i = 0; i < count; i++) {
    out[i] = view.getUint32(cursor.pos, true);
    cursor.pos += 4;
  }
  return out;
}

function decodeDocPageV4(raw, fields, pageBaseIndex, wantedSlots = null) {
  const view = new DataView(raw.buffer, raw.byteOffset, raw.byteLength);
  if (raw.length < 4 || view.getUint32(0, true) !== 0x43504652) {
    throw new Error("Invalid RFPC v4 magic");
  }
  const cursor = { pos: 4 };
  const version = readVarintFrom(raw, cursor);
  if (version !== 4) throw new Error(`Unsupported RFPC version ${version}`);
  const count = readVarintFrom(raw, cursor);
  const fieldCount = readVarintFrom(raw, cursor);
  if (cursor.pos + fieldCount * 4 > raw.length) throw new Error("Truncated RFPC v4 column table");
  const colOffsets = new Array(fieldCount);
  for (let fi = 0; fi < fieldCount; fi++) {
    colOffsets[fi] = view.getUint32(cursor.pos, true);
    cursor.pos += 4;
  }
  const rows = new Array(count);
  const wantAll = !wantedSlots;
  for (let i = 0; i < count; i++) {
    if (wantAll || wantedSlots.has(i)) rows[i] = { index: pageBaseIndex + i };
  }
  const limit = Math.min(fieldCount, fields.length);
  for (let fi = 0; fi < limit; fi++) {
    const colStart = colOffsets[fi];
    if (colStart >= raw.length) throw new Error("Corrupt RFPC v4 column offset");
    cursor.pos = colStart;
    const tag = raw[cursor.pos++];
    const key = fields[fi];
    if (tag === 0) {
      continue;
    } else if (tag === 1) {
      const present = readBitmapBytes(raw, cursor, count);
      const flags = readBitmapBytes(raw, cursor, count);
      for (let i = 0; i < count; i++) {
        if (rows[i] && bitmapBit(present, i)) rows[i][key] = bitmapBit(flags, i);
      }
    } else if (tag === 2) {
      const present = readBitmapBytes(raw, cursor, count);
      let prev = 0n;
      for (let i = 0; i < count; i++) {
        if (!bitmapBit(present, i)) continue;
        prev += readZigzagBig(raw, cursor);
        if (rows[i]) {
          rows[i][key] = prev >= BigInt(Number.MIN_SAFE_INTEGER) && prev <= BigInt(Number.MAX_SAFE_INTEGER)
            ? Number(prev)
            : prev.toString();
        }
      }
    } else if (tag === 3) {
      const present = readBitmapBytes(raw, cursor, count);
      for (let i = 0; i < count; i++) {
        if (!bitmapBit(present, i)) continue;
        if (cursor.pos + 8 > raw.length) throw new Error("Truncated RFPC v4 f64");
        const val = view.getFloat64(cursor.pos, true);
        cursor.pos += 8;
        if (rows[i]) rows[i][key] = val;
      }
    } else if (tag === 4) {
      if (cursor.pos + 8 > raw.length) throw new Error("Truncated RFPC v4 scale");
      const scale = view.getFloat64(cursor.pos, true);
      cursor.pos += 8;
      const present = readBitmapBytes(raw, cursor, count);
      let prev = 0n;
      for (let i = 0; i < count; i++) {
        if (!bitmapBit(present, i)) continue;
        prev += readZigzagBig(raw, cursor);
        if (rows[i]) rows[i][key] = Number(prev) / scale;
      }
    } else if (tag === 5) {
      const present = readBitmapBytes(raw, cursor, count);
      const dictLen = readVarintFrom(raw, cursor);
      const offsets = readU32Array(raw, view, cursor, dictLen + 1);
      if (cursor.pos + 4 > raw.length) throw new Error("Truncated RFPC v4 dict blob length");
      const blobLen = view.getUint32(cursor.pos, true);
      cursor.pos += 4;
      if (cursor.pos + blobLen > raw.length) throw new Error("Truncated RFPC v4 dict blob");
      const blob = raw.subarray(cursor.pos, cursor.pos + blobLen);
      cursor.pos += blobLen;
      const codeWidth = raw[cursor.pos++];
      const dict = new Array(dictLen);
      for (let d = 0; d < dictLen; d++) {
        dict[d] = decoder.decode(blob.subarray(offsets[d], offsets[d + 1]));
      }
      for (let i = 0; i < count; i++) {
        if (!bitmapBit(present, i)) continue;
        let code;
        if (codeWidth === 1) {
          code = raw[cursor.pos++];
        } else if (codeWidth === 2) {
          code = view.getUint16(cursor.pos, true);
          cursor.pos += 2;
        } else {
          code = view.getUint32(cursor.pos, true);
          cursor.pos += 4;
        }
        if (rows[i]) rows[i][key] = dict[code];
      }
    } else if (tag === 6) {
      const present = readBitmapBytes(raw, cursor, count);
      let presentCount = 0;
      for (let i = 0; i < count; i++) if (bitmapBit(present, i)) presentCount++;
      const offsets = readU32Array(raw, view, cursor, presentCount + 1);
      if (cursor.pos + 4 > raw.length) throw new Error("Truncated RFPC v4 string blob length");
      const blobLen = view.getUint32(cursor.pos, true);
      cursor.pos += 4;
      if (cursor.pos + blobLen > raw.length) throw new Error("Truncated RFPC v4 string blob");
      const blob = raw.subarray(cursor.pos, cursor.pos + blobLen);
      cursor.pos += blobLen;
      let p = 0;
      for (let i = 0; i < count; i++) {
        if (!bitmapBit(present, i)) continue;
        if (rows[i]) rows[i][key] = decoder.decode(blob.subarray(offsets[p], offsets[p + 1]));
        p++;
      }
    } else if (tag === 7) {
      const present = readBitmapBytes(raw, cursor, count);
      let presentCount = 0;
      for (let i = 0; i < count; i++) if (bitmapBit(present, i)) presentCount++;
      const offsets = readU32Array(raw, view, cursor, presentCount + 1);
      if (cursor.pos + 4 > raw.length) throw new Error("Truncated RFPC v4 json blob length");
      const blobLen = view.getUint32(cursor.pos, true);
      cursor.pos += 4;
      if (cursor.pos + blobLen > raw.length) throw new Error("Truncated RFPC v4 json blob");
      const blob = raw.subarray(cursor.pos, cursor.pos + blobLen);
      cursor.pos += blobLen;
      let p = 0;
      for (let i = 0; i < count; i++) {
        if (!bitmapBit(present, i)) continue;
        if (rows[i]) rows[i][key] = JSON.parse(decoder.decode(blob.subarray(offsets[p], offsets[p + 1])));
        p++;
      }
    } else {
      throw new Error(`Unsupported RFPC v4 column tag ${tag}`);
    }
  }
  return rows;
}

// Compact reader for default bilingual text indexes (v1/v2 JSON & v3 binary RFBT\x03).
export function compactReader(base, manifest, transport) {
  const parts = new Map();
  const docs = new Map();
  const pageCache = new Map();
  const columns = new Map();
  const rankings = new Map();
  const initialByIndex = new Map();

  if (Array.isArray(manifest.initial_results)) {
    for (const row of manifest.initial_results) {
      if (Number.isInteger(row?.index)) initialByIndex.set(row.index, row);
    }
  }

  const bucketList = manifest.browserText.buckets ?? manifest.browserText.hashes ?? [];
  const { stopwords, version, encoding: defaultEncoding } = manifest.browserText;

  function cached(cache, key, max, read) {
    const hit = lruGet(cache, key);
    if (hit !== undefined) return hit;
    const task = read().catch(error => {
      if (cache.get(key) === task) cache.delete(key);
      throw error;
    });
    return lruSet(cache, key, task, max);
  }

  async function unpack(bytes, digest, encoding = "gzip", mode = "bytes") {
    // Run SHA-256 verification and gzip decompression in parallel!
    const verify = crypto.subtle.digest("SHA-256", bytes).then(sum => {
      if (hexOf(new Uint8Array(sum)) !== digest) throw Error("Rangefind browser index checksum mismatch");
    });
    let decode;
    if (encoding === "raw") {
      decode = mode === "json"
        ? Promise.resolve().then(() => JSON.parse(decoder.decode(bytes)))
        : Promise.resolve(bytes);
    } else {
      const stream = new Blob([bytes]).stream().pipeThrough(new DecompressionStream("gzip"));
      decode = mode === "json"
        ? new Response(stream).json()
        : new Response(stream).arrayBuffer().then(buf => new Uint8Array(buf));
    }
    const [, payload] = await Promise.all([verify, decode]);
    return payload;
  }

  function bucketFor(key, signal) {
    let hash = 2166136261;
    for (let i = 0; i < key.length; i++) hash = Math.imul(hash ^ key.charCodeAt(i), 16777619);
    const meta = bucketMeta(bucketList[(hash >>> 0) % bucketList.length], defaultEncoding, version);
    return cached(parts, meta.digest, 64, async () => {
      const response = await transport(base + meta.file, [], undefined, signal);
      if (!response?.[0]) throw Error("Rangefind browser bucket missing");
      if (version === 3) {
        const raw = await unpack(response[0], meta.digest, meta.encoding, "bytes");
        return parseCompactBucketV3(raw);
      }
      return unpack(response[0], meta.digest, meta.encoding, "json");
    });
  }

  async function fetchCoalesced(url, items, signal) {
    const groups = coalesceRanges(items);
    const results = new Map();
    await Promise.all(groups.map(async group => {
      const span = group.end - group.start;
      const [buf] = await transport(url, [[group.start, span]], undefined, signal);
      if (!buf || buf.byteLength < span) throw Error(`Rangefind coalesced read truncated for ${url}`);
      for (const item of group.items) {
        const rel = item.offset - group.start;
        results.set(item.key, buf.subarray(rel, rel + item.length));
      }
    }));
    return results;
  }

  // Batch pointer reads and doc-pack reads into minimal HTTP Range requests.
  async function documentsAt(indexes, signal) {
    const out = new Array(indexes.length);
    const missing = [];
    const missingPromises = [];
    for (let i = 0; i < indexes.length; i++) {
      const index = indexes[i];
      const initial = initialByIndex.get(index);
      if (initial) {
        out[i] = initial;
        continue;
      }
      const hit = lruGet(docs, index);
      if (hit) {
        missingPromises.push(hit.then(row => { out[i] = row; }));
      } else {
        missing.push({ slot: i, index });
      }
    }

    if (missing.length) {
      const pages = manifest.docs?.pages;
      if (pages?.encoding === "rfdocpagecols-v4" && pages?.compression === "gzip" && pages?.pointers?.recordBytes === 48) {
        const pageSize = pages.page_size || 32;
        const ptr = pages.pointers;
        const packsPath = pages.packs_path || "docs/page-packs/";
        const fields = Array.isArray(pages.fields) ? pages.fields : [];
        const neededPages = new Set();
        for (const { index } of missing) {
          const pageId = Math.floor(index / pageSize);
          if (!lruGet(pageCache, pageId)) neededPages.add(pageId);
        }
        if (neededPages.size) {
          const pageIds = [...neededPages];
          const ptrItems = pageIds.map(pid => ({ key: pid, offset: ptr.dataOffset + 48 * pid, length: 48 }));
          const batchPromise = (async () => {
            const ptrBytes = await fetchCoalesced(base + ptr.file, ptrItems, signal);
            const byPack = new Map();
            const metaByPage = new Map();
            for (const pid of pageIds) {
              const bytes = ptrBytes.get(pid);
              if (!bytes || bytes.byteLength !== 48) throw Error("Rangefind page pointer read truncated");
              const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
              const pack = ptr.pack_table[view.getUint32(0, true)];
              const offset = view.getUint32(4, true);
              const length = view.getUint32(8, true);
              const digest = hexOf(bytes.subarray(16));
              metaByPage.set(pid, { pack, digest });
              let list = byPack.get(pack);
              if (!list) { list = []; byPack.set(pack, list); }
              list.push({ key: pid, offset, length });
            }
            const decoded = new Map();
            await Promise.all([...byPack].map(async ([pack, items]) => {
              const bodies = await fetchCoalesced(base + packsPath + pack, items, signal);
              await Promise.all(items.map(async item => {
                const { digest } = metaByPage.get(item.key);
                const raw = await unpack(bodies.get(item.key), digest, "gzip", "bytes");
                decoded.set(item.key, decodeDocPageV4(raw, fields, item.key * pageSize));
              }));
            }));
            return decoded;
          })();
          for (const pid of pageIds) {
            const pageTask = batchPromise.then(map => map.get(pid));
            pageTask.catch(() => {
              if (pageCache.get(pid) === pageTask) pageCache.delete(pid);
            });
            lruSet(pageCache, pid, pageTask, 64);
          }
        }
        for (const { slot, index } of missing) {
          const pid = Math.floor(index / pageSize);
          const local = index % pageSize;
          missingPromises.push(lruGet(pageCache, pid).then(rows => { out[slot] = rows[local]; }));
        }
        await Promise.all(missingPromises);
        return out;
      }

      const ptr = manifest.docs?.pointers;
      if (!ptr || ptr.recordBytes !== 48) {
        return null;
      }
      const unique = [...new Set(missing.map(m => m.index))];
      const ptrItems = unique.map(index => ({ key: index, offset: ptr.dataOffset + 48 * index, length: 48 }));
      const batchPromise = (async () => {
        const ptrBytes = await fetchCoalesced(base + ptr.file, ptrItems, signal);
        const byPack = new Map();
        const metaByIndex = new Map();
        for (const index of unique) {
          const bytes = ptrBytes.get(index);
          if (!bytes || bytes.byteLength !== 48) throw Error("Rangefind pointer read truncated");
          const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
          const pack = ptr.pack_table[view.getUint32(0, true)];
          const offset = view.getUint32(4, true);
          const length = view.getUint32(8, true);
          const digest = hexOf(bytes.subarray(16));
          metaByIndex.set(index, { pack, digest });
          let list = byPack.get(pack);
          if (!list) { list = []; byPack.set(pack, list); }
          list.push({ key: index, offset, length });
        }
        const decoded = new Map();
        await Promise.all([...byPack].map(async ([pack, items]) => {
          const bodies = await fetchCoalesced(base + "docs/packs/" + pack, items, signal);
          await Promise.all(items.map(async item => {
            const { digest } = metaByIndex.get(item.key);
            const row = await unpack(bodies.get(item.key), digest, "gzip", "json");
            if (row.index !== item.key) throw Error("Rangefind document index mismatch");
            decoded.set(item.key, row);
          }));
        }));
        return decoded;
      })();

      for (const index of unique) {
        const docTask = batchPromise.then(map => map.get(index));
        docTask.catch(() => {
          if (docs.get(index) === docTask) docs.delete(index);
        });
        lruSet(docs, index, docTask, 256);
      }
      for (const { slot, index } of missing) {
        missingPromises.push(lruGet(docs, index).then(row => { out[slot] = row; }));
      }
    }

    await Promise.all(missingPromises);
    return out;
  }

  function decodeColumnChunk(raw, chunk, name, kind) {
    const view = new DataView(raw.buffer, raw.byteOffset, raw.byteLength);
    if (view.byteLength < 8 || view.getUint32(0, true) !== 0x42564652) {
      throw Error("Invalid Rangefind filter column magic");
    }
    const cursor = { pos: 4 };
    const colVersion = readVarintFrom(raw, cursor);
    if (colVersion !== 1 && colVersion !== 2) throw Error(`Unsupported Rangefind filter column version ${colVersion}`);
    const nameLen = readVarintFrom(raw, cursor);
    if (cursor.pos + nameLen > raw.length) throw Error("Invalid Rangefind filter column name length");
    const field = decoder.decode(raw.subarray(cursor.pos, cursor.pos + nameLen));
    cursor.pos += nameLen;
    if (cursor.pos + 3 > raw.length) throw Error("Invalid Rangefind filter column header");
    const kindByte = raw[cursor.pos++];
    const tag = raw[cursor.pos++];
    const width = raw[cursor.pos++];
    const words = readVarintFrom(raw, cursor);
    const encoding = colVersion >= 2 ? (cursor.pos < raw.length ? raw[cursor.pos++] : 0) : 0;
    const start = readVarintFrom(raw, cursor);
    const count = readVarintFrom(raw, cursor);
    if (cursor.pos + 8 > raw.length) throw Error("Invalid Rangefind filter column min value");
    const min = view.getFloat64(cursor.pos, true);
    const data = cursor.pos + 8;

    if (field !== name || kindByte !== kind || width !== chunk.width || start !== chunk.start || count !== chunk.count) {
      throw Error("Invalid Rangefind filter column metadata");
    }
    if (![0, 1, 2, 4, 8].includes(width) && !(kind === 2 && width <= 8)) {
      throw Error(`Unsupported Rangefind filter column width ${width}`);
    }

    if (kind === 1) {
      if (encoding === 1) {
        if (width === 0) throw Error("Invalid sparse facet offset width");
        const codesBase = data + width * (count + 1);
        if (codesBase > raw.length) throw Error("Invalid Rangefind sparse facet table bounds");
        return (i, selected) => {
          if (i < 0 || i >= count) return false;
          const begin = readFixedUint(view, data + i * width, width);
          const end = readFixedUint(view, data + (i + 1) * width, width);
          const absEnd = codesBase + end;
          if (absEnd > raw.length || end < begin) throw Error("Corrupt Rangefind sparse facet offsets");
          const pCursor = { pos: codesBase + begin };
          const total = readVarintFrom(raw, pCursor);
          let code = 0;
          for (let n = 0; n < total && pCursor.pos <= absEnd; n++) {
            code += readVarintFrom(raw, pCursor);
            if (selected.has(code)) return true;
          }
          return false;
        };
      }
      // Dense facet bitset: `words` 32-bit-per-word values per document.
      const stride = words;
      if (data + count * stride * width > raw.length) {
        throw Error("Invalid Rangefind dense facet bounds");
      }
      return (i, selected) => {
        if (i < 0 || i >= count) return false;
        const baseOffset = data + i * stride * width;
        for (const code of selected) {
          const wIdx = Math.floor(code / 32);
          if (wIdx >= stride) continue;
          const bit = code % 32;
          const wordVal = readFixedUint(view, baseOffset + wIdx * width, width) >>> 0;
          if ((wordVal & (1 << bit)) !== 0) return true;
        }
        return false;
      };
    }

    if (kind === 3) {
      if (data + count > raw.length) throw Error("Invalid Rangefind boolean column bounds");
      return (i, expected) => i >= 0 && i < count && view.getUint8(data + i) === expected;
    }

    if (tag === 4 || tag === 5) {
      if (data + count * 8 > raw.length) throw Error("Invalid Rangefind float column bounds");
      return (i, range) => {
        if (i < 0 || i >= count) return false;
        const value = view.getFloat64(data + 8 * i, true);
        return value >= range.min && value <= range.max;
      };
    }

    if (data + count * width > raw.length) throw Error("Invalid Rangefind integer column bounds");
    return (i, range) => {
      if (i < 0 || i >= count) return false;
      let value;
      if (width === 8) {
        const rawCode = view.getBigUint64(data + 8 * i, true);
        value = rawCode === 0n ? NaN : min + Number(rawCode - 1n);
      } else {
        const code = readFixedUint(view, data + i * width, width);
        value = code ? min + (code - 1) : NaN;
      }
      return value >= range.min && value <= range.max;
    };
  }

  async function loadColumns(chunks, name, kind, signal) {
    const out = new Map();
    const missingByPack = new Map();
    for (const chunk of chunks) {
      const digest = chunk.checksum.value;
      const hit = lruGet(columns, digest);
      if (hit) {
        out.set(digest, hit);
      } else {
        let list = missingByPack.get(chunk.pack);
        if (!list) { list = []; missingByPack.set(chunk.pack, list); }
        list.push({ key: digest, offset: chunk.offset, length: chunk.length, chunk });
      }
    }
    if (missingByPack.size) {
      await Promise.all([...missingByPack].map(async ([pack, items]) => {
        const rawMap = await fetchCoalesced(base + "doc-values/packs/" + pack, items, signal);
        for (const item of items) {
          const task = unpack(rawMap.get(item.key), item.key, "gzip", "bytes")
            .then(raw => decodeColumnChunk(raw, item.chunk, name, kind));
          task.catch(() => {
            if (columns.get(item.key) === task) columns.delete(item.key);
          });
          lruSet(columns, item.key, task, 64);
          out.set(item.key, task);
        }
      }));
    }
    const resolved = new Map();
    await Promise.all([...out].map(async ([digest, task]) => {
      resolved.set(digest, await task);
    }));
    return resolved;
  }

  async function intersect(rows, filters, signal) {
    const dv = manifest.doc_values;
    if (dv?.format !== "rfdocvalues-v2" || (dv.compression || "gzip") !== "gzip" || !filters || typeof filters !== "object" ||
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
          if (!value.length) continue;
          const wanted = new Set(value);
          test = new Set();
          const facetValues = manifest.facets?.[name];
          if (!Array.isArray(facetValues)) return;
          facetValues.forEach(({ value: fv, label }, i) => {
            if (wanted.has(fv) || wanted.has(label)) test.add(i);
          });
          // Unknown facet value MUST match 0 hits — never drop the filter!
          if (!test.size) return [];
        }
        const size = dv.chunk_size;
        const needed = new Set(rows.map(([id]) => Math.floor(id / size)));
        const chunksToLoad = [];
        const chunkByIndex = new Map();
        for (const index of needed) {
          const chunk = field.chunks[index];
          if (!chunk) continue;
          if (kind === 2 && (chunk.min == null || chunk.max < test.min || chunk.min > test.max)) continue;
          chunksToLoad.push(chunk);
          chunkByIndex.set(index, chunk);
        }
        if (!chunksToLoad.length) return [];
        const readersByDigest = await loadColumns(chunksToLoad, name, kind, signal);
        rows = rows.filter(([id]) => {
          const chunk = chunkByIndex.get(Math.floor(id / size));
          return chunk && readersByDigest.get(chunk.checksum.value)?.(id % size, test);
        });
        if (!rows.length) return [];
      }
    }
    return rows;
  }

  async function rank(query, signal) {
    const surface = normalizeQueryText(query);
    if (/[^\x00-\x7F\u0300-\u036f]/.test(surface)) return null;
    const tokens = surface.match(/[a-z0-9][a-z0-9\u0300-\u036f]*/g);
    if (!tokens || tokens.length > 10) return null;
    const words = tokens.map(word => word.replace(/[\u0300-\u036f]/g, ""));

    const langCount = Array.isArray(manifest.browserText.languages)
      ? manifest.browserText.languages.length
      : Math.max(1, Array.isArray(stopwords) ? stopwords.length : 2);
    const stopSets = (Array.isArray(stopwords) ? stopwords : []).map(list => new Set(list));
    const useStopwords = manifest.analysis?.stopwords !== "off";
    const minLength = Number.isFinite(manifest.analysis?.minLength) ? manifest.analysis.minLength : 2;

    const contentWords = [];
    const contentTokens = [];
    for (let i = 0; i < words.length; i++) {
      const w = words[i];
      const singleDigit = w.length === 1 && w >= "0" && w <= "9";
      if (!singleDigit && w.length < minLength) continue;
      if (useStopwords && langCount > 0 && stopSets.length >= langCount) {
        let isStopInAll = true;
        for (let l = 0; l < langCount; l++) {
          if (!stopSets[l].has(w)) {
            isStopInAll = false;
            break;
          }
        }
        if (isStopInAll) continue;
      }
      contentWords.push(w);
      contentTokens.push(tokens[i]);
    }
    if (!contentWords.length) return null;

    const wordBuckets = await Promise.all(contentWords.map(word => bucketFor(word, signal)));
    const forms = wordBuckets.map((b, i) => {
      if (version === 3) return b.words.get(contentWords[i]);
      return b["w" + contentWords[i]];
    });
    if (forms.some(pair => !pair)) return null;

    let plans;
    if (langCount === 1) {
      plans = [[...new Set(forms.map(pair => pair[0]).filter(Boolean))]];
    } else {
      plans = [0, 1].map(i => [...new Set(forms.map(pair => pair[i]).filter(Boolean))]);
      const votes = stopSets.map(set => words.filter(word => set.has(word)).length);
      if (votes[1] >= 2 && votes[1] > votes[0]) plans.reverse();
    }
    if (!plans[0].length) return null;

    const terms = new Set();
    for (const plan of plans) {
      for (const n of [1, 2, 3]) {
        for (let i = 0; i + n <= plan.length && terms.size < 30; i++) terms.add(plan.slice(i, i + n).join("_"));
      }
    }
    if (plans.some(plan => plan.some(term => !terms.has(term)))) return null;
    if (manifest.search?.exactSpelling) {
      contentTokens.forEach((token, i) => terms.add(contentWords[i] + "~" + token.normalize("NFC")));
    }

    const postings = new Map(await Promise.all([...terms].map(async term => {
      const key = version === 1 ? term : term.split("~", 1)[0].split("_").reduce((a, b) => a.length > b.length ? a : b);
      const b = await bucketFor(key, signal);
      if (version === 3) {
        const list = b.getPostings(term);
        return [term, list || []];
      }
      const list = b["p" + term] || [];
      if (version === 1) return [term, list];
      const pairs = [];
      for (let i = 0, id = 0; i < list.length; i += 2) pairs.push([id += list[i], list[i + 1]]);
      return [term, pairs];
    })));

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
    if (!matches.size) return null;
    for (const list of postings.values()) {
      for (const [id, impact] of list) if (matches.has(id)) matches.set(id, matches.get(id) + impact);
    }
    return {
      words,
      ranked: [...matches].sort(([a, x], [b, y]) => y - x || a - b)
    };
  }

  return async function search(params, signal) {
    if (!params || typeof params !== "object") return undefined;
    if (params.typo !== undefined && params.typo !== false) return undefined;
    if (params.highlight !== undefined && typeof params.highlight !== "boolean") return undefined;
    if (Object.keys(params).some(k => !["q", "page", "size", "filters", "typo", "highlight"].includes(k))) return undefined;

    const { page = 1, size = 10, highlight = false } = params;
    if (!Number.isSafeInteger(page) || page < 1 || !Number.isInteger(size) || size < 1 || size > 100) return undefined;

    const rawQ = typeof params.q === "string" ? params.q : "";
    const trimmedQ = rawQ.trim();
    if (!trimmedQ && !params.filters && Array.isArray(manifest.initial_results)) {
      const start = (page - 1) * size;
      if (start + size <= manifest.initial_results.length || start >= manifest.total) {
        const results = manifest.initial_results.slice(start, start + size).map(row => structuredClone(row));
        return {
          total: manifest.total,
          page,
          size,
          approximate: false,
          results,
          stats: { exact: true, totalExact: true, topKProven: true, plannerLane: "initialResults" }
        };
      }
      return undefined;
    }
    if (typeof params.q !== "string" || !trimmedQ) return undefined;

    const cacheKey = trimmedQ.toLowerCase();
    let entry = lruGet(rankings, cacheKey);
    if (!entry) {
      entry = await rank(trimmedQ, signal);
      if (!entry) return undefined;
      if (entry.ranked.length <= 4096 && cacheKey.length <= 512) {
        lruSet(rankings, cacheKey, entry, 64);
      }
    }

    let ranked = entry.ranked;
    if (params.filters) {
      ranked = await intersect(ranked, params.filters, signal);
      if (!ranked) return undefined;
      if (!ranked.length && page === 1 && params.typo !== false) return undefined;
    }

    const start = (page - 1) * size;
    const pageRows = ranked.slice(start, start + size);
    const loadedDocs = await documentsAt(pageRows.map(([index]) => index), signal);
    if (!loadedDocs) return undefined;
    const results = loadedDocs.map((row, i) => {
      const cloned = structuredClone(row);
      cloned.score = pageRows[i][1];
      if (highlight) cloned.highlights = buildClientHighlights(cloned, entry.words);
      return cloned;
    });
    return {
      total: ranked.length,
      page,
      size,
      approximate: false,
      results,
      stats: { exact: true, totalExact: true, topKProven: true, plannerLane: "browserText" }
    };
  };
}

// ------------------------------------------------------------------ public entry points

const COMPACT_ALLOWED_OPTIONS = new Set(["baseUrl", "allowCompact", "fetch", "cache", "signal", "includeManifest", "wasm"]);

function isSameOriginOrLocal(base) {
  if (base.startsWith("file://")) return true;
  if (!globalThis.location?.origin) return true;
  try {
    return new URL(base).origin === globalThis.location.origin;
  } catch {
    return false;
  }
}

async function fetchManifest(base, transport, signal) {
  if (signal?.aborted) throw abortError(signal.reason);
  const minRes = await transport(base + "manifest.min.json", [], undefined, signal).catch(err => {
    if (signal?.aborted) throw err;
    return null;
  });
  if (minRes?.[0]) {
    return JSON.parse(decoder.decode(minRes[0]));
  }
  if (signal?.aborted) throw abortError(signal.reason);
  const fullRes = await transport(base + "manifest.json", [], undefined, signal).catch(err => {
    if (signal?.aborted) throw err;
    return null;
  });
  if (fullRes?.[0]) {
    return JSON.parse(decoder.decode(fullRes[0]));
  }
  return null;
}

/** Map-compatible open: exposes root manifest and zero-WASM compact fast path when supported. */
export async function createSearch(options = {}) {
  const base = absoluteBase(options.baseUrl);
  const allowCompact = options.allowCompact !== false;
  const hasOnlyCompactOptions = Object.keys(options).every(k => COMPACT_ALLOWED_OPTIONS.has(k));
  const openWasm = (extra = {}) => createWasmSearch({ ...options, ...extra, includeManifest: true });
  const originOk = options.allowCompact === true || isSameOriginOrLocal(base);

  if (!allowCompact || !hasOnlyCompactOptions ||
      !globalThis.crypto?.subtle || !globalThis.DecompressionStream || !globalThis.structuredClone ||
      !/^(?:https?|file):\/\/.*\/$/.test(base) || !originOk) {
    return openWasm();
  }

  const transport = fetchTransport(options.fetch, { cache: options.cache });
  let manifest;
  try {
    manifest = await fetchManifest(base, transport, options.signal);
  } catch (error) {
    transport.close();
    throw error;
  }
  if (!manifest) {
    transport.close();
    return openWasm({ manifestName: "manifest.json" });
  }

  const sessionOptions = { ...options, manifest, transport, _builtinTransport: true, includeManifest: true };
  const pages = manifest.docs?.pages;
  const hasGzipDocPagesV4 = pages?.encoding === "rfdocpagecols-v4" &&
    pages?.compression === "gzip" && pages?.pointers?.recordBytes === 48;
  const hasAllInitial = Array.isArray(manifest.initial_results) && manifest.initial_results.length >= (manifest.total ?? Infinity);
  if ((manifest.geoPolygons && !manifest.directory) || ![1, 2, 3].includes(manifest?.browserText?.version) ||
      "min_rangefind_version" in manifest || manifest.shards || manifest.generations ||
      (manifest.docs?.pointers?.recordBytes !== 48 && !hasGzipDocPagesV4 && !hasAllInitial)) {
    try {
      const { handle } = await openSession(sessionOptions);
      const origClose = handle.close;
      handle.close = () => {
        origClose();
        transport.close();
      };
      return handle;
    } catch (error) {
      transport.close();
      throw error;
    }
  }

  const read = compactReader(base, structuredClone(manifest), transport);
  const summary = { total: manifest.total, features: manifest.features, facets: Object.keys(manifest.facets ?? {}), kind: "single" };
  let fallback;
  let closed = false;
  let active = 0;

  function release() {
    if (fallback) {
      fallback.then(({ handle }) => handle.close(), () => {}).finally(() => transport.close());
    } else {
      transport.close();
    }
  }

  const call = async (method, params, explicitSignal) => {
    if (closed) throw Error("Rangefind engine is closed.");
    const { signal: callSignal, cleanParams } = extractSignal(params, explicitSignal);
    active++;
    try {
      if (method === "search") {
        const result = await read(cleanParams, callSignal);
        if (result) return result;
      }
      fallback ??= openSession(sessionOptions).catch(error => {
        fallback = undefined;
        throw error;
      });
      return await (await fallback).call(method, cleanParams, callSignal);
    } finally {
      active--;
      if (closed && !active) release();
    }
  };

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
