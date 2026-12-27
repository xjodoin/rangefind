// rangefind-mcp — an MCP server over rangefind static search indexes.
//
// Exposes any rangefind index (a local directory or an http(s) URL; single,
// generational, polygon, or sharded) as agent tools and MCP resources:
// full-text/hybrid/geo search, autocomplete, counts, metadata, reload,
// polygon geo containment/intersection, and OSM search/reverse geocoding.
// Engines live in a bounded LRU pool with idle TTL eviction, so repeated
// tool calls reuse warmed directory pages and cached packs without unbounded
// memory growth.
//
// Index access modes:
//   configured — createRangefindMcpServer({ indexes: Map(name → path/url) })
//     restricts tools to the named indexes (discoverable via
//     rangefind_list_indexes and rangefind://indexes);
//   open — explicitly allow arbitrary paths and URLs with { open: true }.

import { createRequire } from "node:module";
import path from "node:path";
import { McpServer, ResourceTemplate } from "@modelcontextprotocol/sdk/server/mcp.js";
import { z } from "zod";
import { createNodeSearch } from "rangefind/node";

const { version } = createRequire(import.meta.url)("./package.json");

const DEFAULT_MAX_ENGINES = 16;
const DEFAULT_IDLE_TTL_MS = 15 * 60 * 1000;
const DEFAULT_TIMEOUT_MS = 30_000;
const DEFAULT_MAX_SNIPPET_CHARS = 400;
const PROTECTED_FIELDS = new Set(["id", "url", "href", "shard", "slug", "category", "type"]);
const META_KEEP_FIELDS = ["score", "distanceMeters", "shard", "highlights"];

/**
 * Canonicalize a local index directory or HTTP(S) URL so equivalent inputs
 * (`./idx`, `/abs/idx/`, `https://host/idx`) share a single cache entry and
 * relative manifest/range requests resolve under the index directory.
 */
export function normalizeIndexTarget(raw) {
  const value = String(raw ?? "").trim();
  if (!value) throw new Error("Index path or URL must be non-empty.");
  if (/^https?:/i.test(value)) {
    const parsed = new URL(value);
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
      throw new Error(`Unsupported index URL protocol "${parsed.protocol}".`);
    }
    if (!parsed.pathname.endsWith("/")) parsed.pathname += "/";
    return parsed.href;
  }
  return path.resolve(value);
}

function isRemoteTarget(target) {
  return /^https?:/i.test(target);
}

/**
 * Parse a `.well-known/rangefind.json` document into a Map of `name → URL`.
 *
 * Accepts:
 * - `{ "indexes": { "docs": "/_rangefind/", "vectors": { "url": "/_vec/" } } }`
 * - `{ "indexes": [{ "name": "docs", "url": "/_rangefind/" }] }`
 * - OSM-style discovery documents (`places`, `search`, `index`, or `baseUrl`)
 *
 * Every resolved index URL MUST stay on the same origin as `documentUrl` and
 * use `http:`/`https:` so untrusted discovery manifests cannot redirect MCP
 * requests to internal services or foreign hosts.
 */
export function parseWellKnownDiscovery(doc, documentUrl) {
  const docUrl = new URL(String(documentUrl ?? ""));
  if (docUrl.protocol !== "http:" && docUrl.protocol !== "https:") {
    throw new Error(`Discovery URL must use http or https, got "${docUrl.protocol}".`);
  }
  if (!doc || typeof doc !== "object" || Array.isArray(doc)) {
    throw new Error("Discovery document must be a JSON object.");
  }

  const out = new Map();
  const addEntry = (rawName, rawTarget) => {
    const name = String(rawName ?? "").trim();
    const value = typeof rawTarget === "string"
      ? rawTarget.trim()
      : (rawTarget && typeof rawTarget === "object"
        ? String(rawTarget.url ?? rawTarget.baseUrl ?? rawTarget.path ?? "").trim()
        : "");
    if (!name || !value) return;
    const resolved = new URL(value, docUrl);
    if (resolved.protocol !== "http:" && resolved.protocol !== "https:") {
      throw new Error(`Discovery entry "${name}" uses unsupported protocol "${resolved.protocol}".`);
    }
    if (resolved.origin !== docUrl.origin) {
      throw new Error(
        `Discovery entry "${name}" points to cross-origin URL "${resolved.href}" (expected origin "${docUrl.origin}").`
      );
    }
    if (!resolved.pathname.endsWith("/")) resolved.pathname += "/";
    out.set(name, resolved.href);
  };

  if (Array.isArray(doc.indexes)) {
    for (const item of doc.indexes) {
      if (item && typeof item === "object") addEntry(item.name || item.id, item);
    }
  } else if (doc.indexes && typeof doc.indexes === "object") {
    for (const [name, value] of Object.entries(doc.indexes)) {
      addEntry(name, value);
    }
  }

  if (!out.size) {
    for (const key of ["places", "search"]) {
      if (doc[key]) addEntry(key, doc[key]);
    }
    if (!out.size && (doc.index || doc.baseUrl)) {
      addEntry(doc.name || "default", doc.index || doc.baseUrl);
    }
  }

  if (!out.size) {
    throw new Error(`Discovery document at ${docUrl.href} contains no usable Rangefind indexes.`);
  }
  return out;
}

/**
 * Fetch and parse `/.well-known/rangefind.json` from a site origin (or an
 * explicit `.json` discovery document URL).
 */
export async function discoverIndexes(
  siteOrManifestUrl,
  { timeoutMs = DEFAULT_TIMEOUT_MS, fetchFn = fetch } = {}
) {
  const input = new URL(String(siteOrManifestUrl ?? "").trim());
  if (input.protocol !== "http:" && input.protocol !== "https:") {
    throw new Error(`--discover URL must use http or https, got "${input.protocol}".`);
  }
  const discoveryUrl = input.pathname.toLowerCase().endsWith(".json")
    ? input.href
    : new URL("/.well-known/rangefind.json", input.origin).href;

  const response = await fetchFn(discoveryUrl, {
    redirect: "error",
    headers: { Accept: "application/json" },
    signal: buildAbortSignal(undefined, timeoutMs)
  });
  if (!response.ok) {
    throw new Error(`Discovery request to ${discoveryUrl} failed with HTTP ${response.status}.`);
  }
  let doc;
  try {
    doc = await response.json();
  } catch (error) {
    throw new Error(`Discovery document at ${discoveryUrl} is not valid JSON: ${error.message}`);
  }
  return parseWellKnownDiscovery(doc, discoveryUrl);
}

function safeOrigin(target) {
  try {
    return new URL(target).origin;
  } catch {
    return null;
  }
}

function buildAbortSignal(initSignal, timeoutMs) {
  if (!(timeoutMs > 0)) return initSignal;
  const timeoutSignal = AbortSignal.timeout(timeoutMs);
  if (!initSignal) return timeoutSignal;
  return typeof AbortSignal.any === "function"
    ? AbortSignal.any([initSignal, timeoutSignal])
    : timeoutSignal;
}

async function openIndex(target, { cacheBudgetBytes, timeoutMs = DEFAULT_TIMEOUT_MS, allowCompact = true } = {}) {
  const normalized = normalizeIndexTarget(target);
  const options = { baseUrl: normalized };

  if (!isRemoteTarget(normalized)) {
    // Only attach extra options when explicitly configured so Rangefind 1.7.x's
    // strict `Object.keys(options) === ["baseUrl"]` compact check AND 2.0's
    // `allowCompact: true` fast path both unlock zero-WASM reads.
    if (cacheBudgetBytes !== undefined) {
      options.cacheBudgetBytes = cacheBudgetBytes;
      if (allowCompact) options.allowCompact = true;
    }
    return createNodeSearch(options);
  }

  // Apply same-origin + no-redirect + timeout policy to manifests, shards, and
  // byte ranges. Pass `allowCompact: true` so hosts that support compact mode
  // with a custom fetch stay on the zero-WASM fast path.
  const base = new URL(normalized);
  if (allowCompact) options.allowCompact = true;
  if (cacheBudgetBytes !== undefined) options.cacheBudgetBytes = cacheBudgetBytes;
  options.fetch = (url, init = {}) => {
    if (new URL(url).origin !== base.origin) {
      throw new Error("Cross-origin index request denied");
    }
    return fetch(url, {
      ...init,
      redirect: "error",
      signal: buildAbortSignal(init.signal, timeoutMs)
    });
  };
  return createNodeSearch(options);
}

/**
 * Bounded LRU + idle-TTL cache of opened Rangefind engines.
 */
export function createEnginePool({
  maxEngines = DEFAULT_MAX_ENGINES,
  idleTtlMs = DEFAULT_IDLE_TTL_MS,
  cacheBudgetBytes,
  timeoutMs = DEFAULT_TIMEOUT_MS,
  allowCompact = true,
  opener = openIndex,
  now = () => Date.now()
} = {}) {
  if (!Number.isInteger(maxEngines) || maxEngines < 1) {
    throw new TypeError("maxEngines must be a positive integer.");
  }
  if (!Number.isFinite(idleTtlMs) || idleTtlMs < 0) {
    throw new TypeError("idleTtlMs must be a non-negative finite number.");
  }
  if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
    throw new TypeError("timeoutMs must be a non-negative finite number.");
  }

  /** @type {Map<string, { promise: Promise<any>, lastUsed: number, timer: any }>} */
  const entries = new Map();

  function closeEntry(entry) {
    if (entry.timer) {
      clearTimeout(entry.timer);
      entry.timer = null;
    }
    entry.promise.then(engine => engine?.close?.(), () => {});
  }

  function scheduleTimer(key, entry) {
    if (entry.timer) {
      clearTimeout(entry.timer);
      entry.timer = null;
    }
    if (!(idleTtlMs > 0)) return;
    entry.timer = setTimeout(() => {
      const current = entries.get(key);
      if (current === entry && now() - entry.lastUsed >= idleTtlMs) {
        entries.delete(key);
        closeEntry(entry);
      }
    }, idleTtlMs);
    entry.timer.unref?.();
  }

  function pruneExpired() {
    if (!(idleTtlMs > 0)) return;
    const cutoff = now() - idleTtlMs;
    for (const [key, entry] of entries) {
      if (entry.lastUsed <= cutoff) {
        entries.delete(key);
        closeEntry(entry);
      }
    }
  }

  function touch(key, entry) {
    entry.lastUsed = now();
    entries.delete(key);
    entries.set(key, entry);
    scheduleTimer(key, entry);
  }

  function evictIfNeeded() {
    while (entries.size >= maxEngines) {
      const oldestKey = entries.keys().next().value;
      const oldest = entries.get(oldestKey);
      entries.delete(oldestKey);
      if (oldest) closeEntry(oldest);
    }
  }

  function get(rawTarget, displayLabel) {
    pruneExpired();
    const key = normalizeIndexTarget(rawTarget);
    const existing = entries.get(key);
    if (existing) {
      touch(key, existing);
      return existing.promise;
    }
    evictIfNeeded();
    const entry = { promise: null, lastUsed: now(), timer: null };
    entry.promise = Promise.resolve()
      .then(() => opener(key, { cacheBudgetBytes, timeoutMs, allowCompact }))
      .catch(error => {
        if (entries.get(key) === entry) {
          entries.delete(key);
          if (entry.timer) clearTimeout(entry.timer);
        }
        const label = displayLabel ?? key;
        throw new Error(`Could not open index "${label}": ${error.message}`);
      });
    entries.set(key, entry);
    scheduleTimer(key, entry);
    return entry.promise;
  }

  function evict(rawTarget) {
    const key = normalizeIndexTarget(rawTarget);
    const existing = entries.get(key);
    if (!existing) return false;
    entries.delete(key);
    closeEntry(existing);
    return true;
  }

  function clear() {
    const count = entries.size;
    for (const entry of entries.values()) closeEntry(entry);
    entries.clear();
    return count;
  }

  function keys() {
    return [...entries.keys()];
  }

  return {
    get,
    evict,
    clear,
    keys,
    get size() {
      return entries.size;
    }
  };
}

const SHARDS_ARG = z
  .array(z.string())
  .optional()
  .describe(
    'Sharded indexes only: restrict to shard ids or group labels (e.g. ["quebec"] or ["canada"]). Unknown names fail listing the available options.'
  );

const FILTERS_ARG = z
  .object({
    facets: z.record(z.array(z.string())).optional(),
    numbers: z.record(z.object({ min: z.number().optional(), max: z.number().optional() })).optional(),
    booleans: z.record(z.boolean()).optional()
  })
  .optional()
  .describe('Filters, e.g. {"facets":{"category":["restaurant"]},"numbers":{"year":{"min":1990,"max":2000}},"booleans":{"open":true}}.');

const GEO_ARG = z
  .object({
    near: z
      .object({
        lat: z.number(),
        lon: z.number(),
        radiusMeters: z.number().positive().optional()
      })
      .optional()
      .describe('Center point. Omit radiusMeters (with sort "distance") for pure nearest-first.'),
    box: z
      .object({ minLat: z.number(), maxLat: z.number(), minLon: z.number(), maxLon: z.number() })
      .optional()
      .describe("Bounding box, e.g. a map viewport."),
    sort: z.literal("distance").optional().describe("Order results nearest-first."),
    boost: z
      .object({ weight: z.number().optional(), pivotMeters: z.number().optional() })
      .optional()
      .describe("Keep relevance order but prefer nearby results.")
  })
  .optional()
  .describe("Geo query over an index with geo fields.");

function normalizeGeoArg(geo, q) {
  if (!geo) return undefined;
  const copy = { ...geo };
  // A bare `near` with no query means "what's here": default to nearest-first,
  // which is also required when no radius is given.
  if (copy.near && !copy.sort && (!q || !copy.near.radiusMeters)) copy.sort = "distance";
  return copy;
}

/**
 * Build Rangefind `engine.search()` params from MCP tool arguments.
 * Intentionally omits `highlight` unless explicitly opted in, and omits `typo`
 * unless explicitly passed, so plain searches unlock the zero-WASM fast path.
 */
export function buildSearchParams(args = {}) {
  const q = String(args.q ?? "");
  const params = { q, page: args.page ?? 1, size: args.size ?? 10 };
  if (args.facets?.length) params.facets = args.facets;
  if (args.filters) params.filters = args.filters;
  if (args.sort) params.sort = args.sort;
  if (args.shards) params.shards = args.shards;
  if (args.vector) params.vector = args.vector;
  if (args.vectorField) params.vectorField = args.vectorField;
  if (typeof args.typo === "boolean") params.typo = args.typo;
  if (args.highlight) params.highlight = args.highlight;
  const geo = normalizeGeoArg(args.geo, q);
  if (geo) params.geo = geo;
  return params;
}

export function truncateSnippet(value, maxChars) {
  if (typeof value !== "string" || !(maxChars > 0) || value.length <= maxChars) return value;
  const slice = value.slice(0, maxChars);
  const lastSpace = slice.lastIndexOf(" ");
  const cut = lastSpace >= Math.floor(maxChars * 0.6) ? lastSpace : maxChars;
  return `${slice.slice(0, cut).trimEnd()}…`;
}

function shapeRow(row, { fields, maxSnippetChars, includeHighlights }) {
  const { index, highlights, ...rest } = row || {};
  let picked;
  if (Array.isArray(fields) && fields.length > 0) {
    picked = {};
    for (const field of fields) {
      if (field in rest) picked[field] = rest[field];
    }
    for (const meta of META_KEEP_FIELDS) {
      if (meta === "highlights") continue;
      if (meta in rest && !(meta in picked)) picked[meta] = rest[meta];
    }
  } else {
    picked = { ...rest };
  }
  if (maxSnippetChars > 0) {
    for (const [key, value] of Object.entries(picked)) {
      if (typeof value !== "string" || PROTECTED_FIELDS.has(key)) continue;
      const limit = key === "title" ? Math.max(maxSnippetChars, 200) : maxSnippetChars;
      if (value.length > limit) picked[key] = truncateSnippet(value, limit);
    }
  }
  if (includeHighlights && highlights !== undefined) picked.highlights = highlights;
  return picked;
}

export function compactResults(response, { fields, maxSnippetChars = DEFAULT_MAX_SNIPPET_CHARS, includeHighlights = false } = {}) {
  const rawResults = Array.isArray(response?.results) ? response.results : [];
  const total = Number(response?.total ?? rawResults.length);
  const page = Number(response?.page ?? 1);
  const size = Number(response?.size ?? (rawResults.length || 10));
  const approximate = Boolean(response?.approximate);
  const hasMore = page * size < total || (approximate && rawResults.length === size && response?.stats?.tailExhausted !== true);
  const nextPage = hasMore ? page + 1 : null;
  const results = rawResults.map(row => shapeRow(row, { fields, maxSnippetChars, includeHighlights }));
  const output = {
    total,
    page,
    size,
    hasMore,
    nextPage,
    approximate,
    ...(response?.correctedQuery ? { correctedQuery: response.correctedQuery } : {}),
    ...(response?.resolvedQuery ? { resolvedQuery: response.resolvedQuery } : {}),
    results,
    ...(response?.facets ? { facets: response.facets } : {}),
    ...(response?.stats ? { stats: response.stats } : {})
  };
  if (includeHighlights) {
    output.highlights = rawResults.map(row => row?.highlights ?? null);
  }
  return output;
}

function summarizeVectors(vectors) {
  if (!vectors || typeof vectors !== "object") return null;
  const rawFields = vectors.fields && typeof vectors.fields === "object" ? vectors.fields : {};
  const fields = Object.entries(rawFields).map(([key, spec]) => ({
    name: spec?.name ?? key,
    metric: spec?.metric ?? null,
    dims: spec?.dims ?? null,
    total: spec?.total ?? null
  }));
  return {
    ...(vectors.storage ? { storage: vectors.storage } : {}),
    fields
  };
}

function summarizeGeoPolygons(geoPolygons) {
  if (!geoPolygons || typeof geoPolygons !== "object") return null;
  return {
    feature_count: geoPolygons.feature_count ?? null,
    layers: geoPolygons.layers ?? null,
    bbox: geoPolygons.bbox ?? null,
    depth: geoPolygons.depth ?? null
  };
}

function inferDisplayFields(manifest) {
  if (Array.isArray(manifest.display)) return manifest.display;
  if (Array.isArray(manifest.docs?.display)) return manifest.docs.display;
  if (Array.isArray(manifest.initial_results) && manifest.initial_results[0] && typeof manifest.initial_results[0] === "object") {
    return Object.keys(manifest.initial_results[0]).filter(key => key !== "index");
  }
  return null;
}

export function indexInfo(engine) {
  const manifest = engine?.manifest || {};
  return {
    total: manifest.total ?? null,
    built_at: manifest.built_at ?? null,
    engine: manifest.engine ?? manifest.format ?? null,
    meta: manifest.meta ?? null,
    features: manifest.features ?? null,
    facets: manifest.facets ?? null,
    numbers: Array.isArray(manifest.numbers) ? manifest.numbers : [],
    booleans: Array.isArray(manifest.booleans) ? manifest.booleans : [],
    sorts: Array.isArray(manifest.sorts) ? manifest.sorts : [],
    vectors: summarizeVectors(manifest.vectors),
    geoPolygons: summarizeGeoPolygons(manifest.geoPolygons),
    geo: manifest.geo ?? null,
    display: inferDisplayFields(manifest),
    analysis: manifest.analysis ?? null,
    browserText: manifest.browserText
      ? { version: Number(manifest.browserText.version ?? 0), enabled: true }
      : null,
    ...(Array.isArray(manifest.shards)
      ? {
          shards: manifest.shards.map(shard => ({
            id: shard.id,
            total: shard.total ?? null,
            bbox: shard.bbox ?? null,
            groups: shard.groups ?? []
          }))
        }
      : {}),
    ...(Array.isArray(manifest.generations) ? { generations: manifest.generations.length } : {})
  };
}

function describeConfiguredIndex(name, target, exposePaths) {
  if (isRemoteTarget(target)) {
    return {
      name,
      kind: "remote",
      origin: safeOrigin(target) ?? undefined,
      ...(exposePaths ? { target } : {})
    };
  }
  if (exposePaths) {
    return { name, kind: "local", redacted: false, target };
  }
  return { name, kind: "local", redacted: true };
}

function ok(result) {
  return {
    content: [{ type: "text", text: JSON.stringify(result) }],
    structuredContent: result
  };
}

function fail(message) {
  return { content: [{ type: "text", text: `Error: ${message}` }], isError: true };
}

/**
 * @param {object} [options]
 * @param {Map<string,string>|Record<string,string>} [options.indexes] Named indexes (name → directory path or URL).
 * @param {boolean} [options.open] Allow arbitrary paths/URLs as the `index` argument (default: false).
 * @param {boolean} [options.exposePaths] Expose local filesystem paths in rangefind_list_indexes / rangefind://indexes (default: false).
 * @param {number} [options.maxEngines] Maximum cached engines in the LRU pool (default: 16).
 * @param {number} [options.idleTtlMs] Idle eviction TTL in milliseconds (default: 900000; 0 disables).
 * @param {number} [options.cacheBudgetBytes] Per-engine decoded cache budget in bytes (`0` = unbounded).
 * @param {number} [options.timeoutMs] Remote fetch timeout in milliseconds (default: 30000; 0 disables).
 * @param {boolean} [options.allowCompact] Opt in to Rangefind's zero-WASM compact fast path (default: true).
 * @param {object} [options.enginePool] Shared engine pool (used by Streamable HTTP stateless mode).
 * @param {string} [options.version] Server version reported to clients.
 */
export function createRangefindMcpServer(options = {}) {
  const indexes =
    options.indexes instanceof Map ? options.indexes : new Map(Object.entries(options.indexes || {}));
  for (const [name, target] of indexes) {
    if (typeof name !== "string" || !name.trim() || typeof target !== "string" || !target.trim()) {
      throw new TypeError("Each index needs a non-empty name and path or URL.");
    }
  }
  const configured = indexes.size > 0;
  const open = options.open === true;
  const exposePaths = options.exposePaths === true;
  const ownsPool = !options.enginePool;
  const enginePool = options.enginePool || createEnginePool({
    maxEngines: options.maxEngines ?? DEFAULT_MAX_ENGINES,
    idleTtlMs: options.idleTtlMs ?? DEFAULT_IDLE_TTL_MS,
    cacheBudgetBytes: options.cacheBudgetBytes,
    timeoutMs: options.timeoutMs ?? DEFAULT_TIMEOUT_MS,
    allowCompact: options.allowCompact !== false
  });

  const indexArg = z.string().describe(
    open ? "A configured index name, local index directory or HTTP(S) index URL." : "A configured index name."
  );

  function hint() {
    if (configured) {
      return `Configured indexes: ${[...indexes.keys()].join(", ")}${open ? " (paths/URLs also accepted)" : ""}.`;
    }
    return open
      ? "Pass a local rangefind index directory or an HTTP(S) index URL."
      : "No indexes configured. Start the server with --index name=path-or-url.";
  }

  function resolveRef(ref) {
    const key = String(ref ?? "");
    const target = indexes.get(key) ?? (open ? key : null);
    if (!key || target == null) {
      throw new Error(`Unknown index "${key}". ${hint()}`);
    }
    return { key, target, displayLabel: exposePaths || isRemoteTarget(target) ? key : key };
  }

  function engineFor(ref) {
    const { key, target } = resolveRef(ref);
    return enginePool.get(target, key);
  }

  function listConfigured() {
    return [...indexes.entries()].map(([name, target]) => describeConfiguredIndex(name, target, exposePaths));
  }

  // Tool failures come back as isError results the agent can read and adjust
  // to (wrong index name, unknown shard, malformed geo), not protocol errors.
  const guard = handler => async args => {
    try {
      return ok(await handler(args ?? {}));
    } catch (error) {
      return fail(error?.message || String(error));
    }
  };

  const server = new McpServer({ name: "rangefind", version: options.version || version });

  if (ownsPool) {
    server.server.onclose = () => {
      enginePool.clear();
    };
  }

  // --- MCP Resources --------------------------------------------------------

  server.registerResource(
    "indexes",
    "rangefind://indexes",
    {
      title: "Configured Rangefind indexes",
      description: "JSON list of configured indexes (local filesystem paths are redacted unless --expose-paths is set).",
      mimeType: "application/json"
    },
    async uri => ({
      contents: [{
        uri: uri.href,
        mimeType: "application/json",
        text: JSON.stringify({ indexes: listConfigured() })
      }]
    })
  );

  server.registerResource(
    "index-manifest",
    new ResourceTemplate("rangefind://indexes/{name}/manifest", {
      list: async () => ({
        resources: [...indexes.keys()].map(name => ({
          uri: `rangefind://indexes/${encodeURIComponent(name)}/manifest`,
          name: `${name} manifest`,
          description: `Schema and metadata for configured Rangefind index "${name}".`,
          mimeType: "application/json"
        }))
      })
    }),
    {
      title: "Rangefind index manifest schema",
      description: "Queryable schema, features, provenance, and shard layout for a configured index.",
      mimeType: "application/json"
    },
    async (uri, variables) => {
      const name = decodeURIComponent(String(variables.name ?? ""));
      const engine = await engineFor(name);
      return {
        contents: [{
          uri: uri.href,
          mimeType: "application/json",
          text: JSON.stringify(indexInfo(engine))
        }]
      };
    }
  );

  // --- MCP Tools ------------------------------------------------------------

  const readOnlyAnnotations = (isOpenWorld = open) => ({
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: isOpenWorld
  });

  if (configured) {
    server.registerTool(
      "rangefind_list_indexes",
      {
        title: "List configured indexes",
        description:
          "List the rangefind indexes this server is configured with. Local filesystem paths are redacted by default. Use these names as the `index` argument of the other tools.",
        outputSchema: {
          indexes: z.array(z.object({
            name: z.string(),
            kind: z.enum(["local", "remote"]),
            redacted: z.boolean().optional(),
            origin: z.string().optional(),
            target: z.string().optional()
          }))
        },
        annotations: readOnlyAnnotations(false)
      },
      guard(async () => ({ indexes: listConfigured() }))
    );
  }

  server.registerTool(
    "rangefind_info",
    {
      title: "Index metadata",
      description:
        "Full queryable schema and metadata for a rangefind index: document total, build time, provenance, features, facets, numbers, booleans, sorts, vectors, geoPolygons, geo, display fields, analysis, browserText, and shard list. Call this first to learn what an index contains and how to scope queries.",
      inputSchema: { index: indexArg },
      outputSchema: {
        total: z.number().nullable(),
        built_at: z.string().nullable(),
        engine: z.string().nullable(),
        meta: z.record(z.unknown()).nullable(),
        features: z.record(z.unknown()).nullable(),
        facets: z.record(z.unknown()).nullable(),
        numbers: z.array(z.unknown()),
        booleans: z.array(z.unknown()),
        sorts: z.array(z.unknown()),
        vectors: z.unknown().nullable(),
        geoPolygons: z.unknown().nullable(),
        geo: z.unknown().nullable(),
        display: z.array(z.string()).nullable(),
        analysis: z.record(z.unknown()).nullable(),
        browserText: z.object({ version: z.number(), enabled: z.boolean() }).nullable(),
        shards: z.array(z.object({
          id: z.string(),
          total: z.number().nullable(),
          bbox: z.unknown().nullable(),
          groups: z.array(z.string())
        })).optional(),
        generations: z.number().optional()
      },
      annotations: readOnlyAnnotations()
    },
    guard(async args => indexInfo(await engineFor(args.index)))
  );

  const searchOutputSchema = {
    total: z.number(),
    page: z.number(),
    size: z.number(),
    hasMore: z.boolean(),
    nextPage: z.number().nullable(),
    approximate: z.boolean(),
    correctedQuery: z.string().optional(),
    resolvedQuery: z.string().optional(),
    results: z.array(z.record(z.unknown())),
    facets: z.record(z.unknown()).optional(),
    highlights: z.array(z.unknown()).optional(),
    stats: z.record(z.unknown()).optional()
  };

  server.registerTool(
    "rangefind_search",
    {
      title: "Search an index",
      description:
        "Full-text and hybrid vector search over a rangefind index: BM25F relevance, optional typo correction, optional highlight snippets, facets, facet/numeric/boolean filters, sorting, geo queries, field projection, smart snippet capping, shard scoping, and pagination. Plain text searches without highlight stay on the zero-WASM fast path when supported.",
      inputSchema: {
        index: indexArg,
        q: z.string().default("").describe("Query text. May be empty for pure geo/filter browsing."),
        page: z.number().int().min(1).default(1),
        size: z.number().int().min(1).max(100).default(10),
        facets: z.array(z.string()).optional().describe("Facet field names to count for this query."),
        filters: FILTERS_ARG,
        sort: z
          .string()
          .optional()
          .describe('Sort by a number/boolean field: "field" ascending or "-field" descending. Omit for relevance.'),
        geo: GEO_ARG,
        shards: SHARDS_ARG,
        vector: z.array(z.number()).optional().describe("Query embedding vector for hybrid/semantic search."),
        vectorField: z.string().optional().describe("Vector field name when an index defines multiple vector fields."),
        typo: z.boolean().optional().describe("Enable or disable typo correction. Set false to stay on the compact zero-WASM fast path when supported."),
        highlight: z
          .union([
            z.boolean(),
            z.object({
              tags: z.tuple([z.string(), z.string()]).optional(),
              snippetChars: z.number().int().positive().optional()
            })
          ])
          .optional()
          .describe("Opt in to match highlighting (off by default to protect context size and preserve zero-WASM reads)."),
        fields: z.array(z.string()).optional().describe("Project only these fields per result (preserves score, distanceMeters, shard when present)."),
        maxSnippetChars: z
          .number()
          .int()
          .min(0)
          .default(DEFAULT_MAX_SNIPPET_CHARS)
          .describe("Cap long string fields per result (default 400 chars; 0 disables truncation).")
      },
      outputSchema: searchOutputSchema,
      annotations: readOnlyAnnotations()
    },
    guard(async args => {
      const params = buildSearchParams(args);
      const response = await (await engineFor(args.index)).search(params);
      return compactResults(response, {
        fields: args.fields,
        maxSnippetChars: args.maxSnippetChars,
        includeHighlights: Boolean(args.highlight)
      });
    })
  );

  server.registerTool(
    "rangefind_suggest",
    {
      title: "Autocomplete",
      description:
        "Search-as-you-type autocomplete: prefix and mid-token suggestions ranked by weight. With hydrate, resolved suggestions include the hydrated hit.",
      inputSchema: {
        index: indexArg,
        q: z.string().min(1).describe("The typed prefix."),
        size: z.number().int().min(1).max(50).default(8),
        hydrate: z
          .boolean()
          .default(false)
          .describe("Resolve each suggestion's documents into real hits (adds `result`/`results`)."),
        shards: SHARDS_ARG
      },
      outputSchema: {
        suggestions: z.array(z.unknown())
      },
      annotations: readOnlyAnnotations()
    },
    guard(async args => {
      const { suggestions } = await (await engineFor(args.index)).suggest({
        q: args.q,
        size: args.size,
        hydrate: args.hydrate,
        shards: args.shards
      });
      return { suggestions };
    })
  );

  server.registerTool(
    "rangefind_count",
    {
      title: "Match count",
      description:
        "Count matches without fetching result documents. Supports optional `q`, `filters`, `geo`, and `shards`. Check totalExact before relying on the count, especially for sharded indexes.",
      inputSchema: {
        index: indexArg,
        q: z.string().default("").describe("Optional query text. May be empty when filtering by `filters` or `geo`."),
        filters: FILTERS_ARG,
        geo: GEO_ARG,
        shards: SHARDS_ARG
      },
      outputSchema: {
        total: z.number(),
        totalExact: z.boolean(),
        approximate: z.boolean()
      },
      annotations: readOnlyAnnotations()
    },
    guard(async args => {
      const engine = await engineFor(args.index);
      const q = String(args.q ?? "").trim();
      const hasFilters = Boolean(
        args.filters &&
          ((args.filters.facets && Object.keys(args.filters.facets).length) ||
            (args.filters.numbers && Object.keys(args.filters.numbers).length) ||
            (args.filters.booleans && Object.keys(args.filters.booleans).length))
      );
      if (q && !hasFilters && !args.geo) {
        const { total, totalExact, approximate } = await engine.count({
          q,
          ...(args.shards ? { shards: args.shards } : {})
        });
        return { total, totalExact: Boolean(totalExact), approximate: Boolean(approximate) };
      }
      const params = {
        q,
        page: 1,
        size: 1,
        includeResults: false,
        ...(hasFilters ? { filters: args.filters } : {}),
        ...(args.shards ? { shards: args.shards } : {})
      };
      const geo = normalizeGeoArg(args.geo, q);
      if (geo) params.geo = geo;
      const response = await engine.search(params);
      const approximate = Boolean(response.approximate);
      const totalExact = Boolean(response.stats?.totalExact ?? !approximate);
      return { total: Number(response.total ?? 0), totalExact, approximate };
    })
  );

  server.registerTool(
    "rangefind_reload",
    {
      title: "Reload cached index",
      description:
        "Evict and reopen a cached index (or all cached indexes when `index` is omitted) after an index rebuild or remote update.",
      inputSchema: {
        index: indexArg.optional().describe("Index to reload. Omit to evict all cached engines.")
      },
      outputSchema: {
        reloaded: z.array(z.string()),
        details: z.array(z.object({
          index: z.string(),
          total: z.number().nullable(),
          built_at: z.string().nullable()
        })).optional()
      },
      annotations: {
        readOnlyHint: false,
        idempotentHint: true,
        openWorldHint: open
      }
    },
    guard(async args => {
      if (!args.index) {
        const count = enginePool.clear();
        return { reloaded: count ? [`all (${count})`] : [] };
      }
      const { key, target } = resolveRef(args.index);
      enginePool.evict(target);
      const engine = await enginePool.get(target, key);
      const info = indexInfo(engine);
      return {
        reloaded: [key],
        details: [{ index: key, total: info.total, built_at: info.built_at }]
      };
    })
  );

  server.registerTool(
    "rangefind_geo_contains",
    {
      title: "Polygon point-in-polygon lookup",
      description:
        "Find polygon features containing a latitude/longitude point in an index built with geoPolygons.",
      inputSchema: {
        index: indexArg,
        lat: z.number().min(-90).max(90).describe("Latitude in WGS84 degrees."),
        lon: z.number().min(-180).max(180).describe("Longitude in WGS84 degrees."),
        marginMeters: z.number().min(0).optional().describe("Boundary tolerance in meters."),
        includeGeometry: z.boolean().default(false).describe("Include GeoJSON geometry in matched features."),
        limit: z.number().int().min(1).max(500).optional(),
        layers: z.array(z.string()).optional().describe("Restrict lookup to specific layer ids."),
        kinds: z.array(z.string()).optional().describe("Restrict lookup to specific feature kinds."),
        sort: z.string().optional().describe("Result ordering mode (default: kind).")
      },
      outputSchema: {
        matches: z.array(z.unknown()),
        total: z.number(),
        stats: z.record(z.unknown()).optional()
      },
      annotations: readOnlyAnnotations()
    },
    guard(async args => {
      const engine = await engineFor(args.index);
      const params = {
        lat: args.lat,
        lon: args.lon,
        includeGeometry: Boolean(args.includeGeometry),
        ...(args.marginMeters !== undefined ? { marginMeters: args.marginMeters } : {}),
        ...(args.limit !== undefined ? { limit: args.limit } : {}),
        ...(args.layers ? { layers: args.layers } : {}),
        ...(args.kinds ? { kinds: args.kinds } : {}),
        ...(args.sort ? { sort: args.sort } : {})
      };
      const res = await engine.geoContains(params);
      return {
        matches: Array.isArray(res?.matches) ? res.matches : [],
        total: Number(res?.total ?? 0),
        ...(res?.stats ? { stats: res.stats } : {})
      };
    })
  );

  server.registerTool(
    "rangefind_geo_intersects",
    {
      title: "Polygon bounding-box intersection",
      description:
        "Find polygon and line features intersecting a [minLon, minLat, maxLon, maxLat] bounding box in an index built with geoPolygons.",
      inputSchema: {
        index: indexArg,
        bbox: z.tuple([z.number(), z.number(), z.number(), z.number()]).describe("[minLon, minLat, maxLon, maxLat] in WGS84 degrees."),
        toleranceDegrees: z.number().min(0).optional().describe("LOD simplification tolerance in degrees."),
        limit: z.number().int().min(1).max(1000).optional(),
        layers: z.array(z.string()).optional().describe("Restrict intersection to specific layer ids."),
        kinds: z.array(z.string()).optional().describe("Restrict intersection to specific feature kinds."),
        sort: z.string().optional().describe("Result ordering mode (default: kind).")
      },
      outputSchema: {
        features: z.array(z.unknown()),
        truncated: z.boolean(),
        total: z.number(),
        stats: z.record(z.unknown()).optional()
      },
      annotations: readOnlyAnnotations()
    },
    guard(async args => {
      const engine = await engineFor(args.index);
      const params = {
        bbox: args.bbox,
        ...(args.toleranceDegrees !== undefined ? { toleranceDegrees: args.toleranceDegrees } : {}),
        ...(args.limit !== undefined ? { limit: args.limit } : {}),
        ...(args.layers ? { layers: args.layers } : {}),
        ...(args.kinds ? { kinds: args.kinds } : {}),
        ...(args.sort ? { sort: args.sort } : {})
      };
      const res = await engine.geoIntersects(params);
      return {
        features: Array.isArray(res?.features) ? res.features : [],
        truncated: Boolean(res?.truncated),
        total: Number(res?.total ?? 0),
        ...(res?.stats ? { stats: res.stats } : {})
      };
    })
  );

  server.registerTool(
    "rangefind_osm_search",
    {
      title: "OSM place & intent search",
      description:
        "Intent-aware OpenStreetMap search (addresses, coordinates, nearby categories, opening hours) using Rangefind's Rust OSM query layer.",
      inputSchema: {
        index: indexArg,
        q: z.string().default("").describe("Natural-language place, address, coordinate, or category query."),
        near: z.object({
          lat: z.number().min(-90).max(90),
          lon: z.number().min(-180).max(180),
          radiusMeters: z.number().positive().optional()
        }).optional(),
        box: z.object({
          minLat: z.number(),
          maxLat: z.number(),
          minLon: z.number(),
          maxLon: z.number()
        }).optional(),
        radiusMeters: z.number().positive().optional(),
        page: z.number().int().min(1).default(1),
        size: z.number().int().min(1).max(100).default(10),
        filters: FILTERS_ARG,
        shards: SHARDS_ARG,
        maxSnippetChars: z.number().int().min(0).default(DEFAULT_MAX_SNIPPET_CHARS)
      },
      outputSchema: searchOutputSchema,
      annotations: readOnlyAnnotations()
    },
    guard(async args => {
      const engine = await engineFor(args.index);
      const params = {
        q: args.q,
        page: args.page,
        size: args.size,
        ...(args.near ? { near: args.near } : {}),
        ...(args.box ? { box: args.box } : {}),
        ...(args.radiusMeters !== undefined ? { radiusMeters: args.radiusMeters } : {}),
        ...(args.filters ? { filters: args.filters } : {}),
        ...(args.shards ? { shards: args.shards } : {})
      };
      const response = await engine.osm.search(params);
      return compactResults(response, { maxSnippetChars: args.maxSnippetChars });
    })
  );

  server.registerTool(
    "rangefind_osm_reverse",
    {
      title: "OSM reverse geocode",
      description:
        "Reverse geocode a latitude/longitude coordinate into nearby addresses, streets, places, and containing polygons using Rangefind's Rust OSM layer.",
      inputSchema: {
        index: indexArg,
        lat: z.number().min(-90).max(90).describe("Latitude in WGS84 degrees."),
        lon: z.number().min(-180).max(180).describe("Longitude in WGS84 degrees."),
        radiusMeters: z.number().positive().optional(),
        size: z.number().int().min(1).max(50).default(10),
        resultTypes: z.array(z.string()).optional(),
        locationTypes: z.array(z.string()).optional(),
        filters: FILTERS_ARG,
        shards: SHARDS_ARG,
        maxSnippetChars: z.number().int().min(0).default(DEFAULT_MAX_SNIPPET_CHARS)
      },
      outputSchema: searchOutputSchema,
      annotations: readOnlyAnnotations()
    },
    guard(async args => {
      const engine = await engineFor(args.index);
      const params = {
        lat: args.lat,
        lon: args.lon,
        size: args.size,
        ...(args.radiusMeters !== undefined ? { radiusMeters: args.radiusMeters } : {}),
        ...(args.resultTypes ? { resultTypes: args.resultTypes } : {}),
        ...(args.locationTypes ? { locationTypes: args.locationTypes } : {}),
        ...(args.filters ? { filters: args.filters } : {}),
        ...(args.shards ? { shards: args.shards } : {})
      };
      const response = await engine.osm.reverseGeocode(params);
      return compactResults(response, { maxSnippetChars: args.maxSnippetChars });
    })
  );

  return server;
}
