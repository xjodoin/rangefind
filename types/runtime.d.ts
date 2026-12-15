// Public query-runtime surface for `rangefind` and `rangefind/browser`.
// Pragmatic typings: the user-facing API is typed precisely; open-ended
// payloads stay indexable.

export interface GeoNear {
  lat: number;
  lon: number;
  /** Omit for pure nearest-first (requires sort: "distance"). */
  radiusMeters?: number;
}

export interface GeoBox {
  minLat: number;
  maxLat: number;
  minLon: number;
  maxLon: number;
}

export interface GeoParams {
  /** Geo field name; optional when the index has exactly one. */
  field?: string;
  near?: GeoNear;
  box?: GeoBox;
  /** Encoded polyline, GeoJSON LineString/MultiLineString, or coordinate array. */
  route?: string | Record<string, unknown> | Array<[number, number] | { lat: number; lon?: number; lng?: number }>;
  corridorMeters?: number;
  polylinePrecision?: number;
  routePositionMeters?: number;
  routeDirection?: "forward" | "reverse";
  viewport?: GeoBox | { lat: number; lon: number };
  sort?: "distance" | "route";
  boost?: { weight?: number; pivotMeters?: number };
}

export interface SearchParams {
  q?: string;
  page?: number;
  size?: number;
  /** "field" | "-field" | { field, order } over a number/boolean field. */
  sort?: string | { field: string; order?: "asc" | "desc"; direction?: "asc" | "desc" };
  facets?: string[];
  filters?: {
    facets?: Record<string, string[]>;
    numbers?: Record<string, { min?: number; max?: number }>;
    booleans?: Record<string, boolean>;
  };
  geo?: GeoParams;
  /**
   * Sharded indexes only: restrict to shard ids or group labels
   * ("quebec", "canada", "europe"). Unknown names throw.
   */
  shards?: string | string[];
  vector?: number[] | Float32Array;
  vectorField?: string;
  hybrid?: { rrfK?: number };
  highlight?: boolean | Record<string, unknown>;
  includeResults?: boolean;
  trace?: boolean;
  /** Disable or override a manifest-configured numeric relevance prior. */
  rankPrior?: boolean;
  rankPriorBoost?: number;
  rankPriorOverfetch?: number;
  [key: string]: unknown;
}

export interface SearchResult {
  detailsPending?: boolean;
  id: string;
  /** Verified alternative locality name. The canonical name remains in name. */
  matchedAlias?: string;
  index?: number;
  score?: number;
  title?: string;
  url?: string;
  distanceMeters?: number;
  routeDistanceMeters?: number;
  routeProgressMeters?: number;
  routeProgressRatio?: number;
  routeBearingDegrees?: number;
  routeRank?: number;
  rejoinPoint?: { lat: number; lon: number };
  routeMatch?: {
    distanceMeters: number;
    progressMeters: number;
    progressRatio: number;
    segmentIndex: number;
    segmentProgress: number;
    bearingDegrees: number;
    rejoinPoint: { lat: number; lon: number };
  };
  /** Sharded indexes: owning shard id (hierarchical path when roots nest). */
  shard?: string;
  /** Generational indexes: owning generation. */
  generation?: number;
  hybrid?: { text?: number; vector?: number };
  [field: string]: unknown;
}

export interface FacetValue {
  value: string;
  label?: string;
  count: number;
}

export interface SearchResponse {
  total: number;
  results: SearchResult[];
  page: number;
  size: number;
  approximate?: boolean;
  correctedQuery?: string;
  corrections?: unknown;
  normalizedQuery?: string;
  facets?: Record<string, { values: FacetValue[]; exact: boolean }>;
  stats?: Record<string, unknown>;
}

/**
 * Doc-payload lane for hydrating autocomplete documents, which are scattered
 * corpus-wide unlike a text query's clustered hits. One document is cheapest
 * on the packed lane; two or more must use doc pages, or their per-document
 * pointer reads merge into ranges covering most of the dense pointer file.
 * Pass the result as `hydrateRows`' `context` when hydrating suggestions
 * yourself; the built-in hydration paths already apply it.
 */
export function suggestionHydrationContext(count: number): {
  hasTextTerms: false;
  preferDocPages: "force" | false;
};

export interface Suggestion {
  text: string;
  count: number;
  weight: number;
  /**
   * Best document ordinal behind this surface (rfauth v4 doc rows). Present
   * on single-index suggestions and on federated ones whose rank has one
   * unambiguous owner; resolve it with `engine.hydrateRows([[doc, 0]])`
   * (passing `{ shard: docShard }` / `{ generation }` on federated engines)
   * instead of re-running a search.
   */
  doc?: number;
  /**
   * All kept doc ordinals behind this surface, rank order (first === `doc`).
   * Present when the surface keeps more than one doc row
   * (`suggestMaxDocRows`, default 3).
   */
  docs?: number[];
  /**
   * Sharded roots: the federation shard that owns `doc` — stamped by both
   * the fan-out merge and rfsuggestroute-v2 root routing. Pass it as
   * `context.shard` to `hydrateRows`.
   */
  docShard?: string;
  /** Generational indexes: the generation that owns `doc`. */
  generation?: number;
  /**
   * `suggest({ hydrate: true })`: the suggestion's documents resolved into
   * real search hits (same shape and display fields as `search()` results).
   * `result` is the best document, `results` every kept doc row. Absent when
   * the surface has no unambiguous documents or hydration failed (hydration
   * is advisory — text suggestions always survive).
   */
  result?: SearchResult;
  results?: SearchResult[];
  /** OSM integration: structured prediction fields. */
  description?: string;
  mainText?: string;
  secondaryText?: string;
  /** Word-prefix matches of the input tokens: [start, end) UTF-16 offsets into `text`. */
  matchedRanges?: Array<{ start: number; end: number }>;
  kind?: string;
  types?: string[];
  selection?: {
    query: string;
    shards?: string[];
    /**
     * Entity suggestion: this surface names exactly one document. Hydrate it
     * directly (resolveOsmSuggestion / hydrateRows) — no search needed.
     */
    doc?: { index: number; shard?: string; generation?: number };
  };
  [key: string]: unknown;
}

export interface SuggestResponse {
  q: string;
  suggestions: Suggestion[];
  normalizedQuery?: string;
  stats?: Record<string, unknown>;
}

export interface CountResponse {
  total: number;
  totalExact?: boolean;
  approximate?: boolean;
  stats?: Record<string, unknown>;
}

export interface RangefindManifest {
  version?: number;
  engine?: string;
  total?: number;
  built_at?: string;
  /** Provenance: attribution, license, generator, data version, … */
  meta?: Record<string, unknown> | null;
  shards?: Array<Record<string, unknown>>;
  generations?: Array<Record<string, unknown>>;
  rankPrior?: { field: string; boost: number; overfetch?: number } | null;
  [key: string]: unknown;
}

export interface SearchEngine {
  manifest: RangefindManifest;
  search(params?: SearchParams): Promise<SearchResponse>;
  suggest(params?: { q?: string; size?: number; shards?: string | string[]; hydrate?: boolean; [key: string]: unknown }): Promise<SuggestResponse>;
  count(params?: { q?: string; shards?: string | string[]; [key: string]: unknown }): Promise<CountResponse>;
  /**
   * Exact-surface lookup against the authority autocomplete lexicon: every
   * display whose normalized form equals the surface's, best rank first.
   * Sharded roots serve it from the suggest-routing artifact and add
   * `shards` (federation provenance) to each match; returns null when the
   * index has no lexicon (or the sharded root has no artifact).
   */
  authorityLookup?(surface: string, params?: { size?: number }): Promise<{
    surface: string;
    prefix: string;
    matches: Array<{ text: string; weight: number; count: number; full: boolean; shards?: string[] }>;
  } | null>;
  vectorSearch(params?: Record<string, unknown>): Promise<SearchResponse>;
  loadFacetValues(field: string): Promise<FacetValue[]>;
  /**
   * Hydrate `[docOrdinal, score]` rows into display records without running a
   * query. Sharded roots require `context.shard` (the owning shard id, as
   * carried by suggestion provenance) since ordinals are shard-local;
   * generational engines do not expose it.
   */
  hydrateRows?(rows: Array<[number, number]>, context?: { shard?: string; [key: string]: unknown }): Promise<SearchResult[]>;
  /** Sharded engines: the shard descriptors (id, path, total, bbox). */
  shards?: Array<{ id: string; path: string; total: number; bbox: number[] | null }>;
  [key: string]: unknown;
}

export interface CreateSearchOptions {
  /** Skip sparse details and geometry. Rehydrate detailsPending hits with hydrateRows(..., {preview: false}). */
  preview?: boolean;
  /** Index root URL or path prefix (default "./rangefind/"). */
  baseUrl?: string;
  manifestName?: string;
  maxPageSize?: number;
  verifyChecksums?: boolean;
  trace?: boolean;
  /** Batch scattered byte ranges from one object into multipart HTTP requests. */
  multiRangeRequests?: boolean;
  /** Maximum byte ranges per multipart request (default 32, clamped to 2–64). */
  multiRangeMaxRanges?: number;
  /** Merged immutable range cache shared by all shards (default 2 MiB, 0 disables). */
  rangeCacheBytes?: number;
  /** Use display rows embedded in geo leaves; set false to force document hydration. */
  geoCapsules?: boolean;
  /** Use multi-resolution facet-to-geo-cell routing; set false to force tree traversal. */
  geoCellIndexes?: boolean;
  [key: string]: unknown;
}

export function createSearch(options?: CreateSearchOptions): Promise<SearchEngine>;
export function setFetchImplementation(
  fn: typeof fetch,
  capabilities?: { multiRange?: boolean }
): void;
/**
 * Install a gzip inflate implementation for hosts without DecompressionStream
 * (React Native/Hermes, QuickJS, JavaScriptCore). Receives the compressed
 * bytes and returns the inflated bytes (e.g. pako.ungzip). Pass null to
 * restore the default DecompressionStream path.
 */
export function setInflateImplementation(
  fn: ((compressed: ArrayBuffer) => ArrayBuffer | Uint8Array | Promise<ArrayBuffer | Uint8Array>) | null
): void;
export default createSearch;
