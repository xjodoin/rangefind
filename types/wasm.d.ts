// Rangefind query engine compiled from Rust to WebAssembly.
// Same request/response shapes as `createSearch()` from "rangefind".

export type WasmTransport = (
  url: string,
  ranges: Array<[number, number] | [number, number, number, number]>,
  shared?: Map<string, Promise<Uint8Array | null>>,
  signal?: AbortSignal
) => Promise<Uint8Array[] | null>;

/** Low-level C ABI exports exposed by `rangefind_wasm.wasm` and `rangefind_core.wasm`. */
export interface RangefindWasmExports extends WebAssembly.Exports {
  memory: WebAssembly.Memory;
  rf_alloc(len: number): number;
  rf_alloc_bytes(len: number): number;
  rf_free(ptr: number, len: number): void;
  rf_free_bytes(ptr: number, len: number): void;
  rf_session_new(): number;
  rf_session_free(session: number): void;
  rf_open(session: number, urlPtr: number, urlLen: number, optPtr: number, optLen: number): number;
  rf_call(session: number, engine: number, methodPtr: number, methodLen: number, paramsPtr: number, paramsLen: number): number;
  rf_close(session: number, engine: number): number;
  rf_cancel(session: number, opId: number): number;
  rf_complete(session: number, request: number, dataPtr: number, dataLen: number, lengthsPtr: number, count: number): void;
  rf_complete_single(session: number, request: number, dataPtr: number, dataLen: number): void;
  rf_complete_missing(session: number, request: number): void;
  rf_complete_error(session: number, request: number, msgPtr: number, msgLen: number): void;
  rf_poll(session: number): number;
  rf_poll_http?(session: number): number;
  rf_result_ptr(session: number): number;
  rf_result_len(session: number): number;
  rf_sync(session: number, reqPtr: number, reqLen: number): number;
  rf_version(): number;
  rf_route_prepare(session: number, reqPtr: number, reqLen: number): number;
  rf_route_close(session: number, routeHandle: number): number;
  rf_match_point(session: number, routeHandle: number, lat: number, lon: number, outPtr: number): number;
  rf_places_open?(session: number, handle: number, idxPtr: number, idxLen: number, aliasPtr: number, aliasLen: number): number;
}

/** Rejection from opening an incompatible index or loading one of its shards. */
export interface RangefindIndexCompatibilityError extends Error {
  code: "RANGEFIND_INDEX_INCOMPATIBLE";
  minimumVersion: string;
}

export interface FetchTransportOptions {
  /** Opt-in Cache API persistence for immutable hashed packs (`true` or custom cache name). */
  cache?: boolean | string | { name?: string };
}

export interface WasmSearchOptions {
  baseUrl?: string;
  /** Module bytes, URL, or a compiled WebAssembly.Module (defaults to the bundled file). */
  wasm?: BufferSource | URL | string | WebAssembly.Module;
  /** fetch-compatible function used for whole-object and Range requests. */
  fetch?: (url: string, init?: RequestInit) => Promise<Response>;
  /** Fully custom byte transport; `null` means the object does not exist. */
  transport?: WasmTransport;
  /** Allow the zero-WASM compact reader fast path (default `true`; `true` explicitly permits cross-origin). */
  allowCompact?: boolean;
  /** Opt-in Cache API persistence for immutable packs. */
  cache?: FetchTransportOptions["cache"];
  /** AbortSignal for opening the index. */
  signal?: AbortSignal;
  /**
   * Bytes of decoded objects kept cached between calls (default 256 MiB;
   * least recently used objects are evicted when a call ends; `0` = unbounded).
   */
  cacheBudgetBytes?: number;
  [option: string]: unknown;
}

export interface SearchQueryParams {
  q?: string;
  page?: number;
  size?: number;
  filters?: Record<string, unknown>;
  typo?: boolean;
  highlight?: boolean | Record<string, unknown>;
  signal?: AbortSignal;
  [key: string]: unknown;
}

export interface WasmSearch {
  summary: {
    total: number;
    features: Record<string, unknown> | null;
    facets: string[] | null;
    kind: "single" | "polygons" | "generational" | "sharded";
  };
  search(params: SearchQueryParams): Promise<any>;
  count(params: Record<string, unknown>): Promise<any>;
  suggest(params: Record<string, unknown>): Promise<any>;
  vectorSearch(params: Record<string, unknown>): Promise<any>;
  geoContains(params: Record<string, unknown>): Promise<any>;
  geoIntersects(params: Record<string, unknown>): Promise<any>;
  authorityLookup(surface: string | Record<string, unknown>, params?: Record<string, unknown>): Promise<any>;
  searchAddressAuthority(params: Record<string, unknown>): Promise<any>;
  loadFacetValues(field: string): Promise<Array<{ value: string; label?: string; n?: number }>>;
  loadDocValues(fields: string[], indexes: number[]): Promise<Array<Record<string, unknown>>>;
  hydrateRows(rows: Array<[number, number]>, context?: Record<string, unknown>): Promise<any[]>;
  stats(): Promise<{
    transfer: Record<string, { requests: number; ranges: number; bytes: number }>;
    totals: { requests: number; bytes: number };
    cache: {
      budgetBytes: number;
      usedBytes: number;
      entries: number;
      activeCalls: number;
      trims: number;
      evictedEntries: number;
      evictedBytes: number;
      caches: Record<string, { entries: number; bytes: number }>;
    };
  }>;
  /** OSM query layer (`rangefind/osm` functions bound to this engine). */
  osm: {
    search(params: Record<string, unknown>): Promise<any>;
    suggest(params: Record<string, unknown>): Promise<any>;
    reverseGeocode(params: Record<string, unknown>): Promise<any>;
    searchAlongRoute(params: Record<string, unknown>): Promise<any>;
    resolveSuggestion(suggestion: Record<string, unknown>): Promise<any>;
    /** Apply deferred display fields (`details`, `geometry`) to selected hits in place without replacing ranking metadata. */
    hydrateDetails(rows: Record<string, unknown>[]): Promise<void>;
    /** Fill `result` on the given suggestion objects in place and return the array. */
    hydrateSuggestions<T extends Record<string, unknown>>(suggestions: T[]): Promise<T[]>;
    collapseStreetSuggestions(response: Record<string, unknown>, params?: Record<string, unknown>): Promise<any>;
    /** `lexicon: "default"` uses the built-in category lexicon instead of the index's own. */
    parseQueryIntent(q: string, options?: { lexicon?: "default" | "index" }): Promise<any>;
    parseNearbyCategoryIntent(q: string, options?: { lexicon?: "default" | "index" }): Promise<any>;
    parseCoordinateIntent(q: string): Promise<{ lat: number; lon: number } | null>;
    maps: {
      configure(defaults: Record<string, unknown>): Promise<null>;
      autocomplete(request: Record<string, unknown>): Promise<any>;
      textSearch(request: Record<string, unknown>): Promise<any>;
      nearbySearch(request: Record<string, unknown>): Promise<any>;
      geocode(request: Record<string, unknown>): Promise<any>;
      reverseGeocode(request: Record<string, unknown>): Promise<any>;
      searchAlongRoute(request: Record<string, unknown>): Promise<any>;
      placeDetails(request: Record<string, unknown>): Promise<any>;
      clearPlaceCache(): Promise<null>;
    };
  };
  /** Release the engine, its wasm memory and its file handles; in-flight calls still settle. */
  close(): void;
}

export interface CompactBucketV3 {
  version: 3;
  words: Map<string, [string | null, string | null]>;
  terms: Map<string, { maxImpact: number; docFreq: number; offset: number; byteLen: number }>;
  hasWordMap: boolean;
  hasBlockMax: boolean;
  getPostings(term: string): Array<[number, number]> | null;
}

export function loadRangefindWasm(source?: WasmSearchOptions["wasm"]): Promise<RangefindWasmExports>;
export function syncRust(method: string, params?: Record<string, unknown>, exportsOverride?: RangefindWasmExports): any;
export function prepareRouteHandle(route: unknown, options?: Record<string, unknown>, exportsOverride?: RangefindWasmExports): Record<string, any>;
export function matchPointToRouteBinary(prepared: Record<string, any>, lat: number, lon: number, exportsOverride?: RangefindWasmExports): Record<string, any> | null;
export function openPlacesBytes(handle: number, indexBytes: Uint8Array, aliases?: Record<string, string>, exportsOverride?: RangefindWasmExports): void;
export function parseCompactBucketV3(bytes: Uint8Array): CompactBucketV3;
export function compactReader(base: string, manifest: Record<string, any>, transport: WasmTransport): (params: SearchQueryParams, signal?: AbortSignal) => Promise<any>;
export function fetchTransport(fetchFn?: WasmSearchOptions["fetch"], options?: FetchTransportOptions): WasmTransport & { close(): void };
export function createWasmSearch(options?: WasmSearchOptions): Promise<WasmSearch>;
export default createWasmSearch;

export interface Search extends WasmSearch {
  manifest: Record<string, any>;
  shards?: Record<string, unknown>[];
}
export function createSearch(options?: WasmSearchOptions): Promise<Search>;
export function createNodeSearch(options?: WasmSearchOptions & { source?: string }): Promise<Search>;
