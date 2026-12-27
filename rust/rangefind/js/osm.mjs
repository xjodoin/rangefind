// All queries, ranking, directory lookups and geospatial calculations run in Rust.
import {
  syncRust,
  loadRangefindWasm,
  prepareRouteHandle,
  matchPointToRouteBinary,
  openPlacesBytes
} from "./rangefind_wasm.mjs";

export const searchOsmQuery = (engine, params = {}) => engine.osm.search(params);
export const suggestOsmQuery = (engine, params = {}) => engine.osm.suggest(params);
export const reverseGeocodeOsm = (engine, params = {}) => engine.osm.reverseGeocode(params);
export const resolveOsmSuggestion = (engine, item) => engine.osm.resolveSuggestion(item);
export const hydrateOsmDetails = (engine, rows) => engine.osm.hydrateDetails(rows);
export function hydrateOsmSuggestions(engine, suggestions) {
  return engine.osm.hydrateSuggestions(suggestions);
}

export function decodePolyline(value, precision = 5) {
  return syncRust("geo.decodePolyline", { value: String(value || ""), precision });
}

// Each prepared route gets an opaque Rust handle stored in a WeakMap so
// interleaved GPS updates across multiple routes never go stale and bypass JSON.
export function prepareRoute(route, options = {}) {
  return prepareRouteHandle(route, options);
}

export function matchPointToRoute(prepared, lat, lon) {
  return matchPointToRouteBinary(prepared, lat, lon);
}

export const normalizeResource = input => syncRust("resource.normalize", { input });
export const buildResourceIndex = (type, resources) => syncRust("resource.build", { type, resources });
export const searchResourceIndex = (index, input, options = {}) =>
  syncRust("resource.search", { index, input, options });

let nextHandle = 1;
const release = handle => syncRust("places.close", { handle });
const registry = typeof FinalizationRegistry === "function" ? new FinalizationRegistry(release) : null;

export function createOsmPlaceIndex(index, aliases = {}) {
  const handle = nextHandle++;
  if (index instanceof Uint8Array) {
    openPlacesBytes(handle, index, aliases);
  } else {
    syncRust("places.open", { handle, index, aliases });
  }
  const lookup = (input, size = 5) => syncRust("places.lookup", { handle, input, size });
  lookup.close = () => {
    registry?.unregister(lookup);
    release(handle);
  };
  registry?.register(lookup, handle, lookup);
  return lookup;
}

export async function openOsmPlaceIndex(url, aliases) {
  await loadRangefindWasm();
  const response = await fetch(url, { credentials: "omit", referrerPolicy: "no-referrer" });
  if (!response.ok) throw new Error("Place index unavailable");
  // Pass raw UTF-8 JSON bytes straight to Rust — skip JS parse & re-stringify.
  return createOsmPlaceIndex(new Uint8Array(await response.arrayBuffer()), aliases);
}

// Configuration and the place cache are per engine.
export async function createRangefindMapsAdapter(engine, { defaults = {} } = {}) {
  await engine.osm.maps.configure(defaults);
  return engine.osm.maps;
}
export const toMigrationPlace = result => syncRust("maps.toMigrationPlace", { result });
