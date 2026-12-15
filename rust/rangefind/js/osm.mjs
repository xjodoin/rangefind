// All queries, ranking, directory lookups and geospatial calculations run in Rust.
import { syncRust, loadRangefindWasm } from "./rangefind_wasm.mjs";

export const searchOsmQuery = (engine, params = {}) => engine.osm.search(params);
export const suggestOsmQuery = (engine, params = {}) => engine.osm.suggest(params);
export const reverseGeocodeOsm = (engine, params = {}) => engine.osm.reverseGeocode(params);
export const resolveOsmSuggestion = (engine, item) => engine.osm.resolveSuggestion(item);
export const hydrateOsmDetails = (engine, rows) => engine.osm.hydrateDetails(rows);
export async function hydrateOsmSuggestions(engine, suggestions) {
  await engine.osm.hydrateSuggestions(suggestions);
}

export function decodePolyline(value, precision = 5) {
  return syncRust("geo.decodePolyline", { value: String(value || ""), precision });
}

// The Rust session holds one route. A switch (or a cloned model) sends its
// points again. Steady GPS updates pass only the new fix across the ABI.
let activeRoute;
export function prepareRoute(route, options = {}) {
  activeRoute = syncRust("geo.prepareRoute", { route, options });
  return activeRoute;
}

export function matchPointToRoute(prepared, lat, lon) {
  const point = { lat, lon };
  if (prepared !== activeRoute) {
    point.points = prepared.points;
    point.corridorMeters = prepared.corridorMeters;
    activeRoute = undefined;
  }
  const result = syncRust("geo.matchPointToRoute", point);
  activeRoute = prepared;
  return result;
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
  syncRust("places.open", { handle, index, aliases });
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
  return createOsmPlaceIndex(await response.json(), aliases);
}


// Configuration and the place cache are per engine.
export async function createRangefindMapsAdapter(engine, { defaults = {} } = {}) {
  await engine.osm.maps.configure(defaults);
  return engine.osm.maps;
}
export const toMigrationPlace = result => syncRust("maps.toMigrationPlace", { result });
