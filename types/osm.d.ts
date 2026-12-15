import type { WasmSearch } from "rangefind";

type Row = Record<string, any>;
type Request = Record<string, unknown>;
export function searchOsmQuery(engine: WasmSearch, params?: Request): Promise<any>;
export function suggestOsmQuery(engine: WasmSearch, params?: Request): Promise<any>;
export function reverseGeocodeOsm(engine: WasmSearch, params?: Request): Promise<any>;
export function resolveOsmSuggestion(engine: WasmSearch, item: Row): Promise<any>;
export function hydrateOsmDetails(engine: WasmSearch, rows: Row[]): Promise<void>;
export function hydrateOsmSuggestions(engine: WasmSearch, suggestions: Row[]): Promise<void>;
export function createRangefindMapsAdapter(engine: WasmSearch, options?: { defaults?: Request }): Promise<WasmSearch["osm"]["maps"]>;
export function toMigrationPlace(result: Row): Row;
export function decodePolyline(value: string, precision?: number): Array<{lat: number; lon: number}>;
export function prepareRoute(route: unknown, options?: Request): Row;
export function matchPointToRoute(prepared: Row, lat: number, lon: number): Row;
export function normalizeResource(input: string): string;
export function buildResourceIndex(type: string, resources: Row[]): Row;
export function searchResourceIndex(index: Row, input: string, options?: {lat?: number; lon?: number; limit?: number}): Row[];
export interface PlaceLookup {
  (input: string, size?: number): { results: Row[]; shards: string[] };
  close(): void;
}
export function createOsmPlaceIndex(index: Row, aliases?: Record<string, string>): PlaceLookup;
export function openOsmPlaceIndex(url: string | URL, aliases?: Record<string, string>): Promise<PlaceLookup>;
