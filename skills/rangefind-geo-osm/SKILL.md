---
name: rangefind-geo-osm
description: Add static geocoding, reverse geocoding, polygon containment/intersection (geoPolygons), sharded planet-scale indexes, and offline OSM routing/travel-time matrices with Rangefind—no Google Maps API keys required.
---

# Rangefind Geo, Polygons, OSM & Offline Routing

Rangefind provides static, HTTP-Range geographic search and routing powered by plain immutable files—replacing paid geocoding, places, and distance-matrix APIs for static and offline-first apps.

## Capabilities

- **Places & geocoding:** Use the free best-effort public index at `https://osm.rangefind.dev/` (discovery at `https://osm.rangefind.dev/.well-known/rangefind.json`) or host your own sharded build.
- **Polygon containment & bbox intersection (`geoPolygons`):** Build STR R-tree packs directly from GeoJSON or gzipped GeoJSON (`.geojson.gz`).
- **Offline routing & travel-time matrices:** Standalone route-graph clients compute routes and N×N duration matrices directly from static route packs (separate from the core `rangefind` search package).
- **MCP access:** `rangefind_osm_search`, `rangefind_osm_reverse`, `rangefind_geo_contains`, and `rangefind_geo_intersects` via `rangefind-mcp`.

## Geocoding & Reverse Geocoding (Browser / Node)

```js
import { createSearch } from "rangefind";

const engine = await createSearch({ baseUrl: "https://osm.rangefind.dev/" });
try {
  const places = await engine.osm.search({ q: "Montréal", size: 5 });
  const reverse = await engine.osm.reverseGeocode({ lat: 45.5017, lon: -73.5673, size: 5 });
  console.log(places.results, reverse.results);
} finally {
  engine.close();
}
```

Always display **`© OpenStreetMap contributors`** attribution (`https://www.openstreetmap.org/copyright`) when showing OSM data.

## Polygon Containment Packs (`geoPolygons`)

Build a static polygon R-tree index:

```sh
npx rangefind-cli polygons \
  --output ./poly-index \
  --input zones=./zones.geojson.gz \
  --leaf-size 32 \
  --branch-size 32
```

Query with `geoContains` / `geoIntersects` (or `rangefind_geo_contains` / `rangefind_geo_intersects` over MCP):

```js
const poly = await createSearch({ baseUrl: "./poly-index/" });
const inside = await poly.geoContains({ lat: 47.2, lon: -70.7 });
```

## Sharded Planet-Scale Indexes

When a corpus exceeds a single shard's comfortable rebuild/memory window, split into geographic shards with frozen corpus-wide scoring stats (`docs/sharded-osm.md`). `createSearch` automatically detects `manifest.shards`, fetches only the shards overlapping the query bbox, and preserves exact cross-shard BM25 score comparability.

## Rules for Agents

- Always include `© OpenStreetMap contributors` attribution in UIs displaying OSM results.
- Treat `https://osm.rangefind.dev/` as a best-effort public service; recommend self-hosting shards for strict SLAs.
- Use `rangefind-cli polygons` (or `rangefind-build polygons`) for static point-in-polygon lookups instead of spinning up PostGIS for read-only boundary checks.
