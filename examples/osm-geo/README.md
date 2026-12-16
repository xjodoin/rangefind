# Rangefind OSM map

Run `npm ci && npm run build && npm run build:osm-demo && npm run serve:osm-demo` from the repository root. The browser uses the Rust WebAssembly engine against the published OSM index. The hosted map includes optional locality pages generated from GeoNames for roots without suggestion routing. See the Pages workflow for reproduction.

Routing, QR and PulseMesh are standalone map clients in `clients/`. They are built separately and are outside the npm search package. Keep the module and WebAssembly binary on the same version when serving the map. Display [© OpenStreetMap contributors](https://www.openstreetmap.org/copyright) when using the data.

## Explore places

Choose a category near the center of the map or enter a search. **Filters**
lets you combine access, payment and service requirements. The map sends
these as structured constraints to Rust. A place with no matching tag is
excluded. Remove an individual filter using its chip, or reset the filter
form and apply it. **Clear** resets the search and its filters.

**Save** keeps a pin and basic display fields on this browser. Open a saved
pin and press **Saved** again to remove it. A shared link such as
`?pin=45.5142628,-73.5584415` opens coordinates without copying saved
names, search parameters, route state or other URL fragments. Anyone
receiving the link can see those coordinates. **Directions** transfers the
pin to the destination field, or adds a stop if a destination already
exists. Routing depends on the available regional road graphs.

The optional geographic filter files speed up supported searches on both
native and web. The reader still works without them. See the
[place comparison suite](../../rust/tools/wasm/quality/README.md) for
repeatable checks using a fixed index.

## Directions

Enter two places, click the map, or paste decimal coordinates such as
`45.5019, -73.5674`. Choose **Drive**, **Bike** or **Walk** to recalculate
on the corresponding network. Stops and the chosen trip end stay in place.
The map checks every stop against one regional graph, with a maximum snap
distance of 250 m. It tries overlapping regions in the selected mode.
Choose the same mode again to retry a failed load. A local
`route-graph/manifest.json` still selects a single offline graph.

The map loads routing data on demand for directions, traffic, or a shared
trip link. Live traffic and time buckets are driving features. End live
traffic before switching graphs because the session uses graph-specific
segment identifiers. Walking routes can include stairs. A wheelchair
filter on a destination does not establish an accessible path to it.

### Geometry storage experiment

Run `node scripts/route_geometry_bench.mjs /tmp/rangefind-geometry` from
the repository root. This caches public graph snapshots for Andorra,
Luxembourg and Monaco. Use an empty cache to sample a new publication.
The experiment shares only identical or reversed sequences of E7 points.
It verifies every reconstructed geometry block against the original
uncompressed SHA-256 digest and keeps all profile-specific topology,
costs and restrictions unchanged. It does not publish a new index.

The reported byte totals include graph roots, name dictionaries, referenced
cells, geometry, overlays and an allowance for the new block directory.
They exclude portal packs and catalog metadata. Cold bytes count each
leaf in isolation, without reusing shared blocks. Member counts describe
compressed blocks, which HTTP range merging can batch. Timings are median
in-memory decode times for seven passes across all leaves. Benchmark end-to-end
cold and warm routes on web and native before adopting any new format.

## Shared regional routing preview

The Rust road builder's optional `shared` output can be served at the local
`route-graph/` path. The map discovers the available modes from one manifest
and selects a new root when switching modes. All three modes must be
available in the directory for a complete offline download. A legacy
single-graph directory keeps the existing single-mode behavior.

Use `openRouteGraphUrl(base, { profile: "bike" })` on the web. Pass
`routeProfile` with `routeBase` to the native worker's `init` or
`useRouteBase`, or with `baseUrl` to `regionFiles`. The worker returns
the files for that mode. Combine and deduplicate all three lists to store
a complete regional bundle. Keep shared packs while any profile uses them.
The manifest and decoded root must agree on the requested profile.

The default bundle preserves separate mode partitions. Its cell and
geometry pointers alias the same compressed member. Both web and mobile
readers also support the earlier independent and masked formats. A bounded
cache reuses the expansion of a shortcut for the same graph and time bucket.
The native cache also checks access restrictions and bypasses live updates.

See the [routing comparison](../../scripts/route-shared/README.md) for
matched browser and native tests. This format is for staged evaluation.
