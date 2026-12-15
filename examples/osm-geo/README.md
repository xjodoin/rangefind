# Rangefind OSM map

Run `npm ci && npm run build && npm run build:osm-demo && npm run serve:osm-demo` from the repository root. The browser uses the Rust WebAssembly engine against the published OSM index. The hosted map includes optional locality pages generated from GeoNames for roots without suggestion routing. See the Pages workflow for reproduction.

Routing, QR and PulseMesh are standalone map clients in `clients/`. They are built separately and are outside the npm search package. Keep the module and WebAssembly binary on the same version when serving the map. Display [© OpenStreetMap contributors](https://www.openstreetmap.org/copyright) when using the data.
