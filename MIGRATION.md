# Migrating from Rangefind 0.6.2 to 1.0

The only search implementation is Rust. The npm entry points load WebAssembly. Existing compatible index files remain readable without rebuilding. Test any custom transports and your own indexes before switching clients.

| Previous use | 1.0 equivalent |
| --- | --- |
| `createSearch` | Keep the named import. Deploy the accompanying Wasm file. |
| `createWasmSearch` | Still available from `rangefind/wasm` with a compact summary. |
| Local Node files | Use the named `createNodeSearch` from `rangefind/node`. Pass a directory path in `baseUrl` or `source`. |
| `engine.cacheStats()` or global disk cache | Await `engine.stats()` for transfer and memory counters. Use your own transport for persistent caching. |
| OSM search, suggest and reverse | Use `engine.osm.search`, `engine.osm.suggest`, and `engine.osm.reverseGeocode`. |
| Maps adapter | Use `engine.osm.maps` or await `createRangefindMapsAdapter(engine, options)`. Configuration is per engine. |
| Synchronous place, healthcare or geometry helpers | First await `loadRangefindWasm()` from `rangefind` or open an engine. Release a place lookup with `lookup.close()`. |
| `npx rangefind build`, JS builder | Install the Rust `rangefind-build` executable from the release source. Export one JSON object per line. Select supported [builder options](https://github.com/xjodoin/rangefind/blob/v1.0.0/rust/builder/README.md). |
| `rangefind search` | Run `rangefind-rs search ./index '{"q":"static search"}'`. |

The native JSONL writer supports weighted text, phrases, filters, title suggestions and supplied embeddings. It uses memory proportional to the input and one vector cluster. It does not implement the former general HTML crawler, incremental writer, geographic builder or shard management APIs. Search can still read compatible geographic and generational indexes.

The npm distribution no longer exports `mobile`, routing, PulseMesh, QR, extraction, crawl, build or internal codec and scoring modules. The live map keeps separate routing and PulseMesh clients. Existing 0.x plugins remain versioned separately. Consumers relying on retired exports can pin [0.6.2](https://github.com/xjodoin/rangefind/releases/tag/v0.6.2) while migrating.
