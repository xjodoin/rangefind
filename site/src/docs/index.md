---
compatibility: 1.x
title: Getting started
lede: Build a static index with Rust and query it from a browser or Node.
description: Install the native Rangefind builder and WebAssembly bindings.
order: 1
permalink: /docs/
---

See [multilingual search](/docs/multilingual/) for a UTF-8 test and [geocoding](/google-geocoding-api-alternative/) for addresses.

## Build and search without Node

With stable Rust and a checkout of this release, run the following from the repository root.

```sh
cargo install --locked --path rust/builder
cargo install --locked --path rust/rangefind --bin rangefind-rs
rangefind-build --input examples/basic/docs.jsonl --output ./index \
  --config examples/basic/rangefind.config.json
rangefind-rs search ./index '{"q":"static search","size":5}'
```

Use a new or empty output directory. The [native builder](/docs/build-configuration/) takes JSONL or gzip-compressed JSONL. It holds the corpus in memory and targets small static sites. Use a display allowlist to avoid including private fields in published data. The large regional OSM pipeline has its own streaming builder.

## Browser and Node

```sh
npm install rangefind@1
```

```js
import { createSearch } from "rangefind";

const engine = await createSearch({ baseUrl: "https://osm.rangefind.dev/" });
try {
  const places = await engine.osm.search({ q: "Andorra la Vella", size: 5 });
  console.log(places.results);
} finally {
  engine.close();
}
```

Show [© OpenStreetMap contributors](https://www.openstreetmap.org/copyright) with OSM data. For your own site use a directory URL ending in `/` and call `engine.search({ q: "static search" })`. For a local directory use `createNodeSearch({ baseUrl: "./index" })` from `rangefind/node`.

The npm package includes the compiled Rust module, host bindings, types and an optional search element. When deploying static assets, serve `rangefind_wasm.wasm` beside the module with MIME type `application/wasm`. Bundlers that move assets can pass `wasm: "/assets/rangefind_wasm.wasm"` to `createSearch`. Hosts must allow WebAssembly.
