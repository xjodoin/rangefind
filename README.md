# Rangefind 1.7

Rangefind searches static indexes using HTTP byte ranges or local files. The same Rust engine runs natively and in WebAssembly. It supports BM25F text search, facets, autocomplete, vector search, and geographic queries (including static `geoPolygons` STR R-tree packs) on compatible indexes. See the [map](https://rangefind.dev/map/) and [migration guide](./MIGRATION.md).

See [Native Rangefind](https://github.com/xjodoin/rangefind/blob/v1.7.1/mobile/README.md) for Swift, Kotlin and Flutter integration, shared binary builds and mobile tests.

## Build and search without Node

With stable Rust and a checkout of this release, run the following from the repository root.

```sh
cargo install --locked --path rust/builder
cargo install --locked --path rust/rangefind --bin rangefind-rs
rangefind-build --input examples/basic/docs.jsonl --output ./index \
  --config examples/basic/rangefind.config.json
rangefind-rs search ./index '{"q":"static search","size":5}'
```

Use a new or empty output directory. The [native builder](./rust/builder/README.md) takes JSONL or gzip-compressed JSONL. It holds the corpus in memory and targets small static sites. Use a display allowlist to avoid including private fields in published data. The large regional OSM pipeline has its own streaming builder.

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

For [compact browser search](https://rangefind.dev/basic/), rebuild a text index using the [1.6.0 builder](https://github.com/xjodoin/rangefind/tree/v1.6.0/rust/builder) with default analysis and publish the entire output directory. On HTTPS or localhost, the named `createSearch({ baseUrl })` export can answer common text queries with numeric, boolean and facet filters without downloading Wasm. The Node reader supports the same compact indexes. Advanced queries and older indexes still use the full engine. Set `"browserText": false` in the builder config to omit the extra files.

The npm package includes the compiled Rust module, host bindings, types and an optional search element. When deploying static assets, serve `rangefind_wasm.wasm` beside the module with MIME type `application/wasm`. Bundlers that move assets can pass `wasm: "/assets/rangefind_wasm.wasm"` to `createSearch`. Hosts must allow WebAssembly.

## Development

Building the Wasm module from source requires Clang with the wasm32 backend and llvm-ar for Zstandard. On macOS install Homebrew LLVM. You can override tool paths with `CC_wasm32_unknown_unknown` and `AR_wasm32_unknown_unknown`.

```sh
rustup target add wasm32-unknown-unknown
npm ci
npm run build
npm run test:all
cargo test --release --locked --manifest-path rust/Cargo.toml
cargo test --release --locked --manifest-path rust/builder/Cargo.toml
npm run build:example
node scripts/smoke.mjs
npm run serve:example
```

For Rust tests alone, unpack the compatibility corpus first with `mkdir -p rust/target && tar -xf rust/regression.tar.xz -C rust/target`. See [contributing](./CONTRIBUTING.md) for details.

[MIT](./LICENSE)

## Author

[**Xavier Jodoin**](https://xavierjodoin.com/), a software architect and AI consultant in Montréal, Québec, created and maintains Rangefind.

[How I built Rangefind and a bilingual search demo](https://xavierjodoin.com/projects/rangefind/) · [Engineering articles](https://xavierjodoin.com/blog/) · [AI consulting](https://xavierjodoin.com/services/ai-consulting/)
