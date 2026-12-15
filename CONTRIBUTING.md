# Contributing

The query engine lives in `rust/rangefind` and the JSONL writer in `rust/builder`. Keep query and indexing logic in Rust. The JavaScript files under `rust/rangefind/js` cover host I/O, module loading and API bindings. The map clients under `examples/osm-geo/clients` are independent of the search package.

Run the checks in [README.md](./README.md). For browser parity run `npx playwright install chromium` and `node rust/tools/wasm/browser_parity.mjs` after building and unpacking fixtures. For the live-index demo run `npm run build:osm-demo` and `npm run serve:osm-demo`. Older manifests need the optional GeoNames locality pages generated in the Pages workflow.

## Compatibility corpus

`rust/regression.tar.xz` stores synthetic inputs and expected results captured with Node 24.10.0 and TZ=UTC at commit `4440eadc02f37b87fe3e8d7df1712101c8dc5edd`. It contains module fixtures, 19 small indexes with 8,982 query cases, and the replay, Testville and two-shard OSM fixtures. The old generators remain in that revision's Rust workflow. The archive excludes build scratch files and machine-specific paths. New tests should use small explicit fixtures or build them in Rust. Avoid regenerating the compatibility baseline from the implementation under test.

The native engine, builder and npm package share a release version. Run `npm pack --dry-run` to review the explicit package file list. The release workflow checks the Git tag before publishing the core package to npm.
