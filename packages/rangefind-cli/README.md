# rangefind-cli

Zero-Rust npm wrapper providing prebuilt `rangefind-build` and `rangefind-rs` binaries via platform `optionalDependencies` (`@xjodoin/rangefind-cli-*`).

## Quickstart

Build a static search index from any built HTML directory (Astro, Next.js static export, Vite, Eleventy, Docusaurus, Hugo):

```sh
npx rangefind-cli html --input ./dist --output ./dist/_rangefind
```

Build from JSONL (facets, ranges, vectors, custom schemas):

```sh
npx rangefind-cli build --input docs.jsonl --output ./index --config rangefind.config.json
```

Build a static polygon R-tree pack (`geoPolygons`):

```sh
npx rangefind-cli polygons --output ./poly --input zones=./zones.geojson.gz
```

Query or inspect an index natively:

```sh
npx rangefind-cli search ./index '{"q":"static search","size":5}'
npx rangefind-cli info ./index
```

## Supported Prebuilt Platforms

- `@xjodoin/rangefind-cli-darwin-arm64` (`aarch64-apple-darwin`)
- `@xjodoin/rangefind-cli-darwin-x64` (`x86_64-apple-darwin`)
- `@xjodoin/rangefind-cli-linux-x64-gnu` (`x86_64-unknown-linux-gnu`)
- `@xjodoin/rangefind-cli-linux-arm64-gnu` (`aarch64-unknown-linux-gnu`)
- `@xjodoin/rangefind-cli-win32-x64-msvc` (`x86_64-pc-windows-msvc`)

## Resolution Order

1. `RANGEFIND_BUILD_BIN` / `RANGEFIND_RS_BIN` environment override
2. Installed `@xjodoin/rangefind-cli-<platform>` optional dependency
3. Local workspace Rust release build (`rust/builder/target/release` or `rust/target/release`)
4. System `PATH`
