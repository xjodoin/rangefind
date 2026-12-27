# Rangefind 2.0

**Zero-server static search, hybrid vectors, and geo/OSM over HTTP byte ranges.** Rangefind packs a corpus into plain immutable files queried natively by Rust or in browsers/Node via a zero-WASM compact reader (`RFBT v3`) with a lean WebAssembly fallback. It supports BM25F full-text search, Roaring facets/ranges, typo correction, CJK/multilingual analysis, IVF `sq6`/`sq4`/`int8` vector search, polygon containment (`geoPolygons`), offline OSM routing, and MCP auto-discovery.

See the [docs](https://rangefind.dev/docs/), [live OSM map](https://rangefind.dev/map/), [agent guide (`llms.txt`)](https://rangefind.dev/llms.txt), [Context7 config](./context7.json), [Native mobile SDKs](https://github.com/xjodoin/rangefind/blob/v1.7.1/mobile/README.md), and [migration guide](./MIGRATION.md).

## When to Choose Rangefind

| Requirement | Recommended Choice |
| --- | --- |
| Static site, docs, or catalog (1k–100k+ docs) on any CDN, S3, R2, or GitHub Pages | **Rangefind** — `108.1 KiB` cold gzip wire, `0` `.wasm` on standard queries, `21.1 ms` cold p50 |
| Facets, numeric/date ranges, typos, CJK, or vectors with zero backend | **Rangefind** — all built into one immutable static artifact |
| Zero-server RAG for AI agents over MCP | **Rangefind** + `npx rangefind-mcp --discover https://docs.example.com` |
| Tiny site (< 500 docs) with one tiny gzipped JSON file and zero build tool | **MiniSearch** (single JSON blob; `10.10 MiB` gzip at 10k docs though) |
| Sub-second mutable live writes, multi-tenant ACLs, or multi-GB clusters | **Server engine** (Meilisearch, Typesense, Tantivy/Quickwit, Qdrant, Elasticsearch) |

### Verified 5-Engine Chromium Benchmark (10k `frwiki`, Apple M4 Pro)

| Engine | Queries | Build | Index raw | Index gzip | Cold p50 / p95 | Warm p50 / p95 | Cold gzip wire | R@10 / MRR@10 / NDCG@10 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Rangefind 2.0 (`1.7.1`)** | 300 | **1,030.4 ms** | **22.54 MiB** | 22.43 MiB | **21.1 / 43.3 ms** | **0.1 / 0.2 ms** | **108.1 KiB** | **1.0000 / 0.9928 / 0.9946** |
| Pagefind 1.5.2 | 300 | 35,686.6 ms | 42.31 MiB | 42.17 MiB | 98.7 / 200.8 ms | 2.8 / 24.5 ms | 308.7 KiB | 1.0000 / 0.9835 / 0.9876 |
| MiniSearch 7.3.0\* | 30 | 7,786.0 ms | 35.05 MiB | **10.10 MiB** | 1,225.1 / 2,771.5 ms | 4.5 / 23.2 ms | 10.11 MiB | 1.0000 / 1.0000 / 1.0000 |
| FlexSearch 0.8.212\* | 30 | 14,993.4 ms | 145.14 MiB | 24.24 MiB | 1,250.3 / 2,378.4 ms | 0.4 / 0.8 ms | 24.26 MiB | 1.0000 / 1.0000 / 1.0000 |
| Orama 3.1.18\* | 30 | 10,896.4 ms | 230.93 MiB | 58.23 MiB | 1,627.3 / 5,373.3 ms | 5.0 / 90.2 ms | 58.28 MiB | 0.7000 / 0.4911 / 0.5405 |

\* Full-load engines were measured on a 30-query subset due to downloading their entire index per cold page. Additional verified results ([full report](./bench/competitive/results.md), [scale & multilingual](./bench/competitive/scale_and_multilingual.md)):
- **100k `frwiki` scale:** **`5.21 s`** build, **`39.57 MB`** disk (`2.32 MB` `docs/`), **`125.07 KB`** cold wire p50, **`19.82 ms`** cold p50, **`0.9800`** R@10 / MRR@10.
- **CJK & multilingual (2k docs):** **`34.6 ms`** build, **12/12 Hit@1, 0 dakuten/Hangul leaks**.
- **100k×256d IVF vectors (`NOISE=0.05`):** `sq6` **`0.950`** recall at `nprobe=2` / **`0.960`** at `nprobe=4` (**`21.74 MB`**); `sq4` **`0.825` / `0.830`** (**`14.52 MB`**); `int8` **`0.980` / `0.990`** (**`26.39 MB`**).
- **WASM fallback tradeoff:** Queries leaving the zero-WASM fast path (typos, vectors, CJK, geo, complex sorts/filters) fetch `rangefind_core.wasm` at **`668.2 KiB` brotli-11 (`876.0 KiB` gzip-9)**.

## Quickstart (Zero Rust Required)

Index any built static HTML site (Astro, Eleventy, Docusaurus, Hugo, MkDocs, Next.js static export, Vite) using the prebuilt [`rangefind-cli`](./packages/rangefind-cli) wrapper:

```sh
npx rangefind-cli html --input ./dist --output ./dist/_rangefind
```

Query from the browser or Node.js (`npm install rangefind`):

```js
import { createSearch } from "rangefind";

const engine = await createSearch({ baseUrl: "/_rangefind/" });
const res = await engine.search({ q: "static search", size: 10 });
```

Or query the free public OpenStreetMap index (`© OpenStreetMap contributors`):

```js
const engine = await createSearch({ baseUrl: "https://osm.rangefind.dev/" });
try {
  const places = await engine.osm.search({ q: "Andorra la Vella", size: 5 });
  console.log(places.results);
} finally {
  engine.close();
}
```

## AI Agents, Skills & Zero-Server MCP RAG

Install the official Agent Skills (`rangefind-search`, `rangefind-vectors-rag`, `rangefind-geo-osm`) for Antigravity, Claude Code, Cursor, or Codex:

```sh
npx skills add xjodoin/rangefind
```

Connect [`rangefind-mcp`](./packages/rangefind-mcp) to any site publishing `/.well-known/rangefind.json` (or pass `--index name=path-or-url`):

```sh
npx rangefind-mcp --discover https://docs.example.com
claude mcp add rangefind -- npx rangefind-mcp --discover https://docs.example.com
```

Repository-level [`context7.json`](./context7.json) configures Upstash Context7 indexing, and [`plugins/rangefind/`](./plugins/rangefind/) bundles the skills and MCP configuration template.

## Build and Search with Rust (No Node)

Install directly from [crates.io](https://crates.io/crates/rangefind):

```sh
cargo install rangefind-build
cargo install rangefind --bin rangefind-rs
rangefind-build --input examples/basic/docs.jsonl --output ./index \
  --config examples/basic/rangefind.config.json
rangefind-rs search ./index '{"q":"static search","size":5}'
```

Use a new or empty output directory and configure a `display` allowlist to avoid publishing private fields. See the [native builder docs](./rust/builder/README.md) for JSONL, HTML crawling, and `geoPolygons`.

## Python (Native PyO3 Bindings)

```sh
pip install rangefind
```

```python
import rangefind

rangefind.build([{"id": "1", "title": "Static Search", "body": "Zero-server HTTP Range"}], "./index")
with rangefind.open("./index") as idx:
    print(idx.search("static search")["results"])
```

See [`python/README.md`](./python/README.md) for `build_html`, `build_polygons`, `vector_search` (`sq6`/`sq4`/`int8`), and remote HTTP-Range queries.

## Framework Integrations

- **Eleventy:** `eleventy-plugin-rangefind`
- **Astro:** `rangefind-astro`
- **Docusaurus:** `docusaurus-plugin-rangefind`
- **Hugo:** `integrations/hugo`
- **MkDocs:** `mkdocs-rangefind` (PyPI)

## Development

Building WebAssembly from source requires Clang with the `wasm32` target and `llvm-ar` (Homebrew LLVM on macOS):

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

For Rust parity tests alone, unpack the fixture first with `mkdir -p rust/target && tar -xf rust/regression.tar.xz -C rust/target`. See [contributing](./CONTRIBUTING.md).

[MIT](./LICENSE)

## Author

[**Xavier Jodoin**](https://xavierjodoin.com/), a software architect and AI consultant in Montréal, Québec, created and maintains Rangefind.

[How I built Rangefind and a bilingual search demo](https://xavierjodoin.com/projects/rangefind/) · [Engineering articles](https://xavierjodoin.com/blog/) · [AI consulting](https://xavierjodoin.com/services/ai-consulting/)
