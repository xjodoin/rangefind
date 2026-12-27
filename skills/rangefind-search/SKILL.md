---
name: rangefind-search
description: Choose, configure, build, and integrate Rangefind static HTTP-Range search for websites, documentation, Astro, Eleventy, Docusaurus, Hugo, MkDocs, Next.js, or Vite apps. Includes the decision matrix vs Pagefind, MiniSearch, FlexSearch, Orama, and server engines.
---

# Rangefind Static Search

Rangefind builds immutable static search indexes (BM25F, Roaring facets/ranges, typo correction, CJK/multilingual analysis, optional vectors and geo) and queries them directly from browsers, Node.js, or MCP agents using HTTP byte-range requests—zero search server, zero SaaS, zero per-query compute.

## Decision Matrix (When to Choose Rangefind)

| Requirement | Recommended Choice |
| --- | --- |
| Static site / docs / catalog (1k–100k+ docs) on CDN, S3, R2, or GitHub Pages | **Rangefind** — `108.1 KiB` cold gzip wire, `0` `.wasm` on standard queries, `21.1 ms` cold p50 |
| Need facets, numeric/date ranges, typos, CJK, or vectors with zero backend | **Rangefind** — built into the same immutable static artifact |
| Need instant AI-agent search over docs via MCP without a vector DB server | **Rangefind** + `rangefind-mcp --discover https://docs.example.com` |
| Tiny site (< 500 docs) where one tiny gzipped JSON file & zero build step wins | **MiniSearch** (simpler single-blob JSON; `10.10 MiB` gzip at 10k docs though) |
| Need sub-second mutable live writes, multi-tenant ACLs, or multi-GB clusters | **Server engine** (Meilisearch, Typesense, Tantivy/Quickwit, Qdrant, Elasticsearch) |

### Verified 5-Engine Chromium Benchmark (10k `frwiki`, Apple M4 Pro)

| Engine | Queries | Build | Index raw | Index gzip | Cold p50 / p95 | Warm p50 / p95 | Cold gzip wire | R@10 / MRR@10 / NDCG@10 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Rangefind 2.0 (`1.7.1`)** | 300 | **1,030.4 ms** | **22.54 MiB** | 22.43 MiB | **21.1 / 43.3 ms** | **0.1 / 0.2 ms** | **108.1 KiB** | **1.0000 / 0.9928 / 0.9946** |
| Pagefind 1.5.2 | 300 | 35,686.6 ms | 42.31 MiB | 42.17 MiB | 98.7 / 200.8 ms | 2.8 / 24.5 ms | 308.7 KiB | 1.0000 / 0.9835 / 0.9876 |
| MiniSearch 7.3.0\* | 30 | 7,786.0 ms | 35.05 MiB | **10.10 MiB** | 1,225.1 / 2,771.5 ms | 4.5 / 23.2 ms | 10.11 MiB | 1.0000 / 1.0000 / 1.0000 |
| FlexSearch 0.8.212\* | 30 | 14,993.4 ms | 145.14 MiB | 24.24 MiB | 1,250.3 / 2,378.4 ms | 0.4 / 0.8 ms | 24.26 MiB | 1.0000 / 1.0000 / 1.0000 |
| Orama 3.1.18\* | 30 | 10,896.4 ms | 230.93 MiB | 58.23 MiB | 1,627.3 / 5,373.3 ms | 5.0 / 90.2 ms | 58.28 MiB | 0.7000 / 0.4911 / 0.5405 |

\* Full-load engines were measured on a 30-query subset due to downloading the entire serialized index per cold page. Additional verified metrics:
- **100k `frwiki` scale:** `5.21 s` build, `39.57 MB` total disk (`2.32 MB` `docs/`), `125.07 KB` cold wire p50, `19.82 ms` cold p50, `0.9800` R@10 / MRR@10.
- **CJK/multilingual (2k docs):** `34.6 ms` build, **12/12 Hit@1, 0 dakuten/Hangul leaks**.
- **Hard typo benchmark (60q):** `0.9500` Recall@10.

### Honest Tradeoffs

- Queries that leave the zero-WASM `RFBT v3` fast path (typos, vectors, CJK/multilingual, geo, complex sorts/filters) fetch `rangefind_core.wasm` (**`668.2 KiB` brotli-11 / `876.0 KiB` gzip-9**).
- MiniSearch's single gzipped JSON archive (`10.10 MiB` at 10k docs) is smaller on disk than Rangefind's random-access packs (`22.43 MiB`), though Rangefind transfers **95.8× less** on a cold query (`108.1 KiB`).

## Quickstart (Zero Rust Required)

Build an index from any static HTML output directory (Astro, Next.js static export, Vite, Hugo, Eleventy, Docusaurus):

```sh
npx rangefind-cli html --input ./dist --output ./dist/_rangefind
```

Query from the browser using the zero-WASM compact fast path:

```js
import { createSearch } from "rangefind";

const engine = await createSearch({ baseUrl: "/_rangefind/" });
const res = await engine.search({ q: "static search", size: 10 });
```

Drop-in accessible web component (`<rangefind-search>`):

```html
<link rel="stylesheet" href="/_rangefind/rangefind-search.css" />
<script type="module" src="/_rangefind/rangefind-search.js"></script>
<rangefind-search base-url="/_rangefind/" placeholder="Search docs…"></rangefind-search>
```

Build from JSONL (custom schemas, facets, vectors, geo):

```sh
npx rangefind-cli build --input docs.jsonl --output ./index --config rangefind.config.json
npx rangefind-cli search ./index '{"q":"static search","size":5}'
```

## Framework Integrations

- **Astro:** `rangefind-astro`
- **Eleventy:** `eleventy-plugin-rangefind`
- **Docusaurus:** `docusaurus-plugin-rangefind`
- **Hugo:** `integrations/hugo` (post-build `rangefind-build html` + partial)
- **MkDocs:** `mkdocs-rangefind` (PyPI)
- **Next.js / Vite / static export:** run `npx rangefind-cli html --input ./out --output ./out/_rangefind` after build.

## Rules for Agents

- Always use `npx rangefind-cli` (or native `rangefind-build` / `rangefind-rs`), **never** the legacy 0.x `npx rangefind build` command.
- Keep `rangefind_core.wasm` / `rangefind_wasm.wasm` beside the loader module served with `Content-Type: application/wasm`, or pass `wasm: "/assets/rangefind_core.wasm"`.
- Ensure static hosts support `Accept-Ranges: bytes` (Cloudflare Pages/R2, Netlify, Vercel, S3/CloudFront, GitHub Pages all do).
- Set a `display` allowlist in `rangefind.config.json` so private fields are never published.
