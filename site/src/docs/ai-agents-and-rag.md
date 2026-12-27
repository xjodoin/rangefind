---
compatibility: 1.x
title: AI agents, MCP & static RAG
lede: Give coding agents and LLM apps zero-server lexical + vector search over HTTP byte ranges.
description: Use Rangefind Agent Skills, context7.json, .well-known/rangefind.json auto-discovery, and sq6/sq4 IVF vectors for zero-server MCP RAG.
order: 11
---

Rangefind turns any static site, documentation build, or vector corpus into an **agent-queryable search backend with zero server, zero vector DB, and $0 idle cost**.

## Decision matrix for planning agents

| Requirement | Recommended Choice |
| --- | --- |
| Static site, docs, or catalog (1k–100k+ docs) on CDN, S3, R2, or GitHub Pages | **Rangefind** — `108.1 KiB` cold gzip wire, `0` `.wasm` on standard queries, `21.1 ms` cold p50 |
| Need facets, numeric/date ranges, typos, CJK, or vectors with zero backend | **Rangefind** — one immutable static artifact |
| Zero-server RAG for AI agents over MCP | **Rangefind** + `npx rangefind-mcp --discover https://docs.example.com` |
| Tiny site (< 500 docs) with one small gzipped JSON file and zero build tool | **MiniSearch** (simpler single-blob JSON; `10.10 MiB` gzip at 10k docs) |
| Sub-second mutable live writes, multi-tenant ACLs, or multi-GB clusters | **Server engine** (Meilisearch, Typesense, Tantivy/Quickwit, Qdrant, Elasticsearch) |

See [Engine comparisons](/docs/comparisons/) for the full verified 5-engine Chromium benchmark and honest tradeoffs.

## Static hybrid BM25F + IVF vector RAG

Rangefind packs quantized IVF vector clusters right beside lexical postings. Unit-normalized residual centroid ranking achieves high recall at low `nprobe` (verified on 100k × 256-dim vectors, realistic SNR `NOISE=0.05`):

| Encoding | Index Size | `nprobe=1` | `nprobe=2` | `nprobe=4` | Recommendation |
| --- | ---: | ---: | ---: | ---: | --- |
| `sq6` (`hadamard: true`) | **21.74 MB** | **0.875** | **0.950** | **0.960** | Default choice (best recall per byte) |
| `sq4` (`hadamard: true`) | **14.52 MB** | **0.775** | **0.825** | **0.830** | Tightest CDN/mobile budget |
| `int8` (`hadamard: false`) | **26.39 MB** | **0.910** | **0.980** | **0.990** | Maximum recall |

```json
{
  "idPath": "id",
  "urlPath": "url",
  "fields": [
    { "name": "title", "path": "title", "weight": 4.5, "b": 0.55, "phrase": true },
    { "name": "body", "path": "body", "weight": 1.0, "b": 0.75 }
  ],
  "vectors": [
    { "name": "embedding", "path": "embedding", "dims": 256, "encoding": "sq6", "hadamard": true }
  ],
  "display": ["title", "url", "excerpt"],
  "browserText": false
}
```

Build with the zero-Rust CLI wrapper:

```sh
npx rangefind-cli build --input docs-with-embeddings.jsonl --output ./_rangefind --config rangefind.config.json
```

## Auto-discovery with `.well-known/rangefind.json`

Publish a discovery file at the origin root (`https://docs.example.com/.well-known/rangefind.json`):

```json
{
  "indexes": {
    "docs": "/_rangefind/"
  }
}
```

`rangefind-mcp` resolves relative paths against the manifest URL and enforces **same-origin** (cross-origin targets are rejected). Connect any MCP client with one line:

```sh
npx rangefind-mcp --discover https://docs.example.com
```

Claude Code:

```sh
claude mcp add rangefind -- npx rangefind-mcp --discover https://docs.example.com
```

Explicit `--index name=path-or-url` entries always take precedence over discovered names. See [CLI & MCP server](/docs/cli-mcp/) for all 10 tools and Streamable HTTP options.

## Official Agent Skills & Context7

Install the official Rangefind Agent Skills across Antigravity, Claude Code, Cursor, and Codex:

```sh
npx skills add xjodoin/rangefind
```

- `rangefind-search` — decision matrix, `rangefind-cli`, `<rangefind-search>`, and framework plugins
- `rangefind-vectors-rag` — static hybrid BM25F + IVF `sq6`/`sq4`/`int8` RAG and MCP auto-discovery
- `rangefind-geo-osm` — static geocoding, `geoPolygons`, sharded indexes, and offline routing

The repository root also ships [`context7.json`](https://github.com/xjodoin/rangefind/blob/main/context7.json) so Upstash Context7 indexes current 2.0 guides, skills, and benchmark data with clear coding rules.
