---
name: rangefind-vectors-rag
description: Build and query zero-server static hybrid BM25F + IVF vector search (sq6, sq4, int8) and expose Rangefind indexes to AI agents over HTTP Range using rangefind-mcp and .well-known/rangefind.json auto-discovery.
---

# Rangefind Static Vector Search & Zero-Server RAG

Rangefind packs quantized IVF vector clusters into immutable static files served over HTTP Range—giving websites, docs, and AI agents hybrid lexical + semantic RAG with **zero vector database server** (no Pinecone, Qdrant, or pgvector) and **$0 idle cost**.

## Quantization Selector (Verified 100k × 256d, Realistic SNR `NOISE=0.05`)

Unit-normalized residual centroid ranking (`centroid_norms`) delivers high recall at low `nprobe` with tiny cold wire transfer:

| Encoding | Index Size | `nprobe=1` Recall (wire / p50) | `nprobe=2` Recall (wire / p50) | `nprobe=4` Recall (wire / p50) | Recommended For |
| --- | ---: | ---: | ---: | ---: | --- |
| `sq6` (`hadamard: true`) | **21.74 MB** | **0.875** (`309.6 KB` / `5.52 ms`) | **0.950** (`346.8 KB` / `7.34 ms`) | **0.960** (`454.0 KB` / `11.50 ms`) | **Default recommendation** (best recall/byte) |
| `sq4` (`hadamard: true`) | **14.52 MB** | **0.775** (`247.5 KB`) | **0.825** (`271.4 KB`) | **0.830** (`340.4 KB`) | Tightest CDN / mobile storage budget |
| `int8` (`hadamard: false`) | **26.39 MB** | **0.910** | **0.980** | **0.990** | Highest recall when size is flexible |

## Builder Configuration (`rangefind.config.json`)

```json
{
  "idPath": "id",
  "urlPath": "url",
  "fields": [
    { "name": "title", "path": "title", "weight": 4.5, "b": 0.55, "phrase": true },
    { "name": "body", "path": "body", "weight": 1.0, "b": 0.75 }
  ],
  "vectors": [
    {
      "name": "embedding",
      "path": "embedding",
      "dims": 256,
      "encoding": "sq6",
      "hadamard": true
    }
  ],
  "display": ["title", "url", "excerpt"],
  "browserText": false
}
```

Build and verify locally:

```sh
npx rangefind-cli build --input docs-with-embeddings.jsonl --output ./index --config rangefind.config.json
npx rangefind-cli info ./index
```

## Querying (Browser or Node.js)

```js
import { createSearch } from "rangefind";

const engine = await createSearch({ baseUrl: "https://docs.example.com/_rangefind/" });

// Pure vector search
const vecRes = await engine.vectorSearch({
  field: "embedding",
  vector: queryEmbedding,
  k: 10,
  nprobe: 4
});

// Hybrid BM25F + vector search (with optional facet/range filters)
const hybrid = await engine.search({
  q: "rate limiting",
  vector: queryEmbedding,
  vectorField: "embedding",
  size: 10
});
```

## Zero-Server Agent RAG via `rangefind-mcp` & `.well-known/rangefind.json`

Publish a tiny discovery document at `https://docs.example.com/.well-known/rangefind.json`:

```json
{
  "indexes": {
    "docs": "/_rangefind/"
  }
}
```

All relative paths must stay **same-origin** (cross-origin entries are rejected by `rangefind-mcp` for safety). Connect any MCP client in one command:

```sh
npx rangefind-mcp --discover https://docs.example.com
```

Or register explicit local/remote indexes:

```sh
npx rangefind-mcp --index docs=./dist/_rangefind --index public=https://docs.example.com/_rangefind/
```

Tools exposed to agents: `rangefind_list_indexes`, `rangefind_info`, `rangefind_search`, `rangefind_suggest`, `rangefind_count`, `rangefind_reload`, `rangefind_geo_contains`, `rangefind_geo_intersects`, `rangefind_osm_search`, `rangefind_osm_reverse`.

## Rules for Agents

- Always call `rangefind_info` first to inspect `vectors`, `facets`, `numbers`, `booleans`, and `display` fields before constructing filtered or hybrid queries.
- Default to `encoding: "sq6"` with `hadamard: true` and `nprobe: 2..4` for static vector indexes.
- When you need real-time mutable upserts of embeddings, choose a server vector DB (Qdrant, pgvector, etc.) instead.
