# rangefind-mcp

An [MCP](https://modelcontextprotocol.io) server over
[rangefind](https://github.com/xjodoin/rangefind) static search indexes.
It reads local and remote indexes, including generational, polygon, and sharded
indexes, with bounded LRU + idle-TTL engine caching and zero-WASM compact fast
paths when supported by the index and runtime.

## Run

Register each trusted index by name over stdio (default):

```bash
npx rangefind-mcp --index docs=./public/rangefind --index osm=https://cdn.example.com/rangefind/
```

Or auto-discover any site publishing `/.well-known/rangefind.json` (zero-server agent RAG):

```bash
npx rangefind-mcp --discover https://docs.example.com
```

Example `/.well-known/rangefind.json`:

```json
{
  "indexes": {
    "docs": "/_rangefind/"
  }
}
```

Or run over Streamable HTTP:

```bash
npx rangefind-mcp --index docs=./public/rangefind --transport http --host 127.0.0.1 --port 3000 --path /mcp
```

### CLI Options

| Flag | Default | Description |
| --- | --- | --- |
| `--index name=path-or-url` | — | Register a named index (repeatable). |
| `--discover <url>` | — | Auto-discover same-origin indexes from `/.well-known/rangefind.json` (repeatable; explicit `--index` wins on name collisions). |
| `--open` | `false` | Allow arbitrary local paths and HTTP(S) URLs. Only use with trusted callers. |
| `--expose-paths` | `false` | Expose local filesystem paths in `rangefind_list_indexes` and `rangefind://indexes`. Redacted by default. |
| `--transport stdio\|http` | `stdio` | Transport protocol (`http` uses MCP Streamable HTTP). |
| `--host <host>` | `127.0.0.1` | Bind host for HTTP mode. |
| `--port <port>` | `3000` | Listen port for HTTP mode. |
| `--path <path>` | `/mcp` | Endpoint path for HTTP mode. |
| `--cache-budget-mb <mb>` | engine default | Per-engine decoded cache budget in MiB (`0` = unbounded). |
| `--timeout-ms <ms>` | `30000` | Remote HTTP request timeout in milliseconds (`0` disables). |
| `--max-engines <n>` | `16` | Maximum cached engines in the LRU pool. |
| `--idle-ttl-ms <ms>` | `900000` | Idle engine eviction TTL in milliseconds (`0` disables). |
| `--version`, `-v` | — | Print version and exit. |

## Tools

| Tool | Purpose |
| --- | --- |
| `rangefind_list_indexes` | Configured index names (local paths redacted by default) |
| `rangefind_info` | Full queryable schema: totals, build time, provenance, features, facets, numbers, booleans, sorts, vectors, geoPolygons, geo, display, analysis, browserText, and shards |
| `rangefind_search` | BM25F + hybrid vector search with opt-in typo/highlighting, facets, filters, sorting, geo, field projection, smart snippet capping (`maxSnippetChars`), pagination metadata, and compact JSON output |
| `rangefind_suggest` | Search-as-you-type autocomplete with optional hydration |
| `rangefind_count` | Match counts with optional `q`, `filters`, `geo`, and `shards` |
| `rangefind_reload` | Evict and reopen one or all cached indexes after rebuild/update |
| `rangefind_geo_contains` | Point-in-polygon lookup against `geoPolygons` indexes |
| `rangefind_geo_intersects` | Bounding-box polygon/line intersection against `geoPolygons` indexes |
| `rangefind_osm_search` | Intent-aware OSM place, address, coordinate, and category search |
| `rangefind_osm_reverse` | OSM reverse geocoding |

## Resources

| URI | Description |
| --- | --- |
| `rangefind://indexes` | JSON list of configured indexes (paths redacted unless `--expose-paths`) |
| `rangefind://indexes/{name}/manifest` | Full queryable schema/metadata JSON for a configured index |

## Docker

Build from the repository root so the workspace lockfile is included:

```bash
docker build -f packages/rangefind-mcp/Dockerfile .
```

## Author

[**Xavier Jodoin**](https://xavierjodoin.com/), a software architect and AI consultant in Montréal, Québec, created and maintains Rangefind.

[How I built Rangefind and a bilingual search demo](https://xavierjodoin.com/projects/rangefind/) · [Engineering articles](https://xavierjodoin.com/blog/) · [AI consulting](https://xavierjodoin.com/services/ai-consulting/)
