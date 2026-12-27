---
compatibility: 1.x and 0.x reference
title: CLI & MCP server
lede: Use the native Rust CLI for current indexes. Give agents access to named indexes over MCP.
description: Run the native Rangefind CLI and check compatibility with the separate rangefind-mcp Model Context Protocol server before connecting an agent.
order: 10
---

For current indexes, use the prebuilt zero-Rust [`rangefind-cli`](https://github.com/xjodoin/rangefind/tree/main/packages/rangefind-cli) wrapper (`npx rangefind-cli html --input ./dist --output ./dist/_rangefind`) or [the Rust CLI](/docs/) (`rangefind-rs search ./index '{"q":"static search"}'`). The historical query CLI examples below target older 0.x clients. The [MCP server](#the-mcp-server) supports Rangefind 1.x and 2.0 starting with `rangefind-mcp@0.5.0`.

The historical clients support several index layouts — a local directory or an http(s) URL;
single, [generational](../incremental-updates/), or
[sharded](../sharded-indexes/).

## The query CLI

The `rangefind` binary queries indexes as well as building them:

```bash
# text search with facets and filters
npx rangefind@0.6.2 search ./public/rangefind harbor lights --size 5 --facets topic
npx rangefind@0.6.2 search ./public/rangefind study --filter topic=glacier --filter year=2004..2006

# geo: nearest-first, radius, or viewport
npx rangefind@0.6.2 search https://cdn.example.com/rangefind/ --near 46.81,-71.21 --size 5
npx rangefind@0.6.2 search ./index café --near 46.81,-71.21,5000
npx rangefind@0.6.2 search ./index --box 46.7,-71.4,46.9,-71.0

# sharded indexes: scope to shard ids or group labels
npx rangefind@0.6.2 search ./planet montreal --shards canada

# autocomplete, exact counts, metadata
npx rangefind@0.6.2 suggest ./public/rangefind harb
npx rangefind@0.6.2 count ./public/rangefind harbor
npx rangefind@0.6.2 info ./planet
```

`--json` on any command returns the raw engine response for scripts.
`info` prints totals, build time, provenance (source, attribution,
license, data version), and — for sharded indexes — the shard list with
groups. Filters use `key=value` for facets, `key=min..max` for numeric
ranges, and `key=true|false` for booleans.

## The MCP server

The separate `rangefind-mcp` package exposes search tools to [Model Context Protocol](https://modelcontextprotocol.io) clients. Version 0.5.0 supports Rangefind 2.0 (and 1.7.1+) with `.well-known/rangefind.json` auto-discovery (`--discover`).

```bash
npx rangefind-mcp@0.5.0 --index docs=./public/rangefind --index osm=https://cdn.example.com/rangefind/
```

Or auto-discover any site publishing `/.well-known/rangefind.json` (same-origin enforced):

```bash
npx rangefind-mcp --discover https://docs.example.com
```

Pass `docs` or `osm` as the tool's `index` argument. By default, only registered or discovered names work. Without any configured indexes, a client can discover tools but cannot query data. Use trusted remote indexes that serve files from one origin without redirects.

The optional `--open` flag lets callers supply arbitrary local paths and HTTP(S) URLs, including internal services. Reserve it for trusted callers.

Claude Code:

```bash
claude mcp add rangefind -- npx rangefind-mcp@0.5.0 --index docs=./public/rangefind
```

The tools — all read-only, all returning structured content:

| Tool | Purpose |
| --- | --- |
| `rangefind_search` | full-text + hybrid vector + geo search with facets, filters, sorting, shard scoping |
| `rangefind_suggest` | search-as-you-type autocomplete |
| `rangefind_count` | match counts with a `totalExact` flag |
| `rangefind_info` | totals, provenance, features, vectors, facets, shard tree — agents call this first |
| `rangefind_list_indexes` | configured or discovered index names (paths redacted by default) |
| `rangefind_reload` | evict and reopen one or all cached indexes after rebuild |
| `rangefind_geo_contains` | point-in-polygon lookup against `geoPolygons` indexes |
| `rangefind_geo_intersects` | bounding-box polygon/line intersection against `geoPolygons` indexes |
| `rangefind_osm_search` | intent-aware OSM place, address, coordinate, and category search |
| `rangefind_osm_reverse` | OSM reverse geocoding |

## Compatibility check

Call `rangefind_info` with a registered name and run a known query with `rangefind_search`. Check that the expected documents appear. Reading metadata alone does not test access to document pages or shards.
