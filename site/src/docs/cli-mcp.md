---
compatibility: 1.x and 0.x reference
title: CLI & MCP server
lede: Use the native Rust CLI for current indexes. Connect compatible older indexes to agents over MCP.
description: Run the native Rangefind CLI and check compatibility with the separate rangefind-mcp Model Context Protocol server before connecting an agent.
order: 10
---

For 1.x, use [the Rust CLI](/docs/) and `rangefind-rs search ./index '{"q":"static search"}'`. The npm package contains no CLI. The examples below target older clients. The separate `rangefind-mcp@0.3.2` depends on `rangefind ^0.3.0`. Check index compatibility with `rangefind_info` and a known query before use.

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

`rangefind-mcp` (its own package, so the core stays dependency-free)
exposes the same engine as [Model Context
Protocol](https://modelcontextprotocol.io) tools for Claude and other
MCP clients:

```bash
npm install -g rangefind-mcp        # or use npx

# open mode: tools accept any index path/URL
rangefind-mcp

# configured mode: a fixed set of named indexes
rangefind-mcp --index docs=./public/rangefind --index osm=https://cdn.example.com/rangefind/
```

Claude Code:

```bash
claude mcp add rangefind -- npx rangefind-mcp@0.3.2 --index docs=./public/rangefind
```

The tools — all read-only, all returning structured content:

| Tool | Purpose |
| --- | --- |
| `rangefind_search` | full-text + geo search with facets, filters, sorting, shard scoping |
| `rangefind_suggest` | search-as-you-type autocomplete |
| `rangefind_count` | exact match counts |
| `rangefind_info` | totals, provenance, features, shard tree — agents call this first |
| `rangefind_list_indexes` | configured index names |

## Compatibility check

On 16 December 2026, MCP 0.3.2 found the geocoding page in a locally built
1.4.0 documentation index. On the public OSM index, metadata succeeded but
a Montréal search failed while reading a document page. For that index use
[the tested 1.x client](/docs/multilingual/) instead. Metadata alone is
insufficient to verify a client.
