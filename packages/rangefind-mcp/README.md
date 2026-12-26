# rangefind-mcp

An [MCP](https://modelcontextprotocol.io) server over
[rangefind](https://github.com/xjodoin/rangefind) static search indexes.
Version 0.4.0 uses Rangefind 1.7.1 or a compatible 1.x release. It reads
local and remote indexes, including generational and sharded indexes.
The WebAssembly engine caches data in memory.

## Run

Register each trusted index by name. A client passes the name (for example,
`docs`) as the tool's `index` argument.

```bash
npx rangefind-mcp --index docs=./public/rangefind --index osm=https://cdn.example.com/rangefind/
```

**Upgrading from 0.3.x** — Starting without arguments still allows tool
discovery, but queries fail until you register an index. Remote indexes
must serve their files from the configured origin without redirects.
Use the final URL and a host you trust.

Only use `--open` (or `open: true` in JavaScript) with trusted callers.
It grants access to arbitrary index paths and HTTP(S) destinations reachable
by the server, including local files and internal services, even when you
also supply named indexes.

Claude Code:

```bash
claude mcp add rangefind -- npx rangefind-mcp --index docs=./public/rangefind
```

Claude Desktop (`claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "rangefind": {
      "command": "npx",
      "args": ["rangefind-mcp", "--index", "docs=/path/to/rangefind"]
    }
  }
}
```

## Tools

| Tool | Purpose |
| --- | --- |
| `rangefind_search` | BM25F full-text search with typo correction, facets, filters, sorting, geo (radius / bounding box / nearest-first / distance boost), shard scoping, pagination |
| `rangefind_suggest` | search-as-you-type autocomplete; `hydrate: true` also returns each suggestion's resolved document, so a completion often answers the question without a follow-up `rangefind_search` |
| `rangefind_count` | match counts with `totalExact` and `approximate` flags without fetching results |
| `rangefind_info` | index metadata: totals, build time, provenance/license, features, shard list with groups and coverage bboxes |
| `rangefind_list_indexes` | the configured index names (configured mode only) |

All tools are read-only and return structured content. Errors are
actionable tool results (unknown index → the available names; unknown shard
→ the available shards/groups), not protocol failures.

## Programmatic use

```js
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { createRangefindMcpServer } from "rangefind-mcp";

const server = createRangefindMcpServer({
  indexes: { docs: "./public/rangefind" },
  open: false
});
await server.connect(new StdioServerTransport());
```

## Why this is interesting for agents

A rangefind index is a self-describing corpus: `rangefind_info` exposes
what it contains (including data provenance and, for sharded planet-scale
indexes, the geographic shard tree), and every query — text, geo, faceted —
runs against static files with no keys, no rate limits, and no per-query
cost. Offline corpora work too: point `--index` at a downloaded directory.

## Author

[**Xavier Jodoin**](https://xavierjodoin.com/), a software architect and AI consultant in Montréal, Québec, created and maintains Rangefind.

[How I built Rangefind and a bilingual search demo](https://xavierjodoin.com/projects/rangefind/) · [Engineering articles](https://xavierjodoin.com/blog/) · [AI consulting](https://xavierjodoin.com/services/ai-consulting/)
