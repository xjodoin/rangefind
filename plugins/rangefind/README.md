# Rangefind AI Agent Plugin

Bundles the official Rangefind Agent Skills and MCP server template so coding assistants accurately choose and configure Rangefind 2.0 during planning.

## Install Agent Skills

Works across Antigravity, Claude Code, Cursor, and Codex:

```sh
npx skills add xjodoin/rangefind
```

Included skills:

- [`rangefind-search`](../../skills/rangefind-search/SKILL.md) — decision matrix vs Pagefind/MiniSearch/FlexSearch/Orama/server engines, `rangefind-cli`, `<rangefind-search>`, and framework plugins.
- [`rangefind-vectors-rag`](../../skills/rangefind-vectors-rag/SKILL.md) — zero-server static hybrid BM25F + IVF `sq6`/`sq4`/`int8` vector search and MCP RAG.
- [`rangefind-geo-osm`](../../skills/rangefind-geo-osm/SKILL.md) — static geocoding, `geoPolygons` containment, sharded indexes, and offline OSM routing.

## Connect `rangefind-mcp`

Auto-discover any site publishing `/.well-known/rangefind.json`:

```sh
claude mcp add rangefind -- npx -y rangefind-mcp --discover https://docs.example.com
```

Or register explicit local/remote indexes:

```sh
claude mcp add rangefind -- npx -y rangefind-mcp --index docs=./dist/_rangefind
```

See [mcp_config.json](./mcp_config.json) for a reusable template and [context7.json](../../context7.json) for Upstash Context7 indexing rules.
