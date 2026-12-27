#!/usr/bin/env node

// CLI entry:
//   rangefind-mcp [--index name=path-or-url]... [--discover https://site.example.com]... [--open]
//                 [--transport stdio|http] [--host 127.0.0.1] [--port 3000] [--path /mcp]
//                 [--cache-budget-mb 256] [--timeout-ms 30000] [--max-engines 16]
//                 [--idle-ttl-ms 900000] [--expose-paths] [--version]
// Speaks MCP over stdio (default) or Streamable HTTP; all logging goes to stderr.

import { createServer } from "node:http";
import { createRequire } from "node:module";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { createEnginePool, createRangefindMcpServer, discoverIndexes } from "./index.js";

const { version } = createRequire(import.meta.url)("./package.json");

function usage() {
  console.error(`rangefind-mcp ${version} — MCP server over rangefind static search indexes

Usage:
  rangefind-mcp --index docs=./public/rangefind
  rangefind-mcp --discover https://docs.example.com
  rangefind-mcp --index osm=https://cdn.example.com/rangefind/ --transport http --port 3000

Options:
  --index name=path-or-url   Register a named index (repeatable). Restricts
                             tools to the named set unless --open is given.
  --discover url             Auto-discover named indexes from a site's
                             /.well-known/rangefind.json (repeatable; same-origin).
                             Explicit --index entries win on name collisions.
  --open                     Allow arbitrary local paths and HTTP(S) URLs.
                             Only use with trusted callers.
  --expose-paths             Show local filesystem paths in rangefind_list_indexes
                             and rangefind://indexes (redacted by default).
  --transport stdio|http     MCP transport (default: stdio).
  --host host                HTTP bind address (default: 127.0.0.1).
  --port port                HTTP listen port (default: 3000).
  --path path                HTTP MCP endpoint path (default: /mcp).
  --cache-budget-mb mb       Per-engine decoded cache budget in MiB (0 = unbounded).
  --timeout-ms ms            Remote HTTP fetch timeout in ms (default: 30000; 0 disables).
  --max-engines n            Maximum cached engines in LRU pool (default: 16).
  --idle-ttl-ms ms           Idle engine eviction TTL in ms (default: 900000; 0 disables).
  --version, -v              Print version and exit.
  --help, -h                 Show this help.

Tools: rangefind_search, rangefind_suggest, rangefind_count, rangefind_info,
rangefind_reload, rangefind_geo_contains, rangefind_geo_intersects,
rangefind_osm_search, rangefind_osm_reverse, and rangefind_list_indexes.
Resources: rangefind://indexes, rangefind://indexes/{name}/manifest.`);
}

function failCli(message) {
  console.error(`rangefind-mcp: ${message}`);
  process.exit(2);
}

function parseArgs(argv) {
  const opts = {
    indexes: new Map(),
    discover: [],
    open: false,
    exposePaths: false,
    transport: "stdio",
    host: "127.0.0.1",
    port: 3000,
    path: "/mcp",
    cacheBudgetBytes: undefined,
    timeoutMs: 30_000,
    maxEngines: 16,
    idleTtlMs: 15 * 60 * 1000
  };

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    const readValue = flag => {
      if (arg.startsWith(`${flag}=`)) return arg.slice(flag.length + 1);
      if (arg !== flag) return null;
      if (i + 1 >= argv.length) failCli(`${flag} requires a value`);
      return argv[++i];
    };

    if (arg === "--help" || arg === "-h") {
      usage();
      process.exit(0);
    }
    if (arg === "--version" || arg === "-v") {
      console.log(version);
      process.exit(0);
    }
    if (arg === "--open") {
      opts.open = true;
      continue;
    }
    if (arg === "--expose-paths") {
      opts.exposePaths = true;
      continue;
    }

    const indexVal = readValue("--index");
    if (indexVal !== null) {
      const eq = indexVal.indexOf("=");
      if (eq <= 0 || !indexVal.slice(0, eq).trim() || !indexVal.slice(eq + 1).trim()) {
        failCli(`--index expects name=path-or-url, got "${indexVal}"`);
      }
      opts.indexes.set(indexVal.slice(0, eq).trim(), indexVal.slice(eq + 1).trim());
      continue;
    }

    const discoverVal = readValue("--discover");
    if (discoverVal !== null) {
      if (!discoverVal.trim()) failCli("--discover requires a URL");
      opts.discover.push(discoverVal.trim());
      continue;
    }

    const transportVal = readValue("--transport");
    if (transportVal !== null) {
      if (transportVal !== "stdio" && transportVal !== "http") {
        failCli(`--transport expects "stdio" or "http", got "${transportVal}"`);
      }
      opts.transport = transportVal;
      continue;
    }

    const hostVal = readValue("--host");
    if (hostVal !== null) {
      if (!hostVal.trim()) failCli("--host requires a non-empty value");
      opts.host = hostVal.trim();
      continue;
    }

    const portVal = readValue("--port");
    if (portVal !== null) {
      const port = Number(portVal);
      if (!Number.isInteger(port) || port < 0 || port > 65535) {
        failCli(`--port expects an integer in 0..65535, got "${portVal}"`);
      }
      opts.port = port;
      continue;
    }

    const pathVal = readValue("--path");
    if (pathVal !== null) {
      opts.path = pathVal.startsWith("/") ? pathVal : `/${pathVal}`;
      continue;
    }

    const cacheVal = readValue("--cache-budget-mb");
    if (cacheVal !== null) {
      const mb = Number(cacheVal);
      if (!Number.isFinite(mb) || mb < 0) {
        failCli(`--cache-budget-mb expects a non-negative number, got "${cacheVal}"`);
      }
      opts.cacheBudgetBytes = Math.round(mb * 1024 * 1024);
      continue;
    }

    const timeoutVal = readValue("--timeout-ms");
    if (timeoutVal !== null) {
      const ms = Number(timeoutVal);
      if (!Number.isFinite(ms) || ms < 0) {
        failCli(`--timeout-ms expects a non-negative number, got "${timeoutVal}"`);
      }
      opts.timeoutMs = Math.round(ms);
      continue;
    }

    const maxEnginesVal = readValue("--max-engines");
    if (maxEnginesVal !== null) {
      const n = Number(maxEnginesVal);
      if (!Number.isInteger(n) || n < 1) {
        failCli(`--max-engines expects a positive integer, got "${maxEnginesVal}"`);
      }
      opts.maxEngines = n;
      continue;
    }

    const idleTtlVal = readValue("--idle-ttl-ms");
    if (idleTtlVal !== null) {
      const ms = Number(idleTtlVal);
      if (!Number.isFinite(ms) || ms < 0) {
        failCli(`--idle-ttl-ms expects a non-negative number, got "${idleTtlVal}"`);
      }
      opts.idleTtlMs = Math.round(ms);
      continue;
    }

    failCli(`unknown option "${arg}"`);
  }
  return opts;
}

const opts = parseArgs(process.argv.slice(2));
if (opts.discover.length) {
  for (const url of opts.discover) {
    let found;
    try {
      found = await discoverIndexes(url, { timeoutMs: opts.timeoutMs });
    } catch (error) {
      failCli(`failed to discover indexes from "${url}": ${error.message}`);
    }
    for (const [name, target] of found) {
      if (!opts.indexes.has(name)) {
        opts.indexes.set(name, target);
      }
    }
  }
}
const configured = opts.indexes.size ? `indexes: ${[...opts.indexes.keys()].join(", ")}` : "no indexes configured, use --index or --discover";
const mode = opts.open ? "open mode" : configured;

if (opts.transport === "stdio") {
  const server = createRangefindMcpServer({
    indexes: opts.indexes,
    open: opts.open,
    exposePaths: opts.exposePaths,
    cacheBudgetBytes: opts.cacheBudgetBytes,
    timeoutMs: opts.timeoutMs,
    maxEngines: opts.maxEngines,
    idleTtlMs: opts.idleTtlMs,
    version
  });
  await server.connect(new StdioServerTransport());
  console.error(`rangefind-mcp ${version} ready on stdio (${mode})`);
} else {
  const enginePool = createEnginePool({
    maxEngines: opts.maxEngines,
    idleTtlMs: opts.idleTtlMs,
    cacheBudgetBytes: opts.cacheBudgetBytes,
    timeoutMs: opts.timeoutMs
  });

  const httpServer = createServer(async (req, res) => {
    const reqUrl = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
    if (reqUrl.pathname === "/healthz" && req.method === "GET") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, version, cachedEngines: enginePool.size }));
      return;
    }
    if (reqUrl.pathname !== opts.path) {
      res.writeHead(404, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "Not found" }));
      return;
    }
    if (req.method !== "POST") {
      res.writeHead(405, { "Content-Type": "application/json", Allow: "POST" });
      res.end(JSON.stringify({
        jsonrpc: "2.0",
        error: { code: -32000, message: "Method not allowed." },
        id: null
      }));
      return;
    }

    const server = createRangefindMcpServer({
      indexes: opts.indexes,
      open: opts.open,
      exposePaths: opts.exposePaths,
      enginePool,
      version
    });
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined });
    res.on("close", () => {
      transport.close().catch(() => {});
      server.close().catch(() => {});
    });
    try {
      await server.connect(transport);
      await transport.handleRequest(req, res);
    } catch (error) {
      console.error("rangefind-mcp HTTP error:", error);
      if (!res.headersSent) {
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({
          jsonrpc: "2.0",
          error: { code: -32603, message: "Internal server error" },
          id: null
        }));
      }
    }
  });

  const shutdown = () => {
    httpServer.close(() => {
      enginePool.clear();
      process.exit(0);
    });
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);

  await new Promise((resolve, reject) => {
    httpServer.once("error", reject);
    httpServer.listen(opts.port, opts.host, resolve);
  });
  const addr = httpServer.address();
  console.error(
    `rangefind-mcp ${version} ready on http://${opts.host}:${addr.port}${opts.path} (${mode})`
  );
}
