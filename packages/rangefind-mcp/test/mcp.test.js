// Exercise rangefind-mcp over stdio, Streamable HTTP, and InMemoryTransport
// with the repository's frozen fixtures plus unit tests for Rangefind 2.0
// fast-path params, LRU/TTL pooling, redaction, CLI flags, resources, and tools.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import test, { after, before } from "node:test";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import {
  buildSearchParams,
  compactResults,
  createEnginePool,
  createRangefindMcpServer,
  discoverIndexes,
  normalizeIndexTarget,
  parseWellKnownDiscovery,
  truncateSnippet
} from "../index.js";

const PKG_DIR = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const BIN = join(PKG_DIR, "bin.js");
let root, indexDir, shardedDir, vectorsDir;

before(async () => {
  root = await mkdtemp(join(tmpdir(), "rangefind-mcp-"));
  execFileSync("tar", [
    "-xf",
    resolve(PKG_DIR, "../../rust/regression.tar.xz"),
    "-C",
    root,
    "parity/geo/index",
    "parity/sharded/index",
    "parity/vectors/index"
  ]);
  indexDir = join(root, "parity/geo/index");
  shardedDir = join(root, "parity/sharded/index");
  vectorsDir = join(root, "parity/vectors/index");
});

after(async () => {
  if (root) await rm(root, { recursive: true, force: true });
});

async function connect(t, ...args) {
  const client = new Client({ name: "test-client", version: "0.0.0" });
  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [BIN, ...args],
    stderr: "ignore"
  });
  t.after(() => client.close());
  await client.connect(transport);
  return client;
}

async function connectInMemory(t, server) {
  const client = new Client({ name: "test-client", version: "0.0.0" });
  const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
  t.after(() => client.close());
  await server.connect(serverSide);
  await client.connect(clientSide);
  return client;
}

async function serve(t, handler) {
  const server = createServer(handler);
  await new Promise(resolveListen => server.listen(0, "127.0.0.1", resolveListen));
  t.after(() => server.close());
  return `http://127.0.0.1:${server.address().port}/`;
}

test("buildSearchParams unlocks zero-WASM fast path and respects opt-ins", () => {
  const plain = buildSearchParams({ q: "harbor", page: 1, size: 5 });
  assert.deepEqual(plain, { q: "harbor", page: 1, size: 5 });
  assert.equal("highlight" in plain, false, "must not hardcode highlight: false");
  assert.equal("typo" in plain, false, "must omit typo unless specified");

  const withOpts = buildSearchParams({
    q: "harbor",
    typo: false,
    highlight: true,
    vector: [0.1, 0.2],
    vectorField: "embedding",
    geo: { near: { lat: 45.5, lon: -73.6 } }
  });
  assert.equal(withOpts.typo, false);
  assert.equal(withOpts.highlight, true);
  assert.deepEqual(withOpts.vector, [0.1, 0.2]);
  assert.equal(withOpts.vectorField, "embedding");
  assert.equal(withOpts.geo.sort, "distance");
});

test("compactResults returns pagination metadata, projection, snippet cap, and highlights", () => {
  const longBody = "alpha ".repeat(120).trim();
  const res = compactResults(
    {
      total: 25,
      page: 2,
      size: 10,
      approximate: false,
      stats: { plannerLane: "browserText" },
      results: [{ index: 0, id: "d1", title: "Harbor", url: "/harbor/", body: longBody, score: 4.2, highlights: { body: ["<mark>harbor</mark>"] } }]
    },
    { fields: ["title", "body"], maxSnippetChars: 80, includeHighlights: true }
  );
  assert.equal(res.page, 2);
  assert.equal(res.size, 10);
  assert.equal(res.hasMore, true);
  assert.equal(res.nextPage, 3);
  assert.equal(res.stats.plannerLane, "browserText");
  assert.equal(res.results[0].score, 4.2);
  assert.equal(res.results[0].id, undefined);
  assert.equal(res.results[0].index, undefined);
  assert.ok(res.results[0].body.length <= 81);
  assert.ok(res.results[0].body.endsWith("…"));
  assert.deepEqual(res.results[0].highlights, { body: ["<mark>harbor</mark>"] });
  assert.equal(res.highlights[0].body[0], "<mark>harbor</mark>");
  assert.equal(truncateSnippet("short", 10), "short");
  assert.equal(truncateSnippet(longBody, 0), longBody);

  // Approximate tailProof page where total === size must still report hasMore: true.
  const approx = compactResults({
    total: 5,
    page: 1,
    size: 5,
    approximate: true,
    stats: { tailExhausted: false },
    results: [{}, {}, {}, {}, {}]
  });
  assert.equal(approx.hasMore, true);
  assert.equal(approx.nextPage, 2);
});

test("normalizeIndexTarget canonicalizes paths and trailing-slash URLs", () => {
  assert.equal(normalizeIndexTarget("./foo/bar"), normalizeIndexTarget("foo/bar/"));
  assert.equal(normalizeIndexTarget("https://cdn.example.com/idx"), "https://cdn.example.com/idx/");
  assert.equal(normalizeIndexTarget("https://cdn.example.com/idx/"), "https://cdn.example.com/idx/");
  assert.equal(normalizeIndexTarget("https://cdn.example.com/idx?v=1"), "https://cdn.example.com/idx/?v=1");
});

test("createEnginePool enforces canonical keys, bounded LRU, and idle TTL", async () => {
  let clock = 1000;
  const closed = [];
  const opened = [];
  const pool = createEnginePool({
    maxEngines: 2,
    idleTtlMs: 500,
    now: () => clock,
    opener: async key => {
      opened.push(key);
      return { id: key, close: () => closed.push(key) };
    }
  });

  const a1 = await pool.get("./a");
  const a2 = await pool.get("a/");
  assert.equal(a1, a2, "equivalent paths must share one cached engine");
  assert.equal(opened.length, 1);

  await pool.get("./b");
  clock = 1100;
  await pool.get("./a"); // touch a so b is LRU
  await pool.get("./c"); // evicts b
  await new Promise(r => setImmediate(r));
  assert.equal(pool.size, 2);
  assert.deepEqual(closed, [resolve("b")]);

  clock = 2000; // past idle TTL for a and c
  await pool.get("./d");
  await new Promise(r => setImmediate(r));
  assert.equal(pool.size, 1);
  assert.ok(closed.includes(resolve("a")));
  assert.ok(closed.includes(resolve("c")));
  pool.clear();
});

test("MCP server answers search, geo, suggest, count, info, reload, and resources over stdio", async t => {
  const client = await connect(t, "--index", `fixture=${indexDir}`, "--index", `vec=${vectorsDir}`);

  const { tools } = await client.listTools();
  const names = tools.map(tool => tool.name).sort();
  assert.deepEqual(names, [
    "rangefind_count",
    "rangefind_geo_contains",
    "rangefind_geo_intersects",
    "rangefind_info",
    "rangefind_list_indexes",
    "rangefind_osm_reverse",
    "rangefind_osm_search",
    "rangefind_reload",
    "rangefind_search",
    "rangefind_suggest"
  ]);
  for (const tool of tools) {
    assert.equal(tool.annotations?.idempotentHint, true, `${tool.name} should be idempotent`);
    assert.ok(tool.outputSchema, `${tool.name} should declare outputSchema`);
    if (tool.name !== "rangefind_reload") {
      assert.equal(tool.annotations?.readOnlyHint, true, `${tool.name} should be readOnly`);
    }
  }

  // Local filesystem path is redacted by default.
  const listed = await client.callTool({ name: "rangefind_list_indexes", arguments: {} });
  assert.equal(listed.structuredContent.indexes[0].name, "fixture");
  assert.equal(listed.structuredContent.indexes[0].kind, "local");
  assert.equal(listed.structuredContent.indexes[0].redacted, true);
  assert.equal(listed.structuredContent.indexes[0].target, undefined);
  assert.ok(!listed.content[0].text.includes(indexDir), "must not leak local filesystem path");
  assert.ok(!listed.content[0].text.includes("\n  "), "output must be compact JSON");

  // Full queryable schema in rangefind_info.
  const info = await client.callTool({ name: "rangefind_info", arguments: { index: "fixture" } });
  assert.equal(info.structuredContent.total, 3000);
  assert.equal(info.structuredContent.features.rangeDirectoryV2, true);
  assert.ok(info.structuredContent.facets.category);
  assert.ok(Array.isArray(info.structuredContent.numbers) && info.structuredContent.numbers.length > 0);
  assert.ok(Array.isArray(info.structuredContent.booleans));
  assert.ok(Array.isArray(info.structuredContent.sorts));
  assert.ok(Array.isArray(info.structuredContent.display));
  assert.equal(info.structuredContent.analysis.profile, "multi-v1");

  const vecInfo = await client.callTool({ name: "rangefind_info", arguments: { index: "vec" } });
  assert.equal(vecInfo.structuredContent.vectors.fields[0].name, "embedding");
  assert.equal(vecInfo.structuredContent.vectors.fields[0].dims, 16);

  // MCP Resources.
  const resources = await client.listResources();
  assert.ok(resources.resources.some(r => r.uri === "rangefind://indexes"));
  assert.ok(resources.resources.some(r => r.uri === "rangefind://indexes/fixture/manifest"));
  const indexesRes = await client.readResource({ uri: "rangefind://indexes" });
  const parsedList = JSON.parse(indexesRes.contents[0].text);
  assert.equal(parsedList.indexes[0].redacted, true);
  const manifestRes = await client.readResource({ uri: "rangefind://indexes/fixture/manifest" });
  assert.equal(JSON.parse(manifestRes.contents[0].text).total, 3000);

  // Search with pagination metadata, projection, and compact output.
  const search = await client.callTool({
    name: "rangefind_search",
    arguments: { index: "fixture", q: "harbor", size: 5, facets: ["category"], fields: ["title", "body"], maxSnippetChars: 60 }
  });
  assert.equal(search.isError ?? false, false);
  const payload = search.structuredContent;
  assert.equal(payload.page, 1);
  assert.equal(payload.size, 5);
  assert.equal(payload.hasMore, true);
  assert.equal(payload.nextPage, 2);
  assert.ok(payload.results.length === 5);
  assert.match(payload.results[0].title, /harbor/i);
  assert.equal(payload.results[0].url, undefined, "projection should omit unrequested fields");
  assert.ok(payload.facets.category.values.some(v => v.value === "science"));
  assert.ok(!search.content[0].text.includes("\n  "), "search output must be compact JSON");

  const geo = await client.callTool({
    name: "rangefind_search",
    arguments: { index: "fixture", q: "", geo: { near: { lat: 45.1, lon: -73.1 } }, size: 3 }
  });
  assert.equal(geo.structuredContent.results.length, 3);
  assert.ok(geo.structuredContent.results.every(r => typeof r.distanceMeters === "number"));

  const suggest = await client.callTool({
    name: "rangefind_suggest",
    arguments: { index: "fixture", q: "en", hydrate: true }
  });
  assert.ok(suggest.structuredContent.suggestions[0].result.title);

  // Count: plain, filtered, and empty-q geo count.
  const count = await client.callTool({
    name: "rangefind_count",
    arguments: { index: "fixture", q: "harbor" }
  });
  assert.equal(count.structuredContent.total, 447);
  assert.equal(count.structuredContent.totalExact, true);

  const filteredCount = await client.callTool({
    name: "rangefind_count",
    arguments: { index: "fixture", q: "harbor", filters: { facets: { category: ["science"] } } }
  });
  assert.ok(filteredCount.structuredContent.total > 0 && filteredCount.structuredContent.total < 447);

  const geoOnlyCount = await client.callTool({
    name: "rangefind_count",
    arguments: { index: "fixture", geo: { near: { lat: 45.1, lon: -73.1, radiusMeters: 50_000 } } }
  });
  assert.equal(geoOnlyCount.isError ?? false, false);
  assert.ok(typeof geoOnlyCount.structuredContent.total === "number");

  // Reload tool.
  const reloaded = await client.callTool({ name: "rangefind_reload", arguments: { index: "fixture" } });
  assert.deepEqual(reloaded.structuredContent.reloaded, ["fixture"]);
  assert.equal(reloaded.structuredContent.details[0].total, 3000);

  // Configured mode: unknown names come back as actionable tool errors.
  const unknown = await client.callTool({
    name: "rangefind_search",
    arguments: { index: "nope", q: "x" }
  });
  assert.equal(unknown.isError, true);
  assert.match(unknown.content[0].text, /Configured indexes: fixture/);
});

test("geo polygon and OSM tools forward parameters and shape responses", async t => {
  const calls = [];
  const fakeEngine = {
    manifest: { total: 1, geoPolygons: { feature_count: 1, layers: ["parks"], bbox: [-74, 45, -73, 46] } },
    geoContains: async params => {
      calls.push(["geoContains", params]);
      return { matches: [{ id: "p1", name: "Park" }], total: 1, stats: { leavesVisited: 1 } };
    },
    geoIntersects: async params => {
      calls.push(["geoIntersects", params]);
      return { features: [{ id: "p1" }], truncated: false, total: 1, stats: { leavesVisited: 1 } };
    },
    osm: {
      search: async params => {
        calls.push(["osm.search", params]);
        return { total: 1, page: 1, size: 5, approximate: false, resolvedQuery: "cafe", results: [{ id: "n1", name: "Cafe", body: "x".repeat(50) }] };
      },
      reverseGeocode: async params => {
        calls.push(["osm.reverseGeocode", params]);
        return { total: 1, page: 1, size: 3, approximate: false, resolvedQuery: "45.5,-73.6", results: [{ id: "a1", label: "10 Rue Main" }] };
      }
    },
    close: () => {}
  };
  const pool = createEnginePool({ opener: async () => fakeEngine });
  const server = createRangefindMcpServer({ indexes: { map: "/secret/path" }, enginePool: pool });
  const client = await connectInMemory(t, server);

  const contains = await client.callTool({
    name: "rangefind_geo_contains",
    arguments: { index: "map", lat: 45.5, lon: -73.6, layers: ["parks"], includeGeometry: true }
  });
  assert.equal(contains.structuredContent.total, 1);
  assert.equal(calls[0][0], "geoContains");
  assert.deepEqual(calls[0][1].layers, ["parks"]);

  const intersects = await client.callTool({
    name: "rangefind_geo_intersects",
    arguments: { index: "map", bbox: [-74, 45, -73, 46], toleranceDegrees: 0.01 }
  });
  assert.equal(intersects.structuredContent.truncated, false);
  assert.equal(calls[1][0], "geoIntersects");

  const osmSearch = await client.callTool({
    name: "rangefind_osm_search",
    arguments: { index: "map", q: "cafe", near: { lat: 45.5, lon: -73.6 }, size: 5, maxSnippetChars: 20 }
  });
  assert.equal(osmSearch.structuredContent.resolvedQuery, "cafe");
  assert.ok(osmSearch.structuredContent.results[0].body.endsWith("…"));
  assert.equal(calls[2][0], "osm.search");

  const osmRev = await client.callTool({
    name: "rangefind_osm_reverse",
    arguments: { index: "map", lat: 45.5, lon: -73.6, size: 3, resultTypes: ["address"] }
  });
  assert.equal(osmRev.structuredContent.results[0].label, "10 Rue Main");
  assert.equal(calls[3][0], "osm.reverseGeocode");
});

test("shard names scope search, and approximate totals stay marked", async t => {
  const client = await connect(t, "--index", `world=${shardedDir}`);
  const args = { index: "world", q: "harbor" };
  const search = await client.callTool({
    name: "rangefind_search", arguments: { ...args, shards: ["quebec"] }
  });
  assert.ok(search.structuredContent.results.length);
  assert.ok(search.structuredContent.results.every(row => row.shard === "quebec"));
  const count = await client.callTool({ name: "rangefind_count", arguments: args });
  assert.equal(count.structuredContent.totalExact, false);
  assert.equal(count.structuredContent.approximate, true);
});

test("all index tools reject arbitrary paths and URLs before I/O by default", async t => {
  let requests = 0;
  const url = await serve(t, (req, res) => {
    requests++;
    res.writeHead(404).end();
  });
  for (const args of [[], ["--index", `fixture=${indexDir}`]]) {
    const client = await connect(t, ...args);
    for (const tool of ["info", "search", "suggest", "count"]) {
      for (const index of [url, indexDir]) {
        const result = await client.callTool({
          name: `rangefind_${tool}`, arguments: { index, q: "harbor" }
        });
        assert.equal(result.isError, true);
        assert.match(result.content[0].text, args.length ? /Configured indexes: fixture/ : /No indexes configured/);
      }
    }
  }
  assert.equal(requests, 0);
});

test("explicit --open accepts paths and URLs, and named HTTP indexes reject redirects", async t => {
  const manifest = JSON.parse(await readFile(join(indexDir, "manifest.min.json"), "utf8"));
  manifest.meta = { source: "fixture", license: "MIT" };
  const requests = [];
  const url = await serve(t, (req, res) => {
    requests.push(req.url);
    if (req.url.startsWith("/redirect/")) {
      res.writeHead(302, { location: "/unexpected" }).end();
    } else {
      res.end(JSON.stringify(manifest));
    }
  });
  const named = await connect(t, "--index", `docs=${url}`, "--index", `redirect=${url}redirect/`);
  const info = (client, index) => client.callTool({ name: "rangefind_info", arguments: { index } });
  assert.equal((await info(named, "docs")).structuredContent.meta.license, "MIT");
  assert.equal((await info(named, "redirect")).isError, true);
  assert.ok(requests.some(path => path.startsWith("/redirect/")));
  assert.ok(!requests.includes("/unexpected"));

  const open = await connect(t, "--open");
  for (const target of [indexDir, url]) {
    assert.equal((await info(open, target)).structuredContent.total, 3000);
  }
});

test("CLI validates missing --index value and supports --version", () => {
  assert.throws(
    () => execFileSync(process.execPath, [BIN, "--index"], { stdio: "pipe" }),
    err => err.status === 2 && /--index requires a value/.test(String(err.stderr))
  );
  const out = execFileSync(process.execPath, [BIN, "--version"], { encoding: "utf8" }).trim();
  assert.match(out, /^\d+\.\d+\.\d+/);
});

test("CLI --transport http serves Streamable HTTP and /healthz", async t => {
  const child = spawn(
    process.execPath,
    [BIN, "--index", `fixture=${indexDir}`, "--transport", "http", "--port", "0"],
    { stdio: ["ignore", "ignore", "pipe"] }
  );
  t.after(() => child.kill("SIGTERM"));

  const readyUrl = await new Promise((resolveUrl, reject) => {
    let stderr = "";
    const timer = setTimeout(() => reject(new Error(`HTTP server timed out: ${stderr}`)), 10_000);
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", chunk => {
      stderr += chunk;
      const match = stderr.match(/http:\/\/127\.0\.0\.1:\d+\/mcp/);
      if (match) {
        clearTimeout(timer);
        resolveUrl(match[0]);
      }
    });
    child.once("exit", code => {
      clearTimeout(timer);
      reject(new Error(`HTTP server exited early (${code}): ${stderr}`));
    });
  });

  const health = await fetch(new URL("/healthz", readyUrl));
  assert.equal(health.status, 200);
  assert.equal((await health.json()).ok, true);

  const client = new Client({ name: "http-test", version: "0.0.0" });
  const transport = new StreamableHTTPClientTransport(new URL(readyUrl));
  t.after(() => client.close());
  await client.connect(transport);
  const info = await client.callTool({ name: "rangefind_info", arguments: { index: "fixture" } });
  assert.equal(info.structuredContent.total, 3000);
});

test("the programmatic API requires explicit opt-in even with no options", async t => {
  assert.throws(() => createRangefindMcpServer({ indexes: { docs: "" } }), /non-empty/);
  const redactedServer = createRangefindMcpServer({ indexes: { docs: indexDir }, exposePaths: true });
  const redactedClient = await connectInMemory(t, redactedServer);
  const exposed = await redactedClient.callTool({ name: "rangefind_list_indexes", arguments: {} });
  assert.equal(exposed.structuredContent.indexes[0].target, indexDir);

  for (const options of [undefined, { open: true }]) {
    const server = createRangefindMcpServer(options);
    const client = await connectInMemory(t, server);
    const result = await client.callTool({ name: "rangefind_info", arguments: { index: indexDir } });
    if (options) assert.equal(result.structuredContent.total, 3000);
    else assert.match(result.content[0].text, /No indexes configured/);
  }
});

test("parseWellKnownDiscovery handles object, array, and OSM forms and rejects cross-origin", () => {
  const obj = parseWellKnownDiscovery(
    { indexes: { docs: "/_rangefind/", vectors: { url: "/_vec" } } },
    "https://docs.example.com/.well-known/rangefind.json"
  );
  assert.equal(obj.get("docs"), "https://docs.example.com/_rangefind/");
  assert.equal(obj.get("vectors"), "https://docs.example.com/_vec/");

  const arr = parseWellKnownDiscovery(
    { indexes: [{ name: "site", url: "/search" }] },
    "https://docs.example.com/.well-known/rangefind.json"
  );
  assert.equal(arr.get("site"), "https://docs.example.com/search/");

  const osm = parseWellKnownDiscovery(
    { places: "/places/" },
    "https://osm.example.com/.well-known/rangefind.json"
  );
  assert.equal(osm.get("places"), "https://osm.example.com/places/");

  assert.throws(
    () => parseWellKnownDiscovery(
      { indexes: { evil: "https://attacker.example.net/idx/" } },
      "https://docs.example.com/.well-known/rangefind.json"
    ),
    /cross-origin/i
  );
});

test("discoverIndexes fetches /.well-known/rangefind.json and rejects redirects", async t => {
  const baseUrl = await serve(t, (req, res) => {
    if (req.url === "/.well-known/rangefind.json") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ indexes: { docs: "/idx/" } }));
      return;
    }
    if (req.url === "/redir.json") {
      res.writeHead(302, { Location: "/.well-known/rangefind.json" });
      res.end();
      return;
    }
    res.writeHead(404).end();
  });

  const found = await discoverIndexes(baseUrl);
  assert.equal(found.get("docs"), `${baseUrl}idx/`);
  await assert.rejects(() => discoverIndexes(`${baseUrl}redir.json`));
});

test("stdio CLI supports --discover against /.well-known/rangefind.json", async t => {
  const mime = { ".json": "application/json", ".bin": "application/octet-stream" };
  const baseUrl = await serve(t, async (req, res) => {
    if (req.url === "/.well-known/rangefind.json") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ indexes: { discovered: "/idx/" } }));
      return;
    }
    if (req.url?.startsWith("/idx/")) {
      const rel = decodeURIComponent(req.url.slice("/idx/".length));
      const fullPath = resolve(indexDir, rel);
      if (!fullPath.startsWith(indexDir)) {
        res.writeHead(403).end();
        return;
      }
      try {
        const buf = await readFile(fullPath);
        const range = req.headers.range;
        if (range) {
          const m = range.match(/bytes=(\d+)-(\d*)/);
          const start = Number(m[1]);
          const end = m[2] ? Math.min(Number(m[2]), buf.length - 1) : buf.length - 1;
          res.writeHead(206, {
            "Content-Type": "application/octet-stream",
            "Accept-Ranges": "bytes",
            "Content-Range": `bytes ${start}-${end}/${buf.length}`,
            "Content-Length": end - start + 1
          });
          res.end(buf.subarray(start, end + 1));
          return;
        }
        const ext = rel.slice(rel.lastIndexOf("."));
        res.writeHead(200, {
          "Content-Type": mime[ext] || "application/octet-stream",
          "Accept-Ranges": "bytes",
          "Content-Length": buf.length
        });
        res.end(buf);
        return;
      } catch {
        res.writeHead(404).end();
        return;
      }
    }
    res.writeHead(404).end();
  });

  const client = await connect(t, "--discover", baseUrl);
  const listed = await client.callTool({ name: "rangefind_list_indexes", arguments: {} });
  assert.deepEqual(listed.structuredContent.indexes.map(x => x.name), ["discovered"]);
  const info = await client.callTool({ name: "rangefind_info", arguments: { index: "discovered" } });
  assert.equal(info.structuredContent.total, 3000);
  const hits = await client.callTool({ name: "rangefind_search", arguments: { index: "discovered", q: "cafe", size: 3 } });
  assert.ok(hits.structuredContent.total > 0);
});
