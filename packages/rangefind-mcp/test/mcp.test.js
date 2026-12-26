// Exercise the installed npm runtime over stdio with the repository's
// frozen geographic and sharded fixtures (the 1.x npm API has no builder).
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import test, { after, before } from "node:test";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { createRangefindMcpServer } from "../index.js";

const PKG_DIR = resolve(dirname(fileURLToPath(import.meta.url)), "..");
let root, indexDir, shardedDir;

before(async () => {
  root = await mkdtemp(join(tmpdir(), "rangefind-mcp-"));
  execFileSync("tar", ["-xf", resolve(PKG_DIR, "../../rust/regression.tar.xz"),
    "-C", root, "parity/geo/index", "parity/sharded/index"]);
  indexDir = join(root, "parity/geo/index");
  shardedDir = join(root, "parity/sharded/index");
});

after(async () => {
  if (root) await rm(root, { recursive: true, force: true });
});

async function connect(t, ...args) {
  const client = new Client({ name: "test-client", version: "0.0.0" });
  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [join(PKG_DIR, "bin.js"), ...args],
    stderr: "ignore"
  });
  t.after(() => client.close());
  await client.connect(transport);
  return client;
}

test("MCP server answers search, geo, suggest, count, and info over stdio", async t => {
  const client = await connect(t, "--index", `fixture=${indexDir}`);

  const { tools } = await client.listTools();
  const names = tools.map(tool => tool.name).sort();
  assert.deepEqual(names, [
    "rangefind_count",
    "rangefind_info",
    "rangefind_list_indexes",
    "rangefind_search",
    "rangefind_suggest"
  ]);
  assert.ok(tools.every(tool => tool.annotations?.readOnlyHint === true));

  const listed = await client.callTool({ name: "rangefind_list_indexes", arguments: {} });
  assert.equal(listed.structuredContent.indexes[0].name, "fixture");

  const info = await client.callTool({ name: "rangefind_info", arguments: { index: "fixture" } });
  assert.equal(info.structuredContent.total, 3000);
  assert.equal(info.structuredContent.features.rangeDirectoryV2, true);

  const search = await client.callTool({
    name: "rangefind_search",
    arguments: { index: "fixture", q: "harbor", size: 5, facets: ["category"] }
  });
  assert.equal(search.isError ?? false, false);
  const payload = search.structuredContent;
  assert.ok(payload.results.length > 0);
  assert.match(payload.results[0].title, /harbor/i);
  assert.ok(payload.facets.category.values.some(v => v.value === "science"));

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

  const count = await client.callTool({
    name: "rangefind_count",
    arguments: { index: "fixture", q: "harbor" }
  });
  assert.equal(count.structuredContent.total, 447);
  assert.equal(count.structuredContent.totalExact, true);

  // Configured mode: unknown names come back as actionable tool errors, not
  // protocol failures.
  const unknown = await client.callTool({
    name: "rangefind_search",
    arguments: { index: "nope", q: "x" }
  });
  assert.equal(unknown.isError, true);
  assert.match(unknown.content[0].text, /Configured indexes: fixture/);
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

async function serve(t, handler) {
  const server = createServer(handler);
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  t.after(() => server.close());
  return `http://127.0.0.1:${server.address().port}/`;
}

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

test("the programmatic API requires explicit opt-in even with no options", async t => {
  assert.throws(() => createRangefindMcpServer({ indexes: { docs: "" } }), /non-empty/);
  for (const options of [undefined, { open: true }]) {
    const server = createRangefindMcpServer(options);
    const client = new Client({ name: "test-client", version: "0.0.0" });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    t.after(() => client.close());
    await server.connect(serverSide);
    await client.connect(clientSide);
    const result = await client.callTool({ name: "rangefind_info", arguments: { index: indexDir } });
    if (options) assert.equal(result.structuredContent.total, 3000);
    else assert.match(result.content[0].text, /No indexes configured/);
  }
});
