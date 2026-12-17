// Run with node --test after npm run build. Use a real index and HTTP ranges.
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";
import { extractHtml } from "../../site/html_extract.js";
import { createSearch, createNodeSearch, createWasmSearch } from "../../dist/rangefind_wasm.mjs";
import { buildExample } from "../../scripts/build_example.mjs";

test("compact text queries preserve language matching, pagination and fallback", async t => {
  const dir = mkdtempSync(join(tmpdir(), "rf-browser-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const index = join(dir, "index");
  buildExample(index, [
    { id: "a", title: "Radio France", rating: 5, category: "live", body: "La radio et les nouvelles de Paris" },
    { id: "b", title: "France", body: "The history of the country" },
    { id: "c", title: "Radio", rating: 2, category: "archive", body: "The history of broadcasting" },
    { id: "d", title: "Café de Montréal", body: "La ville et le fleuve" },
  ], {
    display: ["title"], facets: [{ name: "category" }],
    numbers: [{ name: "rating" }], docValueChunkSize: 2,
  });
  let corrupt = false;
  const requests = [];
  const server = createServer((req, res) => {
    requests.push(req.url);
    let bytes = readFileSync(join(index, req.url));
    if (corrupt && req.url.startsWith("/browser/")) bytes[0] ^= 1;
    if (req.url.startsWith("/doc-values/")) assert.ok(req.headers.range);
    if (req.headers.range) {
      const [start, end] = req.headers.range.slice(6).split("-").map(Number);
      res.writeHead(206, { "Content-Range": `bytes ${start}-${end}/${bytes.length}` });
      bytes = bytes.subarray(start, end + 1);
    }
    res.end(bytes);
  });
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  t.after(() => server.close());
  const baseUrl = `http://127.0.0.1:${server.address().port}/`;
  const small = await createSearch({ baseUrl });
  const full = await createWasmSearch({ baseUrl: pathToFileURL(index + "/").href });
  t.after(() => { small.close(); full.close(); });
  for (const params of [
    { q: "Radio France" }, { q: "cafe de montreal" },
    { q: "history", size: 1, page: 2 }, { q: "broadcasting" }
  ]) {
    const actual = await small.search(params);
    assert.equal(actual.stats.plannerLane, "browserText");
    assert.deepEqual(actual.results, (await full.search(params)).results);
    assert.ok(actual.results.length);
  }
  const filtered = { q: "radio", filters: {
    numbers: { rating: { min: 4 } }, facets: { category: ["live"] },
  } };
  assert.equal(requests.filter(u => u.startsWith("/doc-values/")).length, 0);
  const live = await small.search(filtered);
  assert.equal(live.stats.plannerLane, "browserText");
  assert.deepEqual(live.results, (await full.search(filtered)).results);
  assert.deepEqual(live.results.map(row => row.id), ["a"]);
  // The second chunk is below the numeric threshold. Read only the first
  // rating range and the corresponding facet range, with no full pack reads.
  assert.equal(requests.filter(u => u.startsWith("/doc-values/")).length, 2);
  assert.ok(!requests.some(u => u.endsWith(".wasm")));
  const before = requests.length;
  await small.search(filtered);
  assert.equal((await small.search({ q: "Radio France" })).results[0].id, "a");
  assert.equal(requests.length, before);
  assert.equal((await small.count({ q: "Radio France" })).total, 1);
  const advanced = { q: "radio", highlight: true };
  assert.deepEqual((await small.search(advanced)).results, (await full.search(advanced)).results);
  assert.equal(requests.filter(u => u.endsWith("manifest.min.json")).length, 1);
  const pending = small.search({ q: "history" });
  small.close();
  await pending;
  await assert.rejects(small.search({ q: "history" }), /closed/);
  const broken = await createSearch({ baseUrl });
  t.after(() => broken.close());
  corrupt = true;
  await assert.rejects(broken.search({ q: "radio" }), /checksum mismatch/);
  corrupt = false;
  assert.equal((await broken.search({ q: "radio" })).stats.plannerLane, "browserText");
});

function fixture(t, rows, config = {}) {
  const dir = mkdtempSync(join(tmpdir(), "rf-rank-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const index = join(dir, "index");
  buildExample(index, rows, { display: ["title"], ...config });
  return index;
}

async function compareReaders(t, index) {
  const full = await createWasmSearch({ baseUrl: pathToFileURL(index + "/").href });
  const small = await createNodeSearch({ source: index });
  t.after(() => { small.close(); full.close(); });
  return async (params, ids) => {
    const result = await small.search(params);
    assert.equal(result.stats.plannerLane, "browserText", params.q);
    assert.deepEqual(result.results.map(r => r.id), ids, JSON.stringify(params));
    const reference = await full.search({ ...params, exact: true });
    assert.deepEqual(result.results, reference.results, JSON.stringify(params));
    assert.equal(result.total, reference.total);
    return result;
  };
}

test("exact spelling breaks ties in either insertion order and preserves folded recall", async t => {
  const rows = [
    { id: "plain", title: "Guide", body: "resume" },
    { id: "accent", title: "Guide", body: "résumé" },
    { id: "single", title: "Guide", body: "résume" },
  ];
  for (const order of [rows, [...rows].reverse()]) {
    const check = await compareReaders(t, fixture(t, order));
    for (const row of rows) {
      const ids = [row.id, ...order.filter(x => x !== row).map(x => x.id)];
      const q = row.body.normalize("NFD").toUpperCase();
      await check({ q }, ids);
      await check({ q, size: 1, page: 2 }, [ids[1]]);
    }
  }
});

test("independent title, body, filename and alt-text relevance judgments", async t => {
  const rows = [
    ["gallery", '<h1>Atlas</h1><img src="/img/glacier.survey.glacier.png" alt="Blue valley" title="Ice shelf">'],
    ["body", "<h1>Forecast</h1><p>Glacier glacier glacier survey</p>"],
    ["title", "<h1>Glacier survey</h1><p>Expedition map</p>"],
    ["ignored", '<h1>Private</h1><img hidden src="/glacier.png" alt="Blue valley">'],
  ].map(([id, html]) => ({ id, ...extractHtml(html) }));
  const check = await compareReaders(t, fixture(t, rows));
  await check({ q: "glacier" }, ["title", "body", "gallery"]);
  await check({ q: "blue valley" }, ["gallery"]);
  await check({ q: "ice shelf" }, ["gallery"]);
  await check({ q: "expedition map" }, ["title"]);
});

test("filter intersections honor missing values, inclusive bounds, OR, paging and fresh copies", async t => {
  const rows = [
    { id: "a", rating: 4, tags: ["A", "B"], year: -1, ready: true },
    { id: "b", rating: 3.5, tags: ["B"], year: 0, ready: false },
    { id: "c", rating: 4.5, tags: ["C"], year: 1, ready: false },
    { id: "d", rating: 5, tags: [], year: 2 },
    { id: "e", tags: ["B"] },
  ].map(row => ({ ...row, title: "Rocket" }));
  const index = fixture(t, rows, {
    numbers: [{ name: "rating", type: "double" }, { name: "year" }],
    booleans: [{ name: "ready" }], facets: [{ name: "tags" }], docValueChunkSize: 2,
  });
  const check = await compareReaders(t, index);
  const q = "rocket", facets = { tags: ["B", "C"] }, numbers = { rating: { min: 4, max: 4.5 } };
  const first = await check({ q, filters: { numbers, facets } }, ["a", "c"]);
  first.results[0].title = "mutated";
  assert.equal((await check({ q, filters: { facets } }, ["a", "b", "c", "e"])).results[0].title, "Rocket");
  await check({ q, filters: { numbers, facets }, size: 1, page: 2 }, ["c"]);
  await check({ q, filters: { numbers, facets, booleans: { ready: false } } }, ["c"]);
  await check({ q, filters: { numbers: { year: { min: -1, max: 0 } } } }, ["a", "b"]);
  await check({ q, typo: false, filters: { numbers: { rating: { min: 6 } } } }, []);
  await check({ q }, ["a", "b", "c", "d", "e"]);
});

test("empty filtered searches preserve the full engine's typo recovery", async t => {
  const index = fixture(t, [
    { id: "excluded", title: "Wordle", rating: 1 },
    { id: "match", title: "World", rating: 5 },
  ], { numbers: [{ name: "rating" }] });
  const small = await createNodeSearch({ source: index });
  const full = await createWasmSearch({ baseUrl: pathToFileURL(index + "/").href });
  t.after(() => { small.close(); full.close(); });
  const params = { q: "Wordle", filters: { numbers: { rating: { min: 4 } } } };
  const actual = await small.search(params);
  assert.deepEqual(actual.results, (await full.search(params)).results);
  assert.notEqual(actual.stats.plannerLane, "browserText");
  const strict = await small.search({ ...params, typo: false });
  assert.equal(strict.stats.plannerLane, "browserText");
  assert.deepEqual(strict.results, []);
});
