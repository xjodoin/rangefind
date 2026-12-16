// Run with node --test after npm run build. Use a real index and HTTP ranges.
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { createSearch, createNodeSearch } from "../../dist/rangefind_wasm.mjs";
import { buildExample } from "../../scripts/build_example.mjs";

test("compact text queries preserve language matching, pagination and fallback", async t => {
  const dir = mkdtempSync(join(tmpdir(), "rf-browser-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const index = join(dir, "index");
  buildExample(index, [
    { id: "a", title: "Radio France", body: "La radio et les nouvelles de Paris" },
    { id: "b", title: "France", body: "The history of the country" },
    { id: "c", title: "Radio", body: "The history of broadcasting" },
    { id: "d", title: "Café de Montréal", body: "La ville et le fleuve" },
  ], { display: ["title"] });
  let corrupt = false;
  const requests = [];
  const server = createServer((req, res) => {
    requests.push(req.url);
    let bytes = readFileSync(join(index, req.url));
    if (corrupt && req.url.startsWith("/browser/")) bytes[0] ^= 1;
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
  const full = await createNodeSearch({ source: index });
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
  const before = requests.length;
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
