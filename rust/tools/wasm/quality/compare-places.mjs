// Toggle only the optional geographic detail indexes, keeping both the Rust
// binary and the regional snapshot identical. All search work runs in Rust.
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { createSearch } from "../../../../dist/rangefind_wasm.mjs";

const rawArgs = process.argv.slice(2);
const allowRankingDiff = rawArgs.includes("--allow-ranking-diff");
const [baseUrl, localityHintsUrl, ...only] = rawArgs.filter(arg => arg !== "--allow-ranking-diff");
const pairs = Number(process.env.PAIRS || 2);
if (!baseUrl || !localityHintsUrl || !Number.isInteger(pairs) || pairs < 1) {
  throw new Error("Provide index and hints URLs and a positive integer PAIRS.");
}
const cases = JSON.parse(await readFile(new URL("./places.json", import.meta.url)));
for (const id of only) if (!cases.some(item => item.id === id)) throw new Error("Unknown case " + id);

async function measure(item, enabled, pair) {
  let metrics;
  const engine = await createSearch({
    baseUrl, localityHintsUrl, preview: true, geoAccessIndex: enabled,
    async fetch(url, init) {
      const sample = metrics;
      const response = await fetch(url, init);
      if (sample) {
        sample.requests++;
        const bytes = response.headers.get("content-length");
        if (bytes === null) sample.unknownLengths++;
        else sample.bytes += Number(bytes);
        const group = String(url).match(/\/geo\/(access|service|amenity)\./)?.[1];
        if (group) sample.groups.push(group);
        if (!response.ok) sample.errors.push(response.status);
      }
      return response;
    }
  });
  try {
    const results = [];
    for (const cache of ["cold", "warm"]) {
      metrics = { id: item.id, pair, enabled, cache, requests: 0, bytes: 0, unknownLengths: 0, groups: [], errors: [] };
      const start = performance.now();
      const value = await item.method.split(".").reduce((obj, name) => obj[name], engine)(item.params);
      metrics.ms = performance.now() - start;
      metrics.hits = (value.results || value.suggestions || []).length;
      console.log(JSON.stringify(metrics));
      assert.deepEqual(metrics.errors, [], item.id + " failed request");
      const { stats, ...result } = value;
      results.push(result);
    }
    return results;
  } finally {
    engine.close();
  }
}

for (const item of cases) {
  if (only.length && !only.includes(item.id)) continue;
  for (let pair = 0; pair < pairs; pair++) {
    const paths = [];
    for (const enabled of pair % 2 ? [true, false] : [false, true]) {
      paths.push(await measure(item, enabled, pair));
    }
    if (!allowRankingDiff) {
      assert.deepEqual(paths[0], paths[1], item.id + " changed the public response");
    } else if (JSON.stringify(paths[0]) !== JSON.stringify(paths[1])) {
      console.log(JSON.stringify({ id: item.id, pair, rankingDiff: true }));
    }
    assert.deepEqual(paths[0][0], paths[0][1], item.id + " changed on repeat");
  }
}
