// Test client only. Query planning, ranking and decoding run in Rust.
import { readFile } from "node:fs/promises";
import { createSearch } from "../../../../dist/rangefind_wasm.mjs";
import { evaluateExpectations } from "./evaluate.mjs";

const [baseUrl, localityHintsUrl, ...only] = process.argv.slice(2);
if (!baseUrl || !localityHintsUrl) throw new Error("Provide the index and locality-hints base URLs.");
const cases = JSON.parse(await readFile(new URL("./cases.json", import.meta.url)));
for (const id of only) if (!cases.some(item => item.id === id)) throw new Error("Unknown case " + id);

async function query(engine, item) {
  const { method, params } = item;
  if (method === "journey") {
    const { suggestions } = await engine.osm.suggest(params);
    const selection = suggestions.find(s => s.text === "Berlin");
    if (!selection) throw new Error("Missing Berlin suggestion");
    return engine.osm.search({ q: selection.text, size: 18, shards: selection.shards?.length ? selection.shards : params.shards });
  }
  const response = await method.split(".").reduce((obj, key) => obj[key], engine)(params);
  if (item.expect.geometryCoverageMin || item.expect.detailCoverageMin) await engine.osm.hydrateDetails(response.results);
  return response;
}

let failed = 0;
for (const item of cases) {
  if (only.length && !only.includes(item.id)) continue;
  let calls = 0;
  const engine = await createSearch({
    baseUrl, localityHintsUrl, preview: true,
    fetch(...args) { calls++; return fetch(...args); }
  });
  try {
    for (const cache of ["cold", "warm"]) {
      calls = 0;
      const start = performance.now();
      const result = await query(engine, item);
      const ms = Math.round(performance.now() - start);
      const { checks, passed } = evaluateExpectations(result, item.expect);
      const failures = checks.filter(check => !check.pass).map(check => check.name);
      console.log(JSON.stringify({ id: item.id, cache, ms, calls, failures }));
      if (!passed) failed++;
    }
  } catch (error) {
    console.error(item.id, error.message);
    failed++;
  } finally {
    engine.close();
  }
}
if (failed) process.exitCode = 1;
