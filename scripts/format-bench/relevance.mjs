// Local, source-labelled Wasm replay. No original queries or source IDs in logs.
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { createHash } from "node:crypto";
import { createSearch } from "../../rust/rangefind/js/rangefind_wasm.mjs";

const [file, dir] = process.argv.slice(2);
const cases = JSON.parse(readFileSync(file));
const engine = await createSearch({
  baseUrl: pathToFileURL(resolve(dir) + "/").href,
  wasm: readFileSync(process.env.WASM),
  cacheBudgetBytes: 64 * 1024 * 1024,
});
try {
  for (const [i, test] of cases.entries()) {
    const params = { ...test.params };
    if (process.env.RANK === "1" && test.method === "osm.search") params.placeRanking = true;
    const start = performance.now();
    const result = await test.method.split(".").reduce((api, key) => api[key], engine)(params);
    const us = (performance.now() - start) * 1000;
    const ids = result.results.map(row => row.id);
    const rank = ids.indexOf(test.expected) + 1;
    const digest = createHash("sha256").update(JSON.stringify(ids)).digest("hex");
    console.log(JSON.stringify({ i, kind: test.kind, hits: ids.length, rank, digest, us }));
  }
} finally {
  engine.close();
}
