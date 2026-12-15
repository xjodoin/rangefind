import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { createSearch, createWasmSearch, loadRangefindWasm } from "rangefind";
import { createNodeSearch } from "rangefind/node";
import { createSearch as browser } from "rangefind/browser";
import { createWasmSearch as wasm } from "rangefind/wasm";
import { createRangefindMapsAdapter, decodePolyline, toMigrationPlace } from "rangefind/osm";

assert.equal(browser, createSearch);
assert.equal(wasm, createWasmSearch);
const { version } = JSON.parse(await readFile(new URL("../package.json", import.meta.url), "utf8"));
const [major, minor, patch] = version.split(".").map(Number);
assert.equal((await loadRangefindWasm()).rf_version(), (major << 16) | (minor << 8) | patch);
const engine = await createNodeSearch({ source: "examples/basic/public/rangefind" });
try {
  assert.equal(engine.manifest.total, 5);
  assert.equal((await engine.search({ q: "static search" })).results[0].id, "1");
  assert.equal((await engine.search({ q: "static search" })).results[0].title, "Static search without servers");
  assert.equal((await engine.suggest({ q: "stat", size: 5 })).suggestions.length > 0, true);
  assert.equal(decodePolyline("_p~iF~ps|U_ulLnnqC_mqNvxq`@").length, 3);
  assert.equal(typeof toMigrationPlace({id: "1", title: "Town"}), "object");
  assert.equal(typeof (await createRangefindMapsAdapter(engine)).textSearch, "function");
} finally {
  engine.close();
}
await assert.rejects(engine.search({ q: "static" }), /closed/);
const pkg = JSON.parse(await readFile(new URL("../package.json", import.meta.url), "utf8"));
for (const entry of Object.values(pkg.exports)) {
  for (const path of typeof entry === "string" ? [entry] : Object.values(entry)) {
    if (path !== "./package.json") assert.ok(pkg.files.includes(path.slice(2)), path);
    await readFile(new URL("../" + path, import.meta.url));
  }
}
console.log("Rust builder → packaged WebAssembly reader passed.");
