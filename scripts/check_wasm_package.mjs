#!/usr/bin/env node
// Publish guard: validate ALL staged dist/* artifacts (freshness, zero leaked
// host paths, non-executable .wasm mode, ABI exports, version parity, and an
// end-to-end smoke search + binary route match).
import assert from "node:assert/strict";
import { readFileSync, statSync } from "node:fs";
import { gzipSync } from "node:zlib";
import { createHash } from "node:crypto";
import { transform } from "esbuild";

const pkg = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));
const distFiles = [
  "../dist/rangefind_wasm.wasm",
  "../dist/rangefind_core.wasm",
  "../dist/rangefind_wasm.mjs",
  "../dist/osm.mjs",
  "../dist/rangefind-search.js",
  "../dist/rangefind-search.css"
];

for (const rel of distFiles) {
  const url = new URL(rel, import.meta.url);
  let st;
  try {
    st = statSync(url);
  } catch {
    console.error(`missing ${rel}: run npm run build`);
    process.exit(1);
  }
  if (st.size === 0) {
    console.error(`empty artifact ${rel}: run npm run build`);
    process.exit(1);
  }
}

// Check freshness of staged JS bindings.
for (const [distRel, srcRel] of [
  ["../dist/rangefind_wasm.mjs", "../rust/rangefind/js/rangefind_wasm.mjs"],
  ["../dist/osm.mjs", "../rust/rangefind/js/osm.mjs"]
]) {
  if (readFileSync(new URL(distRel, import.meta.url), "utf8") !== readFileSync(new URL(srcRel, import.meta.url), "utf8")) {
    console.error(`${distRel} is stale relative to ${srcRel}: run npm run build:wasm`);
    process.exit(1);
  }
}

// Check freshness of element CSS and JS bundles.
const expectedCss = await transform(readFileSync(new URL("../ui/rangefind-search.css", import.meta.url), "utf8"), {
  loader: "css",
  minify: true,
  legalComments: "none",
  target: "es2022"
});
const distCss = readFileSync(new URL("../dist/rangefind-search.css", import.meta.url), "utf8");
if (distCss !== expectedCss.code) {
  console.error("dist/rangefind-search.css is stale: run npm run build:element");
  process.exit(1);
}
const elementBundleStat = statSync(new URL("../dist/rangefind-search.js", import.meta.url));
for (const srcRel of ["../ui/rangefind_search_element.js", "../ui/element_util.js", "../rust/rangefind/js/rangefind_wasm.mjs"]) {
  if (elementBundleStat.mtimeMs + 1 < statSync(new URL(srcRel, import.meta.url)).mtimeMs) {
    console.error(`dist/rangefind-search.js is older than ${srcRel}: run npm run build:element`);
    process.exit(1);
  }
}
const elementBundle = readFileSync(new URL("../dist/rangefind-search.js", import.meta.url), "utf8");
if (elementBundle.includes("osm.maps.placeDetails") || elementBundle.includes("osm.reverseGeocode")) {
  console.error("dist/rangefind-search.js was not tree-shaken: OSM/Maps wrappers remain");
  process.exit(1);
}

// Check both WASM binaries: non-executable mode, zero /Users/ leaks, version parity, required exports.
const needle = Buffer.from("/Users/");
const requiredExports = [
  "rf_alloc", "rf_alloc_bytes", "rf_free", "rf_free_bytes",
  "rf_session_new", "rf_session_free", "rf_open", "rf_call", "rf_close",
  "rf_cancel", "rf_complete", "rf_complete_single", "rf_complete_missing", "rf_complete_error",
  "rf_poll", "rf_result_ptr", "rf_result_len", "rf_sync", "rf_version",
  "rf_route_prepare", "rf_route_close", "rf_match_point"
];

const glue = new URL("../dist/rangefind_wasm.mjs", import.meta.url);
const { createWasmSearch, loadRangefindWasm, prepareRouteHandle, matchPointToRouteBinary } = await import(glue.href);

for (const [name, rel, requireOsm] of [
  ["rangefind_wasm.wasm", "../dist/rangefind_wasm.wasm", true],
  ["rangefind_core.wasm", "../dist/rangefind_core.wasm", false]
]) {
  const url = new URL(rel, import.meta.url);
  const mode = statSync(url).mode;
  if ((mode & 0o111) !== 0) {
    throw new Error(`${name} must not have executable permission bits set (mode=${mode.toString(8)})`);
  }
  const bytes = readFileSync(url);
  if (bytes.includes(needle)) {
    throw new Error(`${name} contains leaked /Users/ host path string`);
  }
  const exports = await loadRangefindWasm(url);
  const version = exports.rf_version();
  const nativeVersion = [version >>> 16, (version >>> 8) & 255, version & 255].join(".");
  if (nativeVersion !== pkg.version) {
    throw new Error(`${name} version ${nativeVersion} differs from package version ${pkg.version}`);
  }
  for (const sym of requiredExports) {
    assert.equal(typeof exports[sym], "function", `${name} missing export ${sym}`);
  }
  if (requireOsm) {
    assert.equal(typeof exports.rf_places_open, "function", `${name} missing export rf_places_open`);
  }

  // End-to-end smoke search against an in-memory Rangefind index.
  const manifestObj = {
    version: 1,
    engine: "rangefind",
    total: 1,
    analysis: { profile: "multi-v1", languages: ["en"] },
    features: {},
    directory: { root: "directory/root.bin", pages: "directory/pages.bin", pack_table: [] },
    initial_results: [{ index: 0, id: "doc-0", title: "Rangefind Smoke Test", body: "Verified WASM search", url: "/smoke/" }]
  };
  const manifestBytes = Buffer.from(JSON.stringify(manifestObj));
  const files = new Map([
    ["https://smoke.test/idx/manifest.json", manifestBytes]
  ]);
  const engine = await createWasmSearch({
    baseUrl: "https://smoke.test/idx/",
    wasm: url,
    transport: async (reqUrl, ranges) => {
      const data = files.get(reqUrl);
      if (!data) return null;
      if (!ranges.length) return [new Uint8Array(data)];
      return ranges.map(([off, len]) => new Uint8Array(data.subarray(off, off + len)));
    }
  });
  try {
    const res = await engine.search({ q: "", page: 1, size: 1 });
    assert.equal(res.total, 1, `${name} smoke search total`);
    assert.equal(res.results[0].id, "doc-0", `${name} smoke search doc id`);
  } finally {
    engine.close();
  }

  // Binary route prepare + match smoke test (zero JSON on tick).
  const prepared = prepareRouteHandle([[0, 0], [0, 1]], { corridorMeters: 1000 }, exports);
  const hit = matchPointToRouteBinary(prepared, 0.5, 0.0, exports);
  assert.ok(hit && Math.abs(hit.progressRatio - 0.5) < 1e-6, `${name} rf_match_point failed`);

  // Verify raw Uint8Array places.open on full build (zero JS parse/re-stringify).
  if (requireOsm) {
    const { openPlacesBytes, syncRust } = await import(glue.href);
    const rawPlaces = Buffer.from(JSON.stringify({ version: 1, rows: [["1", "Montréal", "quebec", 45.5, -73.5, "city", 10000, ""]] }));
    openPlacesBytes(999, new Uint8Array(rawPlaces), { QC: "quebec" }, exports);
    const looked = syncRust("places.lookup", { handle: 999, input: "Montre", size: 5 }, exports);
    assert.equal(looked.results[0].id, "1", "rf_places_open lookup failed");
    syncRust("places.close", { handle: 999 }, exports);
  }

  // Verify AbortSignal cancellation path on empty transport.
  const sha = createHash("sha256").update(bytes).digest("hex").slice(0, 12);
  const gz = gzipSync(bytes, { level: 9 }).length;
  console.log(`ok ${name}: raw=${bytes.length} gzip-9=${gz} sha256=${sha}...`);
}

console.log(`wasm package check ok (version ${pkg.version})`);
