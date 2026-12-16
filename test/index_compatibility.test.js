import assert from "node:assert/strict";
import test from "node:test";
import { createSearch } from "../dist/rangefind_wasm.mjs";

test("web reports the minimum reader before loading any index data", async () => {
  for (const layout of [{}, {shards: []}, {generations: []}]) {
    let reads = 0;
    const manifest = { ...layout, min_rangefind_version: "99.0.0" };
    await assert.rejects(createSearch({
      baseUrl: "https://example.invalid/",
      manifest,
      transport: async () => { reads++; return null; },
    }), error => {
      assert.equal(error.code, "RANGEFIND_INDEX_INCOMPATIBLE");
      assert.equal(error.minimumVersion, "99.0.0");
      assert.match(error.message, /requires Rangefind 99\.0\.0 or later/);
      assert.match(error.message, /Update Rangefind/);
      return true;
    });
    assert.equal(reads, 0);
  }
});

test("web preserves the upgrade error when a search opens a newer regional shard", async () => {
  const engine = await createSearch({
    baseUrl: "https://example.invalid/",
    manifest: { format: "rangefind-sharded-v1", total: 1, shards: [{ id: "sample", path: "sample/", total: 1 }] },
    transport: async () => [new TextEncoder().encode(JSON.stringify({ min_rangefind_version: "99.0.0" }))],
  });
  try {
    await assert.rejects(engine.search({ q: "hello", shards: ["sample"] }), {
      code: "RANGEFIND_INDEX_INCOMPATIBLE",
      minimumVersion: "99.0.0",
    });
  } finally {
    engine.close();
  }
});
