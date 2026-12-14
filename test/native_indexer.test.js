import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { gzipSync, gunzipSync } from "node:zlib";
import { nativeIndexer as native, indexGzip } from "../src/native_indexer.js";

const options = { skip: !native };
const ints = (...values) => Uint32Array.of(...values);

test("both shortcut queues propagate constraints and suppress equal boundary witnesses", options, () => {
  const limits = ints(450, 0, 0, 4000, 0, 0, 0, 0, 410, 220, 0, 0);
  for (const radix of [false, true]) {
    const run = (boundary, direct) => [...native.shortcuts(ints(0, 2, 3, 3), ints(1, 2, 2),
      ints(2, direct, 3), boundary, Uint8Array.of(4, 0, 2), limits, radix)];
    assert.deepEqual(run(ints(0, 2), 6), [0, 2, 5, 410, 220, 0, 4000, 6]);
    assert.deepEqual(run(ints(0, 1, 2), 5), [
      0, 1, 2, 450, 0, 0, 4000, 4, 1, 2, 3, 410, 220, 0, 0, 2
    ]);
    assert.throws(() => run(ints(0, 3), 6), /Invalid route cell/);
  }
});

test("component analysis keeps isolated vertices and rejects invalid destinations", options, () => {
  const result = native.components(4, ints(0, 1, 1), ints(1, 0, 2));
  assert.equal(result.componentCount, 3);
  assert.equal(result.bestSize, 2);
  assert.equal(result.component[1], result.bestComponent);
  assert.throws(() => native.components(1, ints(0), ints(1)), /Invalid directed graph/);
});

test("index compression interoperates with concatenated portable gzip", options, () => {
  const bytes = Buffer.concat([indexGzip("Montréal", { level: 6 }), gzipSync(" et Québec")]);
  assert.equal(gunzipSync(bytes).toString(), "Montréal et Québec");
});

test("rejects invalid road cache offsets and truncated sections", options, t => {
  const folder = mkdtempSync(join(tmpdir(), "rangefind-frames-"));
  t.after(() => rmSync(folder, { recursive: true, force: true }));
  const file = join(folder, "roads");
  const header = Buffer.alloc(24);
  header.write("RFROAD01");
  header.writeBigUInt64LE(0xffffffffffffffffn, 8);
  writeFileSync(file, header);
  assert.throws(() => new native.RoadReader(file, true), /Invalid road cache offset/);
  header.writeBigUInt64LE(20n, 8);
  header.writeUInt32LE(12, 20);
  writeFileSync(file, header);
  assert.throws(() => new native.RoadReader(file, true).nextFrame());
});
