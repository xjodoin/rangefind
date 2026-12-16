// Compare decoded graphs in order. A change to node IDs, equal-cost
// ordering or a single shortcut should fail even if sampled trips match.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { gunzipSync } from "node:zlib";
import {
  decodeRouteRoot, decodeRouteCell, decodeRouteGeometry, decodeRouteOverlay, decodeRouteTopSlice
} from "../../examples/osm-geo/clients/route_graph.js";
import { queries } from "./inputs.mjs";

function digest(data) {
  return createHash("sha256").update(data).digest("hex");
}

function inspect(dir, profile) {
  const read = path => readFileSync(join(dir, path));
  const directory = JSON.parse(read("manifest.json"));
  const manifest = directory.profiles?.[profile] ?? directory;
  const root = decodeRouteRoot(gunzipSync(read(manifest.root)));
  assert.equal(root.profile, profile);
  const packs = new Map();
  function member(shardIndex, { packIndex, offset, length, logicalLength, checksum }) {
    const shard = root.shards[shardIndex];
    const path = join(shard.dir, shard.packs[packIndex]);
    if (!packs.has(path)) {
      if (packs.size >= 12) packs.delete(packs.keys().next().value);
      packs.set(path, read(path));
    }
    const bytes = packs.get(path).subarray(offset, offset + length);
    assert.equal(digest(bytes), checksum.value);
    const raw = gunzipSync(bytes);
    assert.equal(raw.length, logicalLength);
    return raw;
  }
  // Length delimiters prevent different field or line boundaries from
  // producing the same byte stream. Compare typed arrays without copying.
  function field(hash, key, value) {
    const bytes = ArrayBuffer.isView(value) ? value : Buffer.from(JSON.stringify(value));
    hash.update(key + "/" + bytes.byteLength + "/").update(bytes);
  }
  const topology = createHash("sha256"), shapes = createHash("sha256"), hierarchy = createHash("sha256");
  let edges = 0, arcs = 0, shortcuts = 0;
  for (const [id, leaf] of root.leaves.entries()) {
    const { geometry, ...cell } = decodeRouteCell(member(leaf.shardIndex, leaf.pointer));
    const lines = geometry ?? decodeRouteGeometry(member(leaf.shardIndex, leaf.geometryPointer), profile);
    if (geometry) assert.deepEqual(leaf.pointer, leaf.geometryPointer);
    assert.equal(cell.cellId, id);
    assert.equal(lines.cellId, id);
    field(topology, "bounds", [leaf.firstNode, leaf.nodeCount, leaf.bbox]);
    for (const [key, value] of Object.entries(cell)) field(topology, key, value);
    for (const ref of cell.geomRefs) assert.ok((ref >>> 1) < lines.polylines.length);
    edges += cell.geomRefs.length;
    field(shapes, "id", id);
    for (const line of lines.polylines) field(shapes, "line", line);
  }
  assert.equal(edges, root.edgeCount);
  for (const level of [...root.levels, root.topOverlay.cells ?? [root.topOverlay]]) {
    for (const entry of level) {
      field(hierarchy, "span", [entry.firstLeaf, entry.leafCount]);
      for (const pointer of entry.pointers) {
        const bytes = member(entry.shardIndex ?? root.topOverlay.shardIndex, pointer);
        const overlay = level === root.topOverlay.cells ? decodeRouteTopSlice(bytes) : decodeRouteOverlay(bytes);
        for (const [key, value] of Object.entries(overlay)) field(hierarchy, key, value);
        arcs += overlay.weights.length;
        for (const flag of overlay.isClique) shortcuts += flag;
      }
    }
  }
  const { nodeCount, levelFanouts, buckets, classes, banRules, charges, limits, signs, condRules, laneSigns } = root;
  return { edges, arcs, shortcuts, topology: topology.digest("hex"), geometry: shapes.digest("hex"),
    hierarchy: hierarchy.digest("hex"), names: digest(read(root.namesFile)), portals: manifest.portals,
    nodeCount, levelFanouts, buckets, classes, banRules, charges, limits, signs, condRules, laneSigns };
}

const base = process.argv[2];
for (const region of new Set(queries().map(q => q.region))) {
  for (const mode of ["car", "bike", "foot"]) {
    const original = inspect(join(base, region, "all", mode), mode);
    assert.deepEqual(inspect(join(base, region, "shared"), mode), original);
    const { edges, arcs, shortcuts, topology, geometry, hierarchy } = original;
    console.log(JSON.stringify({region, mode, edges, arcs, shortcuts, topology, geometry, hierarchy}));
  }
}
