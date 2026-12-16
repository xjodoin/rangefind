// Offline experiment only. Compare exact geometry sharing with reading one
// profile at a time. The released reader and builder remain unchanged.
// node scripts/route_geometry_bench.mjs /tmp/rangefind-geometry
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { gzipSync, gunzipSync } from "node:zlib";
import { decodeRouteGeometry, decodeRouteRoot, encodeRouteGeometry } from "../examples/osm-geo/clients/route_graph.js";
import { pushVarint, readVarint } from "../examples/osm-geo/clients/binary.js";

const cache = process.argv[2];
if (!cache) throw new Error("Supply a directory to cache the public graph snapshots");
mkdirSync(cache, { recursive: true });
const sha = data => createHash("sha256").update(data).digest("hex");

async function read(path) {
  const file = join(cache, path.replaceAll("/", "_"));
  if (existsSync(file)) return readFileSync(file);
  const res = await fetch("https://osm.rangefind.dev/routes/" + path);
  if (!res.ok) throw new Error(path + " " + res.status);
  const bytes = Buffer.from(await res.arrayBuffer());
  writeFileSync(file, bytes);
  return bytes;
}

function reversed(line) {
  const copy = new Int32Array(line.length);
  for (let i = 0; i < line.length; i += 2) {
    copy[i] = line[line.length - 2 - i];
    copy[i + 1] = line[line.length - 1 - i];
  }
  return copy;
}

// Make identical shapes shared even if the other mode traverses them
// backwards. No simplification, rounding or endpoint-only matching.
function reference(line, shapes, leaf) {
  const key = line.join(",");
  let item = shapes.get(key);
  let reverse = false;
  if (!item) {
    item = shapes.get(reversed(line).join(","));
    reverse = !!item;
  }
  if (!item) {
    item = { line, leaves: [] };
    shapes.set(key, item);
  }
  if (item.leaves.at(-1) !== leaf) item.leaves.push(leaf);
  return { item, reverse };
}

async function load(region) {
  const leaves = [], shapes = new Map(), roots = {};
  let otherBytes = 0;
  for (const profile of ["car", "bike", "foot"]) {
    const get = path => read([profile, region, path].join("/"));
    const manifest = JSON.parse(await get("manifest.json"));
    roots[profile] = manifest.root;
    const raw = await get(manifest.root);
    const root = decodeRouteRoot(gunzipSync(raw));
    assert.equal(root.profile, profile);
    otherBytes += raw.length + (await get(root.namesFile)).length;
    for (const level of [...root.levels, root.topOverlay.cells || [root.topOverlay]]) {
      for (const cell of level) for (const p of cell.pointers) otherBytes += p.length;
    }
    const packs = new Map();
    for (const leaf of root.leaves) {
      otherBytes += leaf.pointer.length;
      const p = leaf.geometryPointer;
      const shard = root.shards[leaf.shardIndex];
      const path = shard.dir + "/" + shard.packs[p.packIndex];
      if (!packs.has(path)) packs.set(path, await get(path));
      const member = packs.get(path).subarray(p.offset, p.offset + p.length);
      assert.equal(sha(member), p.checksum.value);
      const { cellId, polylines } = decodeRouteGeometry(gunzipSync(member));
      const refs = polylines.map(line => reference(line, shapes, leaves.length));
      leaves.push({ cellId, member, refs });
    }
  }
  return { leaves, shapes, otherBytes, roots };
}

// Group shapes by the exact set of leaves needing them. A cold read fetches
// only those groups, at the cost of potentially scattered byte ranges.
// Leave rare intersections in each leaf's private stream.
function build({ shapes, leaves }, threshold) {
  const groups = new Map();
  for (const item of shapes.values()) {
    if (item.leaves.length < 2) continue;
    const key = item.leaves.join(",");
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(item);
  }
  const blocks = [];
  for (const group of groups.values()) {
    if (group.length < threshold) continue;
    const id = blocks.length;
    group.forEach((item, index) => { item.block = id; item.index = index; });
    blocks.push(gzipSync(encodeRouteGeometry({ cellId: id, polylines: group.map(item => item.line) })));
  }

  const recipes = leaves.map(({ cellId, refs }) => {
    const ids = [...new Set(refs.map(ref => ref.item.block).filter(id => id !== undefined))];
    const starts = new Map();
    let count = 0;
    for (const id of ids) {
      starts.set(id, count);
      count += decodeRouteGeometry(gunzipSync(blocks[id])).polylines.length;
    }
    const privateLines = [], codes = [];
    let previous = 0;
    for (const { item, reverse } of refs) {
      const index = item.block === undefined
        ? count + privateLines.push(item.line) - 1
        : starts.get(item.block) + item.index;
      const delta = index - previous;
      pushVarint(codes, (delta < 0 ? -2 * delta - 1 : 2 * delta) * 2 + Number(reverse));
      previous = index;
    }
    const geometry = encodeRouteGeometry({ cellId, polylines: privateLines });
    const header = [];
    pushVarint(header, codes.length);
    const recipe = gzipSync(Buffer.concat([Buffer.from(header), Buffer.from(codes), geometry]));
    return { ids, recipe };
  });
  return { blocks, recipes };
}

function restore({ ids, recipe }, blocks) {
  const shapes = [];
  for (const id of ids) {
    const group = decodeRouteGeometry(gunzipSync(blocks[id]));
    assert.equal(group.cellId, id);
    shapes.push(...group.polylines);
  }
  const data = gunzipSync(recipe);
  const state = { pos: 0 };
  const size = readVarint(data, state);
  const end = state.pos + size;
  const { cellId, polylines: local } = decodeRouteGeometry(data.subarray(end));
  shapes.push(...local);
  const polylines = [];
  let index = 0;
  while (state.pos < end) {
    const code = readVarint(data, state);
    const delta = Math.floor(code / 2);
    index += delta % 2 ? -(delta + 1) / 2 : delta / 2;
    polylines.push(code % 2 ? reversed(shapes[index]) : shapes[index]);
  }
  return { cellId, polylines };
}

function measure(items, decode) {
  const times = [];
  for (let round = 0; round < 7; round++) {
    const start = performance.now();
    for (const item of items) decode(item);
    times.push(performance.now() - start);
  }
  return Number(times.sort((a, b) => a - b)[3].toFixed(2));
}

for (const region of ["andorra", "luxembourg", "monaco"]) {
  const source = await load(region);
  const { leaves, shapes, otherBytes, roots } = source;
  const threshold = 64;
  const { blocks, recipes } = build(source, threshold);
  const before = otherBytes + leaves.reduce((n, leaf) => n + leaf.member.length, 0);
  // Existing leaf pointers now address recipes. Budget one 48-byte range
  // pointer with SHA-256 for each block, plus a u32 count and IDs per leaf.
  const directory = blocks.length * 48 + recipes.reduce((n, r) => n + 4 + r.ids.length * 4, 0);
  const unique = blocks.reduce((n, block) => n + block.length, 0);
  const after = otherBytes + directory + unique + recipes.reduce((n, r) => n + r.recipe.length, 0);
  let coldBytes = 0, members = 0;
  recipes.forEach((r, i) => {
    const restored = encodeRouteGeometry(restore(r, blocks));
    assert.equal(sha(restored), sha(gunzipSync(leaves[i].member)));
    coldBytes += r.recipe.length + r.ids.reduce((n, id) => n + blocks[id].length, 0);
    members += 1 + r.ids.length;
  });
  const originalMs = measure(leaves, leaf => decodeRouteGeometry(gunzipSync(leaf.member)));
  const sharedMs = measure(recipes, r => restore(r, blocks));
  console.log(JSON.stringify({ region, roots, threshold, leaves: leaves.length,
    lines: leaves.reduce((n, leaf) => n + leaf.refs.length, 0), distinct: shapes.size,
    before, after, directory, originalGeometry: before - otherBytes, coldBytes,
    members, originalMs, sharedMs }));
}
