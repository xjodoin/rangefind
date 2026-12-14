// Compare two benchmark directories. Graph hashes cover every source
// column, including turn costs, restrictions, lane signs and geometry.
// Route probes then exercise random access through the packed hierarchy.
import assert from "node:assert/strict";
import { join } from "node:path";
import { readFileSync } from "node:fs";
import { openRouteGraphDir } from "../src/route_graph_node.js";
import { readRoadGraph } from "./osm_road_graph.mjs";

const [before, after, profiles = "car,bike,foot"] = process.argv.slice(2);
const read = (dir, name) => JSON.parse(readFileSync(join(dir, name), "utf8"));
const totals = [];
async function compare(profile) {
  const stats = [before, after].map(dir => {
    const input = read(dir, profile + "-extract.json");
    const output = read(dir, profile + "-build.json");
    return { hash: input.sha256, ms: input.ms + output.ms, bytes: output.bytes,
      peakKiB: Math.max(input.peakKiB, output.peakKiB) };
  });
  assert.ok(stats[0].hash);
  assert.equal(stats[1].hash, stats[0].hash, profile + " source hash");
  const graph = await readRoadGraph(join(before, profile + ".graph.bin"));
  const routes = await Promise.all([before, after].map(dir => openRouteGraphDir(join(dir, profile))));
  const point = i => ({ lat: graph.nodeLat[i] / 1e7, lon: graph.nodeLon[i] / 1e7 });
  let seed = 911;
  const random = () => ((seed = (Math.imul(1664525, seed) + 1013904223) >>> 0) % graph.nodeLat.length);
  let passed = 0;
  for (let i = 0; i < 8; i++) {
    const params = { from: point(random()), to: point(random()) };
    const [a, b] = await Promise.all(routes.map(engine => engine.route(params)));
    assert.ok(a?.geometry?.length && a.distanceMeters > 0, profile + " reference route");
    for (const key of ["seconds", "distanceMeters", "geometry", "steps", "edges", "speedLimits", "junctions"]) {
      assert.deepEqual(b[key], a[key], profile + " " + key);
    }
    passed++;
  }
  console.log(JSON.stringify({ profile, passed, stats }));
  totals.push(stats);
}
for (const profile of profiles.split(",")) await compare(profile);
console.log(JSON.stringify([0,1].map(i => ({
  ms: totals.reduce((n,v) => n + v[i].ms, 0),
  bytes: totals.reduce((n,v) => n + v[i].bytes, 0),
  peakKiB: Math.max(...totals.map(v => v[i].peakKiB))
}))));
