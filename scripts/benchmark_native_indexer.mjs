// Run from a clean directory for each implementation. Time worker processes
// separately, just like the weekly pipeline, including cold preparation.
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { createReadStream, mkdirSync, readdirSync, statSync, writeFileSync } from "node:fs";
import { resolve, join } from "node:path";
import { fileURLToPath } from "node:url";
import { extractRoadGraph, writeRoadGraph, readRoadGraph } from "./osm_road_graph.mjs";
import { buildRouteGraph } from "../src/route_graph_build.js";

const [input, directory, profiles = "car,bike,foot", mode] = process.argv.slice(2);
if (!input || !directory) throw Error("usage: benchmark_native_indexer.mjs input.pbf new-output-dir [car,bike,foot]");
const root = resolve(directory);
const pbf = resolve(input);
const cache = join(root, "roads.cache");
if (!mode) {
  mkdirSync(root);
  for (const profile of profiles.split(",")) {
    for (const step of ["extract", "build"]) {
      const result = spawnSync(process.execPath, [...process.execArgv, fileURLToPath(import.meta.url), pbf, root, profile, step], { stdio: "inherit" });
      if (result.status !== 0) throw result.error || Error(`${step} failed: ${result.signal || result.status}`);
    }
  }
} else {
  const profile = profiles;
  const file = join(root, profile + ".graph.bin");
  const out = join(root, profile);
  const log = message => { if (process.env.VERBOSE) console.error(message); };
  const start = performance.now();
  let graph;
  if (mode === "extract") {
    graph = extractRoadGraph(pbf, { profile, turnCosts: true, log, roadCache: cache,
      collectGarbage: globalThis.gc ? () => globalThis.gc() : undefined });
    writeRoadGraph(file, graph);
  } else {
    graph = await readRoadGraph(file);
    buildRouteGraph(graph, out, {
      releaseSource: true,
      collectGarbage: globalThis.gc ? () => globalThis.gc() : undefined,
      nativeCompression: !process.env.COMPARE_IDENTICAL_PACKS,
      log
    });
  }
  const ms = Math.round(performance.now() - start);
  const peakKiB = process.resourceUsage().maxRSS;
  const value = { profile, mode, ms, peakKiB };
  if (mode === "extract") {
    const hash = createHash("sha256");
    for await (const chunk of createReadStream(file)) hash.update(chunk);
    Object.assign(value, { nodes: graph.nodeLat.length, edges: graph.edgeFrom.length, sha256: hash.digest("hex") });
  } else {
    value.bytes = readdirSync(out, {recursive:true}).filter(f=>f!=="node-order.bin")
      .map(f => statSync(join(out,f))).reduce((n,s)=>n+(s.isFile()?s.size:0),0);
  }
  writeFileSync(join(root, profile+"-"+mode+".json"), JSON.stringify(value)+"\n");
  console.log(JSON.stringify(value));
}
