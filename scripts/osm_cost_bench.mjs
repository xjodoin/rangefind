// Run against local Luxembourg, Liechtenstein and Monaco shard directories.
// Use each revision's runtime with its own builds. File reads include opening
// the manifest and every range read, including unsuccessful intent probes.
import { readdirSync, statSync } from "node:fs";
import { join } from "node:path";
import { createNodeSearch, resetNodeRuntimeCaches } from "../src/runtime.node.js";
import { searchOsmQuery } from "../src/integrations/osm/query.js";

const [luxembourg, liechtenstein, monaco] = process.argv.slice(2);
if (!monaco) throw new Error("Usage: node scripts/osm_cost_bench.mjs <luxembourg> <liechtenstein> <monaco>");

// Same-name village pairs in the November 2026 snapshot. The expected id is
// the one with the higher recorded population (missing population ranks last).
const villages = {
  Hostert: 60844650, Bockholtz: 268977296, Fischbach: 1353922114,
  Elvange: 264599638, Merscheid: 268809620, Mecher: 268976833,
  Brouch: 1660673617, Erpeldange: 290076703, Eschweiler: 335673579,
  Weiler: 1614838543, Berg: 2469204002
};
const cases = [
  ...Object.entries(villages).map(([q, id]) => ({ source: luxembourg, q, expected: `node/${id}` })),
  ...[
    "Luxembourg", "Echternach", "Vianden", "Clervaux", "Dudelange", "Strassen",
    "Notre-Dame", "Boulangerie Fischer", "Pont Adolphe", "Gare Centrale",
    "Grand Théâtre", "pharmacie in Vianden", "restaurant in Luxembourg",
    "café in Echternach", "Rue de la Gare", "Luxemburg", "Lëtzebuerg",
    "49.6116, 6.1319", "Bockholtzx"
  ].map(q => ({ source: luxembourg, q })),
  ...[
    "Vaduz", "Schaan", "Triesen", "Balzers", "Schloss Vaduz",
    "Kunstmuseum Liechtenstein", "restaurant in Vaduz", "47.14, 9.52"
  ].map(q => ({ source: liechtenstein, q })),
  ...[
    "Monaco", "Monte-Carlo", "Fontvieille", "Casino de Monte-Carlo",
    "Musée océanographique", "Hôtel de Paris", "pharmacie in Monaco", "43.734, 7.42"
  ].map(q => ({ source: monaco, q }))
];

function publishedBytes(dir) {
  let bytes = 0;
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (entry.name === "_build") continue;
    const path = join(dir, entry.name);
    bytes += entry.isDirectory() ? publishedBytes(path) : statSync(path).size;
  }
  return bytes;
}

const rows = [];
for (const { source, q, expected } of cases) {
  await resetNodeRuntimeCaches();
  const start = performance.now();
  const engine = await createNodeSearch({ source });
  try {
    const response = await searchOsmQuery(engine, { q, size: 10 });
    const ms = performance.now() - start;
    const { fileBytesRead, fileFullReads, fileRangeReads } = engine.cacheStats();
    const ids = response.results.map(hit => hit.id);
    rows.push({ q, expected, ids, ms, bytes: fileBytesRead, reads: fileFullReads + fileRangeReads });
  } finally {
    await engine.close();
  }
}

const judged = rows.filter(row => row.expected);
const times = rows.map(row => row.ms).sort((a, b) => a - b);
const sizes = [luxembourg, liechtenstein, monaco].map(publishedBytes);
console.log(JSON.stringify({
  publishedBytes: sizes,
  totalPublishedBytes: sizes.reduce((sum, value) => sum + value, 0),
  bytesRead: rows.reduce((sum, row) => sum + row.bytes, 0),
  reads: rows.reduce((sum, row) => sum + row.reads, 0),
  medianMs: (times[Math.floor((times.length - 1) / 2)] + times[Math.floor(times.length / 2)]) / 2,
  p95Ms: times[Math.ceil(times.length * 0.95) - 1],
  correct: judged.filter(row => row.ids[0] === row.expected).length,
  judged: judged.length,
  rows
}, null, 2));
