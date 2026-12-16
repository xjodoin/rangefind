import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { queries } from "./inputs.mjs";

const expected = queries();
for (const file of process.argv.slice(2)) {
  const rows = readFileSync(file, "utf8").trim().split("\n").map(line => JSON.parse(line));
  assert.equal(rows.length, expected.length);
  for (const [index, row] of rows.entries()) {
    for (const field of ["region", "profile", "i", "arm"]) assert.equal(row[field], expected[index][field]);
    if (index % 2) {
      for (const field of ["hash", "sec", "dist"]) {
        assert.ok(row[field] != null);
        assert.equal(row[field], rows[index-1][field], JSON.stringify([file, row.region, row.profile, row.i, field]));
      }
    }
  }
  console.log(file, rows.length / 2, "matched routes");
  for (const profile of ["all", "car", "bike", "foot"]) {
    const data = rows.filter(row => profile === "all" || row.profile === profile);
    const results = [0, 1].map(arm => {
      const subset = data.filter(row => row.arm === arm);
      const metrics = {};
      for (const key of ["init", "cold", "warm", "reads", "bytes"]) {
        const sorted = subset.map(row => row[key]).sort((a, b) => a - b);
        const mid = sorted.length / 2;
        metrics[key] = { median: (sorted[mid-1] + sorted[mid]) / 2,
          p95: sorted[Math.ceil(sorted.length * .95) - 1], total: sorted.reduce((a,b) => a+b) };
      }
      return metrics;
    });
    console.log(profile, JSON.stringify(results));
  }
}
