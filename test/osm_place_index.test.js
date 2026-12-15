import test from "node:test";
import assert from "node:assert/strict";
import { createOsmPlaceIndex } from "rangefind/osm";
import { loadRangefindWasm } from "rangefind";
await loadRangefindWasm();

const lookup = createOsmPlaceIndex({ version: 1, rows: [
  ["1", "Lavaltrie", "quebec", 46, -73, "town", 1000, ""],
  ["2", "Laval", "quebec", 45, -73, "city", 5000, ""],
  ["3", "Montréal", "quebec", 45, -73, "city", 10000, ""],
  ["4", "Centre hospitalier Sainte-Justine", "quebec", 45, -73, "hospital", 0, "Montréal"],
  ["5", "Laval", "ontario", 45, -74, "village", 100, ""]
]}, { QC: "quebec" });
test("names match accents, exact locality and province before prefixes", () => {
  assert.equal(lookup("Montre").results[0].id, "3");
  assert.deepEqual(lookup("Laval, Québec").results.map(x => x.id), ["2", "1"]);
  assert.equal(lookup("Laval, QC", 1).results[0].id, "2");
  assert.deepEqual(lookup("Laval, Ontario").results.map(x => x.id), ["5"]);
});
test("routes street addresses without matching them as localities", () => {
  assert.deepEqual(lookup("123 Rue Test, Montreal"), { results: [], shards: ["quebec"] });
  assert.deepEqual(lookup("1 Rue Test, Laval").shards, ["quebec", "ontario"]);
});
test("hospital names require the specified city", () => {
  assert.equal(lookup("Hôpital Sainte-Justine, Montreal").results[0].id, "4");
  assert.equal(lookup("Hôpital Sainte-Justine, Laval").results.length, 0);
});
