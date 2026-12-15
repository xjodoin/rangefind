import test from "node:test";
import assert from "node:assert/strict";
import { buildResourceIndex, searchResourceIndex } from "rangefind/osm";
import { loadRangefindWasm } from "rangefind";
await loadRangefindWasm();

test("portable resource partitions match bilingual names, locality and short prefixes", () => {
  const row = { id: "a", name: "Hôpital Central", lat: 46, lon: -70,
    aliases: ["Central Hospital"], details: { address: "Montréal" } };
  const index = JSON.parse(JSON.stringify(buildResourceIndex("hospital",
    [row, { ...row, id: "b", lat: 45 }])));
  assert.equal(searchResourceIndex(index, "hop cen", { lat: 45, lon: -70 })[0].id, "b");
  assert.equal(searchResourceIndex(index, "hospital montreal").length, 2);
  assert.equal(searchResourceIndex(index, "central toronto").length, 0);
  assert.throws(() => buildResourceIndex("hospital", [row, row]));
});

test("resource search preserves provenance and validates proximity and bounds", () => {
  const row = { id: "site/1", name: "Clinique du Lac", lat: 45.51, lon: -73.57,
    details: { sources: ["facility/1"], address: "Montréal" } };
  const index = buildResourceIndex("clinic", [row]);
  assert.deepEqual(searchResourceIndex(index, "cli du mon")[0].details, row.details);
  assert.deepEqual(searchResourceIndex(index, "cli", {limit: 0}), []);
  assert.throws(() => searchResourceIndex(index, "cli", {lat: 45}));
  assert.throws(() => searchResourceIndex(index, "cli", {limit: -1}));
  assert.throws(() => buildResourceIndex("clinic", [{...row, lat: 91}]));
});
