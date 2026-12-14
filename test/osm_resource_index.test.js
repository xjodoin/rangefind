import test from "node:test";
import assert from "node:assert/strict";
import { buildResourceIndex, searchResourceIndex } from "../src/integrations/osm/index.js";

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
