import test from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { localityPage, localityShardHint } from "../examples/osm-geo/public/locality_hints.js";
import { searchOsmQuery } from "../src/integrations/osm/query.js";

test("Legacy map routes one folded postal name and verifies it in the smallest matching region", async t => {
  const dir = mkdtempSync(join(tmpdir(), "rangefind-hints-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const row = (name, lat, lon) => ["AD", "AD700", name, "", "", "", "", "", "", lat, lon, 6].join("\t");
  const input = [
    row("Escaldes-Engordany", 42.51, 1.54),
    row("Shared", 42.51, 1.54),
    row("Shared", 12, 13),
    row("Missing", "", "")
  ].join("\n");
  execFileSync(process.execPath, ["scripts/build_osm_locality_hints.mjs", dir], { input });
  const shards = [{ id: "spain", bbox: [36, -10, 44, 4] }, { id: "andorra", bbox: [42.4, 1.4, 42.7, 1.8] }];
  const pages = [];
  const hint = localityShardHint(shards, async file => {
    pages.push(file);
    const path = join(dir, file);
    return existsSync(path) ? new Response(readFileSync(path)) : new Response(null, { status: 404 });
  });
  const q = "ESCÀLDES Engordany";
  const requests = [];
  const engine = {
    manifest: { shards, meta: { source: "OpenStreetMap" } },
    localityShardHint: hint,
    async suggest({ shards }) {
      requests.push(shards);
      return { suggestions: [{ text: "Escaldes-Engordany", count: 1, doc: 82, docShard: "andorra" }] };
    },
    async hydrateRows() {
      return [{ index: 82, name: "les Escaldes", type: "town", category: "place", lat: 42.51, lon: 1.54 }];
    },
    async search() { return { results: [], total: 0 }; }
  };
  const result = await searchOsmQuery(engine, { q });
  assert.equal(result.results[0].matchedAlias, "Escaldes-Engordany");
  assert.deepEqual(requests, [["andorra"]]);
  assert.deepEqual((await searchOsmQuery(engine, { q, shards: ["spain"] })).results, []);
  assert.deepEqual(pages, [localityPage("escaldes engordany")]);
  for (const name of ["shared", "missing", "escaldes engordan"]) assert.equal(await hint(name), null);
});
