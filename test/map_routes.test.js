import assert from "node:assert/strict";
import { test } from "node:test";
import { createHash } from "node:crypto";
import { gzipSync } from "node:zlib";
import { candidatesFor, graphLoader, regionalGraphs } from "../examples/osm-geo/public/route_profiles.js";
import { openRouteCatalogUrl } from "../examples/osm-geo/clients/route_federation.js";
import { encodeRoutePortalIds, encodeRoutePortalRecords } from "../examples/osm-geo/clients/route_portals.js";

test("all stops use one graph of the requested mode, with exact coverage preferred", () => {
  const indexes = regionalGraphs({ indexes: [
    { region: "small", profile: "foot", base: "a", bbox: [0, 0, 1, 1], manifest: {} },
    { region: "large", profile: "foot", base: "b", bbox: [0, 0, 2, 2] },
    { region: "local", profile: "car", base: "c", bbox: [0, 0, 1, 1] },
    { region: "invalid", profile: "bike", base: "d", bbox: [0, null, 3, 3] }
  ] });
  assert.equal(indexes.length, 3);
  assert(!("manifest" in indexes[0]));
  const point = { lat: 0.5, lon: 0.5 };
  const regions = (...others) => candidatesFor(indexes, "foot", [point, ...others]).map(i => i.region);
  assert.deepEqual(regions(), ["small", "large"]);
  assert.deepEqual(regions({ lat: 1.03, lon: 1 }), ["large", "small"]);
  assert.deepEqual(regions({ lat: 1.5, lon: 1 }), ["large"]);
  assert.deepEqual(regions({ lat: 4, lon: 1 }), []);
  assert.deepEqual(candidatesFor(indexes, "bike", [point]), []);
});

test("concurrent stops share a root read, wrong profiles fail and retries reopen", async () => {
  let calls = 0;
  const load = graphLoader(async () => ({ root: { profile: ++calls === 1 ? "car" : "bike" } }));
  const index = { profile: "bike" };
  const results = await Promise.allSettled([load(index), load(index)]);
  assert.equal(calls, 1);
  for (const result of results) assert.match(result.reason.message, /profile/);
  assert.equal((await load(index)).root.profile, "bike");
  assert.equal(calls, 2);
});

test("single-copy and legacy portal directories yield the same cross-border itinerary", async () => {
  const rows = [123456789, 455000000, -735000000];
  const ids = gzipSync(encodeRoutePortalIds(rows));
  const records = gzipSync(encodeRoutePortalRecords(rows));
  const pointer = bytes => ({
    offset: 0, length: bytes.length, checksum: createHash("sha256").update(bytes).digest("hex")
  });
  async function trip(legacy) {
    const indexes = ["west", "east"].map((region, i) => {
      const neighbor = i ? "west" : "east";
      const portals = {
        format: "rfrouteportals-v2", file: "portals.bin",
        neighbors: { [neighbor]: { count: 1, ids: pointer(ids), records: pointer(records) } }
      };
      return {
        region, profile: "bike", neighbors: [neighbor], base: "routes/bike/" + region + "/",
        manifest: { portals }, ...(legacy ? { portals } : {})
      };
    });
    const engine = await openRouteCatalogUrl("https://example.com/routes/catalog.json", {
      profile: "bike",
      fetch: async (url, options) => {
        if (url.endsWith("catalog.json")) return Response.json({ format: "rangefind-route-catalog-v1", indexes });
        const bytes = url.includes("/west/") ? records : ids;
        assert.equal(options.headers.Range, "bytes=0-" + (bytes.length - 1));
        return new Response(bytes, { status: 206 });
      },
      openGraph: () => ({
        route: ({ from, to }) => ({ seconds: 10, geometry: [[from.lat, from.lon], [to.lat, to.lon]] })
      })
    });
    return engine.route({
      from: { lat: 45.5, lon: -73.6 }, to: { lat: 45.5, lon: -73.4 },
      fromRegion: "west", toRegion: "east"
    });
  }
  const compact = await trip(false);
  assert.deepEqual(compact, await trip(true));
  assert.equal(compact.transitions[0].osmNodeId, rows[0]);
  assert.equal(compact.stats.portalRequests, 2);
  assert.deepEqual(compact.geometry[1], [45.5, -73.5]);
});

test("wrapped catalog bounds keep both sides of the date line", () => {
  const indexes = regionalGraphs({ indexes: [
    { region: "islands", profile: "bike", base: "a", bbox: [-20, 170, -10, -175] }
  ] });
  const point = lon => ({ lat: -15, lon });
  assert.equal(indexes.length, 1);
  assert.equal(candidatesFor(indexes, "bike", [point(177), point(-178)]).length, 1);
  assert.equal(candidatesFor(indexes, "bike", [point(177), point(0)]).length, 0);
});
