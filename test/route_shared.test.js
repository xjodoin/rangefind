import assert from "node:assert/strict";
import { test } from "node:test";
import { createHash } from "node:crypto";
import { gzipSync, gunzipSync } from "node:zlib";
import {
  decodeRouteCell, decodeRouteOverlay, decodeRouteTopSlice, edgePolyline, decodeRouteGeometry, encodeRouteCell, encodeRouteGeometry, encodeRouteOverlay, encodeRouteRoot
} from "../examples/osm-geo/clients/route_graph.js";
import { openRouteGraph } from "../examples/osm-geo/clients/route_graph_query.js";

test("shared geometry masks select only this profile, in stable order", () => {
  const bytes = [82, 70, 82, 80, 2, 0];
  for (let mask = 1; mask <= 7; mask++) bytes.push(6, 1, 2, 2 * mask, 0, 2, 0);
  const raw = Uint8Array.from(bytes);
  for (const [profile, masks] of Object.entries({
    car: [1, 3, 5, 7], bike: [2, 3, 6, 7], foot: [4, 5, 6, 7]
  })) {
    const { polylines } = decodeRouteGeometry(raw, profile);
    assert.deepEqual(polylines.map(line => line[0]), masks);
  }
  assert.throws(() => decodeRouteGeometry(raw), /profile/);
  assert.throws(() => decodeRouteGeometry(raw.slice(0, -1), "bike"), /Truncated/);
});

// Two directed roads. The first bends at the halfway point.
function fixture() {
  const parts = [];
  let offset = 0;
  function member(data) {
    const bytes = gzipSync(data);
    const value = createHash("sha256").update(bytes).digest("hex");
    const pointer = { packIndex: 0, offset, length: bytes.length, logicalLength: data.length, checksum: { value } };
    parts.push(bytes);
    offset += bytes.length;
    return pointer;
  }
  const pointer = member(encodeRouteCell({
    cellId: 0, firstNode: 0, nodeCount: 3,
    latE7: [0, 10000, 20000], lonE7: [0, 10000, 10000], rowStart: [0, 1, 2, 2],
    targets: [1, 2], weights: [200, 100], distsDm: [2000, 1000], nameIds: [0, 1], geomRefs: [0, 2]
  }));
  const lines = encodeRouteGeometry({ cellId: 0, polylines: [
    [0, 0, 0, 10000, 10000, 10000], [10000, 10000, 20000, 10000]
  ] }).slice(6);
  const geometryPointer = member(Uint8Array.of(82, 70, 82, 80, 2, 0, 0, 0, 0, 0, 0, lines.length, ...lines, 0));
  const top = member(encodeRouteOverlay({ level: 1, cellId: 0, nodes: [], rowStart: [0] }));
  const bbox = { minLat: 0, maxLat: 20000, minLon: 0, maxLon: 10000 };
  const root = gzipSync(encodeRouteRoot({
    nodeCount: 3, edgeCount: 2, profile: "bike", levelFanouts: [], levels: [],
    shards: [{ id: "test", dir: "objects", packs: ["pack"] }], namesFile: "names",
    leaves: [{ firstNode: 0, nodeCount: 3, bbox, shardIndex: 0, pointer, geometryPointer }],
    topOverlay: { shardIndex: 0, pointers: [top] }
  }));
  const manifest = { format: "rfroute-multi-v1", profiles: {
    bike: { root: "root", profile: "bike" }, foot: { root: "root", profile: "foot" }
  } };
  const files = { "manifest.json": Buffer.from(JSON.stringify(manifest)), root, names: gzipSync('["Bend","Straight"]') };
  const pack = Buffer.concat(parts);
  return { inflate: gunzipSync, io: {
    readFile: async path => files[path],
    readRange: async (_, start, size) => pack.subarray(start, start + size)
  } };
}

test("joint manifest rejects missing and mismatched networks", async () => {
  const config = fixture();
  await assert.rejects(openRouteGraph(config), /profile/);
  await assert.rejects(openRouteGraph({ ...config, profile: "car" }), /profile/);
  await assert.rejects(openRouteGraph({ ...config, profile: "foot" }), /profile/);
});

test("partial roads preserve bends and count the travelled distance exactly once", async () => {
  const graph = await openRouteGraph({ ...fixture(), profile: "bike" });
  const from = { lat: 0, lon: 0.0005 };
  for (const [lat, meters] of [[0.0005, 100], [0.0015, 200]]) {
    const route = await graph.route({ from, to: { lat, lon: 0.001 } });
    assert.ok(Math.abs(route.distanceMeters - meters) < 0.01);
    assert.equal(route.seconds, meters / 10);
    assert.deepEqual(route.geometry[0], [0, 0.0005]);
    assert.deepEqual(route.geometry[1], [0, 0.001]);
    assert.deepEqual(route.geometry.at(-1), [lat, 0.001]);
    assert.ok(Math.abs(route.steps.reduce((n, s) => n + s.meters, 0) - meters) < 0.01);
  }
});

test("compact cells reuse reversed bends, crossing endpoints and stable reference IDs", () => {
  const encoded = encodeRouteCell({
    cellId: 3, firstNode: 8, nodeCount: 2,
    latE7: [40, 10], lonE7: [30, 20], rowStart: [0, 1, 3],
    targets: [9, 8, 15], weights: [1, 1, 3], distsDm: [3, 3, 6],
    nameIds: [0, 0, 0], geomRefs: [1, 2, 0], extLat: [0, 0, 70], extLon: [0, 0, 22]
  });
  encoded[4] = 15;
  const bytes = Uint8Array.of(...encoded, 1, 20, 9, 0);
  const { geomRefs, geometry } = decodeRouteCell(bytes);
  assert.deepEqual([...geomRefs], [1, 0, 2]);
  assert.deepEqual([...edgePolyline(1, geometry)], [40, 30, 20, 15, 10, 20]);
  assert.deepEqual([...edgePolyline(0, geometry)], [10, 20, 20, 15, 40, 30]);
  assert.deepEqual([...edgePolyline(2, geometry)], [10, 20, 70, 22]);
  assert.throws(() => decodeRouteCell(bytes.slice(0, -1)), /shape/);
});

test("compact regular and top shortcuts retain cost, target order and restrictions", () => {
  // Two rows share target 1. The second cost uses a negative residual.
  const raw = Uint8Array.of(82,70,82,79,4,1,0,2,0,1,3, 2,2,20,7,3, 1,9,0, 1,0,3,1);
  const graph = decodeRouteOverlay(raw);
  assert.deepEqual([...graph.weights], [10, 5, 8]);
  assert.deepEqual([...graph.targetIndex], [1, 0, 1]);
  assert.deepEqual([...graph.limits], [3, 0, 0]);
  assert.deepEqual([...graph.pathFlags], [1, 0, 0]);
  assert.deepEqual([...graph.isClique], [1, 0, 1]);
  const slice = decodeRouteTopSlice(Uint8Array.of(82,70,84,83,2,1,0,2,3, 8,2,2,20,7,3, 1,9,0, 1,1,0,3,1));
  assert.deepEqual([...slice.targets], [9, 8, 9]);
  assert.deepEqual(slice.weights, graph.weights);
  assert.throws(() => decodeRouteOverlay(raw.slice(0,-1)), /shortcut/);
});

test("route HTTP io counts full body bytes on HTTP 200 and clearCaches clears all caches", async () => {
  const { createRouteGraphHttpIo } = await import("../examples/osm-geo/clients/route_graph_query.js");
  const fullBody = new Uint8Array(1000);
  const httpIo = createRouteGraphHttpIo("https://example.test/graph", {
    fetch: async () => new Response(fullBody, { status: 200 })
  });
  const sliced = await httpIo.readRange("objects/0000.bin.gz", 100, 50);
  assert.equal(sliced.length, 50);
  assert.equal(httpIo.counters.bytes, 1000, "HTTP 200 full-body response charges full body length");

  const config = fixture();
  const engine = await openRouteGraph({ ...config, profile: "bike" });
  const first = await engine.route({ from: { lat: 0, lon: 0 }, to: { lat: 0.002, lon: 0.001 } });
  const fetchesAfterFirst = engine.stats().objectFetches;
  assert.ok(fetchesAfterFirst > 0);
  engine.clearCaches();
  const second = await engine.route({ from: { lat: 0, lon: 0 }, to: { lat: 0.002, lon: 0.001 } });
  assert.equal(second.seconds, first.seconds);
  assert.ok(engine.stats().objectFetches > fetchesAfterFirst, "clearCaches evicted object/cell/overlay/geometry/snap caches");
});

test("typed MinHeap, edgePolylineView, approachBearing final segment, and departureMoment date-only", async () => {
  const { MinHeap, edgePolylineView } = await import("../examples/osm-geo/clients/route_graph.js");
  const heap = new MinHeap();
  for (const [w, v] of [[50, 5], [10, 1], [30, 3], [20, 2], [40, 4], [10, 6]]) heap.push(w, v);
  const popped = [];
  while (heap.size) popped.push(heap.pop());
  assert.deepEqual(popped.slice(0, 2).sort((a, b) => a - b), [1, 6]);
  assert.deepEqual(popped.slice(2), [2, 3, 4, 5]);

  const geom = { polylines: [new Int32Array([10, 20, 20, 15, 40, 30])] };
  const rev = edgePolylineView(1, geom);
  assert.equal(rev.pointCount, 3);
  assert.deepEqual([rev.latAt(0), rev.lonAt(0), rev.latAt(1), rev.lonAt(1), rev.latAt(2), rev.lonAt(2)], [40, 30, 20, 15, 10, 20]);

  // Fixture edge 0 bends East (0,0 -> 0,10000) then North (0,10000 -> 10000,10000).
  // Edge 1 continues straight North (10000,10000 -> 20000,10000).
  // With final-segment approachBearing (North, 0°), continuesAhead is true -> endOfRoad is false.
  // Old bug used segment 0 (East, 90°), wrongly reporting endOfRoad: true!
  const engine = await openRouteGraph({ ...fixture(), profile: "bike" });
  const routed = await engine.route({
    from: { lat: 0, lon: 0 },
    to: { lat: 0.002, lon: 0.001 },
    departAt: "2026-06-15"
  });
  assert.equal(routed.steps.length, 2);
  assert.equal(routed.steps[1].endOfRoad, false, "final incoming segment points straight into outgoing edge");
});

test("route_federation single-region matrix fast-paths native matrix()", async () => {
  const { openRouteCatalogUrl } = await import("../examples/osm-geo/clients/route_federation.js");
  let matrixCalls = 0;
  let routeCalls = 0;
  const catalog = {
    format: "rangefind-route-catalog-v1",
    indexes: [{
      region: "test",
      profile: "car",
      base: "./test/",
      bbox: [45, -74, 46, -73],
      neighbors: []
    }]
  };
  const fed = await openRouteCatalogUrl("https://example.test/routes/catalog.json", {
    fetch: async () => new Response(JSON.stringify(catalog), { status: 200 }),
    openGraph: async () => ({
      route: async () => { routeCalls++; return { seconds: 99, stats: {} }; },
      matrix: async ({ points }) => {
        matrixCalls++;
        return {
          seconds: points.map((_, i) => points.map((__, j) => (i === j ? 0 : 12))),
          stats: { objectFetches: 1, bytesFetched: 10 }
        };
      }
    })
  });
  const result = await fed.matrix({
    points: [{ lat: 45.5, lon: -73.5 }, { lat: 45.6, lon: -73.6 }, { lat: 45.7, lon: -73.7 }]
  });
  assert.equal(matrixCalls, 1, "single-region matrix delegates to native graph matrix()");
  assert.equal(routeCalls, 0);
  assert.equal(result.seconds[0][2], 12);
});
