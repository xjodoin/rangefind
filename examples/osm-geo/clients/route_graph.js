// Static route-graph formats (rfroutegraph-v1).
//
// A road network is partitioned into contiguous KD leaf cells over a
// locality-preserving node order, grouped into nested parent cells. Three
// object kinds ship on disk, every one range-addressed, gzipped, and
// SHA-256 checksummed like every other Rangefind lane:
//
// - cell blocks (RFRC): raw directed edges of one leaf cell, with per-edge
//   weights, distances, street-name ids, and polyline geometry;
// - overlay blocks (RFRO): the overlay graph of one parent cell — child
//   boundary-node cliques plus the original edges crossing between children;
// - the root (RFRT): leaf bboxes, node ranges, shard and pack tables, and
//   object pointers for every cell and overlay block.
//
// The query engine (route_graph_query.js) fetches a bounded object set per
// query: endpoint leaves and ancestors in one wave, then country-scale top
// slices only when the search frontier reaches their hierarchy cells.

import { fixedWidth, pushVarint, readFixedInt, readVarint, writeFixedInt } from "./binary.js";
import { assertMagic, pushUtf8, readUtf8 } from "./codec.js";

export const ROUTE_GRAPH_FORMAT = "rfroutegraph-v1";
export const ROUTE_ROOT_MAGIC = [0x52, 0x46, 0x52, 0x54]; // RFRT
export const ROUTE_CELL_MAGIC = [0x52, 0x46, 0x52, 0x43]; // RFRC
export const ROUTE_OVERLAY_MAGIC = [0x52, 0x46, 0x52, 0x4f]; // RFRO
export const ROUTE_TOP_SLICE_MAGIC = [0x52, 0x46, 0x54, 0x53]; // RFTS
export const ROUTE_GEOMETRY_MAGIC = [0x52, 0x46, 0x52, 0x50]; // RFRP
const ROOT_VERSION = 12;
const CELL_VERSION = 14;
// Cell blocks are rebuild-only derived data. Root v12 alone retains v11 read
// compatibility so a rolling catalog can reference both generations while
// country graphs publish independently.
const OVERLAY_VERSION = 3;
const TOP_SLICE_VERSION = 1;
const GEOMETRY_VERSION = 1;

// Integer time-of-day metric: factors are time multipliers scaled by 1000,
// applied identically at build (cliques) and query (raw edges) so bucketed
// searches stay exact.
export function bucketWeight(weightDs, classCode, factors) {
  const factor = factors[classCode] ?? 1000;
  if (factor === 1000) return weightDs;
  return Math.max(1, Math.round((weightDs * factor) / 1000));
}

function pushZigzag(out, value) {
  pushVarint(out, value < 0 ? -value * 2 - 1 : value * 2);
}

function readZigzag(bytes, state) {
  const raw = readVarint(bytes, state);
  return raw % 2 === 1 ? -(raw + 1) / 2 : raw / 2;
}

function pushChecksum(out, checksum) {
  const hex = checksum?.value || "";
  if (hex.length !== 64) throw new Error("Route graph object pointers require a sha256 checksum.");
  for (let i = 0; i < 32; i++) out.push(parseInt(hex.slice(i * 2, i * 2 + 2), 16));
}

function readChecksum(bytes, state) {
  let hex = "";
  for (let i = 0; i < 32; i++) hex += bytes[state.pos + i].toString(16).padStart(2, "0");
  state.pos += 32;
  return { algorithm: "sha256", value: hex };
}

function pushPointer(out, pointer) {
  pushVarint(out, pointer.packIndex);
  pushVarint(out, pointer.offset);
  pushVarint(out, pointer.length);
  pushVarint(out, pointer.logicalLength ?? 0);
  pushChecksum(out, pointer.checksum);
}

function readPointer(bytes, state) {
  const packIndex = readVarint(bytes, state);
  const offset = readVarint(bytes, state);
  const length = readVarint(bytes, state);
  const logicalLength = readVarint(bytes, state);
  const checksum = readChecksum(bytes, state);
  return { packIndex, offset, length, logicalLength, checksum };
}

// --- Cell block ---------------------------------------------------------
//
// `cell` is { cellId, firstNode, nodeCount, latE7, lonE7, rowStart, targets,
// weights, distsDm, nameIds, classes, extLat, extLon, geomRefs }. Since v3,
// polylines live in a separate per-leaf geometry object (RFRP below) and
// each edge stores a reference: uniqueIndex * 2 + reversedFlag. The search
// phase fetches only these topology blocks; geometry objects are fetched
// for snapping and for the final route corridor.

export function encodeRouteCell(cell) {
  const out = [...ROUTE_CELL_MAGIC];
  pushVarint(out, CELL_VERSION);
  pushVarint(out, cell.cellId);
  pushVarint(out, cell.firstNode);
  pushVarint(out, cell.nodeCount);
  let minLat = Infinity;
  let minLon = Infinity;
  for (let i = 0; i < cell.nodeCount; i++) {
    if (cell.latE7[i] < minLat) minLat = cell.latE7[i];
    if (cell.lonE7[i] < minLon) minLon = cell.lonE7[i];
  }
  if (!cell.nodeCount) {
    minLat = 0;
    minLon = 0;
  }
  pushZigzag(out, minLat);
  pushZigzag(out, minLon);
  const latDeltas = new Array(cell.nodeCount);
  const lonDeltas = new Array(cell.nodeCount);
  for (let i = 0; i < cell.nodeCount; i++) {
    latDeltas[i] = cell.latE7[i] - minLat;
    lonDeltas[i] = cell.lonE7[i] - minLon;
  }
  const latWidth = fixedWidth(latDeltas);
  const lonWidth = fixedWidth(lonDeltas);
  out.push(latWidth, lonWidth);
  const coords = new Uint8Array(cell.nodeCount * (latWidth + lonWidth));
  for (let i = 0; i < cell.nodeCount; i++) {
    writeFixedInt(coords, i * latWidth, latWidth, latDeltas[i]);
    writeFixedInt(coords, cell.nodeCount * latWidth + i * lonWidth, lonWidth, lonDeltas[i]);
  }
  for (const byte of coords) out.push(byte);
  const edgeCount = cell.rowStart[cell.nodeCount];
  pushVarint(out, edgeCount);
  for (let node = 0; node < cell.nodeCount; node++) {
    const start = cell.rowStart[node];
    const end = cell.rowStart[node + 1];
    pushVarint(out, end - start);
    const from = cell.firstNode + node;
    for (let e = start; e < end; e++) {
      pushZigzag(out, cell.targets[e] - from);
      pushVarint(out, cell.weights[e]);
      pushVarint(out, cell.distsDm[e]);
      pushVarint(out, cell.nameIds[e]);
      pushVarint(out, cell.classes ? cell.classes[e] : 0);
      pushVarint(out, cell.junctions ? cell.junctions[e] : 0);
      // Posted limit in km/h, 0 when the way carries no maxspeed tag. Kept
      // apart from the weight, which also folds in surface and junction
      // penalties and so cannot be read back as a legal limit.
      pushVarint(out, cell.speeds ? cell.speeds[e] : 0);
      // A limit that only applies at certain hours, as a 1-based index into
      // the root's table of conditional windows. School zones are why: a road
      // posted 50 that drops to 30 on school mornings is one road with two
      // limits, and the sign must show whichever is in force. Zero is "always
      // the posted one", which is nearly every edge and costs one byte.
      pushVarint(out, cell.condRules ? cell.condRules[e] : 0);
      // What the signs over this edge say, as a 1-based index into the
      // root's table: the route number, the exit number, and what the slip
      // road leads to. A motorway's *name* is the one thing never written on
      // a sign, so guidance that has only the name has nothing to say.
      pushVarint(out, cell.signs ? cell.signs[e] : 0);
      // What this edge physically will not admit — height, weight, width,
      // length — as a 1-based index into the root's table. Zero is "no posted
      // limit", which is nearly every edge in the world and costs one byte.
      //
      // Kept off the weight deliberately. A limit is not a cost: a van that
      // is 3.4 m tall does not take a 3.2 m bridge slowly, it does not take
      // it at all, and pricing the two the same is how a router sends a
      // courier under a bridge their vehicle will not clear.
      pushVarint(out, cell.limits ? cell.limits[e] : 0);
      // When this turn is shut, as a 1-based index into the root's ban table.
      // The overlays above it are already built per bucket with the ban
      // priced in; this is the same fact on the roads themselves, so the
      // shortcut and the street it stands for cannot disagree.
      pushVarint(out, cell.bans ? cell.bans[e] : 0);
      // What passing here costs, as a 1-based index into the root's table.
      pushVarint(out, cell.charges ? cell.charges[e] : 0);
      // What the overhead panel says above each lane of this approach, as a
      // 1-based index into the root's table. The arrows say which movements
      // a lane allows; only this says where any of them goes.
      pushVarint(out, cell.laneSigns ? cell.laneSigns[e] : 0);
      // Which approach lanes actually reach this turning, bit 0 leftmost.
      // Zero is "the map did not say", and guidance falls back to inferring
      // it from the arrows — a good guess, and still a guess.
      pushVarint(out, cell.laneReach ? cell.laneReach[e] : 0);
      // Flag byte. Bit 0: this edge runs inside a roundabout, which is a
      // maneuver rather than a road and cannot be inferred from geometry.
      pushVarint(out, cell.flags ? cell.flags[e] : 0);
      // Lane movements for this edge, left to right. Jagged because most
      // edges have none: an untagged edge costs the single zero that says so.
      const lanes = cell.lanes ? cell.lanes[e] : null;
      const laneCount = lanes ? Math.min(lanes.length, 255) : 0;
      pushVarint(out, laneCount);
      for (let i = 0; i < laneCount; i++) pushVarint(out, lanes[i] & 0xff);
      // Why each of those lanes is not the driver's — bus, HOV, taxi, cycle,
      // closed — or 0 where it is theirs. Written beside the arrows rather
      // than in a column of its own because it is indexed by lane, and the
      // one thing that must never drift is which lane a label describes.
      const laneAccess = cell.laneAccess ? cell.laneAccess[e] : null;
      for (let i = 0; i < laneCount; i++) pushVarint(out, laneAccess?.[i] || 0);
      const external = cell.targets[e] < cell.firstNode || cell.targets[e] >= cell.firstNode + cell.nodeCount;
      if (external) {
        // Cross-cell edges carry their far endpoint so snapping and
        // geometry never need the neighboring cell for this edge alone.
        pushZigzag(out, (cell.extLat ? cell.extLat[e] : 0) - cell.latE7[node]);
        pushZigzag(out, (cell.extLon ? cell.extLon[e] : 0) - cell.lonE7[node]);
      }
      pushVarint(out, cell.geomRefs[e]);
    }
  }
  return Uint8Array.from(out);
}

export function decodeRouteCell(bytes) {
  assertMagic(bytes, ROUTE_CELL_MAGIC, "Invalid Rangefind route cell block.");
  const state = { pos: ROUTE_CELL_MAGIC.length };
  const version = readVarint(bytes, state);
  if (version !== CELL_VERSION && version !== 15) {
    throw new Error(`Unsupported route cell version ${version}.`);
  }
  const hasLanes = version >= 6;
  const cellId = readVarint(bytes, state);
  const firstNode = readVarint(bytes, state);
  const nodeCount = readVarint(bytes, state);
  const minLat = readZigzag(bytes, state);
  const minLon = readZigzag(bytes, state);
  const latWidth = bytes[state.pos++];
  const lonWidth = bytes[state.pos++];
  const latE7 = new Int32Array(nodeCount);
  const lonE7 = new Int32Array(nodeCount);
  for (let i = 0; i < nodeCount; i++) {
    latE7[i] = minLat + readFixedInt(bytes, state.pos + i * latWidth, latWidth);
    lonE7[i] = minLon + readFixedInt(bytes, state.pos + nodeCount * latWidth + i * lonWidth, lonWidth);
  }
  state.pos += nodeCount * (latWidth + lonWidth);
  const edgeCount = readVarint(bytes, state);
  const rowStart = new Uint32Array(nodeCount + 1);
  const targets = new Uint32Array(edgeCount);
  const weights = new Uint32Array(edgeCount);
  const distsDm = new Uint32Array(edgeCount);
  const nameIds = new Uint32Array(edgeCount);
  const classes = new Uint8Array(edgeCount);
  const junctions = new Uint8Array(edgeCount);
  const speeds = new Uint8Array(edgeCount);
  const condRules = new Uint8Array(edgeCount);
  const signs = new Uint32Array(edgeCount);
  const limits = new Uint32Array(edgeCount);
  const bans = new Uint32Array(edgeCount);
  const charges = new Uint32Array(edgeCount);
  const laneSigns = new Uint32Array(edgeCount);
  const laneReach = new Uint32Array(edgeCount);
  const flags = new Uint8Array(edgeCount);
  const laneOffsets = new Uint32Array(edgeCount + 1);
  const laneMasks = [];
  const laneAccess = [];
  const extLat = new Int32Array(edgeCount);
  const extLon = new Int32Array(edgeCount);
  const geomRefs = new Uint32Array(edgeCount);
  const shapeSources = version === 15 ? new Uint32Array(edgeCount) : null;
  let shapeCount = 0;
  let cursor = 0;
  for (let node = 0; node < nodeCount; node++) {
    const degree = readVarint(bytes, state);
    rowStart[node + 1] = rowStart[node] + degree;
    const from = firstNode + node;
    for (let i = 0; i < degree; i++) {
      targets[cursor] = from + readZigzag(bytes, state);
      weights[cursor] = readVarint(bytes, state);
      distsDm[cursor] = readVarint(bytes, state);
      nameIds[cursor] = readVarint(bytes, state);
      classes[cursor] = readVarint(bytes, state);
      junctions[cursor] = readVarint(bytes, state);
      speeds[cursor] = readVarint(bytes, state);
      condRules[cursor] = readVarint(bytes, state);
      signs[cursor] = readVarint(bytes, state);
      limits[cursor] = readVarint(bytes, state);
      bans[cursor] = readVarint(bytes, state);
      charges[cursor] = readVarint(bytes, state);
      laneSigns[cursor] = readVarint(bytes, state);
      laneReach[cursor] = readVarint(bytes, state);
      flags[cursor] = readVarint(bytes, state);
      if (hasLanes) {
        const laneCount = readVarint(bytes, state);
        for (let i = 0; i < laneCount; i++) laneMasks.push(readVarint(bytes, state));
        for (let i = 0; i < laneCount; i++) laneAccess.push(readVarint(bytes, state));
      }
      laneOffsets[cursor + 1] = laneMasks.length;
      const external = targets[cursor] < firstNode || targets[cursor] >= firstNode + nodeCount;
      if (external) {
        extLat[cursor] = latE7[node] + readZigzag(bytes, state);
        extLon[cursor] = lonE7[node] + readZigzag(bytes, state);
      }
      const ref = readVarint(bytes, state);
      if (shapeSources) {
        const back = Math.floor(ref / 2);
        if (back > shapeCount || cursor >= edgeCount) throw new Error("Invalid route shape reference");
        geomRefs[cursor] = (shapeCount - back) * 2 + (ref & 1);
        if (!back) shapeSources[shapeCount++] = node;
      } else geomRefs[cursor] = ref;
      cursor++;
    }
  }
  let geometry;
  if (shapeSources) {
    // Each reference is assigned in first-encounter order. Endpoint
    // coordinates come from the same cell, even on boundary crossings.
    const polylines = new Array(shapeCount);
    for (let edge = 0, id = 0; id < shapeCount; id++, edge++) {
      while (edge < edgeCount && (geomRefs[edge] >>> 1) !== id) edge++;
      if (edge === edgeCount || state.pos >= bytes.length) throw new Error("Missing route shape");
      const n = readVarint(bytes, state);
      if (n * 2 > bytes.length - state.pos) throw new Error("Invalid route shape size");
      const line = new Int32Array(n * 2 + 4);
      const a = shapeSources[id], b = targets[edge] - firstNode;
      const external = b < 0 || b >= nodeCount;
      const reverse = geomRefs[edge] & 1;
      const start = reverse ? line.length - 2 : 0;
      const end = line.length - 2 - start;
      line[start] = latE7[a];
      line[start+1] = lonE7[a];
      line[end] = external ? extLat[edge] : latE7[b];
      line[end+1] = external ? extLon[edge] : lonE7[b];
      for (let j = 2; j < line.length - 2; j += 2) {
        const lat = line[j-2] + readZigzag(bytes, state);
        const lon = line[j-1] + readZigzag(bytes, state);
        if (Math.abs(lat) > 9e8 || Math.abs(lon) > 18e8) throw new Error("Invalid route shape point");
        line[j] = lat;
        line[j+1] = lon;
      }
      polylines[id] = line;
    }
    geometry = {cellId, polylines};
  }
  if (cursor !== edgeCount || state.pos !== bytes.length) throw new Error("Trailing or incomplete bytes in Rangefind route cell block.");
  return {
    cellId, firstNode, nodeCount, latE7, lonE7, rowStart, targets, weights, distsDm,
    nameIds, classes, junctions, speeds, condRules, signs, limits, bans, charges, laneSigns, laneReach, flags,
    laneOffsets, laneMasks: Uint8Array.from(laneMasks), laneAccess: Uint8Array.from(laneAccess),
    extLat, extLon, geomRefs, geometry
  };
}

// --- Geometry object ----------------------------------------------------
//
// One per leaf cell: the deduplicated polylines its edges reference. Each
// polyline is a full point chain (both endpoints included) stored in a
// canonical direction — approach copies of one road edge and the two
// directions of a two-way road all share a single entry. First points are
// delta-encoded against the previous polyline's first point.

export function encodeRouteGeometry(geometry) {
  const out = [...ROUTE_GEOMETRY_MAGIC];
  pushVarint(out, GEOMETRY_VERSION);
  pushVarint(out, geometry.cellId);
  pushVarint(out, geometry.polylines.length);
  let prevLat = 0;
  let prevLon = 0;
  for (const points of geometry.polylines) {
    const count = points.length / 2;
    pushVarint(out, count);
    pushZigzag(out, points[0] - prevLat);
    pushZigzag(out, points[1] - prevLon);
    for (let i = 1; i < count; i++) {
      pushZigzag(out, points[i * 2] - points[(i - 1) * 2]);
      pushZigzag(out, points[i * 2 + 1] - points[(i - 1) * 2 + 1]);
    }
    prevLat = points[0];
    prevLon = points[1];
  }
  return Uint8Array.from(out);
}

export function decodeRouteGeometry(bytes, profile) {
  if (bytes[3] === ROUTE_CELL_MAGIC[3] && bytes[4] === 15) return decodeRouteCell(bytes).geometry;
  assertMagic(bytes, ROUTE_GEOMETRY_MAGIC, "Invalid Rangefind route geometry block.");
  const state = { pos: ROUTE_GEOMETRY_MAGIC.length };
  const version = readVarint(bytes, state);
  if (version !== GEOMETRY_VERSION && version !== 2) throw new Error(`Unsupported route geometry version ${version}.`);
  const cellId = readVarint(bytes, state);
  if (version === 1) return { cellId, polylines: decodeLines(bytes, state) };
  const bit = profile === "car" ? 1 : profile === "bike" ? 2 : profile === "foot" ? 4 : 0;
  if (!bit) throw new Error("Shared geometry requires a routing profile");
  const polylines = [];
  for (let mask = 1; mask <= 7; mask++) {
    const length = readVarint(bytes, state);
    const end = state.pos + length;
    if (end > bytes.length) throw new Error("Truncated shared geometry");
    if (length && (mask & bit)) {
      for (const line of decodeLines(bytes.subarray(state.pos, end), { pos: 0 })) polylines.push(line);
    }
    state.pos = end;
  }
  if (state.pos !== bytes.length) throw new Error("Trailing shared geometry bytes");
  return { cellId, polylines };
}

function decodeLines(bytes, state) {
  const count = readVarint(bytes, state);
  if (count > bytes.length - state.pos) throw new Error("Invalid geometry count");
  const polylines = new Array(count);
  let prevLat = 0;
  let prevLon = 0;
  for (let p = 0; p < count; p++) {
    const length = readVarint(bytes, state) * 2;
    if (!length || length > bytes.length - state.pos) throw new Error("Invalid geometry length");
    const points = new Int32Array(length);
    points[0] = prevLat + readZigzag(bytes, state);
    points[1] = prevLon + readZigzag(bytes, state);
    for (let i = 2; i < points.length; i += 2) {
      points[i] = points[i - 2] + readZigzag(bytes, state);
      points[i + 1] = points[i - 1] + readZigzag(bytes, state);
    }
    prevLat = points[0];
    prevLon = points[1];
    polylines[p] = points;
  }
  if (state.pos !== bytes.length) throw new Error("Trailing bytes in Rangefind route geometry block.");
  return polylines;
}

// Resolves an edge's geometry reference against its leaf's geometry block:
// [latE7, lonE7, ...] pairs oriented in the edge's travel direction.
export function edgePolyline(geomRef, geometryBlock) {
  const canonical = geometryBlock.polylines[geomRef >>> 1];
  if (!(geomRef & 1)) return canonical;
  const points = new Int32Array(canonical.length);
  for (let i = 0; i < canonical.length; i += 2) {
    points[i] = canonical[canonical.length - 2 - i];
    points[i + 1] = canonical[canonical.length - 1 - i];
  }
  return points;
}

// --- Overlay block ------------------------------------------------------
//
// `overlay` is { level, cellId, nodes (sorted global ids), rowStart,
// targetIndex (into nodes), weights, isClique }. Clique edges shortcut
// through one child cell; crossing edges are original graph edges whose
// endpoints live in different children.

export function encodeRouteOverlay(overlay) {
  const varintLength = value => {
    let number = Math.max(0, Math.floor(value));
    let length = 1;
    while (number >= 0x80) {
      number = Math.floor(number / 0x80);
      length++;
    }
    return length;
  };
  const zigzag = value => (value < 0 ? -value * 2 - 1 : value * 2);
  const edgeCount = overlay.rowStart[overlay.nodes.length];

  // A JavaScript Array has a hard 2^32-1 element ceiling and stores each
  // byte as a tagged value. Japan's cycling top overlay crossed that ceiling
  // after all expensive graph work was complete. Measure once and write into
  // one exact byte column instead: identical wire bytes, no geometric array
  // growth, and one byte of memory per encoded byte rather than eight.
  let byteLength = ROUTE_OVERLAY_MAGIC.length
    + varintLength(OVERLAY_VERSION)
    + varintLength(overlay.level)
    + varintLength(overlay.cellId)
    + varintLength(overlay.nodes.length)
    + varintLength(edgeCount);
  let previous = 0;
  for (const node of overlay.nodes) {
    byteLength += varintLength(node - previous);
    previous = node;
  }
  for (let node = 0; node < overlay.nodes.length; node++) {
    const start = overlay.rowStart[node];
    const end = overlay.rowStart[node + 1];
    byteLength += varintLength(end - start);
    for (let e = start; e < end; e++) {
      byteLength += varintLength(zigzag(overlay.targetIndex[e] - node));
      byteLength += varintLength(overlay.weights[e] * 2 + (overlay.isClique[e] ? 1 : 0));
      byteLength += varintLength(overlay.limits ? overlay.limits[e] : 0);
      byteLength += varintLength(overlay.pathFlags ? overlay.pathFlags[e] : 0);
    }
  }
  if (!Number.isSafeInteger(byteLength)) throw new Error("Route overlay exceeds the safe binary length.");

  const out = new Uint8Array(byteLength);
  out.set(ROUTE_OVERLAY_MAGIC);
  let cursor = ROUTE_OVERLAY_MAGIC.length;
  const writeVarint = value => {
    let number = Math.max(0, Math.floor(value));
    while (number >= 0x80) {
      out[cursor++] = (number % 0x80) | 0x80;
      number = Math.floor(number / 0x80);
    }
    out[cursor++] = number;
  };
  writeVarint(OVERLAY_VERSION);
  writeVarint(overlay.level);
  writeVarint(overlay.cellId);
  writeVarint(overlay.nodes.length);
  previous = 0;
  for (const node of overlay.nodes) {
    writeVarint(node - previous);
    previous = node;
  }
  writeVarint(edgeCount);
  for (let node = 0; node < overlay.nodes.length; node++) {
    const start = overlay.rowStart[node];
    const end = overlay.rowStart[node + 1];
    writeVarint(end - start);
    for (let e = start; e < end; e++) {
      writeVarint(zigzag(overlay.targetIndex[e] - node));
      writeVarint(overlay.weights[e] * 2 + (overlay.isClique[e] ? 1 : 0));
      writeVarint(overlay.limits ? overlay.limits[e] : 0);
      writeVarint(overlay.pathFlags ? overlay.pathFlags[e] : 0);
    }
  }
  if (cursor !== byteLength) throw new Error(`Route overlay encoder length mismatch (${cursor} != ${byteLength}).`);
  return out;
}

// Country-scale roots use source-row slices rather than one monolithic
// overlay. Targets stay as global node ids, so a slice is independently
// useful and the query engine can fetch/inflate it only when its frontier
// reaches that hierarchy cell.
export function encodeRouteTopSlice(overlay, start, end, cellId) {
  const varintLength = value => {
    let number = Math.max(0, Math.floor(value));
    let length = 1;
    while (number >= 0x80) {
      number = Math.floor(number / 0x80);
      length++;
    }
    return length;
  };
  const zigzag = value => (value < 0 ? -value * 2 - 1 : value * 2);
  let rowCount = 0;
  let edgeCount = 0;
  let previousNode = 0;
  let byteLength = ROUTE_TOP_SLICE_MAGIC.length
    + varintLength(TOP_SLICE_VERSION)
    + varintLength(overlay.level)
    + varintLength(cellId);
  for (let row = start; row < end; row++) {
    const degree = overlay.rowStart[row + 1] - overlay.rowStart[row];
    if (!degree) continue;
    const node = overlay.nodes[row];
    rowCount++;
    edgeCount += degree;
    byteLength += varintLength(node - previousNode) + varintLength(degree);
    previousNode = node;
    for (let edge = overlay.rowStart[row]; edge < overlay.rowStart[row + 1]; edge++) {
      const target = overlay.nodes[overlay.targetIndex[edge]];
      byteLength += varintLength(zigzag(target - node));
      byteLength += varintLength(overlay.weights[edge] * 2 + (overlay.isClique[edge] ? 1 : 0));
      byteLength += varintLength(overlay.limits ? overlay.limits[edge] : 0);
      byteLength += varintLength(overlay.pathFlags ? overlay.pathFlags[edge] : 0);
    }
  }
  byteLength += varintLength(rowCount) + varintLength(edgeCount);
  if (!Number.isSafeInteger(byteLength)) throw new Error("Route top slice exceeds the safe binary length.");

  const out = new Uint8Array(byteLength);
  out.set(ROUTE_TOP_SLICE_MAGIC);
  let cursor = ROUTE_TOP_SLICE_MAGIC.length;
  const writeVarint = value => {
    let number = Math.max(0, Math.floor(value));
    while (number >= 0x80) {
      out[cursor++] = (number % 0x80) | 0x80;
      number = Math.floor(number / 0x80);
    }
    out[cursor++] = number;
  };
  writeVarint(TOP_SLICE_VERSION);
  writeVarint(overlay.level);
  writeVarint(cellId);
  writeVarint(rowCount);
  writeVarint(edgeCount);
  previousNode = 0;
  for (let row = start; row < end; row++) {
    const degree = overlay.rowStart[row + 1] - overlay.rowStart[row];
    if (!degree) continue;
    const node = overlay.nodes[row];
    writeVarint(node - previousNode);
    writeVarint(degree);
    previousNode = node;
    for (let edge = overlay.rowStart[row]; edge < overlay.rowStart[row + 1]; edge++) {
      writeVarint(zigzag(overlay.nodes[overlay.targetIndex[edge]] - node));
      writeVarint(overlay.weights[edge] * 2 + (overlay.isClique[edge] ? 1 : 0));
      writeVarint(overlay.limits ? overlay.limits[edge] : 0);
      writeVarint(overlay.pathFlags ? overlay.pathFlags[edge] : 0);
    }
  }
  if (cursor !== byteLength) throw new Error(`Route top slice encoder length mismatch (${cursor} != ${byteLength}).`);
  return out;
}

export function decodeRouteTopSlice(bytes) {
  assertMagic(bytes, ROUTE_TOP_SLICE_MAGIC, "Invalid Rangefind route top slice.");
  const state = { pos: ROUTE_TOP_SLICE_MAGIC.length };
  const version = readVarint(bytes, state);
  if (version !== TOP_SLICE_VERSION && version !== 2) throw new Error(`Unsupported route top slice version ${version}.`);
  const level = readVarint(bytes, state);
  const cellId = readVarint(bytes, state);
  const rowCount = readVarint(bytes, state);
  const edgeCount = readVarint(bytes, state);
  const nodes = new Uint32Array(rowCount);
  const rowStart = new Uint32Array(rowCount + 1);
  const targets = new Uint32Array(edgeCount);
  const weights = new Uint32Array(edgeCount);
  const isClique = new Uint8Array(edgeCount);
  const limits = new Uint32Array(edgeCount);
  const pathFlags = new Uint8Array(edgeCount);
  let previousNode = 0;
  const predictor = version === 2 ? new Uint32Array(4096) : null;
  let cursor = 0;
  for (let row = 0; row < rowCount; row++) {
    previousNode += readVarint(bytes, state);
    nodes[row] = previousNode;
    const degree = readVarint(bytes, state);
    rowStart[row + 1] = rowStart[row] + degree;
    let last = previousNode, delta = 0;
    for (let i = 0; i < degree; i++) {
      if (predictor) {
        last += readZigzag(bytes, state);
        delta += readZigzag(bytes, state);
        const cost = predictor[last & 4095] + delta;
        if (last < 0 || last >= 0x100000000 || cost < 0 || cost > 0xffffffff ||
            cursor >= edgeCount || state.pos >= bytes.length) throw new Error("Invalid shortcut");
        targets[cursor] = last;
        predictor[last & 4095] = weights[cursor] = cost;
        const flags = readVarint(bytes, state);
        isClique[cursor] = flags & 1;
        if (flags & 2) limits[cursor] = readVarint(bytes, state);
        pathFlags[cursor++] = flags >>> 2;
        continue;
      }
      targets[cursor] = previousNode + readZigzag(bytes, state);
      const packed = readVarint(bytes, state);
      weights[cursor] = Math.floor(packed / 2);
      isClique[cursor] = packed % 2;
      limits[cursor] = readVarint(bytes, state);
      pathFlags[cursor] = readVarint(bytes, state);
      cursor++;
    }
  }
  if (cursor !== edgeCount || state.pos !== bytes.length) throw new Error("Trailing or incomplete bytes in Rangefind route top slice.");
  return { level, cellId, nodes, rowStart, targets, weights, isClique, limits, pathFlags };
}

export function decodeRouteOverlay(bytes) {
  assertMagic(bytes, ROUTE_OVERLAY_MAGIC, "Invalid Rangefind route overlay block.");
  const state = { pos: ROUTE_OVERLAY_MAGIC.length };
  const version = readVarint(bytes, state);
  if (version !== OVERLAY_VERSION && version !== 4) throw new Error(`Unsupported route overlay version ${version}.`);
  const level = readVarint(bytes, state);
  const cellId = readVarint(bytes, state);
  const nodeCount = readVarint(bytes, state);
  const nodes = new Uint32Array(nodeCount);
  let previous = 0;
  for (let i = 0; i < nodeCount; i++) {
    previous += readVarint(bytes, state);
    nodes[i] = previous;
  }
  const edgeCount = readVarint(bytes, state);
  const rowStart = new Uint32Array(nodeCount + 1);
  const targetIndex = new Uint32Array(edgeCount);
  const weights = new Uint32Array(edgeCount);
  const limits = new Uint32Array(edgeCount);
  const pathFlags = new Uint8Array(edgeCount);
  const isClique = new Uint8Array(edgeCount);
  const predictor = version === 4 ? new Uint32Array(4096) : null;
  let cursor = 0;
  for (let node = 0; node < nodeCount; node++) {
    const degree = readVarint(bytes, state);
    rowStart[node + 1] = rowStart[node] + degree;
    let last = node, delta = 0;
    for (let i = 0; i < degree; i++) {
      if (predictor) {
        last += readZigzag(bytes, state);
        delta += readZigzag(bytes, state);
        const cost = predictor[last & 4095] + delta;
        if (last < 0 || last >= nodeCount || cost < 0 || cost > 0xffffffff ||
            cursor >= edgeCount || state.pos >= bytes.length) throw new Error("Invalid shortcut");
        targetIndex[cursor] = last;
        predictor[last & 4095] = weights[cursor] = cost;
        const flags = readVarint(bytes, state);
        isClique[cursor] = flags & 1;
        if (flags & 2) limits[cursor] = readVarint(bytes, state);
        pathFlags[cursor++] = flags >>> 2;
        continue;
      }
      targetIndex[cursor] = node + readZigzag(bytes, state);
      const packed = readVarint(bytes, state);
      weights[cursor] = Math.floor(packed / 2);
      isClique[cursor] = packed % 2;
      limits[cursor] = readVarint(bytes, state);
      pathFlags[cursor] = readVarint(bytes, state);
      cursor++;
    }
  }
  if (cursor !== edgeCount || state.pos !== bytes.length) throw new Error("Incomplete route overlay block.");
  return { level, cellId, nodes, rowStart, targetIndex, weights, limits, pathFlags, isClique };
}

// --- Root ---------------------------------------------------------------
//
// `root` is {
//   sourceHash, nodeCount, edgeCount, levelFanouts, names,
//   shards: [{ id, dir, packs: [fileName] }],
//   leaves: [{ firstNode, nodeCount, bbox: {minLat, maxLat, minLon, maxLon},
//              shardIndex, pointer }],
//   levels: [[{ firstLeaf, leafCount, shardIndex, pointer }], ...],
//   topOverlay: { shardIndex, pointer },
//   namesFile
// }
// levels[0] groups leaves into level-1 cells; the last entry is the level
// whose cells the top overlay connects. Street names live in a separate
// lazily fetched gzipped JSON object so the root stays small.

// Binary min-heap over (weight, value) pairs used by both the builder's
// clique computation and the query engine's multilevel Dijkstra.
export class MinHeap {
  constructor() {
    this.weights = [];
    this.values = [];
  }
  get size() {
    return this.weights.length;
  }
  push(weight, value) {
    const weights = this.weights;
    const values = this.values;
    let index = weights.length;
    weights.push(weight);
    values.push(value);
    while (index > 0) {
      const parent = (index - 1) >> 1;
      if (weights[parent] <= weight) break;
      weights[index] = weights[parent];
      values[index] = values[parent];
      index = parent;
    }
    weights[index] = weight;
    values[index] = value;
  }
  pop() {
    const weights = this.weights;
    const values = this.values;
    const topValue = values[0];
    const lastWeight = weights.pop();
    const lastValue = values.pop();
    if (weights.length > 0) {
      let index = 0;
      for (;;) {
        const left = index * 2 + 1;
        if (left >= weights.length) break;
        const right = left + 1;
        const child = right < weights.length && weights[right] < weights[left] ? right : left;
        if (weights[child] >= lastWeight) break;
        weights[index] = weights[child];
        values[index] = values[child];
        index = child;
      }
      weights[index] = lastWeight;
      values[index] = lastValue;
    }
    return topValue;
  }
  peekWeight() {
    return this.weights.length ? this.weights[0] : Infinity;
  }
}

export function encodeRouteRoot(root) {
  const out = [...ROUTE_ROOT_MAGIC];
  pushVarint(out, ROOT_VERSION);
  pushUtf8(out, ROUTE_GRAPH_FORMAT);
  pushUtf8(out, root.sourceHash || "");
  pushVarint(out, root.nodeCount);
  pushVarint(out, root.edgeCount);
  pushVarint(out, root.levelFanouts.length);
  for (const fanout of root.levelFanouts) pushVarint(out, fanout);
  pushUtf8(out, root.profile || "car");
  pushVarint(out, (root.classes || []).length);
  for (const name of root.classes || []) pushUtf8(out, name);
  // Conditional speed windows, shared by every cell. A province uses a
  // handful, so naming one from an edge costs a byte and the windows
  // themselves are written once.
  const condRules = root.condRules || [];
  pushVarint(out, condRules.length);
  for (const rule of condRules) {
    pushVarint(out, rule.speedKmh & 0xff);
    pushVarint(out, rule.days & 0x7f);
    pushVarint(out, rule.startMinute);
    pushVarint(out, rule.endMinute);
    pushVarint(out, rule.monthStart);
    pushVarint(out, rule.monthEnd);
  }
  // The distinct sign faces edges name by index. Written once for the whole
  // graph because a province's motorways repeat a few thousand between them,
  // and because a step has to be able to say "40 Ouest, sortie 32" without
  // fetching anything a route did not already need.
  const signs = root.signs || [];
  pushVarint(out, signs.length);
  for (const sign of signs) {
    pushUtf8(out, sign.ref || "");
    pushUtf8(out, sign.exit || "");
    pushUtf8(out, sign.destRef || "");
    pushUtf8(out, sign.dest || "");
    // Which numbering scheme posts this number — "CA:QC:A", "US:I", "e-road".
    // A bare number is drawn on a different shield in every country, and this
    // is the only thing in the data that says which.
    pushUtf8(out, sign.network || "");
  }
  // The distinct sets of physical limits edges point at. A whole province
  // repeats a few hundred between them — 3.5 t, 4.0 m, 2.6 m are posted over
  // and over — so they are written once and referenced by index.
  //
  // Centimetres and kilograms, as integers. A limit is a number off a sign
  // and signs are not written to the millimetre; storing it as a float would
  // invite comparing 3.5 against 3.4999998 at the one moment it matters.
  const limits = root.limits || [];
  pushVarint(out, limits.length);
  for (const limit of limits) {
    pushVarint(out, limit.heightCm || 0);
    pushVarint(out, limit.weightKg || 0);
    pushVarint(out, limit.widthCm || 0);
    pushVarint(out, limit.lengthCm || 0);
  }
  // The windows timed turn bans are in force during. Same shape as the
  // conditional speed windows and for the same reason: a city posts the same
  // handful of peak hours over and over.
  // What the tolled and ferried stretches cost, where the map says at all.
  const charges = root.charges || [];
  pushVarint(out, charges.length);
  for (const charge of charges) {
    pushVarint(out, charge.cents);
    pushUtf8(out, charge.currency || "");
  }
  // The distinct lane panels, written once: a motorway repeats the same one
  // across every way of its run up to the interchange.
  const laneSignTable = root.laneSigns || [];
  pushVarint(out, laneSignTable.length);
  for (const panel of laneSignTable) pushUtf8(out, panel);
  const banRules = root.banRules || [];
  pushVarint(out, banRules.length);
  for (const rule of banRules) {
    pushVarint(out, rule.days);
    pushVarint(out, rule.startMinute);
    pushVarint(out, rule.endMinute);
    pushVarint(out, rule.monthStart);
    pushVarint(out, rule.monthEnd);
  }
  const buckets = root.buckets || [{ name: "base", rules: [], factors: [] }];
  pushVarint(out, buckets.length);
  for (const bucket of buckets) {
    pushUtf8(out, bucket.name);
    pushVarint(out, (bucket.rules || []).length);
    for (const rule of bucket.rules || []) {
      out.push(rule.dayMask & 0xff, rule.startHour & 0xff, rule.endHour & 0xff);
    }
    pushVarint(out, (bucket.factors || []).length);
    for (const factor of bucket.factors || []) pushVarint(out, factor);
  }
  pushVarint(out, root.shards.length);
  for (const shard of root.shards) {
    pushUtf8(out, shard.id);
    pushUtf8(out, shard.dir);
    pushVarint(out, shard.packs.length);
    for (const pack of shard.packs) pushUtf8(out, pack);
  }
  pushVarint(out, root.leaves.length);
  for (const leaf of root.leaves) {
    pushVarint(out, leaf.firstNode);
    pushVarint(out, leaf.nodeCount);
    pushZigzag(out, leaf.bbox.minLat);
    pushVarint(out, leaf.bbox.maxLat - leaf.bbox.minLat);
    pushZigzag(out, leaf.bbox.minLon);
    pushVarint(out, leaf.bbox.maxLon - leaf.bbox.minLon);
    pushVarint(out, leaf.shardIndex);
    pushPointer(out, leaf.pointer);
    pushPointer(out, leaf.geometryPointer);
  }
  pushVarint(out, root.levels.length);
  for (const level of root.levels) {
    pushVarint(out, level.length);
    for (const cell of level) {
      pushVarint(out, cell.firstLeaf);
      pushVarint(out, cell.leafCount);
      pushVarint(out, cell.shardIndex);
      for (const pointer of cell.pointers) pushPointer(out, pointer);
    }
  }
  const topCells = root.topOverlay.cells || null;
  pushVarint(out, topCells ? 1 : 0);
  pushVarint(out, root.topOverlay.shardIndex);
  if (topCells) {
    pushVarint(out, topCells.length);
    for (const cell of topCells) {
      pushVarint(out, cell.firstLeaf);
      pushVarint(out, cell.leafCount);
      for (const pointer of cell.pointers) pushPointer(out, pointer);
    }
  } else {
    for (const pointer of root.topOverlay.pointers) pushPointer(out, pointer);
  }
  pushUtf8(out, root.namesFile || "");
  return Uint8Array.from(out);
}

export function decodeRouteRoot(bytes) {
  assertMagic(bytes, ROUTE_ROOT_MAGIC, "Invalid Rangefind route graph root.");
  const state = { pos: ROUTE_ROOT_MAGIC.length };
  const version = readVarint(bytes, state);
  if (version !== 11 && version !== ROOT_VERSION) throw new Error(`Unsupported route graph root version ${version}.`);
  const format = readUtf8(bytes, state);
  if (format !== ROUTE_GRAPH_FORMAT) throw new Error(`Unsupported route graph format ${format}.`);
  const sourceHash = readUtf8(bytes, state);
  const nodeCount = readVarint(bytes, state);
  const edgeCount = readVarint(bytes, state);
  const fanoutCount = readVarint(bytes, state);
  const levelFanouts = [];
  for (let i = 0; i < fanoutCount; i++) levelFanouts.push(readVarint(bytes, state));
  const profile = readUtf8(bytes, state);
  const classCount = readVarint(bytes, state);
  const classes = [];
  for (let i = 0; i < classCount; i++) classes.push(readUtf8(bytes, state));
  const condRuleCount = readVarint(bytes, state);
  const condRules = [];
  for (let i = 0; i < condRuleCount; i++) {
    condRules.push({
      speedKmh: readVarint(bytes, state),
      days: readVarint(bytes, state),
      startMinute: readVarint(bytes, state),
      endMinute: readVarint(bytes, state),
      monthStart: readVarint(bytes, state),
      monthEnd: readVarint(bytes, state)
    });
  }
  const signCount = readVarint(bytes, state);
  const signs = [];
  for (let i = 0; i < signCount; i++) {
    signs.push({
      ref: readUtf8(bytes, state),
      exit: readUtf8(bytes, state),
      destRef: readUtf8(bytes, state),
      dest: readUtf8(bytes, state),
      network: readUtf8(bytes, state)
    });
  }
  const limitCount = readVarint(bytes, state);
  const limits = [];
  for (let i = 0; i < limitCount; i++) {
    limits.push({
      heightCm: readVarint(bytes, state),
      weightKg: readVarint(bytes, state),
      widthCm: readVarint(bytes, state),
      lengthCm: readVarint(bytes, state)
    });
  }
  const chargeCount = readVarint(bytes, state);
  const charges = [];
  for (let i = 0; i < chargeCount; i++) {
    charges.push({ cents: readVarint(bytes, state), currency: readUtf8(bytes, state) });
  }
  const laneSignCount = readVarint(bytes, state);
  const laneSigns = [];
  for (let i = 0; i < laneSignCount; i++) laneSigns.push(readUtf8(bytes, state));
  const banRuleCount = readVarint(bytes, state);
  const banRules = [];
  for (let i = 0; i < banRuleCount; i++) {
    banRules.push({
      days: readVarint(bytes, state),
      startMinute: readVarint(bytes, state),
      endMinute: readVarint(bytes, state),
      monthStart: readVarint(bytes, state),
      monthEnd: readVarint(bytes, state)
    });
  }
  const bucketCount = readVarint(bytes, state);
  const buckets = [];
  for (let i = 0; i < bucketCount; i++) {
    const name = readUtf8(bytes, state);
    const ruleCount = readVarint(bytes, state);
    const rules = [];
    for (let r = 0; r < ruleCount; r++) {
      rules.push({ dayMask: bytes[state.pos], startHour: bytes[state.pos + 1], endHour: bytes[state.pos + 2] });
      state.pos += 3;
    }
    const factorCount = readVarint(bytes, state);
    const factors = [];
    for (let f = 0; f < factorCount; f++) factors.push(readVarint(bytes, state));
    buckets.push({ name, rules, factors });
  }
  const shardCount = readVarint(bytes, state);
  const shards = [];
  for (let i = 0; i < shardCount; i++) {
    const id = readUtf8(bytes, state);
    const dir = readUtf8(bytes, state);
    const packCount = readVarint(bytes, state);
    const packs = [];
    for (let p = 0; p < packCount; p++) packs.push(readUtf8(bytes, state));
    shards.push({ id, dir, packs });
  }
  const leafCount = readVarint(bytes, state);
  const leaves = [];
  for (let i = 0; i < leafCount; i++) {
    const firstNode = readVarint(bytes, state);
    const nodeCountLeaf = readVarint(bytes, state);
    const minLat = readZigzag(bytes, state);
    const maxLat = minLat + readVarint(bytes, state);
    const minLon = readZigzag(bytes, state);
    const maxLon = minLon + readVarint(bytes, state);
    const shardIndex = readVarint(bytes, state);
    const pointer = readPointer(bytes, state);
    const geometryPointer = readPointer(bytes, state);
    leaves.push({ firstNode, nodeCount: nodeCountLeaf, bbox: { minLat, maxLat, minLon, maxLon }, shardIndex, pointer, geometryPointer });
  }
  const levelCount = readVarint(bytes, state);
  const levels = [];
  for (let i = 0; i < levelCount; i++) {
    const cellCount = readVarint(bytes, state);
    const level = [];
    for (let c = 0; c < cellCount; c++) {
      const firstLeaf = readVarint(bytes, state);
      const leafCountCell = readVarint(bytes, state);
      const shardIndex = readVarint(bytes, state);
      const pointers = [];
      for (let b = 0; b < bucketCount; b++) pointers.push(readPointer(bytes, state));
      level.push({ firstLeaf, leafCount: leafCountCell, shardIndex, pointers });
    }
    levels.push(level);
  }
  const topMode = version >= 12 ? readVarint(bytes, state) : 0;
  const topShardIndex = readVarint(bytes, state);
  const topPointers = [];
  let topCells = null;
  if (topMode === 1) {
    const topCellCount = readVarint(bytes, state);
    topCells = [];
    for (let cell = 0; cell < topCellCount; cell++) {
      const firstLeaf = readVarint(bytes, state);
      const leafCount = readVarint(bytes, state);
      const pointers = [];
      for (let b = 0; b < bucketCount; b++) pointers.push(readPointer(bytes, state));
      topCells.push({ firstLeaf, leafCount, pointers });
    }
  } else {
    for (let b = 0; b < bucketCount; b++) topPointers.push(readPointer(bytes, state));
  }
  const namesFile = readUtf8(bytes, state);
  if (state.pos !== bytes.length) throw new Error("Trailing bytes in Rangefind route graph root.");
  return {
    sourceHash,
    nodeCount,
    edgeCount,
    levelFanouts,
    profile,
    classes,
    condRules,
    signs,
    limits,
    banRules,
    charges,
    laneSigns,
    buckets,
    shards,
    leaves,
    levels,
    topOverlay: topCells
      ? { shardIndex: topShardIndex, cells: topCells }
      : { shardIndex: topShardIndex, pointers: topPointers },
    namesFile
  };
}
