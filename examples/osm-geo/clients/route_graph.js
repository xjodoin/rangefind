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

import { fixedWidth, readFixedInt, readVarint, writeFixedInt } from "./binary.js";
import { assertMagic, readUtf8 } from "./codec.js";

const HEX_TABLE = Array.from({ length: 256 }, (_, i) => i.toString(16).padStart(2, "0"));
const UTF8_ENCODER = new TextEncoder();

function varintLength(value) {
  let number = Math.max(0, Math.floor(value));
  let length = 1;
  while (number >= 0x80) {
    number = Math.floor(number / 0x80);
    length++;
  }
  return length;
}

function zigzag(value) {
  return value < 0 ? -value * 2 - 1 : value * 2;
}

function fixedWidthOfMax(max) {
  if (max <= 0xff) return 1;
  if (max <= 0xffff) return 2;
  if (max <= 0xffffffff) return 4;
  if (max <= 0xffffffffffff) return 6;
  return 8;
}

function writeVarintAt(out, cursor, value) {
  let number = Math.max(0, Math.floor(value));
  while (number >= 0x80) {
    out[cursor++] = (number % 0x80) | 0x80;
    number = Math.floor(number / 0x80);
  }
  out[cursor++] = number;
  return cursor;
}

class ByteBuf {
  constructor(initialCapacity = 1024) {
    this.buf = new Uint8Array(initialCapacity);
    this.pos = 0;
  }
  #ensure(extra) {
    const needed = this.pos + extra;
    if (needed <= this.buf.length) return;
    let nextCap = this.buf.length;
    while (nextCap < needed) nextCap *= 2;
    const next = new Uint8Array(nextCap);
    next.set(this.buf.subarray(0, this.pos));
    this.buf = next;
  }
  u8(byte) {
    this.#ensure(1);
    this.buf[this.pos++] = byte & 0xff;
  }
  bytes(src) {
    this.#ensure(src.length);
    this.buf.set(src, this.pos);
    this.pos += src.length;
  }
  varint(value) {
    this.#ensure(10);
    this.pos = writeVarintAt(this.buf, this.pos, value);
  }
  zigzag(value) {
    this.varint(zigzag(value));
  }
  utf8(value) {
    const encoded = UTF8_ENCODER.encode(String(value || ""));
    this.varint(encoded.length);
    this.bytes(encoded);
  }
  checksum(checksum) {
    const hex = checksum?.value || "";
    if (hex.length !== 64) throw new Error("Route graph object pointers require a sha256 checksum.");
    this.#ensure(32);
    for (let i = 0; i < 32; i++) {
      this.buf[this.pos++] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
    }
  }
  pointer(pointer) {
    this.varint(pointer.packIndex);
    this.varint(pointer.offset);
    this.varint(pointer.length);
    this.varint(pointer.logicalLength ?? 0);
    this.checksum(pointer.checksum);
  }
  finish() {
    return this.buf.subarray(0, this.pos);
  }
}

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

function readZigzag(bytes, state) {
  const raw = readVarint(bytes, state);
  return raw % 2 === 1 ? -(raw + 1) / 2 : raw / 2;
}

function readChecksum(bytes, state) {
  let hex = "";
  const base = state.pos;
  for (let i = 0; i < 32; i++) hex += HEX_TABLE[bytes[base + i]];
  state.pos = base + 32;
  return { algorithm: "sha256", value: hex };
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
  let minLat = Infinity;
  let minLon = Infinity;
  let maxLat = -Infinity;
  let maxLon = -Infinity;
  for (let i = 0; i < cell.nodeCount; i++) {
    const lat = cell.latE7[i];
    const lon = cell.lonE7[i];
    if (lat < minLat) minLat = lat;
    if (lat > maxLat) maxLat = lat;
    if (lon < minLon) minLon = lon;
    if (lon > maxLon) maxLon = lon;
  }
  if (!cell.nodeCount) {
    minLat = 0; maxLat = 0;
    minLon = 0; maxLon = 0;
  }
  const latWidth = fixedWidthOfMax(maxLat - minLat);
  const lonWidth = fixedWidthOfMax(maxLon - minLon);
  const edgeCount = cell.rowStart[cell.nodeCount];

  let byteLength = ROUTE_CELL_MAGIC.length
    + varintLength(CELL_VERSION)
    + varintLength(cell.cellId)
    + varintLength(cell.firstNode)
    + varintLength(cell.nodeCount)
    + varintLength(zigzag(minLat))
    + varintLength(zigzag(minLon))
    + 2
    + cell.nodeCount * (latWidth + lonWidth)
    + varintLength(edgeCount);

  for (let node = 0; node < cell.nodeCount; node++) {
    const start = cell.rowStart[node];
    const end = cell.rowStart[node + 1];
    byteLength += varintLength(end - start);
    const from = cell.firstNode + node;
    for (let e = start; e < end; e++) {
      const target = cell.targets[e];
      byteLength += varintLength(zigzag(target - from))
        + varintLength(cell.weights[e])
        + varintLength(cell.distsDm[e])
        + varintLength(cell.nameIds[e])
        + varintLength(cell.classes ? cell.classes[e] : 0)
        + varintLength(cell.junctions ? cell.junctions[e] : 0)
        + varintLength(cell.speeds ? cell.speeds[e] : 0)
        + varintLength(cell.condRules ? cell.condRules[e] : 0)
        + varintLength(cell.signs ? cell.signs[e] : 0)
        + varintLength(cell.limits ? cell.limits[e] : 0)
        + varintLength(cell.bans ? cell.bans[e] : 0)
        + varintLength(cell.charges ? cell.charges[e] : 0)
        + varintLength(cell.laneSigns ? cell.laneSigns[e] : 0)
        + varintLength(cell.laneReach ? cell.laneReach[e] : 0)
        + varintLength(cell.flags ? cell.flags[e] : 0);
      const lanes = cell.lanes ? cell.lanes[e] : null;
      const laneCount = lanes ? Math.min(lanes.length, 255) : 0;
      byteLength += varintLength(laneCount);
      const laneAccess = cell.laneAccess ? cell.laneAccess[e] : null;
      for (let i = 0; i < laneCount; i++) {
        byteLength += varintLength(lanes[i] & 0xff) + varintLength(laneAccess?.[i] || 0);
      }
      if (target < cell.firstNode || target >= cell.firstNode + cell.nodeCount) {
        byteLength += varintLength(zigzag((cell.extLat ? cell.extLat[e] : 0) - cell.latE7[node]))
          + varintLength(zigzag((cell.extLon ? cell.extLon[e] : 0) - cell.lonE7[node]));
      }
      byteLength += varintLength(cell.geomRefs[e]);
    }
  }

  const out = new Uint8Array(byteLength);
  out.set(ROUTE_CELL_MAGIC);
  let cursor = ROUTE_CELL_MAGIC.length;
  cursor = writeVarintAt(out, cursor, CELL_VERSION);
  cursor = writeVarintAt(out, cursor, cell.cellId);
  cursor = writeVarintAt(out, cursor, cell.firstNode);
  cursor = writeVarintAt(out, cursor, cell.nodeCount);
  cursor = writeVarintAt(out, cursor, zigzag(minLat));
  cursor = writeVarintAt(out, cursor, zigzag(minLon));
  out[cursor++] = latWidth;
  out[cursor++] = lonWidth;
  const lonBase = cursor + cell.nodeCount * latWidth;
  for (let i = 0; i < cell.nodeCount; i++) {
    writeFixedInt(out, cursor + i * latWidth, latWidth, cell.latE7[i] - minLat);
    writeFixedInt(out, lonBase + i * lonWidth, lonWidth, cell.lonE7[i] - minLon);
  }
  cursor += cell.nodeCount * (latWidth + lonWidth);
  cursor = writeVarintAt(out, cursor, edgeCount);
  for (let node = 0; node < cell.nodeCount; node++) {
    const start = cell.rowStart[node];
    const end = cell.rowStart[node + 1];
    cursor = writeVarintAt(out, cursor, end - start);
    const from = cell.firstNode + node;
    for (let e = start; e < end; e++) {
      const target = cell.targets[e];
      cursor = writeVarintAt(out, cursor, zigzag(target - from));
      cursor = writeVarintAt(out, cursor, cell.weights[e]);
      cursor = writeVarintAt(out, cursor, cell.distsDm[e]);
      cursor = writeVarintAt(out, cursor, cell.nameIds[e]);
      cursor = writeVarintAt(out, cursor, cell.classes ? cell.classes[e] : 0);
      cursor = writeVarintAt(out, cursor, cell.junctions ? cell.junctions[e] : 0);
      cursor = writeVarintAt(out, cursor, cell.speeds ? cell.speeds[e] : 0);
      cursor = writeVarintAt(out, cursor, cell.condRules ? cell.condRules[e] : 0);
      cursor = writeVarintAt(out, cursor, cell.signs ? cell.signs[e] : 0);
      cursor = writeVarintAt(out, cursor, cell.limits ? cell.limits[e] : 0);
      cursor = writeVarintAt(out, cursor, cell.bans ? cell.bans[e] : 0);
      cursor = writeVarintAt(out, cursor, cell.charges ? cell.charges[e] : 0);
      cursor = writeVarintAt(out, cursor, cell.laneSigns ? cell.laneSigns[e] : 0);
      cursor = writeVarintAt(out, cursor, cell.laneReach ? cell.laneReach[e] : 0);
      cursor = writeVarintAt(out, cursor, cell.flags ? cell.flags[e] : 0);
      const lanes = cell.lanes ? cell.lanes[e] : null;
      const laneCount = lanes ? Math.min(lanes.length, 255) : 0;
      cursor = writeVarintAt(out, cursor, laneCount);
      for (let i = 0; i < laneCount; i++) cursor = writeVarintAt(out, cursor, lanes[i] & 0xff);
      const laneAccess = cell.laneAccess ? cell.laneAccess[e] : null;
      for (let i = 0; i < laneCount; i++) cursor = writeVarintAt(out, cursor, laneAccess?.[i] || 0);
      if (target < cell.firstNode || target >= cell.firstNode + cell.nodeCount) {
        cursor = writeVarintAt(out, cursor, zigzag((cell.extLat ? cell.extLat[e] : 0) - cell.latE7[node]));
        cursor = writeVarintAt(out, cursor, zigzag((cell.extLon ? cell.extLon[e] : 0) - cell.lonE7[node]));
      }
      cursor = writeVarintAt(out, cursor, cell.geomRefs[e]);
    }
  }
  if (cursor !== byteLength) throw new Error(`Route cell encoder length mismatch (${cursor} != ${byteLength}).`);
  return out;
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
  let byteLength = ROUTE_GEOMETRY_MAGIC.length
    + varintLength(GEOMETRY_VERSION)
    + varintLength(geometry.cellId)
    + varintLength(geometry.polylines.length);
  let prevLat = 0;
  let prevLon = 0;
  for (const points of geometry.polylines) {
    const count = points.length / 2;
    byteLength += varintLength(count)
      + varintLength(zigzag(points[0] - prevLat))
      + varintLength(zigzag(points[1] - prevLon));
    for (let i = 1; i < count; i++) {
      byteLength += varintLength(zigzag(points[i * 2] - points[(i - 1) * 2]))
        + varintLength(zigzag(points[i * 2 + 1] - points[(i - 1) * 2 + 1]));
    }
    prevLat = points[0];
    prevLon = points[1];
  }
  const out = new Uint8Array(byteLength);
  out.set(ROUTE_GEOMETRY_MAGIC);
  let cursor = ROUTE_GEOMETRY_MAGIC.length;
  cursor = writeVarintAt(out, cursor, GEOMETRY_VERSION);
  cursor = writeVarintAt(out, cursor, geometry.cellId);
  cursor = writeVarintAt(out, cursor, geometry.polylines.length);
  prevLat = 0;
  prevLon = 0;
  for (const points of geometry.polylines) {
    const count = points.length / 2;
    cursor = writeVarintAt(out, cursor, count);
    cursor = writeVarintAt(out, cursor, zigzag(points[0] - prevLat));
    cursor = writeVarintAt(out, cursor, zigzag(points[1] - prevLon));
    for (let i = 1; i < count; i++) {
      cursor = writeVarintAt(out, cursor, zigzag(points[i * 2] - points[(i - 1) * 2]));
      cursor = writeVarintAt(out, cursor, zigzag(points[i * 2 + 1] - points[(i - 1) * 2 + 1]));
    }
    prevLat = points[0];
    prevLon = points[1];
  }
  if (cursor !== byteLength) throw new Error(`Route geometry encoder length mismatch (${cursor} != ${byteLength}).`);
  return out;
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

// Zero-copy oriented polyline view over a leaf's geometry block.
export function edgePolylineView(geomRef, geometryBlock) {
  const data = geometryBlock.polylines[geomRef >>> 1];
  const len = data.length;
  const reversed = (geomRef & 1) !== 0;
  return {
    data,
    length: len,
    pointCount: len >> 1,
    reversed,
    latAt(i) { return data[reversed ? len - 2 - i * 2 : i * 2]; },
    lonAt(i) { return data[reversed ? len - 1 - i * 2 : i * 2 + 1]; }
  };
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

// Binary min-heap over (weight, value) pairs backed by typed arrays.
export class MinHeap {
  constructor(initialCapacity = 64) {
    const cap = Math.max(8, initialCapacity | 0);
    this.weights = new Float64Array(cap);
    this.values = new Uint32Array(cap);
    this._size = 0;
  }
  get size() {
    return this._size;
  }
  #grow() {
    const nextCap = this.weights.length * 2;
    const nextWeights = new Float64Array(nextCap);
    nextWeights.set(this.weights);
    this.weights = nextWeights;
    const nextValues = new Uint32Array(nextCap);
    nextValues.set(this.values);
    this.values = nextValues;
  }
  push(weight, value) {
    if (this._size === this.weights.length) this.#grow();
    const weights = this.weights;
    const values = this.values;
    let index = this._size++;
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
    const size = --this._size;
    if (size > 0) {
      const lastWeight = weights[size];
      const lastValue = values[size];
      let index = 0;
      for (;;) {
        const left = index * 2 + 1;
        if (left >= size) break;
        const right = left + 1;
        const child = right < size && weights[right] < weights[left] ? right : left;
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
    return this._size ? this.weights[0] : Infinity;
  }
}

export function encodeRouteRoot(root) {
  const out = new ByteBuf(4096);
  out.bytes(ROUTE_ROOT_MAGIC);
  out.varint(ROOT_VERSION);
  out.utf8(ROUTE_GRAPH_FORMAT);
  out.utf8(root.sourceHash || "");
  out.varint(root.nodeCount);
  out.varint(root.edgeCount);
  out.varint(root.levelFanouts.length);
  for (const fanout of root.levelFanouts) out.varint(fanout);
  out.utf8(root.profile || "car");
  out.varint((root.classes || []).length);
  for (const name of root.classes || []) out.utf8(name);
  const condRules = root.condRules || [];
  out.varint(condRules.length);
  for (const rule of condRules) {
    out.varint(rule.speedKmh & 0xff);
    out.varint(rule.days & 0x7f);
    out.varint(rule.startMinute);
    out.varint(rule.endMinute);
    out.varint(rule.monthStart);
    out.varint(rule.monthEnd);
  }
  const signs = root.signs || [];
  out.varint(signs.length);
  for (const sign of signs) {
    out.utf8(sign.ref || "");
    out.utf8(sign.exit || "");
    out.utf8(sign.destRef || "");
    out.utf8(sign.dest || "");
    out.utf8(sign.network || "");
  }
  const limits = root.limits || [];
  out.varint(limits.length);
  for (const limit of limits) {
    out.varint(limit.heightCm || 0);
    out.varint(limit.weightKg || 0);
    out.varint(limit.widthCm || 0);
    out.varint(limit.lengthCm || 0);
  }
  const charges = root.charges || [];
  out.varint(charges.length);
  for (const charge of charges) {
    out.varint(charge.cents);
    out.utf8(charge.currency || "");
  }
  const laneSignTable = root.laneSigns || [];
  out.varint(laneSignTable.length);
  for (const panel of laneSignTable) out.utf8(panel);
  const banRules = root.banRules || [];
  out.varint(banRules.length);
  for (const rule of banRules) {
    out.varint(rule.days);
    out.varint(rule.startMinute);
    out.varint(rule.endMinute);
    out.varint(rule.monthStart);
    out.varint(rule.monthEnd);
  }
  const buckets = root.buckets || [{ name: "base", rules: [], factors: [] }];
  out.varint(buckets.length);
  for (const bucket of buckets) {
    out.utf8(bucket.name);
    out.varint((bucket.rules || []).length);
    for (const rule of bucket.rules || []) {
      out.u8(rule.dayMask);
      out.u8(rule.startHour);
      out.u8(rule.endHour);
    }
    out.varint((bucket.factors || []).length);
    for (const factor of bucket.factors || []) out.varint(factor);
  }
  out.varint(root.shards.length);
  for (const shard of root.shards) {
    out.utf8(shard.id);
    out.utf8(shard.dir);
    out.varint(shard.packs.length);
    for (const pack of shard.packs) out.utf8(pack);
  }
  out.varint(root.leaves.length);
  for (const leaf of root.leaves) {
    out.varint(leaf.firstNode);
    out.varint(leaf.nodeCount);
    out.zigzag(leaf.bbox.minLat);
    out.varint(leaf.bbox.maxLat - leaf.bbox.minLat);
    out.zigzag(leaf.bbox.minLon);
    out.varint(leaf.bbox.maxLon - leaf.bbox.minLon);
    out.varint(leaf.shardIndex);
    out.pointer(leaf.pointer);
    out.pointer(leaf.geometryPointer);
  }
  out.varint(root.levels.length);
  for (const level of root.levels) {
    out.varint(level.length);
    for (const cell of level) {
      out.varint(cell.firstLeaf);
      out.varint(cell.leafCount);
      out.varint(cell.shardIndex);
      for (const pointer of cell.pointers) out.pointer(pointer);
    }
  }
  const topCells = root.topOverlay.cells || null;
  out.varint(topCells ? 1 : 0);
  out.varint(root.topOverlay.shardIndex);
  if (topCells) {
    out.varint(topCells.length);
    for (const cell of topCells) {
      out.varint(cell.firstLeaf);
      out.varint(cell.leafCount);
      for (const pointer of cell.pointers) out.pointer(pointer);
    }
  } else {
    for (const pointer of root.topOverlay.pointers) out.pointer(pointer);
  }
  out.utf8(root.namesFile || "");
  return out.finish();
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
