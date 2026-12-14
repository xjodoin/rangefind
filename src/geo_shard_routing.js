import { haversineMetersE7, latToE7, lonToE7 } from "./geo_tree.js";

function wrapLonDelta(a, b) {
  return ((a - b + 540) % 360) - 180;
}

function longitudeIntervals(minLon, maxLon) {
  return minLon <= maxLon
    ? [[minLon, maxLon]]
    : [[minLon, 180], [-180, maxLon]];
}

function longitudeContains(minLon, maxLon, lon) {
  return minLon <= maxLon
    ? lon >= minLon && lon <= maxLon
    : lon >= minLon || lon <= maxLon;
}

export function shardBboxDistanceMeters(bbox, lat, lon) {
  let clampedLat = Math.min(Math.max(lat, bbox[0]), bbox[2]);
  let clampedLon = lon;
  if (!longitudeContains(bbox[1], bbox[3], lon)) {
    clampedLon = Math.abs(wrapLonDelta(lon, bbox[1])) <= Math.abs(wrapLonDelta(lon, bbox[3]))
      ? bbox[1]
      : bbox[3];
  }
  // The nearest latitude on a meridian varies with longitude. Project
  // onto the sphere to avoid excluding high-latitude hits on radius queries.
  if (clampedLon !== lon) {
    const rad = Math.PI / 180;
    const y = Math.sin(lat * rad);
    const x = Math.cos(lat * rad) * Math.cos((lon - clampedLon) * rad);
    const best = Math.atan2(y, x) / rad;
    const dot = phi => y * Math.sin(phi * rad) + x * Math.cos(phi * rad);
    clampedLat = best >= bbox[0] && best <= bbox[2] ? best
      : dot(bbox[0]) > dot(bbox[2]) ? bbox[0] : bbox[2];
  }
  return haversineMetersE7(
    latToE7(lat),
    lonToE7(lon),
    latToE7(clampedLat),
    lonToE7(clampedLon)
  );
}

export function shardBoxIntersects(bbox, box) {
  const minLat = Math.min(Number(box.minLat), Number(box.maxLat));
  const maxLat = Math.max(Number(box.minLat), Number(box.maxLat));
  if (bbox[2] < minLat || bbox[0] > maxLat) return false;
  const shardIntervals = longitudeIntervals(bbox[1], bbox[3]);
  const queryIntervals = longitudeIntervals(Number(box.minLon), Number(box.maxLon));
  return shardIntervals.some(shard => queryIntervals.some(query => (
    shard[1] >= query[0] && shard[0] <= query[1]
  )));
}

// Only the complete set can exclude a shard. A malformed component
// invalidates the entire hint, so the caller falls back to the outer bbox.
export function shardCoverage(raw, bbox) {
  if (Array.isArray(raw) && raw.length > 0 && raw.length <= 8 && raw.every(b =>
    Array.isArray(b) && b.length === 4 && b.every(Number.isFinite) &&
    b[0] >= -90 && b[2] <= 90 && b[0] <= b[2] && b[1] >= -180 && b[3] <= 180 && b[1] <= b[3]
  )) return raw;
  return bbox ? [bbox] : [];
}
