export const LAT_E7_MIN = -900000000;
export const LAT_E7_MAX = 900000000;
export const LON_E7_MIN = -1800000000;
export const LON_E7_MAX = 1800000000;

const EARTH_RADIUS_METERS = 6371008.7714;
const E7 = 1e7;
const RADIANS_PER_E7 = Math.PI / (180 * E7);

export function latToE7(lat) {
  if (lat == null || lat === "") return null;
  const value = Math.round(Number(lat) * E7);
  if (!Number.isFinite(value) || value < LAT_E7_MIN || value > LAT_E7_MAX) return null;
  return value;
}

export function lonToE7(lon) {
  if (lon == null || lon === "") return null;
  const value = Math.round(Number(lon) * E7);
  if (!Number.isFinite(value) || value < LON_E7_MIN || value > LON_E7_MAX) return null;
  return value === LON_E7_MAX ? LON_E7_MIN : value;
}


// Expands a radius query into one or two E7 boxes (two when the circle
// crosses the antimeridian). Latitude overflow at the poles widens the box to
// the full longitude range, which stays correct as a coarse prune.
export function boxesForRadiusE7(latE7, lonE7, radiusMeters) {
  const radius = Math.max(0, Number(radiusMeters) || 0);
  const latDeltaE7 = Math.ceil((radius / EARTH_RADIUS_METERS) / RADIANS_PER_E7);
  const minLatE7 = Math.max(LAT_E7_MIN, latE7 - latDeltaE7);
  const maxLatE7 = Math.min(LAT_E7_MAX, latE7 + latDeltaE7);
  const sinRatio = Math.sin(Math.min(Math.PI / 2, radius / EARTH_RADIUS_METERS));
  const cosLat = Math.cos(latE7 * RADIANS_PER_E7);
  if (latE7 - latDeltaE7 < LAT_E7_MIN || latE7 + latDeltaE7 > LAT_E7_MAX || sinRatio >= cosLat) {
    return [{ minLatE7, maxLatE7, minLonE7: LON_E7_MIN, maxLonE7: LON_E7_MAX }];
  }
  const lonDelta = Math.ceil(Math.asin(sinRatio / cosLat) / RADIANS_PER_E7);
  let minLonE7 = lonE7 - lonDelta;
  let maxLonE7 = lonE7 + lonDelta;
  if (minLonE7 < LON_E7_MIN && maxLonE7 > LON_E7_MAX) {
    return [{ minLatE7, maxLatE7, minLonE7: LON_E7_MIN, maxLonE7: LON_E7_MAX }];
  }
  if (minLonE7 < LON_E7_MIN) {
    return [
      { minLatE7, maxLatE7, minLonE7: LON_E7_MIN, maxLonE7 },
      { minLatE7, maxLatE7, minLonE7: minLonE7 + 2 * LON_E7_MAX, maxLonE7: LON_E7_MAX }
    ];
  }
  if (maxLonE7 > LON_E7_MAX) {
    return [
      { minLatE7, maxLatE7, minLonE7, maxLonE7: LON_E7_MAX },
      { minLatE7, maxLatE7, minLonE7: LON_E7_MIN, maxLonE7: maxLonE7 - 2 * LON_E7_MAX }
    ];
  }
  return [{ minLatE7, maxLatE7, minLonE7, maxLonE7 }];
}

const WEB_MERCATOR_MAX_LAT = 85.05112878;
function clamp(value, min, max) {
  return Math.max(min, Math.min(max, value));
}

export function geoCellForE7(latE7, lonE7, zoom) {
  const z = clamp(Math.floor(Number(zoom) || 0), 0, 22);
  const scale = 2 ** z;
  const lon = clamp(Number(lonE7) / 1e7, -180, 180);
  const lat = clamp(Number(latE7) / 1e7, -WEB_MERCATOR_MAX_LAT, WEB_MERCATOR_MAX_LAT);
  const radians = lat * Math.PI / 180;
  const x = clamp(Math.floor(((lon + 180) / 360) * scale), 0, scale - 1);
  const y = clamp(
    Math.floor((1 - Math.asinh(Math.tan(radians)) / Math.PI) / 2 * scale),
    0,
    scale - 1
  );
  return { zoom: z, x, y };
}

export function geoCellsForBoxes(boxes, zoom, limit = Infinity) {
  const max = Math.max(1, Math.floor(Number(limit) || 1));
  const cells = new Map();
  for (const box of boxes || []) {
    const northWest = geoCellForE7(box.maxLatE7, box.minLonE7, zoom);
    const southEast = geoCellForE7(box.minLatE7, box.maxLonE7, zoom);
    for (let y = northWest.y; y <= southEast.y; y++) {
      for (let x = northWest.x; x <= southEast.x; x++) {
        const key = `${y}:${x}`;
        if (!cells.has(key)) {
          cells.set(key, { zoom: northWest.zoom, x, y });
          if (cells.size > max) return null;
        }
      }
    }
  }
  return [...cells.values()];
}

// Rasterize a buffered route directly at the candidate cell level. Using the
// route rather than its overall bounding box is what keeps a Montreal–Quebec
// City corridor thin: only cells touched by the line and its requested width
// enter the category side-index lookup.
export function geoCellsForRoute(route, zoom, limit = Infinity) {
  const max = Math.max(1, Math.floor(Number(limit) || 1));
  const cells = new Map();
  const addBoxes = boxes => {
    const next = geoCellsForBoxes(boxes, zoom, Math.max(1, max - cells.size));
    if (!next) return false;
    for (const cell of next) {
      const key = `${cell.y}:${cell.x}`;
      cells.set(key, cell);
      if (cells.size > max) return false;
    }
    return true;
  };
  for (const segment of route?.segments || []) {
    // At most half a tile between samples, further bounded by the corridor
    // width. Radius boxes around the samples overlap, so no segment can fall
    // through the raster even at coarse zoom levels.
    const midLat = (segment.start.lat + segment.end.lat) / 2 * Math.PI / 180;
    const tileMeters = 40075016.686 * Math.max(0.05, Math.cos(midLat)) / (2 ** zoom);
    const stepMeters = Math.max(50, Math.min(route.corridorMeters, tileMeters / 2));
    const steps = Math.max(1, Math.ceil(segment.lengthMeters / stepMeters));
    let lonDelta = segment.end.lon - segment.start.lon;
    if (lonDelta > 180) lonDelta -= 360;
    if (lonDelta < -180) lonDelta += 360;
    for (let step = 0; step <= steps; step++) {
      const ratio = step / steps;
      const lat = segment.start.lat + (segment.end.lat - segment.start.lat) * ratio;
      let lon = segment.start.lon + lonDelta * ratio;
      if (lon > 180) lon -= 360;
      if (lon < -180) lon += 360;
      if (!addBoxes(boxesForRadiusE7(latToE7(lat), lonToE7(lon), route.corridorMeters))) return null;
    }
  }
  return [...cells.values()];
}
