//! Route corridors: geometry normalization (polyline, point arrays,
//! GeoJSON), corridor boxes and point-to-route matching. Mirrors
//! `src/geo_route.js` (query side only).

use std::collections::HashSet;

use serde_json::Value;

use super::tree::{boxes_for_radius_e7, haversine_meters, lat_to_e7_f64, lon_to_e7_f64, GeoBox, EARTH_RADIUS_METERS};
use super::{js_max, js_min, js_round};
use crate::error::{Error, Result};
use crate::util::json::to_number;

const DEG_TO_RAD: f64 = std::f64::consts::PI / 180.0;

const COORDINATE_ERROR: &str =
    "Rangefind: route coordinates require latitude in [-90, 90] and longitude in [-180, 180].";

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct RoutePoint {
    pub lat: f64,
    pub lon: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RouteSegment {
    pub index: usize,
    pub start: RoutePoint,
    pub end: RoutePoint,
    pub start_meters: f64,
    pub length_meters: f64,
    pub bearing_degrees: f64,
    cos_lat: f64,
    dx: f64,
    dy: f64,
    inv_len_sq: f64,
    end_delta_lon: f64,
    min_lat: f64,
    max_lat: f64,
    min_lon: f64,
    max_lon: f64,
    wraps_lon: bool,
}

#[derive(Clone, Debug, PartialEq)]
struct RouteGrid {
    min_lat: f64,
    min_lon: f64,
    cell_lat: f64,
    cell_lon: f64,
    rows: usize,
    cols: usize,
    cells: Vec<Vec<usize>>,
}

/// `prepareRoute` result.
#[derive(Clone, Debug, PartialEq)]
pub struct PreparedRoute {
    pub points: Vec<RoutePoint>,
    pub segments: Vec<RouteSegment>,
    pub total_meters: f64,
    pub corridor_meters: f64,
    /// Overlapping radius boxes along the route (deduplicated, in order).
    pub boxes: Vec<GeoBox>,
    grid: Option<RouteGrid>,
}

/// `matchPointToRoute` result (and, rounded, `routeMatchPublic`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RouteMatch {
    pub distance_meters: f64,
    pub progress_meters: f64,
    pub progress_ratio: f64,
    pub segment_index: usize,
    pub segment_progress: f64,
    pub bearing_degrees: f64,
    pub rejoin_point: RoutePoint,
}

/// `Number(value)` where `None` is `undefined` (NaN).
fn js_number(value: Option<&Value>) -> f64 {
    value.map(to_number).unwrap_or(f64::NAN)
}

/// `value ?? next`: `None`/`null` fall through.
fn nullish<'a>(value: Option<&'a Value>) -> Option<&'a Value> {
    value.filter(|item| !item.is_null())
}

fn type_error_reading(target: &str, key: &str) -> Error {
    Error::new(format!("Cannot read properties of {target} (reading '{key}')"))
}

/// `value[key]` for the JSON shapes route inputs can take.
fn js_get<'a>(value: &'a Value, key: &str) -> Result<Option<&'a Value>> {
    match value {
        Value::Null => Err(type_error_reading("null", key)),
        Value::Object(map) => Ok(map.get(key)),
        Value::Array(items) => Ok(key.parse::<usize>().ok().filter(|_| !key.starts_with('+')).and_then(|i| items.get(i))),
        _ => Ok(None),
    }
}

/// `coordinate[index]` (strings index UTF-16 code units).
fn js_index(value: &Value, index: usize) -> Result<Option<Value>> {
    match value {
        Value::String(text) => Ok(text
            .encode_utf16()
            .nth(index)
            .map(|unit| Value::String(String::from_utf16_lossy(&[unit])))),
        other => js_get(other, &index.to_string()).map(|item| item.cloned()),
    }
}

/// `finiteCoordinate(lat, lon)` on already-`Number()`ed values.
fn finite_coordinate(latitude: f64, longitude: f64) -> Result<RoutePoint> {
    if !latitude.is_finite()
        || !longitude.is_finite()
        || !(-90.0..=90.0).contains(&latitude)
        || !(-180.0..=180.0).contains(&longitude)
    {
        return Err(Error::new(COORDINATE_ERROR));
    }
    Ok(RoutePoint { lat: latitude, lon: longitude })
}

/// A raw `[lon, lat]` array or `{lat, lon|lng}` object.
fn raw_coordinate(raw: &Value) -> Result<RoutePoint> {
    if raw.is_array() {
        let lat = js_index(raw, 1)?;
        let lon = js_index(raw, 0)?;
        return finite_coordinate(js_number(lat.as_ref()), js_number(lon.as_ref()));
    }
    let lat = js_get(raw, "lat")?;
    let lon = match nullish(js_get(raw, "lon")?) {
        Some(lon) => Some(lon),
        None => js_get(raw, "lng")?,
    };
    finite_coordinate(js_number(lat), js_number(lon))
}

const POWERS_OF_TEN: [f64; 8] = [1.0, 10.0, 100.0, 1000.0, 10000.0, 100000.0, 1000000.0, 10000000.0];

/// `decodePolyline(value, precision)` scanning ASCII bytes directly (zero `Vec<u16>`).
pub fn decode_polyline(value: &str, precision: f64) -> Result<Vec<RoutePoint>> {
    let encoded = value.as_bytes();
    let digits = if precision.is_nan() || precision == 0.0 { 5.0 } else { precision };
    let factor = POWERS_OF_TEN[js_max(0.0, js_min(7.0, digits.floor())) as usize];
    let mut points = Vec::with_capacity((encoded.len() / 4).max(4));
    let mut index = 0usize;
    let mut lat: i64 = 0;
    let mut lon: i64 = 0;
    let component = |index: &mut usize| -> Result<i64> {
        let mut result: i32 = 0;
        let mut shift: u32 = 0;
        while *index < encoded.len() {
            let b = encoded[*index];
            if b >= 128 {
                return Err(Error::new("Rangefind: route is not a valid encoded polyline."));
            }
            let byte = b as i32 - 63;
            *index += 1;
            if !(0..=63).contains(&byte) {
                return Err(Error::new("Rangefind: route is not a valid encoded polyline."));
            }
            result |= (byte & 0x1f).wrapping_shl(shift);
            if byte < 0x20 {
                return Ok(if result & 1 != 0 { !(result >> 1) } else { result >> 1 } as i64);
            }
            shift += 5;
            if shift > 30 {
                return Err(Error::new("Rangefind: encoded polyline component is too large."));
            }
        }
        Err(Error::new("Rangefind: encoded polyline ends inside a coordinate."))
    };
    while index < encoded.len() {
        lat += component(&mut index)?;
        lon += component(&mut index)?;
        points.push(finite_coordinate(lat as f64 / factor, lon as f64 / factor)?);
    }
    Ok(points)
}

fn not_a_function(what: &str) -> Error {
    Error::new(format!("{what} is not a function"))
}

/// `geoJsonCoordinateLines(value)`: the coordinate arrays of every line.
fn geo_json_coordinate_lines(value: &Value) -> Result<Vec<&Value>> {
    let value_type = value.get("type").and_then(Value::as_str);
    let geometry = if value_type == Some("Feature") { value.get("geometry").unwrap_or(&Value::Null) } else { value };
    if value_type == Some("FeatureCollection") {
        let Some(features) = value.get("features").and_then(Value::as_array) else {
            return Err(not_a_function("value.features.flatMap"));
        };
        let mut lines = Vec::new();
        for feature in features {
            lines.extend(geo_json_coordinate_lines(feature)?);
        }
        return Ok(lines);
    }
    match geometry.get("type").and_then(Value::as_str) {
        Some("LineString") => Ok(vec![geometry.get("coordinates").unwrap_or(&Value::Null)]),
        Some("MultiLineString") => match geometry.get("coordinates") {
            Some(Value::Array(lines)) => Ok(lines.iter().collect()),
            _ => Err(not_a_function("lines.map")),
        },
        Some("GeometryCollection") => {
            let Some(geometries) = geometry.get("geometries").and_then(Value::as_array) else {
                return Err(not_a_function("geometry.geometries.flatMap"));
            };
            let mut lines = Vec::new();
            for item in geometries {
                lines.extend(geo_json_coordinate_lines(item)?);
            }
            Ok(lines)
        }
        _ => Err(Error::new("Rangefind: route GeoJSON must contain a LineString or MultiLineString.")),
    }
}

/// `normalizeRouteGeometry(route, options)`: a polyline string, an array of
/// `[lon, lat]` / `{lat, lon|lng}` points, or GeoJSON lines, flattened with
/// consecutive duplicates removed.
pub fn normalize_route_geometry(route: &Value, options: &Value) -> Result<Vec<RoutePoint>> {
    let mut lines: Vec<Vec<RoutePoint>> = Vec::new();
    match route {
        Value::String(text) => {
            let precision = nullish(options.get("precision"))
                .or_else(|| nullish(options.get("polylinePrecision")))
                .map(to_number)
                .unwrap_or(5.0);
            lines.push(decode_polyline(text, precision)?);
        }
        Value::Array(items) => {
            let mut line = Vec::with_capacity(items.len());
            for raw in items {
                line.push(raw_coordinate(raw)?);
            }
            lines.push(line);
        }
        other => {
            let raw_lines = geo_json_coordinate_lines(other)?;
            for raw_line in raw_lines {
                let Value::Array(coordinates) = raw_line else {
                    return Err(not_a_function("line.map"));
                };
                let mut line = Vec::with_capacity(coordinates.len());
                for coordinate in coordinates {
                    let lat = js_index(coordinate, 1)?;
                    let lon = js_index(coordinate, 0)?;
                    line.push(finite_coordinate(js_number(lat.as_ref()), js_number(lon.as_ref()))?);
                }
                lines.push(line);
            }
        }
    }
    let mut points: Vec<RoutePoint> = Vec::new();
    for line in lines {
        for point in line {
            let point = finite_coordinate(point.lat, point.lon)?;
            match points.last() {
                Some(previous) if previous.lat == point.lat && previous.lon == point.lon => {}
                _ => points.push(point),
            }
        }
    }
    if points.len() < 2 {
        return Err(Error::new("Rangefind: a route requires at least two distinct coordinates."));
    }
    Ok(points)
}

fn initial_bearing(start: &RoutePoint, end: &RoutePoint) -> f64 {
    let phi1 = start.lat * DEG_TO_RAD;
    let phi2 = end.lat * DEG_TO_RAD;
    let lambda = (end.lon - start.lon) * DEG_TO_RAD;
    let y = lambda.sin() * phi2.cos();
    let x = phi1.cos() * phi2.sin() - phi1.sin() * phi2.cos() * lambda.cos();
    (y.atan2(x) / DEG_TO_RAD + 360.0) % 360.0
}

fn unique_boxes(boxes: Vec<GeoBox>) -> Vec<GeoBox> {
    let mut seen = HashSet::new();
    boxes.into_iter().filter(|b| seen.insert(*b)).collect()
}

/// `prepareRoute(route, options)`. `options` is the JS options object
/// (`corridorMeters`, `precision`, `polylinePrecision`); pass `Value::Null`
/// for none.
pub fn prepare_route(route: &Value, options: &Value) -> Result<PreparedRoute> {
    let points = normalize_route_geometry(route, options)?;
    let corridor_meters = nullish(options.get("corridorMeters")).map(to_number).unwrap_or(1000.0);
    if !corridor_meters.is_finite() || corridor_meters <= 0.0 || corridor_meters > 100000.0 {
        return Err(Error::new("Rangefind: corridorMeters must be a positive number no greater than 100000."));
    }
    let mut segments = Vec::new();
    let mut total_meters = 0.0;
    let mut boxes = Vec::new();
    for index in 1..points.len() {
        let start = points[index - 1];
        let end = points[index];
        let length_meters = haversine_meters(start.lat, start.lon, end.lat, end.lon);
        if length_meters <= 0.0 {
            continue;
        }
        let mut end_delta_lon = end.lon - start.lon;
        if end_delta_lon > 180.0 {
            end_delta_lon -= 360.0;
        }
        if end_delta_lon < -180.0 {
            end_delta_lon += 360.0;
        }
        let wraps_lon = (end.lon - start.lon).abs() > 180.0;
        let mid_lat = (start.lat + end.lat) * 0.5 * DEG_TO_RAD;
        let cos_lat = mid_lat.cos();
        let dx = end_delta_lon * DEG_TO_RAD * cos_lat * EARTH_RADIUS_METERS;
        let dy = (end.lat - start.lat) * DEG_TO_RAD * EARTH_RADIUS_METERS;
        let len_sq = dx * dx + dy * dy;
        let inv_len_sq = if len_sq != 0.0 && len_sq.is_finite() { 1.0 / len_sq } else { 0.0 };
        segments.push(RouteSegment {
            index: segments.len(),
            start,
            end,
            start_meters: total_meters,
            length_meters,
            bearing_degrees: initial_bearing(&start, &end),
            cos_lat,
            dx,
            dy,
            inv_len_sq,
            end_delta_lon,
            min_lat: start.lat.min(end.lat),
            max_lat: start.lat.max(end.lat),
            min_lon: start.lon.min(end.lon),
            max_lon: start.lon.max(end.lon),
            wraps_lon,
        });
        let steps = js_max(1.0, (length_meters / js_max(1000.0, corridor_meters * 1.25)).ceil());
        let mut step = 0.0;
        while step <= steps {
            let ratio = step / steps;
            let lat = start.lat + (end.lat - start.lat) * ratio;
            let mut lon = start.lon + end_delta_lon * ratio;
            if lon > 180.0 {
                lon -= 360.0;
            }
            if lon < -180.0 {
                lon += 360.0;
            }
            boxes.extend(boxes_for_radius_e7(
                lat_to_e7_f64(lat).unwrap_or(0),
                lon_to_e7_f64(lon).unwrap_or(0),
                corridor_meters,
            ));
            step += 1.0;
        }
        total_meters += length_meters;
    }
    if segments.is_empty() {
        return Err(Error::new("Rangefind: a route requires at least one non-zero segment."));
    }
    let grid = build_route_grid(&segments, corridor_meters);
    Ok(PreparedRoute { points, segments, total_meters, corridor_meters, boxes: unique_boxes(boxes), grid })
}

fn build_route_grid(segments: &[RouteSegment], corridor_meters: f64) -> Option<RouteGrid> {
    if segments.len() <= 32 || segments.iter().any(|s| s.wraps_lon) {
        return None;
    }
    let mut min_lat = f64::INFINITY;
    let mut max_lat = f64::NEG_INFINITY;
    let mut min_lon = f64::INFINITY;
    let mut max_lon = f64::NEG_INFINITY;
    for s in segments {
        min_lat = min_lat.min(s.min_lat);
        max_lat = max_lat.max(s.max_lat);
        min_lon = min_lon.min(s.min_lon);
        max_lon = max_lon.max(s.max_lon);
    }
    let pad_lat = (corridor_meters / (EARTH_RADIUS_METERS * DEG_TO_RAD)) * 1.1;
    let mid_cos = (((min_lat + max_lat) * 0.5) * DEG_TO_RAD).cos().abs().max(0.1);
    let pad_lon = pad_lat / mid_cos;
    min_lat -= pad_lat;
    max_lat += pad_lat;
    min_lon -= pad_lon;
    max_lon += pad_lon;
    let side = (segments.len() as f64).sqrt().ceil().clamp(4.0, 24.0) as usize;
    let span_lat = (max_lat - min_lat).max(1e-6);
    let span_lon = (max_lon - min_lon).max(1e-6);
    let cell_lat = span_lat / side as f64;
    let cell_lon = span_lon / side as f64;
    let mut cells = vec![Vec::new(); side * side];
    for s in segments {
        let r0 = (((s.min_lat - pad_lat - min_lat) / cell_lat).floor() as isize).clamp(0, side as isize - 1) as usize;
        let r1 = (((s.max_lat + pad_lat - min_lat) / cell_lat).floor() as isize).clamp(0, side as isize - 1) as usize;
        let c0 = (((s.min_lon - pad_lon - min_lon) / cell_lon).floor() as isize).clamp(0, side as isize - 1) as usize;
        let c1 = (((s.max_lon + pad_lon - min_lon) / cell_lon).floor() as isize).clamp(0, side as isize - 1) as usize;
        for r in r0..=r1 {
            for c in c0..=c1 {
                cells[r * side + c].push(s.index);
            }
        }
    }
    Some(RouteGrid { min_lat, min_lon, cell_lat, cell_lon, rows: side, cols: side, cells })
}

#[inline]
fn eval_segment(prepared: &PreparedRoute, segment: &RouteSegment, point: RoutePoint, best: &mut Option<RouteMatch>) {
    let mut point_delta_lon = point.lon - segment.start.lon;
    if point_delta_lon > 180.0 {
        point_delta_lon -= 360.0;
    }
    if point_delta_lon < -180.0 {
        point_delta_lon += 360.0;
    }
    let px = point_delta_lon * DEG_TO_RAD * segment.cos_lat * EARTH_RADIUS_METERS;
    let py = (point.lat - segment.start.lat) * DEG_TO_RAD * EARTH_RADIUS_METERS;
    let ratio = if segment.inv_len_sq != 0.0 {
        js_max(0.0, js_min(1.0, (px * segment.dx + py * segment.dy) * segment.inv_len_sq))
    } else {
        0.0
    };
    let mut route_lon = segment.start.lon + segment.end_delta_lon * ratio;
    if route_lon > 180.0 {
        route_lon -= 360.0;
    }
    if route_lon < -180.0 {
        route_lon += 360.0;
    }
    let route_lat = segment.start.lat + (segment.end.lat - segment.start.lat) * ratio;
    let distance_meters = haversine_meters(point.lat, point.lon, route_lat, route_lon);
    let progress_meters = segment.start_meters + segment.length_meters * ratio;
    let better = match best {
        None => true,
        Some(current) => {
            distance_meters < current.distance_meters
                || (distance_meters == current.distance_meters && progress_meters < current.progress_meters)
        }
    };
    if better {
        let progress_ratio = if prepared.total_meters != 0.0 && !prepared.total_meters.is_nan() {
            progress_meters / prepared.total_meters
        } else {
            0.0
        };
        *best = Some(RouteMatch {
            distance_meters,
            progress_meters,
            progress_ratio,
            segment_index: segment.index,
            segment_progress: ratio,
            bearing_degrees: segment.bearing_degrees,
            rejoin_point: RoutePoint { lat: route_lat, lon: route_lon },
        });
    }
}

/// `matchPointToRoute(prepared, lat, lon)`: grid-accelerated and bbox-pruned
/// closest route position using precomputed segment projections.
pub fn match_point_to_route(prepared: &PreparedRoute, lat: f64, lon: f64) -> Result<Option<RouteMatch>> {
    let point = finite_coordinate(lat, lon)?;
    let mut best: Option<RouteMatch> = None;
    let deg_per_m = 1.0 / (EARTH_RADIUS_METERS * DEG_TO_RAD);
    let point_cos = (point.lat * DEG_TO_RAD).cos().abs().max(0.05);
    // Check the route grid cell first when available so distant segments are skipped.
    if let Some(grid) = &prepared.grid {
        let r = ((point.lat - grid.min_lat) / grid.cell_lat).floor() as isize;
        let c = ((point.lon - grid.min_lon) / grid.cell_lon).floor() as isize;
        if r >= 0 && r < grid.rows as isize && c >= 0 && c < grid.cols as isize {
            for &seg_idx in &grid.cells[r as usize * grid.cols + c as usize] {
                let segment = &prepared.segments[seg_idx];
                if let Some(current) = &best {
                    let pad_lat = current.distance_meters * deg_per_m * 1.05;
                    if point.lat < segment.min_lat - pad_lat || point.lat > segment.max_lat + pad_lat {
                        continue;
                    }
                    let pad_lon = pad_lat / point_cos;
                    if point.lon < segment.min_lon - pad_lon || point.lon > segment.max_lon + pad_lon {
                        continue;
                    }
                }
                eval_segment(prepared, segment, point, &mut best);
            }
            if best.as_ref().is_some_and(|m| m.distance_meters <= prepared.corridor_meters) {
                return Ok(best);
            }
        }
    }
    for segment in &prepared.segments {
        if let Some(current) = &best {
            let pad_lat = current.distance_meters * deg_per_m * 1.05;
            if point.lat < segment.min_lat - pad_lat || point.lat > segment.max_lat + pad_lat {
                continue;
            }
            if !segment.wraps_lon {
                let pad_lon = pad_lat / point_cos;
                if point.lon < segment.min_lon - pad_lon || point.lon > segment.max_lon + pad_lon {
                    continue;
                }
            }
        }
        eval_segment(prepared, segment, point, &mut best);
    }
    Ok(best)
}

/// `routeMatchPublic(match)`: the rounded public shape.
pub fn route_match_public(found: Option<&RouteMatch>) -> Option<RouteMatch> {
    let found = found?;
    Some(RouteMatch {
        distance_meters: js_round(found.distance_meters * 10.0) / 10.0,
        progress_meters: js_round(found.progress_meters * 10.0) / 10.0,
        progress_ratio: js_round(found.progress_ratio * 1e6) / 1e6,
        segment_index: found.segment_index,
        segment_progress: js_round(found.segment_progress * 1e6) / 1e6,
        bearing_degrees: js_round(found.bearing_degrees * 10.0) / 10.0,
        rejoin_point: RoutePoint {
            lat: js_round(found.rejoin_point.lat * 1e7) / 1e7,
            lon: js_round(found.rejoin_point.lon * 1e7) / 1e7,
        },
    })
}

/// Synchronous host helpers share the same route math as query-time corridor
/// matching. Keep just the most recent prepared route so GPS fixes cross the
/// ABI as a pair of coordinates rather than a serialized route on every tick.
pub(crate) fn dispatch(cache: &mut Option<PreparedRoute>, method: &str, params: &Value) -> Result<Value> {
    use serde_json::json;

    fn point(p: &RoutePoint) -> Value {
        json!({ "lat": p.lat, "lon": p.lon })
    }

    match method {
        "decodePolyline" => {
            let encoded = params["value"].as_str().unwrap_or_default();
            let points = decode_polyline(encoded, js_number(params.get("precision")))?;
            Ok(Value::Array(points.iter().map(point).collect()))
        }
        "prepareRoute" => {
            let route = prepare_route(&params["route"], &params["options"])?;
            let points = route.points.iter().map(point).collect::<Vec<_>>();
            let segments = route.segments.iter().map(|s| json!({
                "index": s.index, "start": point(&s.start), "end": point(&s.end),
                "startMeters": s.start_meters, "lengthMeters": s.length_meters,
                "bearingDegrees": s.bearing_degrees
            })).collect::<Vec<_>>();
            let boxes = route.boxes.iter().map(|b| json!({
                "minLatE7": b.min_lat_e7, "maxLatE7": b.max_lat_e7,
                "minLonE7": b.min_lon_e7, "maxLonE7": b.max_lon_e7
            })).collect::<Vec<_>>();
            let mut result = json!({ "totalMeters": route.total_meters, "corridorMeters": route.corridor_meters });
            result["points"] = Value::Array(points);
            result["segments"] = Value::Array(segments);
            result["boxes"] = Value::Array(boxes);
            *cache = Some(route);
            Ok(result)
        }
        "matchPointToRoute" => {
            if let Some(points) = params.get("points") {
                *cache = Some(prepare_route(points, params)?);
            }
            let route = cache.as_ref().ok_or_else(|| Error::new("Rangefind: prepare a route before matching a point."))?;
            let found = match_point_to_route(route, js_number(params.get("lat")), js_number(params.get("lon")))?;
            Ok(found.map(|m| json!({
                "distanceMeters": m.distance_meters, "progressMeters": m.progress_meters,
                "progressRatio": m.progress_ratio, "segmentIndex": m.segment_index,
                "segmentProgress": m.segment_progress, "bearingDegrees": m.bearing_degrees,
                "rejoinPoint": point(&m.rejoin_point)
            })).unwrap_or(Value::Null))
        }
        _ => Err(Error::new(format!("Rangefind: unknown geo method {method}."))),
    }
}
