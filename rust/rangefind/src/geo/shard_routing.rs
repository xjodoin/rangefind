//! Shard bounding-box routing for sharded geo indexes. Mirrors
//! `src/geo_shard_routing.js`.
//!
//! A shard `bbox` is `[minLat, minLon, maxLat, maxLon]` in degrees; the
//! longitude range wraps across the antimeridian when `minLon > maxLon`.

use super::tree::{haversine_meters_e7, lat_to_e7_f64, lon_to_e7_f64};
use super::{js_max, js_min};

/// A query box in degrees (`{minLat, maxLat, minLon, maxLon}` after the JS
/// `Number(...)` coercion). Latitudes may come in either order.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct LatLonBox {
    pub min_lat: f64,
    pub max_lat: f64,
    pub min_lon: f64,
    pub max_lon: f64,
}

fn wrap_lon_delta(a: f64, b: f64) -> f64 {
    ((a - b + 540.0) % 360.0) - 180.0
}

fn longitude_intervals(min_lon: f64, max_lon: f64) -> Vec<[f64; 2]> {
    if min_lon <= max_lon {
        vec![[min_lon, max_lon]]
    } else {
        vec![[min_lon, 180.0], [-180.0, max_lon]]
    }
}

fn longitude_contains(min_lon: f64, max_lon: f64, lon: f64) -> bool {
    if min_lon <= max_lon {
        lon >= min_lon && lon <= max_lon
    } else {
        lon >= min_lon || lon <= max_lon
    }
}

/// `latToE7`/`lonToE7` results coerced the way `haversineMetersE7` sees
/// them (`null` → 0).
fn e7_or_zero(value: Option<i64>) -> f64 {
    value.unwrap_or(0) as f64
}

/// `shardBboxDistanceMeters(bbox, lat, lon)`: meters from the point to the
/// nearest point of the shard bbox (0 inside).
pub fn shard_bbox_distance_meters(bbox: &[f64; 4], lat: f64, lon: f64) -> f64 {
    let mut clamped_lat = js_min(js_max(lat, bbox[0]), bbox[2]);
    let mut clamped_lon = lon;
    if !longitude_contains(bbox[1], bbox[3], lon) {
        clamped_lon = if wrap_lon_delta(lon, bbox[1]).abs() <= wrap_lon_delta(lon, bbox[3]).abs() {
            bbox[1]
        } else {
            bbox[3]
        };
    }
    if clamped_lon != lon {
        let rad = std::f64::consts::PI / 180.0;
        let y = (lat * rad).sin();
        let x = (lat * rad).cos() * ((lon - clamped_lon) * rad).cos();
        let best = y.atan2(x) / rad;
        let dot = |phi: f64| y * (phi * rad).sin() + x * (phi * rad).cos();
        clamped_lat = if best >= bbox[0] && best <= bbox[2] {
            best
        } else if dot(bbox[0]) > dot(bbox[2]) {
            bbox[0]
        } else {
            bbox[2]
        };
    }
    haversine_meters_e7(
        e7_or_zero(lat_to_e7_f64(lat)),
        e7_or_zero(lon_to_e7_f64(lon)),
        e7_or_zero(lat_to_e7_f64(clamped_lat)),
        e7_or_zero(lon_to_e7_f64(clamped_lon)),
    )
}

/// `shardBoxIntersects(bbox, box)`.
pub fn shard_box_intersects(bbox: &[f64; 4], query: &LatLonBox) -> bool {
    let min_lat = js_min(query.min_lat, query.max_lat);
    let max_lat = js_max(query.min_lat, query.max_lat);
    if bbox[2] < min_lat || bbox[0] > max_lat {
        return false;
    }
    let shard_intervals = longitude_intervals(bbox[1], bbox[3]);
    let query_intervals = longitude_intervals(query.min_lon, query.max_lon);
    shard_intervals
        .iter()
        .any(|shard| query_intervals.iter().any(|q| shard[1] >= q[0] && shard[0] <= q[1]))
}

/// Keep the legacy rectangle unless every part of the optional cover is valid.
pub fn shard_coverage(raw: &serde_json::Value, bbox: Option<[f64; 4]>) -> Vec<[f64; 4]> {
    if let Some(rows) = raw.as_array().filter(|a| (1..=8).contains(&a.len())) {
        let boxes: Option<Vec<_>> = rows.iter().map(|row| {
            if row.as_array()?.len() != 4 { return None; }
            let b = [row[0].as_f64()?, row[1].as_f64()?, row[2].as_f64()?, row[3].as_f64()?];
            // Allow antimeridian-wrapping coverage boxes where min_lon > max_lon.
            (b[0] >= -90. && b[2] <= 90. && b[0] <= b[2] && b[1] >= -180. && b[3] <= 180.).then_some(b)
        }).collect();
        if let Some(cover) = boxes { return cover; }
    }
    bbox.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn shard_coverage_accepts_antimeridian_wrap() {
        let cover = shard_coverage(&json!([[-10.0, 175.0, 10.0, -175.0]]), None);
        assert_eq!(cover, vec![[-10.0, 175.0, 10.0, -175.0]]);
    }
}
