//! HTTP Range-packed STR R-tree polygon/line engine lane (`geoPolygons`).
//!
//! Features:
//! - Range coalescing via `group_ranges`
//! - SHA-256 verification before decompression via `inflate_object`
//! - Budgeted LRU `PromiseCache` for branch and leaf pages
//! - Exact `geoContains` and `geoIntersects` semantics matching
//!   `CarnetForet/shared/contracts/TERRITOIRES.md`

use std::cell::{Cell, RefCell};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use serde_json::{json, Map, Value};

use crate::error::{Error, Result};
use crate::geo::polygons::{
    bbox_contains_point_with_margin, bbox_intersects_i32, bbox_to_deg, classify_polygon_feature,
    decode_polygon_branch, decode_polygon_leaf_with_lod, decode_polygon_root, feature_geometry_json,
    feature_intersects_bbox, layer_mask_from_id, split_antimeridian_bbox_i32, PolygonBranchPage,
    PolygonChildEntry, PolygonChildKind, PolygonLeafPage, PolygonTreeRoot,
    GEO_POLY_DEFAULT_MARGIN_METERS, METERS_PER_DEGREE,
};
use crate::pointer::{group_ranges, Checksum, Pointer, RangePlan};
use crate::rt::{try_join_all, Promise, PromiseCache, PromiseSlot, ReservationGuard};
use crate::transport::resolve_url;
use crate::util::json::to_number;

use super::io::{group_item_bytes, inflate_object, Io};

const POLYGON_RANGE_PLAN: RangePlan = RangePlan::new(64.0 * 1024.0, 64.0 * 1024.0, 2.0 * 1024.0 * 1024.0);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct PageCacheKey(u32, u64, u32);

pub struct PolygonLane {
    pub manifest: Value,
    pub meta: Value,
    pub base_url: String,
    pub io: Rc<Io>,
    pub verify_checksums: bool,
    pack_dir: String,
    lod_tolerance_degrees: f64,
    root_pointer: Pointer,
    root_slot: PromiseSlot<Rc<PolygonTreeRoot>>,
    pack_ids: RefCell<HashMap<Rc<str>, u32>>,
    branches: PromiseCache<PageCacheKey, Rc<PolygonBranchPage>>,
    leaves: PromiseCache<PageCacheKey, Rc<PolygonLeafPage>>,
}

#[derive(Default)]
struct TraversalStats {
    layers_filtered: bool,
    branches_visited: usize,
    branches_pruned: usize,
    branches_pruned_by_layer: usize,
    leaves_visited: usize,
    leaves_pruned: usize,
    leaves_pruned_by_layer: usize,
    features_tested: usize,
    features_matched: usize,
    page_fetches: usize,
    bytes_read: usize,
    cache_hits: usize,
}

impl TraversalStats {
    fn to_json(&self) -> Value {
        json!({
            "layersFiltered": self.layers_filtered,
            "branchesVisited": self.branches_visited,
            "branchesPruned": self.branches_pruned,
            "branchesPrunedByLayer": self.branches_pruned_by_layer,
            "leavesVisited": self.leaves_visited,
            "leavesPruned": self.leaves_pruned,
            "leavesPrunedByLayer": self.leaves_pruned_by_layer,
            "featuresTested": self.features_tested,
            "featuresMatched": self.features_matched,
            "pageFetches": self.page_fetches,
            "bytesRead": self.bytes_read,
            "cacheHits": self.cache_hits
        })
    }
}

struct LayerFilter {
    mask: u64,
    empty: bool,
}

impl LayerFilter {
    #[inline]
    fn contains(&self, layer_id: usize) -> bool {
        layer_id < 64 && (self.mask & (1u64 << layer_id)) != 0
    }

    #[inline]
    fn overlaps(&self, lo: u32, hi: u32) -> bool {
        let entry_mask = (lo as u64) | ((hi as u64) << 32);
        (entry_mask & self.mask) != 0
    }
}

struct KindFilter {
    ids: HashSet<usize>,
    empty: bool,
}

fn pointer_from_json(value: &Value) -> Result<Pointer> {
    let pack = value
        .get("pack")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::new("Rangefind geoPolygons root pointer is missing pack."))?;
    let offset = value.get("offset").and_then(Value::as_u64).unwrap_or(0);
    let length = value
        .get("length")
        .and_then(Value::as_u64)
        .ok_or_else(|| Error::new("Rangefind geoPolygons root pointer is missing length."))?;
    let logical_length = value.get("logicalLength").and_then(Value::as_u64).filter(|v| *v > 0);
    let checksum = value.get("checksum").and_then(|c| {
        let val = c.get("value").and_then(Value::as_str)?;
        if val.is_empty() {
            return None;
        }
        let alg = c.get("algorithm").and_then(Value::as_str).unwrap_or("sha256");
        Some(Checksum { algorithm: Rc::from(alg), value: Rc::from(val) })
    });
    Ok(Pointer { pack: Rc::from(pack), offset, length, logical_length, checksum, checksum_row: None })
}

fn build_layer_filter(root: &PolygonTreeRoot, layers: Option<&Value>) -> Option<LayerFilter> {
    let items = layers?.as_array()?;
    if items.is_empty() {
        return None;
    }
    let mut mask = 0u64;
    for item in items {
        let Some(name) = item.as_str() else { continue };
        if let Some(&id) = root.layer_index.get(name) {
            let (m_lo, m_hi) = layer_mask_from_id(id);
            mask |= (m_lo as u64) | ((m_hi as u64) << 32);
        }
    }
    Some(LayerFilter { mask, empty: mask == 0 })
}

fn build_kind_filter(root: &PolygonTreeRoot, kinds: Option<&Value>) -> Option<KindFilter> {
    let items = kinds?.as_array()?;
    if items.is_empty() {
        return None;
    }
    let mut ids = HashSet::new();
    for item in items {
        if let Some(name) = item.as_str() {
            if let Some(&id) = root.kind_index.get(name) {
                ids.insert(id);
            }
        }
    }
    let empty = ids.is_empty();
    Some(KindFilter { ids, empty })
}

fn normalize_query_bbox(bbox: Option<&Value>) -> Result<[f64; 4]> {
    let Some(value) = bbox else {
        return Err(Error::new("Rangefind geoIntersects requires bbox as [west, south, east, north] or { west, south, east, north }."));
    };
    if let Some(arr) = value.as_array() {
        if arr.len() == 4 {
            let w = to_number(&arr[0]);
            let s = to_number(&arr[1]);
            let e = to_number(&arr[2]);
            let n = to_number(&arr[3]);
            if [w, s, e, n].iter().all(|v| v.is_finite()) {
                return Ok([w, s, e, n]);
            }
        }
    } else if let Some(obj) = value.as_object() {
        let w = obj.get("west").or_else(|| obj.get("minLon")).map(to_number).unwrap_or(f64::NAN);
        let s = obj.get("south").or_else(|| obj.get("minLat")).map(to_number).unwrap_or(f64::NAN);
        let e = obj.get("east").or_else(|| obj.get("maxLon")).map(to_number).unwrap_or(f64::NAN);
        let n = obj.get("north").or_else(|| obj.get("maxLat")).map(to_number).unwrap_or(f64::NAN);
        if [w, s, e, n].iter().all(|v| v.is_finite()) {
            return Ok([w, s, e, n]);
        }
    }
    Err(Error::new("Rangefind geoIntersects requires bbox as [west, south, east, north] or { west, south, east, north }."))
}

impl PolygonLane {
    pub fn from_manifest(manifest: Value, base_url: String, io: Rc<Io>, verify_checksums: bool) -> Result<Rc<Self>> {
        let meta = manifest
            .get("geoPolygons")
            .filter(|v| v.is_object())
            .cloned()
            .ok_or_else(|| Error::new("Rangefind manifest is missing geoPolygons metadata."))?;
        let root_pointer = pointer_from_json(meta.get("root").unwrap_or(&Value::Null))?;
        let pack_dir = meta
            .get("pack_dir")
            .and_then(Value::as_str)
            .unwrap_or("geo-polygons/packs")
            .trim_end_matches('/')
            .to_string();
        let lod_tolerance_degrees = meta.get("lod_tolerance_degrees").and_then(Value::as_f64).unwrap_or(0.0);
        let verify = verify_checksums && root_pointer.checksum.is_some();
        let budget = &io.cache_budget;
        Ok(Rc::new(PolygonLane {
            manifest,
            meta,
            base_url,
            io: io.clone(),
            verify_checksums: verify,
            pack_dir,
            lod_tolerance_degrees,
            root_pointer,
            root_slot: PromiseSlot::default(),
            pack_ids: RefCell::new(HashMap::new()),
            branches: PromiseCache::budgeted(budget, "geoPolygonBranches"),
            leaves: PromiseCache::budgeted(budget, "geoPolygonLeaves"),
        }))
    }

    fn cache_key(&self, pointer: &Pointer) -> Result<PageCacheKey> {
        let len = u32::try_from(pointer.length)
            .map_err(|_| Error::new("Rangefind geo polygon page length exceeds 4 GiB."))?;
        let mut ids = self.pack_ids.borrow_mut();
        let next = ids.len() as u32;
        let pack_id = *ids.entry(pointer.pack.clone()).or_insert(next);
        Ok(PageCacheKey(pack_id, pointer.offset, len))
    }

    fn pack_url(&self, pack: &str) -> String {
        resolve_url(&self.base_url, &format!("{}/{}", self.pack_dir, pack))
    }

    async fn load_root(&self, stats: &mut TraversalStats) -> Result<Rc<PolygonTreeRoot>> {
        if let Some(root) = self.root_slot.ready() {
            stats.cache_hits += 1;
            return Ok(root);
        }
        let url = self.pack_url(&self.root_pointer.pack);
        let ptr = self.root_pointer.clone();
        let verify = self.verify_checksums;
        let fetched = Cell::new(false);
        let bytes_len = Cell::new(0usize);
        let root = self
            .root_slot
            .get_or_load(
                async {
                    fetched.set(true);
                    let compressed = self.io.fetch_range(&url, ptr.offset, ptr.length).await?;
                    bytes_len.set(compressed.len());
                    let raw = inflate_object(&compressed, &ptr, "geo polygon root", verify)?;
                    Ok(Rc::new(decode_polygon_root(&raw)?))
                },
                true,
            )
            .await?;
        if fetched.get() {
            stats.page_fetches += 1;
            stats.bytes_read += bytes_len.get();
        } else {
            stats.cache_hits += 1;
        }
        Ok(root)
    }

    async fn load_pages<V, D>(
        &self,
        cache: &PromiseCache<PageCacheKey, V>,
        entries: &[PolygonChildEntry],
        label_prefix: &str,
        decode: D,
        stats: &mut TraversalStats,
    ) -> Result<Vec<V>>
    where
        V: Clone,
        D: Fn(&PolygonChildEntry, &[u8]) -> Result<V>,
    {
        let mut observed: Vec<Promise<V>> = Vec::with_capacity(entries.len());
        let mut pending: Vec<(Pointer, (PageCacheKey, PolygonChildEntry, Promise<V>))> = Vec::new();
        let mut guard = ReservationGuard::new(cache);
        let mut seen = HashSet::new();
        for entry in entries {
            let key = self.cache_key(&entry.pointer)?;
            if let Some(existing) = cache.get(&key) {
                stats.cache_hits += 1;
                observed.push(existing);
                continue;
            }
            if !seen.insert(key) {
                if let Some(existing) = cache.get(&key) {
                    observed.push(existing);
                }
                continue;
            }
            let promise = cache.reserve(key);
            guard.push(key, promise.clone());
            observed.push(promise.clone());
            pending.push((entry.pointer.clone(), (key, entry.clone(), promise)));
        }
        if !pending.is_empty() {
            let groups = group_ranges(pending, &POLYGON_RANGE_PLAN);
            let group_count = groups.len();
            let total_bytes: usize = groups.iter().map(|g| (g.end - g.start) as usize).sum();
            let verify = self.verify_checksums;
            let result = self
                .io
                .read_range_groups(
                    groups,
                    |group| self.pack_url(&group.pack),
                    |group, buffer| {
                        let mut first_err = None;
                        for (pointer, (key, entry, promise)) in &group.items {
                            let slice = group_item_bytes(&buffer, group.start, pointer);
                            let label = format!("{label_prefix} {}", entry.index);
                            let decoded = inflate_object(&slice, pointer, &label, verify)
                                .and_then(|raw| decode(entry, &raw));
                            match decoded {
                                Ok(val) => promise.resolve(val),
                                Err(err) => {
                                    cache.evict_if_same(key, promise);
                                    promise.reject(err.clone());
                                    first_err.get_or_insert(err);
                                }
                            }
                        }
                        first_err.map_or(Ok(()), Err)
                    },
                )
                .await;
            if let Err(err) = &result {
                guard.fail_pending(err);
                drop(guard);
                return Err(err.clone());
            }
            drop(guard);
            stats.page_fetches += group_count;
            stats.bytes_read += total_bytes;
        }
        try_join_all(observed.into_iter()).await
    }

    async fn collect_candidate_leaves(
        &self,
        root: &PolygonTreeRoot,
        query_bboxes_q: &[[i32; 4]],
        layer_filter: Option<&LayerFilter>,
        stats: &mut TraversalStats,
    ) -> Result<Vec<PolygonChildEntry>> {
        let mut candidate_leaves = Vec::new();
        let mut current_kind = root.child_kind;
        let mut current_entries = root.children.clone();
        loop {
            let mut next_branches = Vec::new();
            for entry in current_entries {
                if !query_bboxes_q.iter().any(|qb| bbox_intersects_i32(entry.bbox, *qb)) {
                    match current_kind {
                        PolygonChildKind::Branch => stats.branches_pruned += 1,
                        PolygonChildKind::Leaf => stats.leaves_pruned += 1,
                    }
                    continue;
                }
                if let Some(filter) = layer_filter {
                    if !filter.overlaps(entry.layer_mask_lo, entry.layer_mask_hi) {
                        match current_kind {
                            PolygonChildKind::Branch => {
                                stats.branches_pruned += 1;
                                stats.branches_pruned_by_layer += 1;
                            }
                            PolygonChildKind::Leaf => {
                                stats.leaves_pruned += 1;
                                stats.leaves_pruned_by_layer += 1;
                            }
                        }
                        continue;
                    }
                }
                match current_kind {
                    PolygonChildKind::Branch => next_branches.push(entry),
                    PolygonChildKind::Leaf => candidate_leaves.push(entry),
                }
            }
            if current_kind != PolygonChildKind::Branch || next_branches.is_empty() {
                break;
            }
            stats.branches_visited += next_branches.len();
            let pack_table = &root.pack_table;
            let pages = self
                .load_pages(
                    &self.branches,
                    &next_branches,
                    "geo polygon branch",
                    |_entry, raw| Ok(Rc::new(decode_polygon_branch(raw, pack_table)?)),
                    stats,
                )
                .await?;
            let mut next_level = Vec::new();
            let mut next_kind = PolygonChildKind::Leaf;
            for page in pages {
                if page.child_kind == PolygonChildKind::Branch {
                    next_kind = PolygonChildKind::Branch;
                }
                next_level.extend(page.children.iter().cloned());
            }
            current_kind = next_kind;
            current_entries = next_level;
        }
        Ok(candidate_leaves)
    }

    pub async fn geo_contains(&self, params: Value) -> Result<Value> {
        let lat = params.get("lat").map(to_number).unwrap_or(f64::NAN);
        let lon = params.get("lon").map(to_number).unwrap_or(f64::NAN);
        if !lat.is_finite() || !lon.is_finite() {
            return Err(Error::new("Rangefind geoContains requires finite lat and lon."));
        }
        let margin_meters = params
            .get("marginMeters")
            .filter(|v| !v.is_null())
            .map(to_number)
            .filter(|v| v.is_finite())
            .map(|v| v.max(0.0))
            .unwrap_or(GEO_POLY_DEFAULT_MARGIN_METERS);
        let include_geometry = params.get("includeGeometry").and_then(Value::as_bool).unwrap_or(false);
        let limit = params
            .get("limit")
            .filter(|v| !v.is_null())
            .map(to_number)
            .filter(|v| v.is_finite() && *v >= 0.0)
            .map(|v| v.floor() as usize)
            .unwrap_or(usize::MAX);
        let sort_mode = params.get("sort").and_then(Value::as_str).unwrap_or("kind");

        let mut stats = TraversalStats::default();
        let root = self.load_root(&mut stats).await?;
        let layer_filter = build_layer_filter(&root, params.get("layers"));
        let kind_filter = build_kind_filter(&root, params.get("kinds"));
        stats.layers_filtered = layer_filter.is_some();
        if layer_filter.as_ref().is_some_and(|f| f.empty) || kind_filter.as_ref().is_some_and(|f| f.empty) {
            return Ok(json!({ "matches": [], "total": 0, "stats": stats.to_json() }));
        }

        let scale = root.scale;
        let scale_f = scale as f64;
        let margin_lat = margin_meters / METERS_PER_DEGREE;
        let margin_lon = margin_lat / (lat * std::f64::consts::PI / 180.0).cos().abs().max(0.1);
        let min_lon_deg = lon - margin_lon;
        let max_lon_deg = lon + margin_lon;
        let min_lat_q = ((lat - margin_lat).max(-90.0) * scale_f).floor() as i32;
        let max_lat_q = ((lat + margin_lat).min(90.0) * scale_f).ceil() as i32;
        let mut query_bboxes_q = Vec::with_capacity(2);
        let max_lon_q = (180.0 * scale_f).round() as i32;
        if min_lon_deg < -180.0 {
            query_bboxes_q.push([-max_lon_q, min_lat_q, (max_lon_deg * scale_f).ceil() as i32, max_lat_q]);
            query_bboxes_q.push([((min_lon_deg + 360.0) * scale_f).floor() as i32, min_lat_q, max_lon_q, max_lat_q]);
        } else if max_lon_deg > 180.0 {
            query_bboxes_q.push([(min_lon_deg * scale_f).floor() as i32, min_lat_q, max_lon_q, max_lat_q]);
            query_bboxes_q.push([-max_lon_q, min_lat_q, ((max_lon_deg - 360.0) * scale_f).ceil() as i32, max_lat_q]);
        } else {
            query_bboxes_q.push([(min_lon_deg * scale_f).floor() as i32, min_lat_q, (max_lon_deg * scale_f).ceil() as i32, max_lat_q]);
        }
        let candidate_leaves = self.collect_candidate_leaves(&root, &query_bboxes_q, layer_filter.as_ref(), &mut stats).await?;
        if candidate_leaves.is_empty() {
            return Ok(json!({ "matches": [], "total": 0, "stats": stats.to_json() }));
        }
        stats.leaves_visited += candidate_leaves.len();
        let leaves = self
            .load_pages(
                &self.leaves,
                &candidate_leaves,
                "geo polygon leaf",
                |_entry, raw| Ok(Rc::new(decode_polygon_leaf_with_lod(raw, include_geometry)?)),
                &mut stats,
            )
            .await?;

        struct MatchedContains {
            leaf: Rc<PolygonLeafPage>,
            idx: usize,
            layer_id: usize,
            kind_id: usize,
            distance: f64,
            edge_distance: f64,
            state: &'static str,
            bbox_deg: [f64; 4],
        }
        let mut matched: Vec<MatchedContains> = Vec::new();
        for leaf in leaves {
            for (idx, feature) in leaf.features.iter().enumerate() {
                if let Some(filter) = &layer_filter {
                    if !filter.contains(feature.layer_id) {
                        continue;
                    }
                }
                if let Some(filter) = &kind_filter {
                    if !filter.ids.contains(&feature.kind_id) {
                        continue;
                    }
                }
                if feature.polygons.as_ref().is_none_or(|p| p.is_empty()) {
                    continue;
                }
                let bbox_deg = bbox_to_deg(feature.bbox, scale);
                if !bbox_contains_point_with_margin(bbox_deg, lon, lat, margin_meters) {
                    continue;
                }
                stats.features_tested += 1;
                let Some(result) = classify_polygon_feature(feature, lon, lat, scale, margin_meters) else {
                    continue;
                };
                matched.push(MatchedContains {
                    leaf: leaf.clone(),
                    idx,
                    layer_id: feature.layer_id,
                    kind_id: feature.kind_id,
                    distance: result.distance_meters,
                    edge_distance: result.edge_distance_meters,
                    state: result.state,
                    bbox_deg,
                });
            }
        }
        match sort_mode {
            "layer" => matched.sort_by(|a, b| a.layer_id.cmp(&b.layer_id).then(a.kind_id.cmp(&b.kind_id)).then(a.leaf.features[a.idx].id.cmp(&b.leaf.features[b.idx].id))),
            "distance" => matched.sort_by(|a, b| a.distance.partial_cmp(&b.distance).unwrap_or(Ordering::Equal).then(a.kind_id.cmp(&b.kind_id)).then(a.leaf.features[a.idx].id.cmp(&b.leaf.features[b.idx].id))),
            _ => matched.sort_by(|a, b| a.kind_id.cmp(&b.kind_id).then(a.leaf.features[a.idx].id.cmp(&b.leaf.features[b.idx].id))),
        }
        stats.features_matched = matched.len();
        let total = matched.len();
        let out: Vec<Value> = matched
            .into_iter()
            .take(limit)
            .map(|item| {
                let feature = &item.leaf.features[item.idx];
                let mut obj = Map::new();
                obj.insert("id".into(), json!(feature.id));
                obj.insert("layer".into(), json!(root.layers.get(feature.layer_id).map(String::as_str).unwrap_or("")));
                obj.insert("kind".into(), json!(root.kinds.get(feature.kind_id).map(String::as_str).unwrap_or("")));
                obj.insert("name".into(), json!(feature.name));
                obj.insert("state".into(), json!(item.state));
                obj.insert("distanceMeters".into(), json!(item.distance));
                obj.insert("edgeDistanceMeters".into(), json!(item.edge_distance));
                obj.insert("bbox".into(), json!(item.bbox_deg));
                obj.insert("meta".into(), feature.meta.clone());
                if include_geometry {
                    let (polygons, lines) = feature_geometry_json(feature, scale, 0.0, self.lod_tolerance_degrees);
                    obj.insert("geometry".into(), json!({ "polygons": polygons, "lines": lines }));
                }
                Value::Object(obj)
            })
            .collect();
        Ok(json!({ "matches": out, "total": total, "stats": stats.to_json() }))
    }

    pub async fn geo_intersects(&self, params: Value) -> Result<Value> {
        let query_bbox_deg = normalize_query_bbox(params.get("bbox"))?;
        let tolerance_degrees = params
            .get("toleranceDegrees")
            .filter(|v| !v.is_null())
            .map(to_number)
            .filter(|v| v.is_finite())
            .map(|v| v.max(0.0))
            .unwrap_or(0.0);
        let limit = params
            .get("limit")
            .filter(|v| !v.is_null())
            .map(to_number)
            .filter(|v| v.is_finite() && *v >= 0.0)
            .map(|v| v.floor() as usize)
            .unwrap_or(usize::MAX);
        let sort_mode = params.get("sort").and_then(Value::as_str).unwrap_or("kind");

        let mut stats = TraversalStats::default();
        let root = self.load_root(&mut stats).await?;
        let layer_filter = build_layer_filter(&root, params.get("layers"));
        let kind_filter = build_kind_filter(&root, params.get("kinds"));
        stats.layers_filtered = layer_filter.is_some();
        if layer_filter.as_ref().is_some_and(|f| f.empty) || kind_filter.as_ref().is_some_and(|f| f.empty) {
            return Ok(json!({ "features": [], "truncated": false, "total": 0, "stats": stats.to_json() }));
        }

        let scale = root.scale;
        let scale_f = scale as f64;
        let raw_q = [
            (query_bbox_deg[0] * scale_f).floor() as i32,
            (query_bbox_deg[1] * scale_f).floor() as i32,
            (query_bbox_deg[2] * scale_f).ceil() as i32,
            (query_bbox_deg[3] * scale_f).ceil() as i32,
        ];
        let (qb1, qb2) = split_antimeridian_bbox_i32(raw_q, scale);
        let mut query_bboxes_q = vec![qb1];
        if let Some(second) = qb2 {
            query_bboxes_q.push(second);
        }
        let candidate_leaves = self.collect_candidate_leaves(&root, &query_bboxes_q, layer_filter.as_ref(), &mut stats).await?;
        if candidate_leaves.is_empty() {
            return Ok(json!({ "features": [], "truncated": false, "total": 0, "stats": stats.to_json() }));
        }
        stats.leaves_visited += candidate_leaves.len();
        let leaves = self
            .load_pages(
                &self.leaves,
                &candidate_leaves,
                "geo polygon leaf",
                |_entry, raw| Ok(Rc::new(decode_polygon_leaf_with_lod(raw, true)?)),
                &mut stats,
            )
            .await?;

        // Filter, sort, and slice BEFORE calling feature_geometry_json!
        struct MatchedIntersects {
            leaf: Rc<PolygonLeafPage>,
            idx: usize,
            layer_id: usize,
            kind_id: usize,
            bbox_deg: [f64; 4],
        }
        let mut matched: Vec<MatchedIntersects> = Vec::new();
        for leaf in leaves {
            for (idx, feature) in leaf.features.iter().enumerate() {
                if let Some(filter) = &layer_filter {
                    if !filter.contains(feature.layer_id) {
                        continue;
                    }
                }
                if let Some(filter) = &kind_filter {
                    if !filter.ids.contains(&feature.kind_id) {
                        continue;
                    }
                }
                stats.features_tested += 1;
                if !feature_intersects_bbox(feature, scale, query_bbox_deg) {
                    continue;
                }
                let bbox_deg = bbox_to_deg(feature.bbox, scale);
                matched.push(MatchedIntersects {
                    leaf: leaf.clone(),
                    idx,
                    layer_id: feature.layer_id,
                    kind_id: feature.kind_id,
                    bbox_deg,
                });
            }
        }
        match sort_mode {
            "layer" => matched.sort_by(|a, b| a.layer_id.cmp(&b.layer_id).then(a.kind_id.cmp(&b.kind_id)).then(a.leaf.features[a.idx].id.cmp(&b.leaf.features[b.idx].id))),
            _ => matched.sort_by(|a, b| a.kind_id.cmp(&b.kind_id).then(a.leaf.features[a.idx].id.cmp(&b.leaf.features[b.idx].id))),
        }
        stats.features_matched = matched.len();
        let total = matched.len();
        let truncated = total > limit;
        let out: Vec<Value> = matched
            .into_iter()
            .take(limit)
            .map(|item| {
                let feature = &item.leaf.features[item.idx];
                let (polygons, lines) = feature_geometry_json(feature, scale, tolerance_degrees, self.lod_tolerance_degrees);
                let mut obj = Map::new();
                obj.insert("id".into(), json!(feature.id));
                obj.insert("layer".into(), json!(root.layers.get(feature.layer_id).map(String::as_str).unwrap_or("")));
                obj.insert("kind".into(), json!(root.kinds.get(feature.kind_id).map(String::as_str).unwrap_or("")));
                obj.insert("name".into(), json!(feature.name));
                obj.insert("bbox".into(), json!(item.bbox_deg));
                obj.insert("meta".into(), feature.meta.clone());
                obj.insert("polygons".into(), polygons);
                obj.insert("lines".into(), lines);
                Value::Object(obj)
            })
            .collect();
        Ok(json!({ "features": out, "truncated": truncated, "total": total, "stats": stats.to_json() }))
    }

    pub async fn call(&self, method: &str, params: Value) -> Result<Value> {
        let _scope = self.io.cache_budget.enter();
        match method {
            "geoContains" => self.geo_contains(params).await,
            "geoIntersects" => self.geo_intersects(params).await,
            "manifest" => Ok(self.manifest.clone()),
            "stats" => Ok(json!({
                "transfer": self.io.trace.to_json(),
                "totals": {
                    "requests": self.io.trace.totals().requests,
                    "bytes": self.io.trace.totals().bytes
                }
            })),
            other => Err(Error::new(format!("Rangefind polygon index: unknown method \"{other}\"."))),
        }
    }
}

impl super::index::IndexEngine {
    pub(crate) fn polygon_lane(&self) -> Result<Rc<PolygonLane>> {
        if let Some(existing) = self.extension::<PolygonLane>("geoPolygons") {
            return Ok(existing);
        }
        let manifest = self.manifest_value();
        let lane = PolygonLane::from_manifest(manifest, self.base_url.clone(), self.io.clone(), self.options.verify_checksums)?;
        self.set_extension("geoPolygons", lane.clone());
        Ok(lane)
    }
}
